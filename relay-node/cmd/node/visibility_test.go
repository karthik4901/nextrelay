package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	jsoncodec "github.com/karthik4901/nextrelay/adapters/codec_json/go"
	"github.com/karthik4901/nextrelay/core/go"
	"github.com/karthik4901/nextrelay/ports/go"
)

const (
	gameID        = "11111111-1111-4111-8111-111111111111"
	leagueID      = "22222222-2222-4222-8222-222222222222"
	gameChannel   = "match:" + gameID
	leagueChannel = "fantasy:league:" + leagueID
)

type queuedBroker struct {
	ports.Broker
	events []core.Envelope
	opens  int
}

/*
Deliver a finite stream so the same fixture exercises live writes
and cursor-based replay without depending on wall-clock timing.
*/
func (b *queuedBroker) Subscribe(_ context.Context, _ core.ChannelID, after *core.Cursor) (<-chan core.Envelope, error) {
	b.opens++
	ch := make(chan core.Envelope, len(b.events))
	for _, env := range b.events {
		if core.ShouldDeliver(env, after) {
			ch <- env
		}
	}
	close(ch)
	return ch, nil
}

/*
A public grant can change after the subscription or after the first
successful event. Neither cursor form nor the alias bypasses revalidation.
*/
func TestVisibilityChangesDuringStream(t *testing.T) {
	for _, path := range []string{"/sse?", "/ws?after_sequence=1&", "/sse?after_match_version=1&"} {
		for _, channel := range []string{gameChannel, leagueChannel} {
			t.Run(path+channel, func(t *testing.T) {
				var checks atomic.Int32
				policy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					var q visibilityRequest
					if r.Method != "POST" || r.Header.Get("X-NextRelay-Secret") != "fixture" || json.NewDecoder(r.Body).Decode(&q) != nil || q.Channel != channel {
						t.Error("invalid request")
						w.WriteHeader(400)
						return
					}
					step := checks.Add(1)
					if step == 1 || step == 4 {
						if q.EventType != "" || q.MatchID != "" {
							t.Error("wrong subscription")
						}
					} else if q.MatchID != gameID || (channel == leagueChannel && (q.LeagueID != leagueID || q.EventType != core.EventFantasyPoints)) || (channel == gameChannel && q.EventType != core.EventScoreUpdated) {
						t.Error("wrong event")
					}
					if step > 2 {
						w.WriteHeader(403)
						return
					}
					w.WriteHeader(204)
				}))
				defer policy.Close()
				b := &queuedBroker{}
				for i, id := range []string{"public", "withdrawn", "later"} {
					v := uint64(i + 2)
					e := core.Envelope{ID: id, Type: core.EventScoreUpdated, Channel: channel, Sequence: v, Cursor: core.Cursor{MatchVersion: v}, Payload: []byte(`{"match_id":"` + gameID + `"}`)}
					if channel == leagueChannel {
						e.Type = core.EventFantasyPoints
						e.Payload = []byte(`{"league_id":"` + leagueID + `","match_id":"` + gameID + `"}`)
					}
					b.events = append(b.events, e)
				}
				n := node{broker: b, codec: jsoncodec.New(), publishSecret: "fixture", visibilityURL: policy.URL}
				serve := n.handleSSE
				if strings.HasPrefix(path, "/ws") {
					serve = n.handleWSAlias
				}
				req := httptest.NewRequest("GET", path+"channel="+channel, nil)
				w := httptest.NewRecorder()
				serve(w, req)
				if w.Code != 200 || strings.Count(w.Body.String(), "data: ") != 1 || !strings.Contains(w.Body.String(), `"public"`) || strings.Contains(w.Body.String(), "withdrawn") {
					t.Fatal("expected only the first event")
				}
				w = httptest.NewRecorder()
				serve(w, req)
				if w.Code != 403 || b.opens != 1 || checks.Load() != 4 {
					t.Fatal("reconnect must be denied before opening the broker")
				}
			})
		}
	}
}

/*
An old fantasy event lacks a match ID. Reject it and all other malformed
or mismatched deliveries before the visibility service sees the event.
*/
func TestRejectUnboundEvents(t *testing.T) {
	for _, e := range []core.Envelope{
		{Channel: leagueChannel, Type: core.EventFantasyPoints, Payload: []byte(`{"league_id":"` + leagueID + `"}`)},
		{Channel: gameChannel, Type: core.EventScoreUpdated, Payload: []byte(`{"match_id":"wrong"}`)},
		{Channel: gameChannel, Type: core.EventScoreUpdated, Payload: []byte("broken")},
		{Channel: gameChannel, Type: core.EventNotification, Payload: []byte(`{"match_id":"` + gameID + `"}`)},
		{Channel: leagueChannel, Type: core.EventFantasyPoints, Payload: []byte(`{"match_id":"` + gameID + `","league_id":"other"}`)},
	} {
		if _, ok := deliveryCheck(e.Channel, e); ok {
			t.Fatal("invalid event")
		}
	}
	for _, id := range []string{"", "match:>", "*", "user:" + gameID + ":inbox", gameChannel + ".*", "fantasy:league:wrong"} {
		if publicChannel(id) {
			t.Fatal("non-public channel")
		}
	}
}

/*
An unexpected success status, missing configuration, a redirect or
an unavailable decision service cannot grant access.
*/
func TestVisibilityFailsClosed(t *testing.T) {
	b := &queuedBroker{}
	var forwarded atomic.Bool
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { forwarded.Store(true); w.WriteHeader(204) }))
	defer other.Close()
	for _, status := range []int{200, 307, 404, 500} {
		policy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", other.URL)
			w.WriteHeader(status)
		}))
		n := node{broker: b, visibilityURL: policy.URL, publishSecret: "fixture"}
		for _, config := range []*node{&n, {broker: b, visibilityURL: other.URL}, {broker: b, publishSecret: "fixture"}} {
			w := httptest.NewRecorder()
			config.handleSSE(w, httptest.NewRequest("GET", "/sse?channel="+gameChannel, nil))
			if w.Code != 403 || b.opens != 0 || forwarded.Load() {
				t.Fatal("unexpected grant or redirect")
			}
		}
		policy.Close()
		if n.allowed(context.Background(), visibilityRequest{Channel: gameChannel}) {
			t.Fatal("offline grant")
		}
	}
}
