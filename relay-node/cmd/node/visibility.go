package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/karthik4901/nextrelay/core/go"
)

type visibilityRequest struct {
	Channel   string         `json:"channel"`
	EventType core.EventType `json:"event_type,omitempty"`
	MatchID   string         `json:"match_id,omitempty"`
	LeagueID  string         `json:"league_id,omitempty"`
}

/*
A policy request carries a shared secret. Never forward it on a redirect
or through a proxy selected by the request environment.
*/
var policyClient = &http.Client{
	Timeout:       2 * time.Second,
	Transport:     &http.Transport{MaxIdleConnsPerHost: 16, IdleConnTimeout: 30 * time.Second},
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

/*
The policy service owns the canonical IDs and current guest permission.
Use a fresh decision for every delivery. A lookup failure closes the stream.
*/
func (n *node) allowed(ctx context.Context, check visibilityRequest) bool {
	if n.visibilityURL == "" || n.publishSecret == "" {
		return false
	}
	body, err := json.Marshal(check)
	if err != nil {
		return false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.visibilityURL, bytes.NewReader(body))
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-NextRelay-Secret", n.publishSecret)
	resp, err := policyClient.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusNoContent && ctx.Err() == nil
}

/*
Use only exact public score and fantasy channels. Reject broker wildcards
and malformed subject components before any broker subscription.
*/
func publicChannel(channel string) bool {
	id, ok := strings.CutPrefix(channel, "match:")
	if !ok {
		id, ok = strings.CutPrefix(channel, "fantasy:league:")
	}
	if !ok || len(id) != 36 {
		return false
	}
	for i, c := range id {
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if !(c >= 'a' && c <= 'f' || c >= '0' && c <= '9') {
				return false
			}
		}
	}
	return true
}

/*
Bind the decision to the original source, including for broker history.
Skip unidentifiable legacy events without blocking later valid deliveries.
*/
func deliveryCheck(channel string, env core.Envelope) (visibilityRequest, bool) {
	var ids struct {
		MatchID  string `json:"match_id"`
		LeagueID string `json:"league_id"`
	}
	if env.Channel != channel || json.Unmarshal(env.Payload, &ids) != nil || ids.MatchID == "" {
		return visibilityRequest{}, false
	}
	switch env.Type {
	case core.EventScoreUpdated:
		if channel != core.Match(ids.MatchID).String() || ids.LeagueID != "" {
			return visibilityRequest{}, false
		}
	case core.EventFantasyPoints:
		if ids.LeagueID == "" || channel != core.FantasyLeague(ids.LeagueID).String() {
			return visibilityRequest{}, false
		}
	default:
		return visibilityRequest{}, false
	}
	return visibilityRequest{Channel: channel, EventType: env.Type, MatchID: ids.MatchID, LeagueID: ids.LeagueID}, true
}
