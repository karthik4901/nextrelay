package nextrelay_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	memory "github.com/karthik4901/nextrelay/adapters/broker_memory/go"
	jsoncodec "github.com/karthik4901/nextrelay/adapters/codec_json/go"
	"github.com/karthik4901/nextrelay/core/go"
	"github.com/karthik4901/nextrelay/sdk-go/nextrelay"
)

func TestMemoryPublishSubscribe(t *testing.T) {
	broker := memory.NewBroker(8)
	codec := jsoncodec.New()
	client, err := nextrelay.Connect(context.Background(), nextrelay.Config{
		Broker: broker,
		Codec:  codec,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sub, err := client.Subscribe(ctx, nextrelay.SubscribeRequest{
		Channel: core.Match("m1"),
		Types:   []core.EventType{core.EventScoreUpdated},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Cancel()

	payload, _ := json.Marshal(map[string]any{"runs": 12})
	env := core.Envelope{
		ID:         "e1",
		Type:       core.EventScoreUpdated,
		Channel:    core.Match("m1").String(),
		OccurredAt: time.Now().UTC(),
		Cursor:     core.Cursor{MatchVersion: 1, DeliveryID: "d1"},
		Payload:    payload,
	}
	if err := client.Publish(context.Background(), env); err != nil {
		t.Fatal(err)
	}

	select {
	case got := <-sub.Events():
		if got.Type != core.EventScoreUpdated {
			t.Fatalf("type %s", got.Type)
		}
		if got.Sequence != 1 {
			t.Fatalf("sequence %d", got.Sequence)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}

func TestReplayAfterSequence(t *testing.T) {
	broker := memory.NewBroker(8)
	ctx := context.Background()
	ch := core.Match("m1")

	for i := 0; i < 3; i++ {
		if err := broker.Publish(ctx, core.Envelope{Channel: ch.String()}); err != nil {
			t.Fatal(err)
		}
	}

	subCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events, err := broker.Subscribe(subCtx, ch, &core.Cursor{Sequence: 2})
	if err != nil {
		t.Fatal(err)
	}

	select {
	case env := <-events:
		if env.Sequence != 3 {
			t.Fatalf("sequence %d", env.Sequence)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}
