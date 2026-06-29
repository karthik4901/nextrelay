package memory_test

import (
	"context"
	"testing"
	"time"

	memory "github.com/karthik4901/nextrelay/adapters/broker_memory/go"
	"github.com/karthik4901/nextrelay/core/go"
)

func TestReplayAfterSequence(t *testing.T) {
	broker := memory.NewBroker(8)
	ctx := context.Background()
	ch := core.Match("m1")

	for i := uint64(1); i <= 3; i++ {
		if err := broker.Publish(ctx, core.Envelope{
			ID:      "e",
			Channel: ch.String(),
			Cursor:  core.Cursor{MatchVersion: i},
		}); err != nil {
			t.Fatal(err)
		}
	}

	subCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	after := &core.Cursor{Sequence: 2}
	events, err := broker.Subscribe(subCtx, ch, after)
	if err != nil {
		t.Fatal(err)
	}

	select {
	case env := <-events:
		if env.Sequence != 3 {
			t.Fatalf("want sequence 3, got %d", env.Sequence)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for replayed event")
	}

	select {
	case env := <-events:
		t.Fatalf("unexpected extra event seq=%d", env.Sequence)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestCloseThenCancelNoPanic(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("panic: %v", r)
		}
	}()

	broker := memory.NewBroker(8)
	ctx, cancel := context.WithCancel(context.Background())
	_, err := broker.Subscribe(ctx, core.Match("x"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := broker.Close(); err != nil {
		t.Fatal(err)
	}
	cancel()
	time.Sleep(20 * time.Millisecond)
}
