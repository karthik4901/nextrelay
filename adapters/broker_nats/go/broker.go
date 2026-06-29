package natsbroker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/karthik4901/nextrelay/core/go"
	"github.com/karthik4901/nextrelay/ports/go"
	"github.com/nats-io/nats.go"
)

const streamName = "NEXTRELAY"

// Broker publishes to NATS subjects matching channel names.
type Broker struct {
	nc    *nats.Conn
	js    nats.JetStreamContext
	codec ports.Codec
	mu    sync.Mutex
	subs  []*nats.Subscription
}

// Config configures the NATS broker adapter.
type Config struct {
	URL   string
	Codec ports.Codec
}

// Connect dials NATS and enables JetStream when available.
func Connect(cfg Config) (*Broker, error) {
	nc, err := nats.Connect(cfg.URL)
	if err != nil {
		return nil, err
	}
	js, err := nc.JetStream()
	if err != nil {
		return &Broker{nc: nc, codec: cfg.Codec}, nil
	}
	_, err = js.AddStream(&nats.StreamConfig{
		Name:      streamName,
		Subjects:  []string{"nextrelay.>"},
		Storage:   nats.MemoryStorage,
		Retention: nats.LimitsPolicy,
		MaxAge:    24 * time.Hour,
	})
	if err != nil && !errors.Is(err, nats.ErrStreamNameAlreadyInUse) {
		nc.Close()
		return nil, fmt.Errorf("jetstream stream: %w", err)
	}
	return &Broker{nc: nc, js: js, codec: cfg.Codec}, nil
}

// Publish implements ports.Broker.
func (b *Broker) Publish(ctx context.Context, env core.Envelope) error {
	data, err := b.codec.Marshal(env)
	if err != nil {
		return err
	}
	subject := subjectFor(env.Channel)
	if b.js != nil {
		_, err = b.js.Publish(subject, data)
		return err
	}
	return b.nc.Publish(subject, data)
}

// Subscribe implements ports.Broker.
// When JetStream is available, delivery resumes from after.Sequence via StartSequence.
// MatchVersion-only resume is not supported on NATS; use HTTP backfill (see docs/CURSORS.md).
func (b *Broker) Subscribe(ctx context.Context, channel core.ChannelID, after *core.Cursor) (<-chan core.Envelope, error) {
	out := make(chan core.Envelope, 64)
	subject := subjectFor(channel.String())
	handler := func(msg *nats.Msg) {
		env, err := b.codec.Unmarshal(msg.Data)
		if err != nil {
			return
		}
		if !core.ShouldDeliver(env, after) {
			return
		}
		select {
		case out <- env:
		case <-ctx.Done():
		}
	}

	var sub *nats.Subscription
	var err error
	if b.js != nil {
		opts := []nats.SubOpt{nats.ManualAck()}
		if after != nil && after.Sequence > 0 {
			opts = append(opts, nats.StartSequence(after.Sequence+1))
		} else {
			opts = append(opts, nats.DeliverNew())
		}
		sub, err = b.js.Subscribe(subject, handler, opts...)
	} else {
		sub, err = b.nc.Subscribe(subject, handler)
	}
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	b.subs = append(b.subs, sub)
	b.mu.Unlock()
	go func() {
		<-ctx.Done()
		_ = sub.Unsubscribe()
		close(out)
	}()
	return out, nil
}

// Close implements ports.Broker.
func (b *Broker) Close() error {
	b.mu.Lock()
	for _, s := range b.subs {
		_ = s.Unsubscribe()
	}
	b.mu.Unlock()
	b.nc.Close()
	return nil
}

func subjectFor(channel string) string {
	return fmt.Sprintf("nextrelay.%s", channel)
}

var _ ports.Broker = (*Broker)(nil)
