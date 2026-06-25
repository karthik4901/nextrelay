package natsbroker

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/nats-io/nats.go"
	"github.com/karthik4901/nextrelay/core/go"
	"github.com/karthik4901/nextrelay/ports/go"
)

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
	js, _ := nc.JetStream()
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
func (b *Broker) Subscribe(ctx context.Context, channel core.ChannelID, _ *core.Cursor) (<-chan core.Envelope, error) {
	out := make(chan core.Envelope, 64)
	subject := subjectFor(channel.String())
	handler := func(msg *nats.Msg) {
		env, err := b.codec.Unmarshal(msg.Data)
		if err != nil {
			return
		}
		select {
		case out <- env:
		case <-ctx.Done():
		}
	}
	sub, err := b.nc.Subscribe(subject, handler)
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

// wireEnvelope for sequence assignment on memory bridge tests.
type wireMeta struct {
	Sequence uint64 `json:"sequence"`
}

func assignSequence(data []byte, seq uint64) []byte {
	var m map[string]json.RawMessage
	if json.Unmarshal(data, &m) != nil {
		return data
	}
	// noop helper for future
	return data
}

var _ ports.Broker = (*Broker)(nil)
