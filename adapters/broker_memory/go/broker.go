package memory

import (
	"context"
	"sync"

	"github.com/karthik4901/nextrelay/core/go"
	"github.com/karthik4901/nextrelay/ports/go"
)

// Broker is an in-process pub-sub broker for tests and local development.
type Broker struct {
	mu       sync.RWMutex
	seq      map[string]uint64
	subs     map[string]map[int]chan core.Envelope
	nextSub  int
	closed   bool
	buffer   int
}

// NewBroker creates a memory broker with per-subscriber buffer size.
func NewBroker(buffer int) *Broker {
	if buffer <= 0 {
		buffer = 64
	}
	return &Broker{
		seq:  make(map[string]uint64),
		subs: make(map[string]map[int]chan core.Envelope),
		buffer: buffer,
	}
}

// Publish implements ports.Broker.
func (b *Broker) Publish(_ context.Context, env core.Envelope) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return context.Canceled
	}
	ch := env.Channel
	b.seq[ch]++
	env.Sequence = b.seq[ch]
	for _, sub := range b.subs[ch] {
		select {
		case sub <- env:
		default:
			// drop if slow consumer (spectator coalescing policy)
		}
	}
	return nil
}

// Subscribe implements ports.Broker.
func (b *Broker) Subscribe(ctx context.Context, channel core.ChannelID, _ *core.Cursor) (<-chan core.Envelope, error) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, context.Canceled
	}
	ch := channel.String()
	if b.subs[ch] == nil {
		b.subs[ch] = make(map[int]chan core.Envelope)
	}
	id := b.nextSub
	b.nextSub++
	out := make(chan core.Envelope, b.buffer)
	b.subs[ch][id] = out
	b.mu.Unlock()

	go func() {
		<-ctx.Done()
		b.mu.Lock()
		delete(b.subs[ch], id)
		close(out)
		b.mu.Unlock()
	}()
	return out, nil
}

// Close implements ports.Broker.
func (b *Broker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	for ch, subs := range b.subs {
		for id, sub := range subs {
			close(sub)
			delete(subs, id)
		}
		delete(b.subs, ch)
	}
	return nil
}

var _ ports.Broker = (*Broker)(nil)
