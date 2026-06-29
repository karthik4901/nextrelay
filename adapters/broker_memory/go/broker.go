package memory

import (
	"context"
	"sync"

	"github.com/karthik4901/nextrelay/core/go"
	"github.com/karthik4901/nextrelay/ports/go"
)

type subscriber struct {
	ch   chan core.Envelope
	once sync.Once
}

func (s *subscriber) close() {
	s.once.Do(func() { close(s.ch) })
}

// Broker is an in-process pub-sub broker for tests and local development.
type Broker struct {
	mu      sync.RWMutex
	seq     map[string]uint64
	subs    map[string]map[int]*subscriber
	history map[string][]core.Envelope
	nextSub int
	closed  bool
	buffer  int
}

// NewBroker creates a memory broker with per-subscriber buffer size.
func NewBroker(buffer int) *Broker {
	if buffer <= 0 {
		buffer = 64
	}
	return &Broker{
		seq:     make(map[string]uint64),
		subs:    make(map[string]map[int]*subscriber),
		history: make(map[string][]core.Envelope),
		buffer:  buffer,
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

	hist := b.history[ch]
	hist = append(hist, env)
	if len(hist) > b.buffer {
		hist = hist[len(hist)-b.buffer:]
	}
	b.history[ch] = hist

	for _, sub := range b.subs[ch] {
		select {
		case sub.ch <- env:
		default:
			// drop if slow consumer (spectator coalescing policy)
		}
	}
	return nil
}

func (b *Broker) replayLocked(ch string, after *core.Cursor, sub *subscriber) {
	for _, env := range b.history[ch] {
		if !core.ShouldDeliver(env, after) {
			continue
		}
		select {
		case sub.ch <- env:
		default:
		}
	}
}

// Subscribe implements ports.Broker.
func (b *Broker) Subscribe(ctx context.Context, channel core.ChannelID, after *core.Cursor) (<-chan core.Envelope, error) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, context.Canceled
	}
	ch := channel.String()
	if b.subs[ch] == nil {
		b.subs[ch] = make(map[int]*subscriber)
	}
	id := b.nextSub
	b.nextSub++
	sub := &subscriber{ch: make(chan core.Envelope, b.buffer)}
	b.subs[ch][id] = sub
	b.replayLocked(ch, after, sub)
	b.mu.Unlock()

	go func() {
		<-ctx.Done()
		b.mu.Lock()
		if subs, ok := b.subs[ch]; ok {
			if s, ok := subs[id]; ok {
				delete(subs, id)
				s.close()
			}
			if len(subs) == 0 {
				delete(b.subs, ch)
			}
		}
		b.mu.Unlock()
	}()
	return sub.ch, nil
}

// Close implements ports.Broker.
func (b *Broker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	for ch, subs := range b.subs {
		for id, sub := range subs {
			sub.close()
			delete(subs, id)
		}
		delete(b.subs, ch)
	}
	b.history = make(map[string][]core.Envelope)
	return nil
}

var _ ports.Broker = (*Broker)(nil)
