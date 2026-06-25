package nextrelay

import (
	"context"
	"sync"

	"github.com/karthik4901/nextrelay/core/go"
	"github.com/karthik4901/nextrelay/ports/go"
)

// Config wires a NextRelay session to a broker and codec.
type Config struct {
	Broker ports.Broker
	Codec  ports.Codec
}

// Client is a session-scoped connection to the event relay.
type Client struct {
	broker ports.Broker
	codec  ports.Codec
	mu     sync.Mutex
	closed bool
}

// Connect creates a Client from config. The broker must already be connected.
func Connect(_ context.Context, cfg Config) (*Client, error) {
	if cfg.Broker == nil {
		return nil, ErrNoBroker
	}
	if cfg.Codec == nil {
		return nil, ErrNoCodec
	}
	return &Client{broker: cfg.Broker, codec: cfg.Codec}, nil
}

// SubscribeRequest filters events on a channel.
type SubscribeRequest struct {
	Channel core.ChannelID
	Types   []core.EventType
	After   *core.Cursor
}

// Subscription receives decoded envelopes from a channel.
type Subscription struct {
	ch     <-chan core.Envelope
	client *Client
	cancel context.CancelFunc
}

// Events returns the envelope channel.
func (s *Subscription) Events() <-chan core.Envelope { return s.ch }

// Cancel ends the subscription.
func (s *Subscription) Cancel() {
	if s.cancel != nil {
		s.cancel()
	}
}

// Subscribe opens a filtered subscription on a channel.
func (c *Client) Subscribe(ctx context.Context, req SubscribeRequest) (*Subscription, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	c.mu.Unlock()

	subCtx, cancel := context.WithCancel(ctx)
	raw, err := c.broker.Subscribe(subCtx, req.Channel, req.After)
	if err != nil {
		cancel()
		return nil, err
	}

	filtered := make(chan core.Envelope, 64)
	go func() {
		defer close(filtered)
		typeSet := make(map[core.EventType]struct{}, len(req.Types))
		for _, t := range req.Types {
			typeSet[t] = struct{}{}
		}
		for env := range raw {
			if len(typeSet) > 0 {
				if _, ok := typeSet[env.Type]; !ok {
					continue
				}
			}
			select {
			case filtered <- env:
			case <-subCtx.Done():
				return
			}
		}
	}()

	return &Subscription{
		ch:     filtered,
		client: c,
		cancel: cancel,
	}, nil
}

// Publish sends an envelope to the broker.
func (c *Client) Publish(ctx context.Context, env core.Envelope) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrClosed
	}
	return c.broker.Publish(ctx, env)
}

// Close shuts down the client. Does not close the broker unless caller owns it.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return nil
}
