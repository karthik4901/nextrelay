package managed

import (
	"context"
	"errors"

	"github.com/karthik4901/nextrelay/core/go"
	"github.com/karthik4901/nextrelay/ports/go"
)

// Broker is an optional escape hatch for managed realtime vendors (Ably, Pusher, etc.).
// Implementations live outside core; wire via adapter in production deployments.
type Broker struct {
	PublishFn   func(ctx context.Context, env core.Envelope) error
	SubscribeFn func(ctx context.Context, channel core.ChannelID, after *core.Cursor) (<-chan core.Envelope, error)
	CloseFn     func() error
}

// New returns a managed broker from callbacks.
func New(
	publish func(context.Context, core.Envelope) error,
	subscribe func(context.Context, core.ChannelID, *core.Cursor) (<-chan core.Envelope, error),
) *Broker {
	return &Broker{PublishFn: publish, SubscribeFn: subscribe}
}

// Publish implements ports.Broker.
func (b *Broker) Publish(ctx context.Context, env core.Envelope) error {
	if b.PublishFn == nil {
		return errors.New("managed broker: publish not configured")
	}
	return b.PublishFn(ctx, env)
}

// Subscribe implements ports.Broker.
func (b *Broker) Subscribe(ctx context.Context, channel core.ChannelID, after *core.Cursor) (<-chan core.Envelope, error) {
	if b.SubscribeFn == nil {
		return nil, errors.New("managed broker: subscribe not configured")
	}
	return b.SubscribeFn(ctx, channel, after)
}

// Close implements ports.Broker.
func (b *Broker) Close() error {
	if b.CloseFn != nil {
		return b.CloseFn()
	}
	return nil
}

var _ ports.Broker = (*Broker)(nil)
