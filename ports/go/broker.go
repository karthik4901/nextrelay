package ports

import (
	"context"

	"github.com/karthik4901/nextrelay/core/go"
)

// Broker publishes and subscribes to channel-scoped envelopes.
type Broker interface {
	// Publish sends an envelope to all subscribers on the channel.
	Publish(ctx context.Context, env core.Envelope) error
	// Subscribe returns a channel of envelopes for the given topic.
	// The caller must cancel ctx to stop the subscription.
	Subscribe(ctx context.Context, channel core.ChannelID, after *core.Cursor) (<-chan core.Envelope, error)
	// Close releases broker resources.
	Close() error
}

// Codec encodes and decodes Envelope on the wire.
type Codec interface {
	Marshal(env core.Envelope) ([]byte, error)
	Unmarshal(data []byte) (core.Envelope, error)
	Name() string
}

// AuthProvider supplies credentials for broker connections.
type AuthProvider interface {
	Token(ctx context.Context) (string, error)
}
