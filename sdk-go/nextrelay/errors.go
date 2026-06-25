package nextrelay

import "errors"

var (
	// ErrNoBroker is returned when Config.Broker is nil.
	ErrNoBroker = errors.New("nextrelay: broker is required")
	// ErrNoCodec is returned when Config.Codec is nil.
	ErrNoCodec = errors.New("nextrelay: codec is required")
	// ErrClosed is returned when the client is already closed.
	ErrClosed = errors.New("nextrelay: client closed")
)
