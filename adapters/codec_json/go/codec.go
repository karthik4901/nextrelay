package jsoncodec

import (
	"encoding/json"
	"time"

	"github.com/karthik4901/nextrelay/core/go"
	"github.com/karthik4901/nextrelay/ports/go"
)

type wireEnvelope struct {
	ID         string          `json:"id"`
	Type       string          `json:"type"`
	Channel    string          `json:"channel"`
	Sequence   uint64          `json:"sequence"`
	OccurredAt int64           `json:"occurred_at_unix_ms"`
	Cursor     wireCursor      `json:"cursor"`
	Payload    json.RawMessage `json:"payload"`
}

type wireCursor struct {
	Sequence     uint64 `json:"sequence"`
	MatchVersion uint64 `json:"match_version"`
	DeliveryID   string `json:"delivery_id"`
}

// Codec implements ports.Codec using JSON.
type Codec struct{}

// New returns a JSON codec.
func New() *Codec {
	return &Codec{}
}

// Name implements ports.Codec.
func (c *Codec) Name() string { return "json" }

// Marshal implements ports.Codec.
func (c *Codec) Marshal(env core.Envelope) ([]byte, error) {
	w := wireEnvelope{
		ID:         env.ID,
		Type:       string(env.Type),
		Channel:    env.Channel,
		Sequence:   env.Sequence,
		OccurredAt: env.OccurredAt.UnixMilli(),
		Cursor: wireCursor{
			Sequence:     env.Cursor.Sequence,
			MatchVersion: env.Cursor.MatchVersion,
			DeliveryID:   env.Cursor.DeliveryID,
		},
		Payload: json.RawMessage(env.Payload),
	}
	return json.Marshal(w)
}

// Unmarshal implements ports.Codec.
func (c *Codec) Unmarshal(data []byte) (core.Envelope, error) {
	var w wireEnvelope
	if err := json.Unmarshal(data, &w); err != nil {
		return core.Envelope{}, err
	}
	return core.Envelope{
		ID:         w.ID,
		Type:       core.EventType(w.Type),
		Channel:    w.Channel,
		Sequence:   w.Sequence,
		OccurredAt: time.UnixMilli(w.OccurredAt),
		Cursor: core.Cursor{
			Sequence:     w.Cursor.Sequence,
			MatchVersion: w.Cursor.MatchVersion,
			DeliveryID:   w.Cursor.DeliveryID,
		},
		Payload: []byte(w.Payload),
	}, nil
}

var _ ports.Codec = (*Codec)(nil)
