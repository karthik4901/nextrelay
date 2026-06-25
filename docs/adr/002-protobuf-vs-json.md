# ADR-002: Wire Format — Protobuf Primary, JSON Codec for Dev

## Status

Accepted

## Decision

- **Production:** Protobuf envelopes (`proto/envelope.proto`).
- **Development / tests:** JSON codec implements the same `Codec` port for readability.

Both implement `ports.Codec` — swappable without API changes.
