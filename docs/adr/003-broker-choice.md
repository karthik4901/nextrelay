# ADR-003: Production Broker — NATS JetStream

## Status

Accepted

## Decision

Use **NATS JetStream** as the default production broker adapter.

- Horizontally scalable fanout
- At-least-once with durable consumers
- relay-node instances subscribe and push WebSocket to clients

**Redis Streams** remains an optional future adapter.

**Memory broker** is default for unit tests and local examples.
