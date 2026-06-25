# ADR-001: Build NextRelay vs Buy Managed Realtime

## Status

Accepted

## Context

CricX ball-by-ball traffic is high-frequency, payload-sized, and cricket-specific. Managed brokers (Ably, Pusher) optimize for breadth and global edge, not compact score deltas.

## Decision

**Build NextRelay** for the hot path with:

- Protobuf/compact envelope + delta payloads
- Transactional outbox → NATS JetStream → stateless relay-node
- Optional `broker_managed` adapter as escape hatch only

**Do not** compete on global edge latency in v1.

## Performance targets

| Metric | Target |
|--------|--------|
| Score delta wire size | < 50% of equivalent JSON `BowlResponse` slice |
| relay-node → client p99 (local 1k subs) | < 100ms |
| Publish path | Non-blocking after DB commit |

## Consequences

- Operate NATS + relay-node in production (or memory broker for dev).
- Benchmark regression gates in CI (+10% encode size fails build).
