# ADR-000: Split Brand — NextPlay powered by NextRelay

## Status

Accepted (locked)

## Context

CricX needs real-time score updates, fantasy point streams, and user notifications. We need a reusable library separate from the app, plus a clear product brand for end users.

## Decision

- **NextRelay** — standalone open repo (`nextrelay`): SDKs, broker protocol, relay-node, protobuf envelopes.
- **NextPlay** — CricX product layer in `cricx/lib/core/nextplay/`: wraps NextRelay for live UI, fantasy, inbox.

Tagline: *NextPlay is powered by NextRelay.*

## Consequences

- Go module and pub package are named `nextrelay`, never `nextplay`.
- Third parties may use NextRelay without NextPlay.
- CricX widgets depend on NextPlay, not NextRelay adapters directly.

## Availability checklist

- [ ] GitHub: `github.com/karthik4901/nextrelay` (create on first push)
- [ ] pub.dev: `nextrelay` (claim before publish)
- [ ] Go module: `github.com/karthik4901/nextrelay/sdk-go`
