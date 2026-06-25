# NextRelay

High-performance, transport-pluggable event relay for live score deltas, fantasy points, and notifications.

**NextPlay** (CricX product layer) is powered by **NextRelay**.

## Install

```bash
go get github.com/karthik4901/nextrelay/sdk-go/nextrelay
```

```yaml
# pubspec.yaml (path or git until published)
dependencies:
  nextrelay:
    path: ../nextrelay/sdk-dart
```

## Quick start (Go, in-memory)

```go
broker := memory.NewBroker(64)
client, _ := nextrelay.Connect(ctx, nextrelay.Config{
    Broker: broker,
    Codec:  jsoncodec.New(),
})
sub, _ := client.Subscribe(ctx, nextrelay.SubscribeRequest{
    Channel: core.Match("match-id"),
})
```

## Layout

- `core/` — envelope, channels, cursors
- `ports/` — Broker, Codec interfaces
- `adapters/` — memory, NATS, JSON codec
- `sdk-go/` / `sdk-dart/` — client SDKs
- `relay-node/` — fanout server

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) and [docs/BRANDING.md](docs/BRANDING.md).

## License

MIT
