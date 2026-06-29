# NextRelay

High-performance, transport-pluggable event relay for live score deltas, fantasy points, and notifications.

**NextPlay** (CricX product layer) is powered by **NextRelay**.

## Install

```bash
go get github.com/karthik4901/nextrelay/sdk-go/nextrelay
```

```yaml
dependencies:
  nextrelay:
    git:
      url: https://github.com/karthik4901/nextrelay
      path: sdk-dart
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
    After:   &core.Cursor{Sequence: 0},
})
```

## relay-node

Dev fanout server on `:8090`:

| Endpoint | Purpose |
|----------|---------|
| `GET /sse?channel=` | Subscribe (SSE) |
| `POST /publish` | Publish (requires `X-NextRelay-Secret` when `NEXTRELAY_PUBLISH_SECRET` is set) |
| `GET /health` | Health check |

`/ws` is a deprecated alias for `/sse`.

Set `NATS_URL` for multi-replica fanout via JetStream. Without it, the node uses an in-memory broker (single process only).

```bash
NEXTRELAY_PUBLISH_SECRET=your-secret go run ./relay-node/cmd/node
```

Publishers must send header `X-NextRelay-Secret: your-secret`.

## Layout

- `core/` — envelope, channels, cursors (zero I/O)
- `ports/` — Broker, Codec interfaces
- `adapters/` — memory, NATS, JSON codec
- `sdk-go/` / `sdk-dart/` — client SDKs
- `relay-node/` — fanout server

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) and [docs/BRANDING.md](docs/BRANDING.md).

## License

MIT
