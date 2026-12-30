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
NEXTRELAY_VISIBILITY_URL=http://localhost:8085/internal/realtime/visibility go run ./relay-node/cmd/node
```

Before starting the node, set the same private `NEXTRELAY_PUBLISH_SECRET` on the API and relay. Keep this server credential out of browser builds. Use a trusted internal connection to the policy service and TLS across network boundaries.

The public HTTP listener accepts canonical match and fantasy league channels only. Both subscription routes check current guest access through the configured API before opening a stream and again before sending each event. Only HTTP 204 permits delivery. A missing secret, absent URL, timeout, redirect or denial withholds the stream. Client authentication for private match reads stays with CricX.

A score event must identify its source match. A fantasy event must identify the original match and league. Unverifiable historical events are skipped. JetStream sequence cursors use the broker sequence, including for events published without a sequence. Reconnect from a fresh HTTP snapshot if an older cursor used domain numbering.

## Layout

- `core/` — envelope, channels, cursors (zero I/O)
- `ports/` — Broker, Codec interfaces
- `adapters/` — memory, NATS, JSON codec
- `sdk-go/` / `sdk-dart/` — client SDKs
- `relay-node/` — fanout server

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) and [docs/BRANDING.md](docs/BRANDING.md).

## License

MIT
