# NextRelay architecture

Hexagonal layers:

1. **core/** — Envelope, ChannelID, EventType, Cursor (no I/O)
2. **ports/** — Broker, Codec, AuthProvider interfaces
3. **adapters/** — memory, NATS, WebSocket transports
4. **sdk-go/** / **sdk-dart/** — `Connect`, `Subscribe`, `Publish`
5. **relay-node/** — Fanout server (NATS → WebSocket)

Import rules: `core` → no net; `adapters` → no app code.

See [CONTRIBUTING.md](CONTRIBUTING.md) for documentation requirements.
