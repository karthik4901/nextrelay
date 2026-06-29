# Cursors and replay

Each envelope carries:

- `sequence` — monotonic per channel (transport ordering)
- `cursor.sequence` — last sequence the client processed (for resume)
- `cursor.match_version` — domain version (e.g. cricket `match_version`)
- `cursor.delivery_id` — idempotent event source id

## Resume rules

Brokers and clients use `core.ShouldDeliver` / `shouldDeliver`:

1. When `after.sequence > 0`, deliver envelopes with `env.sequence > after.sequence`.
2. Else when `after.match_version > 0`, deliver when `env.cursor.match_version > after.match_version`.
3. Otherwise deliver all new events.

**Do not** compare `env.sequence` to `after.match_version` — they are different axes.

## HTTP subscribe (relay-node)

`GET /sse?channel=match:{id}&after_sequence=42`  
`GET /sse?channel=match:{id}&after_match_version=7` (memory broker / bounded replay only)

`/ws` is a deprecated alias for `/sse`.

## On gap

Call origin HTTP API (e.g. `GET /matches/{id}/live`) then resubscribe with updated cursor.

## NATS adapter

JetStream subscribe honors `after.sequence` via `StartSequence`.  
`match_version`-only resume is not supported on NATS — use HTTP backfill.
