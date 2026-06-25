# Cursors and replay

Each envelope carries:

- `sequence` — monotonic per channel
- `cursor.match_version` — domain version (e.g. cricket `match_version`)
- `cursor.delivery_id` — idempotent event source id

Clients subscribe with `after: Cursor` to resume.

On gap: call origin HTTP API (e.g. `GET /matches/{id}/live`) then resubscribe.
