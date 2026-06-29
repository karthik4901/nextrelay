# ADR-004: Cursor sequence field

## Status

Accepted

## Context

Replay logic compared `env.sequence` to `cursor.match_version`, mixing transport and domain axes.

## Decision

Add `cursor.sequence` for transport-level resume. Keep `cursor.match_version` for domain gap detection and HTTP backfill.

Filter priority: `sequence` first, then `match_version` when sequence is zero.

## Consequences

- JSON wire format gains `cursor.sequence` (backward compatible — defaults to 0).
- Go and Dart share `ShouldDeliver` / `shouldDeliver` semantics.
- Clients should persist last seen `envelope.sequence` per channel for reconnect.
