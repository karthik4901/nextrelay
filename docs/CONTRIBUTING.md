# Contributing to NextRelay

## Documentation requirements

1. Every package has a `README.md` with install + minimal example.
2. Every **exported** Go symbol has a godoc comment.
3. Every **public** Dart symbol has a `///` dartdoc comment.
4. New adapters document config, failures, and retry semantics.
5. Architectural changes need an ADR in `docs/adr/`.

## Tests

- `go test ./...` from repo root
- `dart test` from `sdk-dart/`

## Layers

Do not import adapters from `core/` or `ports/`.
