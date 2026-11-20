# Changelog

## 0.1.0

First release: a Rust port of graven's core and a SQLite store.

- Events with revisions and upcasters (`EventFamily`, `EventRegistry`), aggregates (`Aggregate`), and `decide`, which locks, folds, decides, appends and runs inline projections in one transaction, retrying on version conflicts.
- Inline projections (`AggregateProjection`) with `rebuild`; catch-up projectors (`CatchUpProjector`) with `run_projector`, `start_projectors` and `rebuild_projector`.
- `InMemoryStore`, and `SqliteStore` behind the `sqlite` feature (rusqlite, SQLite bundled), with the TS SQL store's tables except `graven_snapshots`. Error codes match the TS library's; `GRAVEN_STORE` and `GRAVEN_INVALID_TABLE_NAME` are Rust-only.
- Not ported yet: snapshots, and joining a caller's transaction.
