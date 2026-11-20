# graven-rs

Rust port of [graven](https://github.com/Les-Sherpas/graven), the event-sourcing library.

## SQLite store

Behind the `sqlite` cargo feature (rusqlite, SQLite bundled):

```toml
graven = { version = "0.1", features = ["sqlite"] }
```

```rust
let store = SqliteStore::builder("app.sqlite")
    .tables(TableNames { events: "my_events".into(), ..TableNames::default() })
    .projection(balances)
    .open()?;
store.migrate().await?;
```

`migrate()` creates the five tables of the TS version's SQL store (`graven_events`, `graven_streams`, `graven_positions`, `graven_checkpoints`, `graven_locks`), with the same columns and unique constraints. It can be run again safely. Keys and timestamps are `TEXT` (timestamps RFC 3339 UTC), JSON columns `TEXT`, numbers `INTEGER`. A projection writes its own tables through `SqliteWriter::connection()`, inside the store's transaction.

`open()` switches the database to WAL and sets a busy timeout (`busy_timeout`, default 5 s); an in-memory database is refused, as it has no WAL.

### One writer per database

SQLite has no row locks. Every store transaction (`decide`, `rebuild`, each catch-up projector step, `append`) starts with `BEGIN IMMEDIATE` and holds the database's write lock until it ends, so one store runs its transactions one at a time. Reads outside a transaction run on a second connection and do not wait.

The supported setup is one process holding one `SqliteStore` per database file (clone it freely). A second process or a second store on the same file still works, but waits on the write lock for up to the busy timeout and then fails with `Error::Store` (`SQLITE_BUSY`), which `decide` does not retry.
