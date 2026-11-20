# graven-rs

Event sourcing for Rust, ported from [graven](https://github.com/Les-Sherpas/graven). A stream's history is an append-only log of events, and its current state is refolded from that log on every decision. Every append goes through `decide`: it locks the stream, folds its history, calls your decision, appends the new events and runs the inline projections, all in one transaction.

| Piece | API |
|---|---|
| Events, upcasting | `Event`, `EventFamily`, `EventRegistry` |
| Aggregate (decider) | `Aggregate` |
| Decide | `decide`, `DecideOptions`, `DecideOutcome` |
| Inline projections | `AggregateProjection`, `rebuild` |
| Catch-up projectors | `CatchUpProjector`, `run_projector`, `start_projectors`, `rebuild_projector` |
| Stores | `InMemoryStore`; `SqliteStore` (feature `sqlite`) |

## Install

The repository is private, so cargo needs your git credentials: set `net.git-fetch-with-cli = true` (in `~/.cargo/config.toml` or the project's `.cargo/config.toml`) and cargo fetches with the system `git`, its credential helper and your SSH agent.

```toml
[dependencies]
graven = { git = "https://github.com/Les-Sherpas/graven-rs", tag = "v0.1.0", features = ["sqlite"] }
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["macros", "rt"] }
```

`sqlite` pulls in rusqlite with SQLite bundled (no system library); without it, only `InMemoryStore` is available.

The example below also needs `tempfile = "3"`, only for a scratch directory; a real application passes its own database path to `SqliteStore::builder`.

## Usage

A bank account that can be opened, credited and debited, and that refuses to go below zero.

```rust
//! The bank account from the README: opened, credited, debited, never below zero.

use std::future::ready;
use std::sync::Arc;

use graven::{
    Aggregate, AggregateProjection, DecideOptions, DecideOutcome, Event, EventFamily,
    EventRegistry, EventStore, EventStoreTransaction, ProjectionContext, Proposal, SqliteStore,
    SqliteWriter, TimedEvent, decide,
};
use serde::{Deserialize, Serialize};

// 1. Events: one payload type per event type, and one enum over them.
#[derive(Debug, Serialize, Deserialize)]
struct Opened {
    owner: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct Deposited {
    amount: i64,
}

#[derive(Debug, Serialize, Deserialize)]
struct Withdrawn {
    amount: i64,
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
enum AccountEvent {
    Opened(Opened),
    Deposited(Deposited),
    Withdrawn(Withdrawn),
}

impl Event for AccountEvent {
    fn event_type(&self) -> &'static str {
        match self {
            Self::Opened(_) => "account.opened",
            Self::Deposited(_) => "account.deposited",
            Self::Withdrawn(_) => "account.withdrawn",
        }
    }
}

// 2. Aggregate: the state a stream folds to, and what each event does to it.
#[derive(Debug, Clone)]
struct Account {
    owner: String,
    balance: i64,
}

fn evolve(state: Option<Account>, event: &TimedEvent<AccountEvent>) -> Option<Account> {
    match &event.event {
        AccountEvent::Opened(e) => Some(Account {
            owner: e.owner.clone(),
            balance: 0,
        }),
        AccountEvent::Deposited(e) => state.map(|a| Account {
            balance: a.balance + e.amount,
            ..a
        }),
        AccountEvent::Withdrawn(e) => state.map(|a| Account {
            balance: a.balance - e.amount,
            ..a
        }),
    }
}

type Ctx<'a> = ProjectionContext<'a, Option<Account>, AccountEvent, SqliteWriter>;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let events = EventRegistry::builder()
        .family(EventFamily::new("account.opened", 1, AccountEvent::Opened))
        .family(EventFamily::new(
            "account.deposited",
            1,
            AccountEvent::Deposited,
        ))
        .family(EventFamily::new(
            "account.withdrawn",
            1,
            AccountEvent::Withdrawn,
        ))
        .build()?;
    let account = Arc::new(Aggregate::new("account", events, None, evolve));

    // 3. A read model, written in the same transaction as every append.
    let balances =
        AggregateProjection::new("account_balances", Arc::clone(&account), |ctx: Ctx<'_>| {
            let written = ctx.state.as_ref().map_or(Ok(0), |state| {
                ctx.writer.connection().execute(
                    "INSERT INTO account_balances (id, owner, balance) VALUES (?1, ?2, ?3)
                 ON CONFLICT (id) DO UPDATE SET balance = excluded.balance",
                    (ctx.stream_id, &state.owner, state.balance),
                )
            });
            Box::pin(ready(written.map(drop).map_err(Into::into)))
        })
        .with_wipe(|writer: &mut SqliteWriter| {
            let wiped = writer
                .connection()
                .execute("DELETE FROM account_balances", ());
            Box::pin(ready(wiped.map(drop).map_err(Into::into)))
        });

    // 4. The store: one SQLite file. `migrate` creates the graven_* tables; account_balances is
    // yours to create.
    let dir = tempfile::tempdir()?;
    let store = SqliteStore::builder(dir.path().join("bank.sqlite"))
        .projection(balances)
        .open()?;
    store.migrate().await?;
    let mut tx = store.begin().await?;
    tx.writer().connection().execute_batch(
        "CREATE TABLE IF NOT EXISTS account_balances (
             id TEXT PRIMARY KEY, owner TEXT NOT NULL, balance INTEGER NOT NULL
         )",
    )?;
    tx.commit().await?;

    // 5. Decide.
    let options = DecideOptions::default();
    decide(
        &store,
        &account,
        "acc-1",
        |state, _| {
            state.is_none().then(|| Proposal {
                emit: vec![AccountEvent::Opened(Opened {
                    owner: "ada".into(),
                })],
                result: (),
            })
        },
        &options,
    )
    .await?;
    decide(
        &store,
        &account,
        "acc-1",
        |_, _| {
            Some(Proposal {
                emit: vec![AccountEvent::Deposited(Deposited { amount: 100 })],
                result: (),
            })
        },
        &options,
    )
    .await?;

    let outcome = decide(
        &store,
        &account,
        "acc-1",
        |state, _| {
            let balance = state.as_ref()?.balance;
            // `None` refuses: nothing is appended.
            (balance >= 30).then(|| Proposal {
                emit: vec![AccountEvent::Withdrawn(Withdrawn { amount: 30 })],
                result: balance - 30,
            })
        },
        &options,
    )
    .await?;

    match outcome {
        DecideOutcome::Appended {
            result, version, ..
        } => {
            println!("balance {result}, stream at version {version}");
            //=> balance 70, stream at version 3
        }
        DecideOutcome::Refused | DecideOutcome::NoOp => println!("not appended: {outcome:?}"),
    }
    Ok(())
}
```

Run it: `cargo run --example bank --features sqlite`.

For tests, swap step 4 for `InMemoryStore::builder().projection(…).build()`; projections then write through `Tables` (the in-memory store's `Writer`) instead of `SqliteWriter`.

- `decision` is a synchronous `FnMut(&S, &[TimedEvent<E>]) -> Option<Proposal<E, R>>`. It can run more than once (`decide` retries on a version conflict), so keep side effects out of it.
- Returning `None` refuses: nothing is appended and `decide` returns `DecideOutcome::Refused`.
- `Aggregate::elide_no_ops()` (state must be `PartialEq`) drops each emitted event that leaves the state equal to before it; if all are dropped, `decide` returns `DecideOutcome::NoOp`.

`evolve` is a `fn` pointer, so it cannot capture outside state.

## Guarantees

- **Streams:** versions are consecutive from 1; `(stream_id, stream_version)` is unique.
- **Concurrency:** two `decide` calls on one stream never interleave. In SQLite every store transaction (`decide`, `rebuild`, each catch-up projector step, `append`, `write_checkpoint`) starts with `BEGIN IMMEDIATE` and holds the database write lock until it ends, so one store runs its transactions one at a time. `decide` still retries `StaleStreamVersion`/`StreamVersionConflict` up to `max_attempts` (default 3), with a backoff doubling from 25 ms, then returns `Error::ConcurrentModification`.
- **Global positions:** gap-free and in commit order. A single counter row in `graven_positions` hands them out inside the write transaction, so a rollback leaves no hole for a catch-up projector to stall on.
- **Atomicity:** a decision's events and its inline projection writes commit together or not at all. Each projection runs in a savepoint: if it fails, only its writes roll back, the events are still appended, the store's `on_projection_error` handler is called (default: `log::error!`), and the next projection runs. Repair with `rebuild`.
- **Rebuild:** `rebuild` wipes and replays in one transaction; any error rolls it all back. A projection without `with_wipe` makes it return `Error::ProjectionNotRebuildable` before anything is wiped.
- **Catch-up projectors:** each event is applied and the checkpoint advanced in the same transaction, so writes made through the writer happen exactly once per committed event; side effects outside it (email, HTTP) can repeat. An event whose apply keeps failing blocks that projector; `ProjectorsHandle::status` shows its lag.
- **Timestamps:** stored as RFC 3339 UTC text; they round-trip to the nanosecond.

### One writer per database

SQLite has no row locks. Every store transaction (`decide`, `rebuild`, each catch-up projector step, `append`) starts with `BEGIN IMMEDIATE` and holds the database's write lock until it ends, so one store runs its transactions one at a time. Reads outside a transaction run on a second connection and do not wait.

The supported setup is one process holding one `SqliteStore` per database file (clone it freely). A second process or a second store on the same file still works, but waits on the write lock for up to the busy timeout and then fails with `Error::Store` (`SQLITE_BUSY`), which `decide` does not retry.

`open()` switches the database to WAL and sets a busy timeout (`busy_timeout`, default 5 s); an in-memory database is refused, as it has no WAL.

## SQL schema

`migrate()` creates five tables, with the same columns and unique constraints as the TS SQL store's tables of the same name (the TS store has a sixth, `graven_snapshots`, absent here since snapshots are not ported). It can be run again safely. Keys and timestamps are `TEXT`, JSON columns `TEXT`, numbers `INTEGER`. A projection writes its own tables through `SqliteWriter::connection()`, inside the store's transaction.

To rename tables, use `SqliteStoreBuilder::tables(TableNames { events: "my_events".into(), ..TableNames::default() })`. Names must match `[A-Za-z_][A-Za-z0-9_]*`, otherwise `open()` returns `Error::InvalidTableName`.

| Table | Holds |
|---|---|
| `graven_events` | The log, one row per event. `(stream_id, stream_version)` and `event_id` are unique. |
| `graven_streams` | One row per stream holding its current version. |
| `graven_positions` | The single counter row that hands out global positions. |
| `graven_checkpoints` | One row per catch-up projector: the last position it applied. |
| `graven_locks` | Kept for schema parity with the TS store; unused, since `BEGIN IMMEDIATE` already serialises every write. |

The DDL `migrate()` runs, with default names:

```sql
CREATE TABLE IF NOT EXISTS "graven_positions" (
    id INTEGER PRIMARY KEY,
    position INTEGER NOT NULL
);
INSERT OR IGNORE INTO "graven_positions" (id, position) VALUES (1, 0);
CREATE TABLE IF NOT EXISTS "graven_streams" (
    stream_id TEXT PRIMARY KEY,
    version INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS "graven_events" (
    global_position INTEGER PRIMARY KEY,
    stream_id TEXT NOT NULL,
    stream_version INTEGER NOT NULL,
    aggregate_type TEXT NOT NULL,
    event_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    event_revision INTEGER NOT NULL,
    payload TEXT NOT NULL,
    metadata TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    recorded_at TEXT NOT NULL,
    CONSTRAINT "graven_events_stream_version_key" UNIQUE (stream_id, stream_version),
    CONSTRAINT "graven_events_event_id_key" UNIQUE (event_id)
);
CREATE INDEX IF NOT EXISTS "graven_events_aggregate_position_idx"
    ON "graven_events" (aggregate_type, global_position);
CREATE TABLE IF NOT EXISTS "graven_checkpoints" (
    projector TEXT PRIMARY KEY,
    position INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS "graven_locks" (
    lock_key TEXT PRIMARY KEY
);
```

`metadata` is JSON with camelCase keys: `correlationId`, `causationId`, `actor`.
