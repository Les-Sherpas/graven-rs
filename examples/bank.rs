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
