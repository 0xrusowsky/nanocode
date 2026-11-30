use std::{
    collections::BTreeSet,
    future::Future,
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Waker},
    time::Duration,
};

use nanocode_durability_core::{
    RowStore, Sql, SqlDialect, SqlRow, SqlStatement, StoreError, StoreFuture,
    sim::{self as durability_sim, Mutation as DurabilityRule},
};
use nanocode_sync::Atom;

use super::DurableMutation;
use crate::rng::Rng;

const STATES_MAX: u64 = 64;
const BATCH_MAX: u64 = 16;
const STEPS_MAX: u64 = 48;
const FAIL_PPM: u64 = 150_000;
const DROP_PPM: u64 = 200_000;
const NAMED_PPM: u64 = 300_000;
const UNKNOWN_PPM: u64 = 100_000;
const POLLS_MAX: u64 = 64;
const PRESENT: &str = "SELECT CAST(COUNT(*) AS TEXT) FROM information_schema.tables";
const UNCOPIED: &str = "SELECT CAST(COUNT(*) AS TEXT) FROM owners";
const CLEAR: &str = "DELETE FROM state_pages WHERE id IN (";
const CLEAR_STATE: &str = "DELETE FROM state_pages WHERE id = ";
const NAMED: &str = "WHERE owners.id = $1::text ON CONFLICT";
const STATE: &str = "SELECT tail, ";
const STATE_PAGES: &str = "SELECT CAST(page AS TEXT), ";
const PAGES: &str = "WITH picked AS (";
const ROWS: &str = "INSERT INTO state_rows ";
const DROP: &str = "DROP TABLE ";
const FORMAT: &str = "DELETE FROM nanocode_formats ";

#[derive(Clone, Default)]
struct Legacy {
    present: bool,
    states: Vec<String>,
    copied: BTreeSet<String>,
    dropped_uncopied: Option<usize>,
    widest: u64,
}

impl Legacy {
    fn uncopied(&self) -> usize {
        self.states.len() - self.copied.len()
    }
}

struct CopyHost {
    rng: Atom<Rng>,
    legacy: Atom<Legacy>,
}

impl CopyHost {
    fn execute(&self, statements: &[SqlStatement<'_>]) -> Result<Vec<Vec<SqlRow>>, StoreError> {
        let writes = statements
            .iter()
            .any(|statement| !statement.sql.starts_with("SELECT"));
        if writes && self.rng.update(|rng| rng.chance(FAIL_PPM)) {
            return Err(StoreError::Busy);
        }
        let mut legacy = self.legacy.get().as_ref().clone();
        let mut results = Vec::with_capacity(statements.len());
        for statement in statements {
            let sql = statement.sql;
            let rows: Vec<SqlRow> = if sql.starts_with(PRESENT) {
                vec![vec![Some(u8::from(legacy.present).to_string())]]
            } else if sql.starts_with(UNCOPIED) {
                vec![vec![Some(legacy.uncopied().to_string())]]
            } else if sql.starts_with(CLEAR)
                || sql.starts_with(CLEAR_STATE)
                || sql.starts_with(PAGES)
                || sql.starts_with(STATE)
                || sql.starts_with(STATE_PAGES)
            {
                Vec::new()
            } else if sql.starts_with(ROWS) && sql.contains(NAMED) {
                let state = statement.params[0];
                if legacy.states.iter().any(|known| known == state)
                    && legacy.copied.insert(state.to_owned())
                {
                    legacy.widest = legacy.widest.max(1);
                    vec![vec![Some(state.to_owned())]]
                } else {
                    Vec::new()
                }
            } else if sql.starts_with(ROWS) {
                let limit: u64 = statement.params[0]
                    .parse()
                    .expect("a copy batch's limit is a count");
                let picked: Vec<String> = legacy
                    .states
                    .iter()
                    .filter(|state| !legacy.copied.contains(*state))
                    .take(usize::try_from(limit).unwrap_or(usize::MAX))
                    .cloned()
                    .collect();
                legacy.widest = legacy.widest.max(picked.len() as u64);
                legacy.copied.extend(picked.iter().cloned());
                picked.into_iter().map(|id| vec![Some(id)]).collect()
            } else if sql.starts_with(DROP) {
                if legacy.present && legacy.uncopied() > 0 {
                    legacy.dropped_uncopied = Some(legacy.uncopied());
                }
                legacy.present = false;
                Vec::new()
            } else if sql.starts_with(FORMAT) {
                Vec::new()
            } else {
                panic!("the copy check runs only legacy copy statements: {sql}");
            };
            results.push(rows);
        }
        self.legacy.set(legacy);
        Ok(results)
    }
}

impl Sql for CopyHost {
    fn call_bound(&self) -> Option<Duration> {
        None
    }

    fn transaction<'a>(
        &'a self,
        _: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        let answer = self.execute(statements);
        Box::pin(async move { answer })
    }

    fn dialect(&self) -> SqlDialect {
        SqlDialect::Postgres
    }
}

fn ready<T>(future: impl Future<Output = T>) -> Result<T, String> {
    let mut future = pin!(future);
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..POLLS_MAX {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return Ok(output);
        }
    }
    Err(format!(
        "a legacy copy step did not finish in {POLLS_MAX} polls"
    ))
}

const fn rule(mutation: DurableMutation) -> DurabilityRule {
    match mutation {
        DurableMutation::CopyDropsLegacy => DurabilityRule::RowsCopyDrops,
        DurableMutation::DropSkipsCopyCheck => DurabilityRule::RowsDropUnchecked,
        DurableMutation::CopyStateUnnamed => DurabilityRule::RowsCopyStateUnnamed,
        _ => DurabilityRule::None,
    }
}

fn checked(host: &CopyHost) -> Result<Legacy, String> {
    let legacy = host.legacy.get().as_ref().clone();
    match legacy.dropped_uncopied {
        Some(uncopied) => Err(format!(
            "the legacy tables were dropped with {uncopied} states not yet in the row store"
        )),
        None => Ok(legacy),
    }
}

fn copied(
    store: &mut RowStore<CopyHost>,
    host: &CopyHost,
    limit: u64,
) -> Result<Option<usize>, String> {
    let before = checked(host)?;
    let answer = ready(store.copy_legacy(usize::try_from(limit).unwrap_or(usize::MAX)))?;
    let after = checked(host)?;
    if before.present && !after.present {
        return Err("a copy step dropped the legacy tables".to_owned());
    }
    if after.widest > limit {
        return Err(format!(
            "a copy batch of at most {limit} states copied {}",
            after.widest
        ));
    }
    let added = after.copied.len() - before.copied.len();
    match answer {
        Ok(count) if count == added => Ok(Some(count)),
        Ok(count) => Err(format!(
            "a copy step reported {count} states and copied {added}"
        )),
        Err(StoreError::Busy) if added == 0 => Ok(None),
        Err(error) => Err(format!("a copy step failed: {error}")),
    }
}

fn copied_state(
    store: &mut RowStore<CopyHost>,
    host: &CopyHost,
    state: &str,
) -> Result<(), String> {
    let before = checked(host)?;
    let answer = ready(store.copy_legacy_state(state))?;
    let after = checked(host)?;
    let added: Vec<&String> = after.copied.difference(&before.copied).collect();
    let fresh = before.present
        && before.states.iter().any(|known| known == state)
        && !before.copied.contains(state);
    if added.iter().any(|copied| copied.as_str() != state) {
        return Err(format!("copying legacy state {state} copied {added:?}"));
    }
    match answer {
        Ok(copied) if copied == fresh && added.len() == usize::from(fresh) => Ok(()),
        Ok(copied) => Err(format!(
            "copying legacy state {state} reported {copied} and copied {added:?}"
        )),
        Err(StoreError::Busy) if added.is_empty() => Ok(()),
        Err(error) => Err(format!("copying legacy state {state} failed: {error}")),
    }
}

pub(super) fn run(seed: u64, mutation: DurableMutation) -> Result<(), String> {
    let mut rng = Rng::derive(seed, "durable-rows-copy");
    let states = (0..rng.range(1, STATES_MAX + 1))
        .map(|state| format!("state-{state}-{:x}", rng.draw()))
        .collect();
    let host = Arc::new(CopyHost {
        rng: Atom::new(Rng::derive(seed, "durable-rows-copy-host")),
        legacy: Atom::new(Legacy {
            present: true,
            states,
            ..Legacy::default()
        }),
    });
    let mut store = RowStore::shared(Arc::clone(&host)).migrated();
    durability_sim::mutate(rule(mutation));
    for _ in 0..rng.range(1, STEPS_MAX + 1) {
        if rng.chance(DROP_PPM) {
            let uncopied = checked(&host)?.uncopied();
            let dropped = ready(store.drop_legacy())?;
            let legacy = checked(&host)?;
            if uncopied > 0 && (dropped.is_ok() || !legacy.present) {
                return Err(format!(
                    "a drop step went ahead with {uncopied} legacy states uncopied"
                ));
            }
            if !legacy.present {
                break;
            }
            continue;
        }
        if rng.chance(NAMED_PPM) {
            let legacy = checked(&host)?;
            let state = if rng.chance(UNKNOWN_PPM) {
                format!("unknown-{:x}", rng.draw())
            } else {
                legacy.states[rng.pick(legacy.states.len())].clone()
            };
            copied_state(&mut store, &host, &state)?;
            continue;
        }
        let limit = rng.range(1, BATCH_MAX + 1);
        host.legacy.update(|legacy| legacy.widest = 0);
        copied(&mut store, &host, limit)?;
    }
    let mut attempts = 0_u64;
    while checked(&host)?.present && checked(&host)?.uncopied() > 0 {
        attempts += 1;
        if attempts > STATES_MAX * STEPS_MAX {
            return Err("a resumed copy never finished".to_owned());
        }
        let limit = rng.range(1, BATCH_MAX + 1);
        host.legacy.update(|legacy| legacy.widest = 0);
        copied(&mut store, &host, limit)?;
    }
    let mut dropped = Err(StoreError::Busy);
    while matches!(dropped, Err(StoreError::Busy)) {
        dropped = ready(store.drop_legacy())?;
    }
    dropped.map_err(|error| format!("dropping fully copied legacy tables failed: {error}"))?;
    let legacy = checked(&host)?;
    if legacy.present {
        return Err("a drop step kept fully copied legacy tables".to_owned());
    }
    match ready(store.copy_legacy(usize::MAX))? {
        Ok(0) => Ok(()),
        Ok(count) => Err(format!("a copy after the drop copied {count} states")),
        Err(error) => Err(format!("a copy after the drop failed: {error}")),
    }
}
