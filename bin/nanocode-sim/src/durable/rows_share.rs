use std::{
    collections::BTreeMap,
    sync::Arc,
};

use nanocode_durability_core::{
    EncodedPayload, OwnerId, OwnerToken, RowStore, StateStore, StoreError, StoreRecord, Tail,
    sim::{self as durability_sim, Mutation as DurabilityRule},
};
use nanocode_sync::block_on;

use super::{
    DurableMutation,
    rows_tail::{SHARED_PAGE, TailHost},
};
use crate::rng::Rng;

const STATES: [&str; 3] = ["share-a", "share-b", "share-c"];
const STEPS_MAX: u64 = 120;
const POOL: u64 = 16;
const RECORDS_MAX: u64 = 4;
const VALUE_BYTES_MAX: u64 = 3_000;
const COMMIT_PPM: u64 = 550_000;
const DROP_PPM: u64 = 200_000;
const SWEEP_PPM: u64 = 500_000;
const COLLECT_PPM: u64 = 500_000;
const RETRIES_MAX: u64 = 64;

const fn rule(mutation: DurableMutation) -> DurabilityRule {
    match mutation {
        DurableMutation::ShareDuplicates => DurabilityRule::RowsShareDuplicates,
        DurableMutation::SweepDropsShared => DurabilityRule::RowsSweepDropsShared,
        _ => DurabilityRule::None,
    }
}

struct Writer {
    owner: OwnerToken,
    revision: u64,
    live: BTreeMap<String, String>,
}

fn content(n: u64) -> Result<Vec<StoreRecord>, String> {
    let bytes = (n * 389) % VALUE_BYTES_MAX + 1;
    let mut payload = EncodedPayload::encode(&format!("content {n} {}", "x".repeat(bytes as usize)))
        .map_err(|error| format!("encoding shared content failed: {error}"))?;
    let mut records = Vec::new();
    payload.stage(&mut records);
    Ok(records)
}

fn body_keys(body: &str) -> Result<Vec<&str>, String> {
    let mut keys = Vec::new();
    let mut rest = body;
    while !rest.is_empty() {
        let line = rest.find('\n').ok_or("a page record has no length line")?;
        let (key, length) = rest[..line]
            .split_once(' ')
            .ok_or("a page record line has no length")?;
        let length: usize = length
            .parse()
            .map_err(|error| format!("a page record length: {error}"))?;
        keys.push(key);
        rest = rest
            .get(line + 1 + length..)
            .ok_or("a page record is cut short")?;
    }
    Ok(keys)
}

fn counted(host: &TailHost) -> Result<(), String> {
    let tables = host.tables.get();
    let mut listings: BTreeMap<String, i64> = BTreeMap::new();
    let mut copies: BTreeMap<String, u64> = BTreeMap::new();
    for ((id, page), (keys, body)) in &tables.pages {
        if *page == SHARED_PAGE {
            *copies.entry(id.clone()).or_default() += 1;
            continue;
        }
        let entries: Vec<serde_json::Value> =
            serde_json::from_str(keys).map_err(|error| format!("page keys of {id}: {error}"))?;
        for entry in entries {
            if let Some(key) = entry.as_array().and_then(|key| key.first()?.as_str()) {
                *listings.entry(key.to_owned()).or_default() += 1;
            }
        }
        for key in body_keys(body)? {
            *copies.entry(key.to_owned()).or_default() += 1;
        }
    }
    for ((id, page), (refs, _)) in &tables.pages {
        if *page != SHARED_PAGE {
            continue;
        }
        let refs: i64 = refs
            .parse()
            .map_err(|error| format!("shared record {id} counts its states as {refs}: {error}"))?;
        let listed = listings.get(id).copied().unwrap_or_default();
        if refs != listed || refs < 1 {
            return Err(format!(
                "shared record {id} counts {refs} states where {listed} list it"
            ));
        }
    }
    for (key, listed) in &listings {
        if !tables.pages.contains_key(&(key.clone(), SHARED_PAGE)) {
            return Err(format!(
                "{listed} states list shared record {key}, which is gone"
            ));
        }
    }
    if let Some((key, stored)) = copies.iter().find(|(_, stored)| **stored > 1) {
        return Err(format!("record {key} is stored {stored} times, not once"));
    }
    Ok(())
}

fn reads(store: &mut RowStore<TailHost>, state: &str, writer: &Writer, when: &str) -> Result<(), String> {
    let keys: Vec<String> = writer.live.keys().cloned().collect();
    for _ in 0..RETRIES_MAX {
        let values = match block_on(store.read_records(state, &keys)) {
            Ok(values) => values,
            Err(StoreError::Busy) => continue,
            Err(error) => return Err(format!("reading {state} {when} failed: {error}")),
        };
        for (key, value) in keys.iter().zip(values) {
            if value.as_deref() != writer.live.get(key).map(String::as_str) {
                return Err(format!(
                    "record {key} of {state} {when} reads {:?}",
                    value.map(|value| value.len())
                ));
            }
        }
        return Ok(());
    }
    Err(format!("reading {state} {when} stayed busy"))
}

fn commit(
    store: &mut RowStore<TailHost>,
    state: &str,
    writer: &mut Writer,
    live: BTreeMap<String, String>,
    records: &[StoreRecord],
) -> Result<(), String> {
    let keys: Vec<&String> = live.keys().collect();
    let payload = serde_json::to_string(&keys).map_err(|error| error.to_string())?;
    for _ in 0..RETRIES_MAX {
        match block_on(store.replace(state, &writer.owner, writer.revision, &payload, records)) {
            Ok(revision) => {
                writer.revision = revision;
                writer.live = live;
                return Ok(());
            }
            Err(StoreError::Busy) => {}
            Err(error) => return Err(format!("a commit to {state} failed: {error}")),
        }
    }
    Err(format!("a commit to {state} stayed busy"))
}

fn swept(
    store: &mut RowStore<TailHost>,
    state: &str,
    writer: &Writer,
    collect: bool,
) -> Result<(), String> {
    if collect {
        let held = match block_on(store.list_records(state)) {
            Ok(held) => held,
            Err(StoreError::Busy) => return Ok(()),
            Err(error) => return Err(format!("listing {state} failed: {error}")),
        };
        let dead: Vec<String> = held
            .into_iter()
            .filter(|key| !writer.live.contains_key(key))
            .collect();
        return match block_on(store.collect(state, &writer.owner, writer.revision, &dead)) {
            Ok(_) | Err(StoreError::Busy) => Ok(()),
            Err(error) => Err(format!("collecting {state} failed: {error}")),
        };
    }
    let examined = match block_on(store.examine(state)) {
        Ok(Some(examined)) => examined,
        Ok(None) | Err(StoreError::Busy) => return Ok(()),
        Err(error) => return Err(format!("examining {state} failed: {error}")),
    };
    match block_on(store.compact(&examined, &writer.owner)) {
        Ok(_) | Err(StoreError::Busy) => Ok(()),
        Err(error) => Err(format!("compacting {state} failed: {error}")),
    }
}

fn shared_store(host: &Arc<TailHost>) -> Result<RowStore<TailHost>, String> {
    RowStore::shared(Arc::clone(host))
        .migrated()
        .tail(Tail::Shared)
        .map_err(|error| format!("the shared row tail is refused: {error}"))
}

pub(super) fn run(seed: u64, mutation: DurableMutation) -> Result<(), String> {
    let mut rng = Rng::derive(seed, "durable-rows-share");
    let host = TailHost::new(seed, "durable-rows-share-host");
    durability_sim::release_tail_rows(true);
    durability_sim::mutate(rule(mutation));
    let checked = steps(&mut rng, &host);
    durability_sim::mutate(DurabilityRule::None);
    durability_sim::release_tail_rows(false);
    checked
}

fn steps(rng: &mut Rng, host: &Arc<TailHost>) -> Result<(), String> {
    let pool: Vec<Vec<StoreRecord>> = (0..POOL).map(content).collect::<Result<_, _>>()?;
    let mut store = shared_store(host)?;
    let mut writers = Vec::with_capacity(STATES.len());
    for (at, state) in STATES.iter().enumerate() {
        let mut owned = None;
        for _ in 0..RETRIES_MAX {
            match block_on(store.acquire(state, OwnerId::from(format!("sharer-{at}")))) {
                Ok(state) => {
                    owned = Some(state);
                    break;
                }
                Err(StoreError::Busy) => {}
                Err(error) => return Err(format!("acquiring {state} failed: {error}")),
            }
        }
        let owned = owned.ok_or_else(|| format!("acquiring {state} stayed busy"))?;
        writers.push(Writer {
            owner: owned.owner,
            revision: owned.state.revision,
            live: BTreeMap::new(),
        });
    }
    for _ in 0..rng.range(1, STEPS_MAX + 1) {
        let at = rng.range(0, STATES.len() as u64 - 1) as usize;
        let state = STATES[at];
        if rng.chance(COMMIT_PPM) {
            let mut live: BTreeMap<String, String> = writers[at]
                .live
                .iter()
                .filter(|_| !rng.chance(DROP_PPM))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            let mut records = Vec::new();
            for _ in 0..rng.range(0, RECORDS_MAX) {
                for record in &pool[rng.range(0, POOL - 1) as usize] {
                    live.insert(record.key.clone(), record.value.to_string());
                    records.push(record.clone());
                }
            }
            commit(&mut store, state, &mut writers[at], live, &records)?;
        } else if rng.chance(SWEEP_PPM) {
            swept(&mut store, state, &writers[at], rng.chance(COLLECT_PPM))?;
        } else {
            let mut cold = shared_store(host)?;
            reads(&mut cold, state, &writers[at], "on a cold load")?;
        }
        counted(host)?;
        reads(&mut store, state, &writers[at], "from its writer")?;
    }
    for (at, state) in STATES.iter().enumerate() {
        swept(&mut store, state, &writers[at], true)?;
        counted(host)?;
    }
    for (at, state) in STATES.iter().enumerate() {
        let mut cold = shared_store(host)?;
        reads(&mut cold, state, &writers[at], "on a cold load after the last sweep")?;
    }
    Ok(())
}
