use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use nanocode_durability_core::{
    Digest, Fact, FactSink, Input, InputKind, Marker, OwnedFact, Snapshot, StoredFact,
    VALUE_INLINE_BYTES, Values,
};
use nanocode_sync::FutureExt;
use nanocode_turnlog::{APPEND_BYTES_MAX, LogHost, Point, Record, TurnLog};
use serde_json::value::{RawValue, to_raw_value};

use crate::{
    aheadfaults::{AheadFaults, Fault},
    facts::writing,
    rng::Rng,
};

const SCOPE: &str = "facts-ahead";
const CACHED_STATE: &str = "ahead";
const CACHED_FAMILY: &str = "sim-ahead";
const OWNER_STATE: &str = "sim-ahead-owner";
const EMPTY_METADATA: &str = "{}";
const STEPS_MIN: u64 = 6;
const STEPS_MAX: u64 = 14;
const SNAPSHOT_ROWS_MIN: u64 = 2;
const SNAPSHOT_ROWS_MAX: u64 = 6;
const SMALL_BLOB_BYTES_MAX: u64 = 1 << 16;
const BIG_BLOB_BYTES: usize = APPEND_BYTES_MAX / 4 * 5;
const CACHE_PPM: u64 = 300_000;
const REOPEN_PPM: u64 = 250_000;
const FAULT_PPM: u64 = 250_000;
const LANDED_PPM: u64 = 500_000;
const PLAIN_FAULT_PPM: u64 = 500_000;
const REPEAT_PPM: u64 = 300_000;
const EDIT_PPM: u64 = 300_000;
const EDIT_REPEAT_PPM: u64 = 500_000;
const OWNED_PPM: u64 = 500_000;
const OWNED_BYTES: usize = 1 << 10;
const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
const CHAR_BITS: u32 = 6;

#[derive(Clone, Copy, Debug, Default)]
pub struct AheadStats {
    pub blobs: u64,
    pub big: u64,
    pub cached: u64,
    pub prompts: u64,
    pub repeats: u64,
    pub edits: u64,
    pub faults: u64,
    pub plain_faults: u64,
    pub reopens: u64,
    pub appended_max: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Huge {
    Blob,
    Owner,
    Prompt,
    Edit,
}

impl Huge {
    const ALL: [Self; 4] = [Self::Blob, Self::Owner, Self::Prompt, Self::Edit];
}

pub fn forced() -> Option<Huge> {
    use crate::facts::{FactsMutation, mutated};
    if mutated(FactsMutation::AheadLinked) {
        return Some(Huge::Owner);
    }
    if mutated(FactsMutation::AheadEdited) {
        return Some(Huge::Edit);
    }
    mutated(FactsMutation::AheadAdmitted).then_some(Huge::Prompt)
}

pub struct Phase<'a> {
    pub rng: &'a mut Rng,
    pub faults: &'a Arc<AheadFaults>,
    pub big: bool,
    pub forced: Option<Huge>,
    pub always_fault: bool,
    pub always_repeat: bool,
    pub always_edit: bool,
    pub plain_fault: bool,
}

struct World<'a> {
    phase: Phase<'a>,
    log: TurnLog,
    rows: usize,
    blobs: BTreeMap<Digest, Box<RawValue>>,
    owners: BTreeMap<String, String>,
    prompts: BTreeMap<String, Box<RawValue>>,
    placed: BTreeSet<Digest>,
    cached: Option<Box<RawValue>>,
    stats: AheadStats,
}

fn ready<T>(future: impl Future<Output = T>) -> T {
    future
        .now_or_never()
        .expect("the simulated log answers without waiting")
}

fn text(rng: &mut Rng, bytes: usize) -> String {
    let mut text = String::with_capacity(bytes + 16);
    let per_draw = u64::BITS / CHAR_BITS;
    while text.len() < bytes {
        let mut draw = rng.draw();
        for _ in 0..per_draw {
            text.push(char::from(ALPHABET[(draw % 64) as usize]));
            draw >>= CHAR_BITS;
        }
    }
    assert!(text.len() >= bytes, "a drawn text holds the bytes asked");
    text
}

fn open(host: &Arc<AheadFaults>, rows: usize) -> Result<TurnLog, String> {
    let host: Arc<dyn LogHost> = host.clone();
    ready(nanocode_turnlog::sim::open(host, SCOPE))
        .map(|log| log.snapshot_rows(Some(rows)))
        .map_err(|error| format!("open the log written ahead: {error}"))
}

impl World<'_> {
    fn arm(&mut self) -> u64 {
        if self.phase.always_fault || self.phase.rng.chance(FAULT_PPM) {
            let fault = if self.phase.rng.chance(LANDED_PPM) {
                Fault::Landed
            } else {
                Fault::Dropped
            };
            let plain = self.phase.plain_fault || self.phase.rng.chance(PLAIN_FAULT_PPM);
            self.phase.faults.arm_on(fault, plain);
        }
        self.phase.faults.injected()
    }

    fn commit(
        &mut self,
        write: impl FnOnce(&mut nanocode_turnlog::Writing) -> Result<(), String> + Send + 'static,
    ) -> Result<(), String> {
        let before = self.arm();
        let plain = self.phase.faults.injected_plain();
        let faults = Arc::clone(self.phase.faults);
        writing(&self.log, move |writing| {
            write(writing)?;
            match ready(writing.commit(Point::Progress)) {
                Err(error) if faults.injected() == before => {
                    Err(format!("commit a blob written ahead: {error}"))
                }
                Err(_) => ready(writing.commit(Point::Progress))
                    .map(drop)
                    .map_err(|error| format!("retry a commit after its append failed: {error}")),
                Ok(_) => Ok(()),
            }
        })?;
        self.phase.faults.disarm();
        let unpointed = nanocode_turnlog::sim::segment_rows_unpointed();
        if unpointed > 0 {
            return Err(format!(
                "a fact segment starts {unpointed} rows below its head that hold no body, which every read of its facts scans"
            ));
        }
        let rewritten = nanocode_turnlog::sim::bodies_rewritten();
        if rewritten > 0 {
            return Err(format!(
                "{rewritten} blob bodies were written ahead again while a live pointer named them"
            ));
        }
        let appended = nanocode_turnlog::sim::appended_max();
        self.stats.appended_max = self.stats.appended_max.max(appended);
        if appended > APPEND_BYTES_MAX as u64 {
            return Err(format!(
                "a host append wrote {appended} bytes, past the {APPEND_BYTES_MAX} one append may hold"
            ));
        }
        self.orphans_unread()?;
        if self.phase.faults.injected_plain() > plain {
            self.stats.plain_faults += 1;
        }
        if self.phase.faults.injected() > before {
            self.stats.faults += 1;
            self.reopen()?;
        }
        Ok(())
    }

    fn orphans_unread(&self) -> Result<(), String> {
        let orphans = nanocode_turnlog::sim::orphan_rows_scanned();
        if orphans > 0 {
            return Err(format!(
                "a fact scan read {orphans} rows that a failed commit wrote ahead and never landed"
            ));
        }
        Ok(())
    }

    fn blob(&mut self, bytes: usize) -> Result<(), String> {
        let json = to_raw_value(&text(self.phase.rng, bytes)).map_err(|error| error.to_string())?;
        let digest = Digest::of(json.get().as_bytes());
        self.blobs.insert(digest, json.clone());
        self.stats.blobs += 1;
        let owned = (self.phase.always_fault || self.phase.rng.chance(OWNED_PPM)).then(|| {
            let key = format!("{OWNER_STATE}\n{}", self.owners.len());
            let value = format!("\"{}\"", text(self.phase.rng, OWNED_BYTES));
            self.owners.insert(key.clone(), value.clone());
            Record::Stored {
                key,
                value: value.into(),
            }
        });
        self.commit(move |writing| {
            if let Some(owned) = owned {
                writing
                    .push(owned)
                    .map_err(|error| format!("store an owner value: {error}"))?;
            }
            writing
                .put_blob(&digest, &json)
                .map_err(|error| format!("put a blob: {error}"))?;
            let marker: StoredFact = Fact::Marker(Marker::Blob {
                digest,
                bytes: json.get().len() as u64,
            });
            writing
                .append(marker)
                .map(drop)
                .map_err(|error| format!("place a blob: {error}"))
        })
    }

    fn owner(&mut self, bytes: usize) -> Result<(), String> {
        let key = format!("{OWNER_STATE}\n{}", self.owners.len());
        let value = to_raw_value(&text(self.phase.rng, bytes))
            .map_err(|error| error.to_string())?
            .get()
            .to_owned();
        self.owners.insert(key.clone(), value.clone());
        self.commit(move |writing| {
            writing
                .push(Record::Stored {
                    key,
                    value: value.into(),
                })
                .map_err(|error| format!("store an owner value: {error}"))
        })
    }

    fn prompt(&mut self, bytes: usize) -> Result<(), String> {
        let value =
            to_raw_value(&text(self.phase.rng, bytes)).map_err(|error| error.to_string())?;
        self.admit(value)
    }

    fn repeat(&mut self, value: Box<RawValue>) -> Result<(), String> {
        self.stats.repeats += 1;
        self.admit(value)
    }

    fn admit(&mut self, value: Box<RawValue>) -> Result<(), String> {
        let turn = format!("ahead-turn-{}", self.prompts.len());
        self.place(&value);
        self.prompts.insert(turn.clone(), value.clone());
        let metadata =
            RawValue::from_string(EMPTY_METADATA.to_owned()).map_err(|error| error.to_string())?;
        self.commit(move |writing| {
            let fact: OwnedFact<Box<RawValue>> = Fact::Input(Input {
                turn,
                kind: InputKind::Prompt,
                value,
                metadata,
                hand: None,
                first: None,
            });
            writing
                .append_owned(None, &fact)
                .map(drop)
                .map_err(|error| format!("admit a prompt: {error}"))
        })
    }

    fn place(&mut self, value: &RawValue) {
        let digest = Digest::of(value.get().as_bytes());
        if !self.blobs.contains_key(&digest) && self.placed.insert(digest) {
            self.stats.prompts += 1;
        }
    }

    fn edited(&mut self, bytes: usize) -> Result<(), String> {
        let repeated = self.phase.always_edit || self.phase.rng.chance(EDIT_REPEAT_PPM);
        let count = (self.blobs.len() + self.prompts.len()) as u64;
        if !repeated || count == 0 {
            return self.fresh_edit(bytes);
        }
        let index = usize::try_from(self.phase.rng.below(count)).expect("an index fits");
        let value = self
            .blobs
            .values()
            .chain(self.prompts.values())
            .nth(index)
            .cloned()
            .expect("a repeated value is held");
        self.edit(value)
    }

    fn fresh_edit(&mut self, bytes: usize) -> Result<(), String> {
        let value =
            to_raw_value(&text(self.phase.rng, bytes)).map_err(|error| error.to_string())?;
        self.edit(value)
    }

    fn edit(&mut self, value: Box<RawValue>) -> Result<(), String> {
        if self.prompts.is_empty() {
            let first = to_raw_value(&text(self.phase.rng, VALUE_INLINE_BYTES))
                .map_err(|error| error.to_string())?;
            self.admit(first)?;
        }
        let count = self.prompts.len() as u64;
        let index = usize::try_from(self.phase.rng.below(count)).expect("an index fits");
        let turn = self
            .prompts
            .keys()
            .nth(index)
            .cloned()
            .expect("an edited turn was admitted");
        let edit_id = format!("ahead-edit-{}", self.stats.edits);
        self.stats.edits += 1;
        self.place(&value);
        self.prompts.insert(turn.clone(), value.clone());
        let metadata = to_raw_value(&edit_id).map_err(|error| error.to_string())?;
        self.commit(move |writing| {
            let fact: OwnedFact<Box<RawValue>> = Fact::Input(Input {
                turn,
                kind: InputKind::Edit { edit_id },
                value,
                metadata,
                hand: None,
                first: None,
            });
            writing
                .append_owned(None, &fact)
                .map(drop)
                .map_err(|error| format!("edit a prompt: {error}"))
        })
    }

    fn cache(&mut self, bytes: usize) -> Result<(), String> {
        let state =
            to_raw_value(&text(self.phase.rng, bytes)).map_err(|error| error.to_string())?;
        self.cached = Some(state.clone());
        self.stats.cached += 1;
        self.commit(move |writing| {
            let seq = writing.fold().next_fact() - 1;
            let snapshot = Snapshot {
                family: CACHED_FAMILY.to_owned(),
                format: 1,
                seq,
                applied: seq,
                values: Values::default(),
                state,
            };
            writing
                .cache_state(CACHED_STATE, &snapshot)
                .map(drop)
                .map_err(|error| format!("cache a fold: {error}"))
        })
    }

    fn reopen(&mut self) -> Result<(), String> {
        self.stats.reopens += 1;
        self.log = open(self.phase.faults, self.rows)?;
        let unpointed = nanocode_turnlog::sim::segment_rows_unpointed();
        if unpointed > 0 {
            return Err(format!(
                "a reopened fact segment starts {unpointed} rows below its head that hold no body"
            ));
        }
        self.check()
    }

    fn check(&self) -> Result<(), String> {
        let digests = self.blobs.keys().copied().collect::<Vec<_>>();
        let read = ready(self.log.blobs(&digests))
            .map_err(|error| format!("read the blobs written ahead: {error}"))?;
        for (digest, json) in &self.blobs {
            if read.get(digest).map(|held| held.get()) != Some(json.get()) {
                return Err(format!("blob {digest:?} reads back changed or missing"));
            }
        }
        let facts = writing(&self.log, crate::facts::logged)?;
        let markers = facts
            .iter()
            .filter(|(_, fact)| matches!(fact, Fact::Marker(Marker::Blob { .. })))
            .count() as u64;
        let placed = self.stats.blobs + self.stats.cached + self.stats.prompts;
        if markers != placed {
            return Err(format!(
                "the log places {markers} blobs after {placed} were committed"
            ));
        }
        let turns = self.prompts.keys().cloned().collect::<Vec<_>>();
        let held = ready(self.log.read(move |fold| {
            turns
                .iter()
                .map(|turn| fold.turn(turn).map(|turn| turn.prompt.get().to_owned()))
                .collect::<Vec<_>>()
        }));
        for ((turn, prompt), held) in self.prompts.iter().zip(&held) {
            if held.as_deref() != Some(prompt.get()) {
                return Err(format!(
                    "the prompt of {turn} reads back changed or missing"
                ));
            }
        }
        let keys = self.owners.keys().cloned().collect::<Vec<_>>();
        let values = ready(self.log.read_stored(&keys))
            .map_err(|error| format!("read the owner values: {error}"))?;
        for ((key, value), held) in self.owners.iter().zip(&values) {
            if held.as_deref() != Some(value.as_str()) {
                return Err(format!("owner value {key:?} reads back changed or missing"));
            }
        }
        if let Some(cached) = &self.cached {
            let held = ready(self.log.cached_state(CACHED_STATE))
                .map_err(|error| format!("read the cached fold: {error}"))?;
            if held.as_ref().map(|snapshot| snapshot.state.get()) != Some(cached.get()) {
                return Err("the cached fold written ahead reads back changed".to_owned());
            }
        }
        self.orphans_unread()
    }
}

pub fn run(phase: Phase<'_>) -> Result<AheadStats, String> {
    let rows = usize::try_from(phase.rng.range(SNAPSHOT_ROWS_MIN, SNAPSHOT_ROWS_MAX))
        .expect("a row count fits");
    nanocode_turnlog::sim::forget_orphans();
    let log = open(phase.faults, rows)?;
    let _ = nanocode_turnlog::sim::bodies_rewritten();
    let mut world = World {
        phase,
        log,
        rows,
        blobs: BTreeMap::new(),
        owners: BTreeMap::new(),
        prompts: BTreeMap::new(),
        placed: BTreeSet::new(),
        cached: None,
        stats: AheadStats::default(),
    };
    let steps = world.phase.rng.range(STEPS_MIN, STEPS_MAX);
    let big = match world.phase.forced {
        Some(Huge::Prompt | Huge::Edit) => Some(0),
        _ => world.phase.big.then(|| world.phase.rng.below(steps)),
    };
    let huge = match world.phase.forced {
        Some(huge) => huge,
        None => Huge::ALL[world.phase.rng.below(Huge::ALL.len() as u64) as usize],
    };
    let small = || VALUE_INLINE_BYTES as u64..=SMALL_BLOB_BYTES_MAX;
    for step in 0..steps {
        let bytes = if big == Some(step) {
            world.stats.big += 1;
            BIG_BLOB_BYTES
        } else {
            let range = small();
            usize::try_from(world.phase.rng.range(*range.start(), *range.end()))
                .expect("a blob size fits")
        };
        if big == Some(step) && huge == Huge::Owner {
            world.owner(bytes)?;
        } else if big == Some(step) && huge == Huge::Prompt {
            world.prompt(bytes)?;
        } else if big == Some(step) && huge == Huge::Edit {
            world.fresh_edit(bytes)?;
        } else if world.stats.blobs > 0 && world.phase.rng.chance(CACHE_PPM) {
            world.cache(bytes)?;
        } else {
            world.blob(bytes)?;
        }
        if let Some((_, json)) = world.blobs.last_key_value()
            && (world.phase.always_repeat || world.phase.rng.chance(REPEAT_PPM))
        {
            let json = json.clone();
            world.repeat(json)?;
        }
        if world.phase.always_edit || world.phase.rng.chance(EDIT_PPM) {
            let range = small();
            let bytes = usize::try_from(world.phase.rng.range(*range.start(), *range.end()))
                .expect("a prompt size fits");
            world.edited(bytes)?;
        }
        if world.phase.rng.chance(REOPEN_PPM) {
            world.reopen()?;
        } else {
            world.check()?;
        }
    }
    world.reopen()?;
    Ok(world.stats)
}
