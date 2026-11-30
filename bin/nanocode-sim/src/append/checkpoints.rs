use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    ops::Range,
    sync::Arc,
    task::Poll,
};

use nanocode_durability_core::{SqlRow, SqlStatement, StoreError};
use nanocode_sync::{Atom, future::join_all};
use nanocode_turnlog::{CHECKPOINT_PART_BYTES, LogHost, StoredCheckpoint};

use super::{CHECKPOINT_READ, World, number, param};
use crate::rng::Rng;

const WRITE: &str = "INSERT INTO nanocode_checkpoint";
const UPSERT: &str = "ON CONFLICT (scope, part) DO UPDATE";
const CLEAR: &str = "DELETE FROM nanocode_checkpoint";
const NEWEST: &str = "SELECT max(seq) FROM nanocode_checkpoint";
const DUPLICATE: &str = "duplicate key value violates unique constraint \"nanocode_checkpoint_pkey\"";
const DEADLOCK: &str = "deadlock detected";
const SCOPE: &str = "scope-checkpoint";
const VERSION: &str = "v";
const WRITERS: Range<u64> = 2..5;
const PARTS: Range<u64> = 1..4;
const SEQS: Range<u64> = 1..6;
const YIELDS: Range<u64> = 0..3;
const TAIL_BYTES: Range<u64> = 0..64;
const KEPT_PPM: u64 = 500_000;

type Key = (String, u64);

#[derive(Clone, Debug, PartialEq, Eq)]
struct Part {
    parts: u64,
    seq: u64,
    version: Arc<str>,
    body: Arc<str>,
}

#[derive(Clone)]
pub(super) struct Table {
    committed: BTreeMap<Key, Part>,
    writes: BTreeMap<u64, BTreeMap<Key, Option<Part>>>,
    locks: BTreeMap<Key, u64>,
    waits: BTreeMap<u64, u64>,
    next: u64,
    rng: Rng,
    waited: u64,
}

impl Table {
    pub(super) const fn new(rng: Rng) -> Self {
        Self {
            committed: BTreeMap::new(),
            writes: BTreeMap::new(),
            locks: BTreeMap::new(),
            waits: BTreeMap::new(),
            next: 0,
            rng,
            waited: 0,
        }
    }

    fn visible(&self, tx: u64, key: &Key) -> Option<&Part> {
        match self.writes.get(&tx).and_then(|writes| writes.get(key)) {
            Some(written) => written.as_ref(),
            None => self.committed.get(key),
        }
    }

    fn scope(&self, tx: u64, scope: &str) -> Vec<(Key, Part)> {
        let own = self.writes.get(&tx);
        let keys: BTreeSet<&Key> = self
            .committed
            .keys()
            .chain(own.into_iter().flat_map(BTreeMap::keys))
            .filter(|(at, _)| at == scope)
            .collect();
        keys.into_iter()
            .filter_map(|key| {
                self.visible(tx, key)
                    .map(|part| (key.clone(), part.clone()))
            })
            .collect()
    }

    fn write(&mut self, tx: u64, key: &Key, part: Option<Part>) {
        self.locks.insert(key.clone(), tx);
        self.writes
            .entry(tx)
            .or_default()
            .insert(key.clone(), part);
    }

    fn blocker(&mut self, tx: u64, key: &Key) -> Result<bool, StoreError> {
        let Some(holder) = self.locks.get(key).copied().filter(|holder| *holder != tx) else {
            self.waits.remove(&tx);
            return Ok(false);
        };
        let mut at = holder;
        while let Some(next) = self.waits.get(&at).copied() {
            if next == tx {
                return Err(StoreError::Backend(DEADLOCK.to_owned()));
            }
            at = next;
        }
        self.waits.insert(tx, holder);
        self.waited += 1;
        Ok(true)
    }

    fn end(&mut self, tx: u64, commit: bool) {
        let writes = self.writes.remove(&tx).unwrap_or_default();
        if commit {
            for (key, part) in writes {
                match part {
                    Some(part) => {
                        self.committed.insert(key, part);
                    }
                    None => {
                        self.committed.remove(&key);
                    }
                }
            }
        }
        self.locks.retain(|_, holder| *holder != tx);
        self.waits.remove(&tx);
    }

    fn load(&self, scope: &str) -> Vec<SqlRow> {
        self.committed
            .iter()
            .filter(|((at, _), _)| at == scope)
            .map(|((_, part), kept)| {
                vec![
                    Some(part.to_string()),
                    Some(kept.parts.to_string()),
                    Some(kept.seq.to_string()),
                    Some(kept.version.to_string()),
                    Some(kept.body.to_string()),
                ]
            })
            .collect()
    }
}

pub(super) fn handles(statements: &[SqlStatement<'_>]) -> bool {
    statements.iter().any(|statement| {
        [CHECKPOINT_READ, WRITE, CLEAR]
            .iter()
            .any(|prefix| statement.sql.starts_with(prefix))
    })
}

fn yielded() -> impl Future<Output = ()> {
    let mut done = false;
    std::future::poll_fn(move |context| {
        if std::mem::replace(&mut done, true) {
            return Poll::Ready(());
        }
        context.waker().wake_by_ref();
        Poll::Pending
    })
}

async fn row(
    table: &Atom<Table>,
    tx: u64,
    key: &Key,
    mut act: impl FnMut(&mut Table),
) -> Result<(), StoreError> {
    loop {
        let blocked = table.update(|held| {
            let blocked = held.blocker(tx, key)?;
            if !blocked {
                act(held);
            }
            Ok::<bool, StoreError>(blocked)
        })?;
        if !blocked {
            return Ok(());
        }
        yielded().await;
    }
}

async fn run(
    table: &Atom<Table>,
    tx: u64,
    statement: &SqlStatement<'_>,
) -> Result<Vec<SqlRow>, StoreError> {
    let sql = statement.sql;
    let scope = param(statement, 0);
    if sql.starts_with(WRITE) {
        let key = (scope.to_owned(), number(param(statement, 1)));
        let part = Part {
            parts: number(param(statement, 2)),
            seq: number(param(statement, 3)),
            version: Arc::from(param(statement, 4)),
            body: Arc::from(param(statement, 5)),
        };
        if !sql.contains(UPSERT) {
            let mut taken = false;
            row(table, tx, &key, |held| {
                taken = held.visible(tx, &key).is_some();
                if !taken {
                    held.write(tx, &key, Some(part.clone()));
                }
            })
            .await?;
            if taken {
                return Err(StoreError::Backend(DUPLICATE.to_owned()));
            }
            return Ok(Vec::new());
        }
        let newer = table.read(|held| {
            held.scope(tx, scope)
                .iter()
                .any(|(_, kept)| kept.seq > part.seq)
        });
        if newer {
            return Ok(Vec::new());
        }
        row(table, tx, &key, |held| {
            if held.visible(tx, &key).is_some_and(|kept| kept.seq > part.seq) {
                held.locks.insert(key.clone(), tx);
            } else {
                held.write(tx, &key, Some(part.clone()));
            }
        })
        .await?;
        return Ok(Vec::new());
    }
    assert!(
        sql.starts_with(CLEAR),
        "the checkpoint model does not know {sql}"
    );
    let snapshot = table.read(|held| held.scope(tx, scope));
    let prune = sql.contains(NEWEST).then(|| {
        (
            snapshot.iter().map(|(_, kept)| kept.seq).max(),
            number(param(statement, 1)),
            number(param(statement, 2)),
        )
    });
    let doomed = |kept: &Part, part: u64| {
        prune.is_none_or(|(newest, seq, parts)| {
            newest.is_some_and(|newest| kept.seq < newest) || (kept.seq == seq && part >= parts)
        })
    };
    for (key, kept) in &snapshot {
        if !doomed(kept, key.1) {
            continue;
        }
        row(table, tx, key, |held| {
            if held
                .visible(tx, key)
                .is_some_and(|latest| doomed(latest, key.1))
            {
                held.write(tx, key, None);
            }
        })
        .await?;
    }
    Ok(Vec::new())
}

pub(super) async fn transaction(
    table: &Atom<Table>,
    statements: &[SqlStatement<'_>],
) -> Result<Vec<Vec<SqlRow>>, StoreError> {
    if statements
        .iter()
        .all(|statement| statement.sql.starts_with(CHECKPOINT_READ))
    {
        return Ok(table.read(|held| {
            statements
                .iter()
                .map(|statement| held.load(param(statement, 0)))
                .collect()
        }));
    }
    let tx = table.update(|held| {
        held.next += 1;
        held.next
    });
    let mut results = Vec::with_capacity(statements.len());
    for statement in statements {
        for _ in 0..table.update(|held| held.rng.range(YIELDS.start, YIELDS.end)) {
            yielded().await;
        }
        match run(table, tx, statement).await {
            Ok(rows) => results.push(rows),
            Err(error) => {
                table.update(|held| held.end(tx, false));
                return Err(error);
            }
        }
    }
    table.update(|held| held.end(tx, true));
    Ok(results)
}

fn checkpoint(rng: &mut Rng, writer: u64) -> StoredCheckpoint {
    let parts = rng.range(PARTS.start, PARTS.end);
    let tail = rng.range(TAIL_BYTES.start, TAIL_BYTES.end);
    let mut body = format!("{writer}:");
    body.push_str(&"x".repeat((parts - 1) as usize * CHECKPOINT_PART_BYTES + tail as usize));
    StoredCheckpoint {
        seq: rng.range(SEQS.start, SEQS.end),
        version: VERSION.to_owned(),
        body,
    }
}

async fn save(host: &Arc<dyn LogHost>, saved: &StoredCheckpoint) -> Result<(), StoreError> {
    host.save_checkpoint(SCOPE, saved)
        .expect("a SQL log keeps checkpoints")
        .await
}

impl World {
    pub(super) async fn checkpoints(&mut self, rng: &mut Rng) -> Result<(), String> {
        let kept = rng.chance(KEPT_PPM).then(|| checkpoint(rng, 0));
        if let Some(kept) = &kept {
            save(&self.host, kept)
                .await
                .map_err(|error| format!("the first checkpoint save: {error}"))?;
        }
        let writers: Vec<StoredCheckpoint> = (1..=rng.range(WRITERS.start, WRITERS.end))
            .map(|writer| checkpoint(rng, writer))
            .collect();
        let answers = join_all(writers.iter().map(|saved| save(&self.host, saved))).await;
        for (saved, answer) in writers.iter().zip(answers) {
            if let Err(error) = answer {
                return Err(format!(
                    "a checkpoint save at seq {} racing {} others failed: {error}",
                    saved.seq,
                    writers.len() - 1
                ));
            }
        }
        let newest = writers.iter().chain(&kept).map(|saved| saved.seq).max();
        let loaded = self
            .host
            .checkpoint(SCOPE)
            .expect("a SQL log keeps checkpoints")
            .await
            .map_err(|error| format!("load the raced checkpoint: {error}"))?;
        let whole = loaded.as_ref().is_some_and(|loaded| {
            Some(loaded.seq) == newest && writers.iter().chain(&kept).any(|saved| saved == loaded)
        });
        if !whole {
            return Err(format!(
                "after {} racing checkpoint saves the scope holds {}, not a whole one at seq {newest:?}",
                writers.len(),
                loaded.map_or_else(
                    || "none".to_owned(),
                    |loaded| format!("seq {} of {} bytes", loaded.seq, loaded.body.len())
                )
            ));
        }
        self.stats.checkpoint_races += 1;
        self.stats.checkpoint_waits += self.model.checkpoints.read(|held| held.waited);
        Ok(())
    }
}
