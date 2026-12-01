use std::{collections::BTreeMap, future::Future, ops::Range, sync::Arc};

use nanocode_durability_core::{StoreError, StoreFuture};
use nanocode_sync::{FutureExt, Slot};
use nanocode_turnlog::{LogHost, Point, Record, ScopeRows, TurnLog};
use serde_json::value::to_raw_value;

use crate::{disk::Disk, turnlog::SimHost};

const PROBE_STATE: &str = "snapshot trial probe";
const INDEXED_KEYS: u64 = 256;
const PLACED_KEYS: u64 = 8;
const VALUE_BYTES: usize = 256;
const DECLINED_GROWTH: usize = 4;

struct Counted {
    host: SimHost,
    rows: Slot<BTreeMap<u64, u32>>,
}

impl Counted {
    fn read(&self, scans: &[Vec<(u64, String)>]) {
        let mut rows = self
            .rows
            .take()
            .expect("a probe's read counts are never taken twice");
        for (seq, _) in scans.iter().flatten() {
            *rows.entry(*seq).or_default() += 1;
        }
        assert!(
            self.rows.put(rows).is_none(),
            "a probe's read counts have one home"
        );
    }

    fn taken(&self) -> BTreeMap<u64, u32> {
        let rows = self
            .rows
            .take()
            .expect("a probe's read counts are never taken twice");
        assert!(
            self.rows.put(BTreeMap::new()).is_none(),
            "a probe's read counts have one home"
        );
        rows
    }
}

impl LogHost for Counted {
    fn call_bound(&self) -> Option<std::time::Duration> {
        None
    }

    fn scan<'a>(
        &'a self,
        scope: &'a str,
        from: u64,
        to: u64,
    ) -> StoreFuture<'a, Result<Vec<(u64, String)>, StoreError>> {
        Box::pin(async move {
            let rows = self.host.scan(scope, from, to).await?;
            self.read(std::slice::from_ref(&rows));
            Ok(rows)
        })
    }

    fn scan_ranges<'a>(
        &'a self,
        scope: &'a str,
        ranges: &'a [Range<u64>],
    ) -> StoreFuture<'a, Result<Vec<ScopeRows>, StoreError>> {
        Box::pin(async move {
            let found = self.host.scan_ranges(scope, ranges).await?;
            self.read(&found);
            Ok(found)
        })
    }

    fn load<'a>(
        &'a self,
        scope: &'a str,
    ) -> StoreFuture<'a, Result<Vec<(u64, String)>, StoreError>> {
        self.host.load(scope)
    }

    fn append<'a>(
        &'a self,
        scope: &'a str,
        rows: &'a [(u64, String)],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.host.append(scope, rows)
    }
}

struct Probe<'a> {
    disk: Arc<Disk>,
    scope: &'a str,
    limit: Option<usize>,
    ratio: usize,
}

pub fn probe(scope: &str, limit: Option<usize>, ratio: usize) {
    let probe = Probe {
        disk: Disk::new(),
        scope,
        limit,
        ratio,
    };
    let (_, log) = probe.opened(Some(0));
    let indexed = (0..INDEXED_KEYS).map(|at| key(2 * at)).collect::<Vec<_>>();
    probe.committed(&log, stored_records(scope, &indexed));
    assert!(
        ready(log.stats()).snapshots == 1,
        "{scope} writes the snapshot its snapshot row bound makes due"
    );
    drop(log);
    let (_, log) = probe.opened(None);
    for at in 0..PLACED_KEYS {
        let key = key(2 * (at * INDEXED_KEYS / PLACED_KEYS) + 1);
        probe.committed(&log, stored_records(scope, std::slice::from_ref(&key)));
    }
    drop(log);
    probe.declined();
    probe.estimated();
}

impl Probe<'_> {
    fn opened(&self, rows: Option<usize>) -> (Arc<Counted>, TurnLog) {
        let counted = Arc::new(Counted {
            host: SimHost::new(Arc::clone(&self.disk)),
            rows: Slot::new(Some(BTreeMap::new())),
        });
        let host: Arc<dyn LogHost> = Arc::clone(&counted) as Arc<dyn LogHost>;
        let log = refused(
            self.scope,
            ready(nanocode_turnlog::sim::open(host, self.scope)),
        )
        .row_limit(self.limit)
        .snapshot_ratio(self.ratio)
        .snapshot_rows(rows);
        (counted, log)
    }

    fn copied(&self) -> Self {
        let stored = self.disk.with(|rows| rows.view(self.scope));
        let disk = Disk::new();
        disk.with(|rows| rows.insert(self.scope, &stored));
        Self {
            disk,
            scope: self.scope,
            limit: self.limit,
            ratio: self.ratio,
        }
    }

    fn declined(&self) {
        let copy = self.copied();
        let (counted, log) = copy.opened(None);
        refused(self.scope, ready(log.load_index()));
        let bytes = self
            .disk
            .with(|rows| rows.view(self.scope))
            .iter()
            .map(|(_, body)| body.len())
            .sum::<usize>();
        copy.committed(&log, vec![host_record(self.ratio * bytes)]);
        drop(counted.taken());
        let before = ready(log.stats());
        copy.committed(
            &log,
            vec![host_record(DECLINED_GROWTH * self.ratio * bytes)],
        );
        let after = ready(log.stats());
        let read = counted.taken();
        assert!(
            after.snapshots == before.snapshots,
            "{} writes a snapshot in a commit that grows its head by more than its whole log",
            self.scope
        );
        let rows = read.values().map(|reads| u64::from(*reads)).sum::<u64>();
        assert!(
            rows == 0,
            "{} reads {rows} rows in a commit whose snapshot trial it declines",
            self.scope
        );
        let loads = (after.section_loads + after.index_loads)
            - (before.section_loads + before.index_loads);
        assert!(
            loads == 0,
            "{} loads {loads} sections in a commit whose snapshot trial it declines",
            self.scope
        );
    }

    fn estimated(&self) {
        let grown = Self {
            disk: Disk::new(),
            scope: self.scope,
            limit: self.limit,
            ratio: self.ratio,
        };
        let (_, log) = grown.opened(None);
        for turn in 0..INDEXED_KEYS {
            let before = grown.copied();
            let keys = (0..PLACED_KEYS)
                .map(|at| key(turn * PLACED_KEYS + at))
                .collect::<Vec<_>>();
            let mut records = stored_records(self.scope, &keys);
            records.push(Record::Checkpoint {
                payload: format!("{PROBE_STATE} {turn}"),
                revision: turn + 1,
                state: PROBE_STATE.to_owned(),
            });
            let snapshots = ready(log.stats()).snapshots;
            grown.committed(&log, records.clone());
            if ready(log.stats()).snapshots > snapshots {
                let (_, measuring) = before.opened(None);
                before.committed(&measuring, records);
                assert!(
                    ready(measuring.stats()).snapshots > 0,
                    "{} writes its first snapshot at turn {turn} of a growing state, where a trial that measures the head declines it",
                    self.scope
                );
                return;
            }
        }
    }

    fn committed(&self, log: &TurnLog, records: Vec<Record>) {
        let scope = self.scope.to_owned();
        let count = records.len();
        crate::facts::writing(log, move |writing| {
            for record in records {
                refused(&scope, writing.push(record));
            }
            refused(&scope, ready(writing.commit(Point::Progress)));
        });
        assert!(count > 0, "a probe commit writes a record");
    }
}

fn key(at: u64) -> String {
    format!("{PROBE_STATE}\nb3:{at:064x}")
}

fn stored_records(scope: &str, keys: &[String]) -> Vec<Record> {
    keys.iter()
        .map(|key| Record::Stored {
            key: key.clone(),
            value: crate::turnlog::padding(&format!("{scope} {key}"), VALUE_BYTES).into(),
        })
        .collect()
}

fn host_record(bytes: usize) -> Record {
    let value = crate::turnlog::padding(PROBE_STATE, bytes);
    Record::Host {
        key: format!("{PROBE_STATE} {bytes}"),
        value: to_raw_value(&value).expect("a probe value encodes as JSON"),
    }
}

fn ready<T>(future: impl Future<Output = T>) -> T {
    future
        .now_or_never()
        .expect("the simulated turn log host answers every call at once")
}

fn refused<T>(scope: &str, result: Result<T, StoreError>) -> T {
    result.unwrap_or_else(|error| panic!("{scope} refused a snapshot trial probe: {error}"))
}
