use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use nanocode_durability_core::{Sql, SqlRow, SqlStatement, StoreError, StoreFuture};
use nanocode_gatelog::{self as gatelog, GateStore};
use nanocode_sync::{Slot, block_on};

use super::{
    Invariant, Run,
    disk::Disk,
    real_core,
    record::HASH_BYTES,
    store::{Appended, Audit, Chunk, Crashed, Fault, Head, Side, Store, StoreMeter},
    store_pg::PgStore,
    workload::Workload,
};
use crate::rng::Rng;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {
    FenceUnchecked,
    GateSplit,
}

pub const ALL: [Mutation; 2] = [Mutation::FenceUnchecked, Mutation::GateSplit];

impl Mutation {
    pub const fn name(self) -> &'static str {
        self.crate_mutation().name()
    }

    pub const fn target(self) -> Invariant {
        match self {
            Self::FenceUnchecked => Invariant::D4,
            Self::GateSplit => Invariant::D7,
        }
    }

    const fn crate_mutation(self) -> gatelog::sim::Mutation {
        match self {
            Self::FenceUnchecked => gatelog::sim::Mutation::SqlFenceUnchecked,
            Self::GateSplit => gatelog::sim::Mutation::SqlGateSplit,
        }
    }
}

const SESSION: &str = "write_set";
const FAULT_ODDS: u64 = 4;
const PROBE_ODDS: u64 = 3;
const FAULTS: [Fault; 3] = [
    Fault::Uncertain(Side::Before),
    Fault::Uncertain(Side::After),
    Fault::Duplicate,
];

#[derive(Default)]
struct Calls {
    gates: AtomicU64,
    gate_statements: AtomicU64,
    other: AtomicU64,
    fenced_wrote: AtomicU64,
    fenced: AtomicU64,
    version: AtomicU64,
}

#[derive(Default)]
struct SimPg {
    store: Slot<PgStore>,
    crashed: AtomicBool,
    calls: Calls,
}

fn unhex(text: &str) -> Vec<u8> {
    text.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            u8::from_str_radix(std::str::from_utf8(pair).expect("hex is ASCII"), 16)
                .expect("SqlGates sends hex")
        })
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn param(statement: &SqlStatement<'_>, at: usize) -> u64 {
    let value: i64 = statement.params[at]
        .parse()
        .expect("SqlGates sends integers");
    u64::from_ne_bytes(value.to_ne_bytes())
}

fn signed(value: u64) -> String {
    i64::from_ne_bytes(value.to_ne_bytes()).to_string()
}

fn head_row(head: Head) -> Vec<Option<String>> {
    vec![
        Some(head.epoch.to_string()),
        Some(head.last.to_string()),
        Some(head.root.to_string()),
    ]
}

impl SimPg {
    fn crashed(&self) -> StoreError {
        self.crashed.store(true, Ordering::SeqCst);
        StoreError::Backend("the sim Postgres crashed".to_owned())
    }

    fn answer(
        &self,
        operation: &str,
        statements: &[SqlStatement<'_>],
    ) -> Result<Vec<Vec<SqlRow>>, StoreError> {
        let mut store = self.store.take().ok_or_else(|| {
            StoreError::Backend("no store is lent to the sim Postgres".to_owned())
        })?;
        let answer = self.on(&mut store, operation, statements);
        self.store.put(store);
        answer
    }

    fn on(
        &self,
        store: &mut PgStore,
        operation: &str,
        statements: &[SqlStatement<'_>],
    ) -> Result<Vec<Vec<SqlRow>>, StoreError> {
        if operation == "mws_gate" {
            self.calls.gates.fetch_add(1, Ordering::SeqCst);
            self.calls
                .gate_statements
                .fetch_add(statements.len() as u64, Ordering::SeqCst);
        } else {
            self.calls.other.fetch_add(1, Ordering::SeqCst);
        }
        match operation {
            "format" => Ok(statements
                .iter()
                .map(|statement| {
                    if statement
                        .sql
                        .starts_with("SELECT CAST(version AS TEXT) FROM nanocode_formats")
                    {
                        let version = self.calls.version.load(Ordering::SeqCst);
                        if version == 0 {
                            Vec::new()
                        } else {
                            vec![vec![Some(version.to_string())]]
                        }
                    } else {
                        if statement.sql.starts_with("INSERT INTO nanocode_formats") {
                            self.calls.version.store(
                                statement.params[1].parse().expect("a version"),
                                Ordering::SeqCst,
                            );
                        }
                        Vec::new()
                    }
                })
                .collect()),
            "mws_days" => Ok(vec![vec![vec![Some("1".to_owned())]]]),
            "mws_claim" => match store.claim() {
                Ok(head) => Ok(vec![vec![head_row(head)]]),
                Err(Crashed) => Err(self.crashed()),
            },
            "mws_tip" => {
                let head = store.head().map_err(|Crashed| self.crashed())?;
                let Some(head) = head else {
                    return Ok(vec![Vec::new()]);
                };
                let mut last = None;
                let mut fork = store.fork();
                let _ = fork.live(&mut |seq, bytes| {
                    if seq == head.last {
                        last = gatelog::check(bytes);
                    }
                });
                let mut row = head_row(head);
                row.push(Some(signed(last.unwrap_or_default())));
                Ok(vec![vec![row]])
            }
            "mws_gate" => {
                let statement = &statements[0];
                let epoch = param(statement, 1);
                let seq = param(statement, 2);
                let root = statement.params[4] == "1";
                let body = unhex(statement.params[5]);
                let hashes: Vec<&str> = statement.params[6]
                    .split(',')
                    .filter(|s| !s.is_empty())
                    .collect();
                let bodies: Vec<&str> = statement.params[7]
                    .split(',')
                    .filter(|s| !s.is_empty())
                    .collect();
                let chunks: Vec<Chunk> = hashes
                    .iter()
                    .zip(&bodies)
                    .map(|(hash, body)| Chunk {
                        hash: unhex(hash).try_into().expect("a chunk hash"),
                        body: unhex(body),
                    })
                    .collect();
                let written = store.meter().written;
                match store.append(epoch, seq, root, &body, &chunks) {
                    Ok(Appended::Durable) => Ok(vec![vec![vec![
                        Some("1".to_owned()),
                        Some(chunks.len().to_string()),
                    ]]]),
                    Ok(Appended::Fenced) => {
                        self.calls.fenced.fetch_add(1, Ordering::SeqCst);
                        if store.meter().written != written {
                            self.calls.fenced_wrote.fetch_add(1, Ordering::SeqCst);
                        }
                        Ok(vec![vec![vec![Some("0".to_owned()), Some("0".to_owned())]]])
                    }
                    Ok(Appended::Uncertain) => Err(StoreError::Backend(
                        "the connection closed after the gate was sent".to_owned(),
                    )),
                    Err(Crashed) => Err(self.crashed()),
                }
            }
            "mws_live" => {
                let mut gates = Vec::new();
                let head = store
                    .live(&mut |seq, bytes| gates.push((seq, hex(bytes))))
                    .map_err(|Crashed| self.crashed())?;
                if head.epoch == 0 {
                    return Ok(vec![Vec::new()]);
                }
                let mut rows: Vec<SqlRow> = gates
                    .into_iter()
                    .map(|(seq, body)| {
                        let mut row = head_row(head);
                        row.push(Some(seq.to_string()));
                        row.push(Some(body));
                        row
                    })
                    .collect();
                if rows.is_empty() {
                    let mut row = head_row(head);
                    row.extend([None, None]);
                    rows.push(row);
                }
                Ok(vec![rows])
            }
            other => Err(StoreError::Backend(format!(
                "the sim Postgres has no {other} statement"
            ))),
        }
    }
}

impl Sql for SimPg {
    fn transaction<'a>(
        &'a self,
        operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        Box::pin(async move { self.answer(operation, statements) })
    }

    fn call_bound(&self) -> Option<Duration> {
        None
    }

    fn dialect(&self) -> nanocode_durability_core::SqlDialect {
        nanocode_durability_core::SqlDialect::Postgres
    }
}

struct RealSql {
    store: Option<PgStore>,
    host: Arc<SimPg>,
    gates: gatelog::SqlGates<SimPg>,
    session: gatelog::Session,
    rng: Rng,
    appends: u64,
    probes: u64,
    resolved: u64,
    checked: Vec<Invariant>,
    wrong: Vec<(Invariant, String)>,
}

impl RealSql {
    fn open(seed: u64, mutation: super::WriteSetMutation) -> Self {
        let host = Arc::new(SimPg::default());
        host.store
            .put(PgStore::new(Disk::new(seed, mutation), mutation));
        let gates = block_on(gatelog::SqlGates::open(Arc::clone(&host), 0))
            .expect("the sim Postgres takes the gate log schema");
        let store = host.store.take();
        Self {
            store,
            host,
            gates,
            session: gatelog::Session::new(SESSION),
            rng: Rng::derive(seed, "write_set_sql"),
            appends: 0,
            probes: 0,
            resolved: 0,
            checked: Vec::new(),
            wrong: Vec::new(),
        }
    }

    fn store(&mut self) -> &mut PgStore {
        self.store
            .as_mut()
            .expect("the store is home between statements")
    }

    fn lend<T>(
        &mut self,
        call: impl AsyncFnOnce(&gatelog::SqlGates<SimPg>, &gatelog::Session) -> T,
    ) -> Result<T, Crashed> {
        let store = self
            .store
            .take()
            .expect("the store is home between statements");
        self.host.store.put(store);
        self.host.crashed.store(false, Ordering::SeqCst);
        let answer = block_on(call(&self.gates, &self.session));
        self.store = self.host.store.take();
        if self.host.crashed.load(Ordering::SeqCst) {
            return Err(Crashed);
        }
        Ok(answer)
    }

    fn probe(&mut self, epoch: u64, encoded: &gatelog::Encoded) -> Result<(), Crashed> {
        self.probes += 1;
        let stale = epoch + 1;
        let mut gate = encoded.clone();
        gate.header.epoch = stale;
        let head = gatelog::Head {
            epoch: stale,
            last: gate.header.seq - 1,
            root: 0,
        };
        let written = self.store().meter().written;
        let fenced_wrote = self.host.calls.fenced_wrote.load(Ordering::SeqCst);
        let answer =
            self.lend(async move |gates, session| gates.append(session, head, &gate).await)?;
        self.checked.push(Invariant::D4);
        if !matches!(answer, Err(gatelog::GateError::Fenced { .. })) {
            self.wrong.push((
                Invariant::D4,
                format!(
                    "a gate at unclaimed epoch {stale} came back {answer:?} from the SQL store"
                ),
            ));
        }
        if self.store().meter().written != written
            || self.host.calls.fenced_wrote.load(Ordering::SeqCst) != fenced_wrote
        {
            self.wrong.push((
                Invariant::D4,
                format!("a fenced gate statement at epoch {stale} wrote rows"),
            ));
        }
        Ok(())
    }
}

impl Store for RealSql {
    fn claim(&mut self) -> Result<Head, Crashed> {
        let head = self
            .lend(async |gates, session| gates.claim(session).await)?
            .expect("the sim Postgres claims");
        Ok(Head {
            epoch: head.epoch,
            last: head.last,
            root: head.root,
        })
    }

    fn append(
        &mut self,
        epoch: u64,
        seq: u64,
        root: bool,
        gate: &[u8],
        chunks: &[Chunk],
    ) -> Result<Appended, Crashed> {
        self.appends += 1;
        let encoded = gatelog::Encoded {
            header: gatelog::Header {
                kind: if root {
                    gatelog::Kind::Compaction
                } else {
                    gatelog::Kind::Reply
                },
                epoch,
                seq,
                turn: 0,
            },
            bytes: gate.to_vec(),
            chunks: chunks
                .iter()
                .map(|chunk| gatelog::ChunkRow {
                    hash: chunk.hash,
                    body: chunk.body.clone(),
                })
                .collect(),
            plain: gate.len(),
        };
        if self.rng.below(PROBE_ODDS) == 0 {
            self.probe(epoch, &encoded)?;
        }
        if self.rng.below(FAULT_ODDS) == 0 {
            let fault = FAULTS
                [usize::try_from(self.rng.below(FAULTS.len() as u64)).expect("a fault index")];
            let at = self.store().meter().ops + 1;
            self.store().fault(at, fault);
        }
        let head = gatelog::Head {
            epoch,
            last: seq - 1,
            root: 0,
        };
        let calls = &self.host.calls;
        let before = [
            &calls.gates,
            &calls.gate_statements,
            &calls.other,
            &calls.fenced,
        ]
        .map(|counter| counter.load(Ordering::SeqCst));
        let answer =
            self.lend(async move |gates, session| gates.append(session, head, &encoded).await)?;
        let calls = &self.host.calls;
        let [sent, statements, other, fenced] = [
            &calls.gates,
            &calls.gate_statements,
            &calls.other,
            &calls.fenced,
        ]
        .map(|counter| counter.load(Ordering::SeqCst))
        .into_iter()
        .zip(before)
        .map(|(after, before)| after - before)
        .collect::<Vec<_>>()
        .try_into()
        .expect("four counters");
        self.checked.push(Invariant::D7);
        if sent != 1 || statements != 1 || other != fenced {
            self.wrong.push((
                Invariant::D7,
                format!("gate {seq} took {sent} gate round trips with {statements} statements and {other} other round trips after {fenced} fenced answers"),
            ));
        }
        Ok(match answer {
            Ok(_) => Appended::Durable,
            Err(gatelog::GateError::Fenced { .. }) => Appended::Fenced,
            Err(gatelog::GateError::Uncertain) => {
                self.resolved += 1;
                Appended::Uncertain
            }
            Err(gatelog::GateError::Backend(error)) => {
                panic!("the SQL gate store refused gate {seq}: {error:?}")
            }
        })
    }

    fn head(&mut self) -> Result<Option<Head>, Crashed> {
        let tip = self
            .lend(async |gates, session| gates.tip(session).await)?
            .expect("the sim Postgres reads its head");
        Ok(tip.map(|tip| Head {
            epoch: tip.head.epoch,
            last: tip.head.last,
            root: tip.head.root,
        }))
    }

    fn live(&mut self, sink: &mut dyn FnMut(u64, &[u8])) -> Result<Head, Crashed> {
        let mut gates = Vec::new();
        let head = self.lend(async |store, session| {
            let mut collect = Collect(&mut gates);
            store.live(session, &mut collect).await
        })?;
        let head = head.expect("the sim Postgres reads the live gates");
        for (seq, bytes) in &gates {
            sink(*seq, bytes);
        }
        Ok(Head {
            epoch: head.epoch,
            last: head.last,
            root: head.root,
        })
    }

    fn chunk(&mut self, hash: &[u8; HASH_BYTES]) -> Result<Option<Vec<u8>>, Crashed> {
        self.store().chunk(hash)
    }

    fn crash(&mut self) {
        self.store().crash();
    }

    fn arm(&mut self, at: Option<u64>) {
        self.store().arm(at);
    }

    fn fault(&mut self, at: u64, fault: Fault) {
        self.store().fault(at, fault);
    }

    fn audit(&mut self) -> Audit {
        self.store().audit()
    }

    fn meter(&self) -> StoreMeter {
        self.store
            .as_ref()
            .expect("the store is home between statements")
            .meter()
    }

    fn fork(&self) -> Box<dyn Store> {
        self.store
            .as_ref()
            .expect("the store is home between statements")
            .fork()
    }

    fn disk(&mut self) -> &mut Disk {
        self.store().disk()
    }
}

struct Collect<'g>(&'g mut Vec<(u64, Vec<u8>)>);

impl gatelog::LiveSink for Collect<'_> {
    fn head(&mut self, _head: gatelog::Head) -> Result<(), StoreError> {
        Ok(())
    }

    fn gate(&mut self, seq: u64, record: &[u8]) -> Result<(), StoreError> {
        self.0.push((seq, record.to_vec()));
        Ok(())
    }
}

pub fn drive(run: &mut Run, workload: &Workload) {
    let mutation = ALL
        .into_iter()
        .find(|mutation| run.is(super::WriteSetMutation::Sql(*mutation)))
        .map_or(gatelog::sim::Mutation::None, Mutation::crate_mutation);
    let mut store = RealSql::open(run.seed, run.args.mutation);
    real_core::drive_on(run, workload, &mut store, mutation);
    for invariant in std::mem::take(&mut store.checked) {
        run.checked(invariant);
    }
    for (invariant, message) in std::mem::take(&mut store.wrong) {
        run.fail(invariant, message);
    }
    run.count("sql_gates", store.appends);
    run.count("sql_probes", store.probes);
    run.count("sql_uncertain", store.resolved);
    run.count(
        "sql_other_statements",
        store.host.calls.other.load(Ordering::SeqCst),
    );
}
