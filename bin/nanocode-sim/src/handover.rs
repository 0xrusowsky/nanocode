use std::{
    ops::Range,
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode::{
    backend::Prompt,
    session_host::{LogEntry, Submission, Submitted, TurnState},
    turnlog::{
        OneLog, OneLogOver, Policy, ServedStore, ThreadLogs, ThreadPath, ThreadPaths,
        thread_scope_sim,
    },
};
use nanocode_durability_core::{OwnerId, StateStore, StoreError, StoreFuture};
use nanocode_sync::{Atom, future::join};
use nanocode_turnlog::{Compaction, EffectClass, LogHost, MemoryLog};
use serde_json::{Map, json};

use crate::{
    rng::Rng,
    threadover::{SESSION, TOOL, update},
    threadscope::{ThreadScopeStats, World, driven, flag, raw},
};

const THREAD: &str = "handover";
const TURNS: Range<u64> = 3..9;
const ENTRIES: Range<u64> = 1..3;
const GAP_MS: Range<u64> = 0..60;
const OPEN_MS: Range<u64> = 0..300;
const TAIL_MS: Range<u64> = 0..400;
const LINGER_MS: Range<u64> = 0..600;
const BESIDE_MS: Range<u64> = 0..500;
const LATENCY_MS: Range<u64> = 1..40;
const STALL_MS: Range<u64> = 200..900;
const STALL_PPM: u64 = 50_000;
const CALL_BOUND_MS: u64 = 2_000;
const BESIDE_PPM: u64 = 600_000;
const RECLAIM_PPM: u64 = 500_000;
const LATE_RECLAIM_PPM: u64 = 500_000;
const CRASH_PPM: u64 = 120_000;
const CRASH_MS: Range<u64> = 1..800;
const SLOW_OPEN_PPM: u64 = 500_000;
const SLOW_MS: u64 = CALL_BOUND_MS * 3 / 5;
const TIGHT_BOUND_MS: u64 = SLOW_MS / 2;
const BEHIND_MS: u64 = 1;
const SLOW_WINDOW_MS: u64 = CALL_BOUND_MS * 3;
const QUEUED_TRIES: u64 = 4;
const PAGE_EVENTS: usize = 64;
const LIFECYCLE_EVENTS: u64 = 4;

const _: () = assert!(
    SLOW_MS < CALL_BOUND_MS,
    "a slow call answers within its bound"
);
const _: () = assert!(
    TIGHT_BOUND_MS + BEHIND_MS < SLOW_MS,
    "a waiter with the tight bound passes its deadline behind one slow call"
);

type Wrong = Arc<Atom<Option<String>>>;

struct Delayed {
    log: MemoryLog,
    seed: u64,
    calls: AtomicU64,
    slow_until: Atom<Option<nanocode_platform::Instant>>,
}

impl Delayed {
    fn slowed(&self) {
        let until = nanocode_platform::now() + Duration::from_millis(SLOW_WINDOW_MS);
        self.slow_until.set(Some(until));
    }

    fn delay(&self) -> Duration {
        let now = nanocode_platform::now();
        if self
            .slow_until
            .read(|until| until.is_some_and(|until| now < until))
        {
            return Duration::from_millis(SLOW_MS);
        }
        let call = self.calls.fetch_add(1, Ordering::Relaxed);
        let mut rng = Rng::derive(self.seed ^ call, "handover-call");
        let delay_ms = if rng.chance(STALL_PPM) {
            rng.range(STALL_MS.start, STALL_MS.end)
        } else {
            rng.range(LATENCY_MS.start, LATENCY_MS.end)
        };
        assert!(
            delay_ms < CALL_BOUND_MS,
            "a host call answers within its bound"
        );
        Duration::from_millis(delay_ms)
    }
}

impl LogHost for Delayed {
    fn call_bound(&self) -> Option<Duration> {
        Some(Duration::from_millis(CALL_BOUND_MS))
    }

    fn scan<'a>(
        &'a self,
        scope: &'a str,
        from: u64,
        to: u64,
    ) -> StoreFuture<'a, Result<Vec<(u64, String)>, StoreError>> {
        let delay = self.delay();
        Box::pin(async move {
            nanocode_platform::sleep(delay).await;
            self.log.scan(scope, from, to).await
        })
    }

    fn load<'a>(
        &'a self,
        scope: &'a str,
    ) -> StoreFuture<'a, Result<Vec<(u64, String)>, StoreError>> {
        let delay = self.delay();
        Box::pin(async move {
            nanocode_platform::sleep(delay).await;
            self.log.load(scope).await
        })
    }

    fn append<'a>(
        &'a self,
        scope: &'a str,
        rows: &'a [(u64, String)],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        let delay = self.delay();
        Box::pin(async move {
            nanocode_platform::sleep(delay).await;
            self.log.append(scope, rows).await
        })
    }

    fn append_compacting<'a>(
        &'a self,
        scope: &'a str,
        rows: &'a [(u64, String)],
        compaction: Compaction<'a>,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        let delay = self.delay();
        Box::pin(async move {
            nanocode_platform::sleep(delay).await;
            self.log.append_compacting(scope, rows, compaction).await
        })
    }
}

struct Legacy;

impl ThreadPaths for Legacy {
    fn path(&self, _thread: &str) -> ThreadPath {
        ThreadPath::Legacy
    }
}

#[derive(Clone)]
enum Write {
    Event { seq: u64, body: String },
    Turn { id: String, finished: bool },
    State { id: String, payload: String },
    Cell { cell: u64 },
}

#[derive(Clone)]
struct Pending {
    tick: u64,
    writer: Weak<OneLog>,
    write: Write,
}

#[derive(Clone, Default)]
struct Ledger {
    tick: u64,
    pending: Vec<Pending>,
    acked: Vec<Write>,
}

#[derive(Default)]
struct Counts {
    overlaps: AtomicU64,
    shared: AtomicU64,
    queued: AtomicU64,
    appended: AtomicU64,
}

struct Process {
    logs: Arc<ThreadLogs>,
    overs: Atom<Vec<Weak<OneLogOver>>>,
}

struct Run {
    wrong: Wrong,
    ledger: Atom<Ledger>,
    counts: Counts,
    policy: Policy,
    tight: Policy,
}

#[derive(Clone, Copy)]
struct Plan {
    turn: u64,
    entries: u64,
    gap_ms: u64,
    open_ms: u64,
    tail_ms: u64,
    linger_ms: u64,
    late_reclaim: bool,
    beside: Option<(u64, bool)>,
    crash_ms: Option<u64>,
    slow: bool,
}

impl Plan {
    fn of(rng: &mut Rng, turn: u64, fresh: bool) -> Self {
        let slow = fresh && rng.chance(SLOW_OPEN_PPM);
        let plan = Self {
            turn,
            entries: rng.range(ENTRIES.start, ENTRIES.end),
            gap_ms: rng.range(GAP_MS.start, GAP_MS.end),
            open_ms: rng.range(OPEN_MS.start, OPEN_MS.end),
            tail_ms: rng.range(TAIL_MS.start, TAIL_MS.end),
            linger_ms: rng.range(LINGER_MS.start, LINGER_MS.end),
            late_reclaim: rng.chance(LATE_RECLAIM_PPM),
            beside: rng.chance(BESIDE_PPM).then(|| {
                (
                    rng.range(BESIDE_MS.start, BESIDE_MS.end),
                    rng.chance(RECLAIM_PPM),
                )
            }),
            crash_ms: rng
                .chance(CRASH_PPM)
                .then(|| rng.range(CRASH_MS.start, CRASH_MS.end)),
            slow,
        };
        if !slow {
            return plan;
        }
        Self {
            open_ms: 0,
            beside: Some((BEHIND_MS, plan.beside.is_some_and(|(_, reclaim)| reclaim))),
            crash_ms: None,
            ..plan
        }
    }

    fn id(self) -> String {
        format!("h{}", self.turn)
    }
}

async fn slept(delay_ms: u64) {
    nanocode_platform::sleep(Duration::from_millis(delay_ms)).await;
}

impl Run {
    fn answered<T>(&self, what: &str, answer: Result<T, StoreError>) -> Option<T> {
        match answer {
            Ok(value) => Some(value),
            Err(StoreError::Queued { .. }) => {
                self.counts.queued.fetch_add(1, Ordering::Relaxed);
                None
            }
            Err(StoreError::Fenced) => {
                flag(
                    &self.wrong,
                    format!(
                        "handover: {what} answered Fenced while only same-process handles write {THREAD}"
                    ),
                );
                None
            }
            Err(error) => {
                flag(&self.wrong, format!("handover: {what} answered {error}"));
                None
            }
        }
    }

    fn tick(&self) -> u64 {
        self.ledger.update(|ledger| {
            ledger.tick += 1;
            ledger.tick
        })
    }

    fn pending(&self, over: &OneLogOver, write: Write) {
        let Some(writer) = over.legacy() else {
            flag(
                &self.wrong,
                "handover: a legacy thread holds no writer".to_owned(),
            );
            return;
        };
        let writer = Arc::downgrade(&writer);
        self.ledger.update(|ledger| {
            ledger.tick += 1;
            ledger.pending.push(Pending {
                tick: ledger.tick,
                writer: Weak::clone(&writer),
                write: write.clone(),
            });
        });
    }

    fn acked(&self, write: Write) {
        self.ledger
            .update(|ledger| ledger.acked.push(write.clone()));
    }

    fn committed(&self, over: &OneLogOver, issued: u64) {
        let Some(writer) = over.legacy() else {
            return;
        };
        let writer = Arc::downgrade(&writer);
        self.ledger.update(|ledger| {
            let (landed, kept) = ledger.pending.drain(..).partition::<Vec<_>, _>(|pending| {
                pending.tick < issued && Weak::ptr_eq(&pending.writer, &writer)
            });
            ledger.pending = kept;
            ledger
                .acked
                .extend(landed.into_iter().map(|pending| pending.write));
        });
    }

    fn crashed(&self) {
        self.ledger.update(|ledger| ledger.pending.clear());
    }

    fn checked(&self, process: &Process) {
        let logs = process.overs.read(|overs| {
            overs
                .iter()
                .filter_map(Weak::upgrade)
                .filter_map(|over| over.legacy())
                .filter(|log| thread_scope_sim::serves(log))
                .collect::<Vec<_>>()
        });
        let mut live: Vec<Arc<OneLog>> = Vec::with_capacity(logs.len());
        for log in logs {
            if !live.iter().any(|seen| Arc::ptr_eq(seen, &log)) {
                live.push(log);
            }
        }
        if live.len() > 1 {
            flag(
                &self.wrong,
                format!(
                    "handover I1: {} live writers of {THREAD} in one process",
                    live.len()
                ),
            );
        }
    }
}

fn process(world: &World, host: &Arc<Delayed>, generation: u64) -> Process {
    let shared: Arc<dyn LogHost> = Arc::clone(host) as _;
    let node = world.node_wrapped(&format!("handover{generation}"), |_| (shared, None));
    Process {
        logs: Arc::new(node.logs.with_paths(Arc::new(Legacy))),
        overs: Atom::default(),
    }
}

async fn opened(run: &Run, process: &Process, policy: &Policy) -> Option<Arc<OneLogOver>> {
    for _ in 0..QUEUED_TRIES {
        match OneLog::over(Arc::clone(&process.logs), THREAD, policy).await {
            Ok(over) => {
                let log = over.legacy();
                let shared = process.overs.read(|overs| {
                    overs
                        .iter()
                        .filter_map(Weak::upgrade)
                        .filter_map(|other| other.legacy())
                        .any(|other| log.as_ref().is_some_and(|log| Arc::ptr_eq(log, &other)))
                });
                if shared {
                    run.counts.shared.fetch_add(1, Ordering::Relaxed);
                }
                process.overs.update(|overs| {
                    overs.retain(|over| over.strong_count() > 0);
                    overs.push(Arc::downgrade(&over));
                });
                over.settle_durably();
                over.declare(TOOL, EffectClass::External);
                run.checked(process);
                return Some(over);
            }
            Err(StoreError::Queued { .. }) => {
                run.counts.queued.fetch_add(1, Ordering::Relaxed);
            }
            Err(error) => return run.answered("an open", Err(error)),
        }
    }
    flag(
        &run.wrong,
        format!("handover: an open of {THREAD} answered Queued {QUEUED_TRIES} times"),
    );
    None
}

async fn appended(run: &Run, process: &Process, over: &OneLogOver, plan: Plan, phase: &str) {
    for entry in 0..plan.entries {
        slept(plan.gap_ms).await;
        let event = raw(&json!({ "turn": plan.turn, "phase": phase, "entry": entry }));
        let entries = [LogEntry {
            request_id: Some(plan.id()),
            event,
        }];
        let Some(events) = run.answered("an append", over.append(&entries).await) else {
            return;
        };
        run.counts.appended.fetch_add(1, Ordering::Relaxed);
        for logged in events {
            run.pending(
                over,
                Write::Event {
                    seq: logged.seq,
                    body: logged.event.get().to_owned(),
                },
            );
        }
        run.checked(process);
    }
}

async fn served(run: &Run, over: &OneLogOver, plan: Plan) {
    let Some(ServedStore::Legacy(mut store)) =
        run.answered("a served store", over.served_store().await)
    else {
        flag(
            &run.wrong,
            "handover: a legacy thread serves its resident store".to_owned(),
        );
        return;
    };
    let id = format!("state-{}", plan.turn);
    let owner = OwnerId::from(format!("owner-{}", plan.turn));
    let Some(acquired) = run.answered("an acquire", store.acquire(&id, owner).await) else {
        return;
    };
    let payload = format!("turn {}", plan.turn);
    let replaced = store
        .replace(&id, &acquired.owner, acquired.state.revision, &payload, &[])
        .await;
    if run.answered("a replace", replaced).is_some() {
        run.pending(over, Write::State { id, payload });
    }
    let Some(sink) = run.answered("a sink", over.sink().await) else {
        return;
    };
    match sink.save(update(plan.turn)).await {
        Ok(()) => run.pending(over, Write::Cell { cell: plan.turn }),
        Err(error) => flag(
            &run.wrong,
            format!("handover: a journal save answered {error}"),
        ),
    }
}

async fn begun(
    run: &Run,
    process: &Process,
    plan: Plan,
    previous: Option<Weak<OneLogOver>>,
) -> Option<Arc<OneLogOver>> {
    slept(plan.open_ms).await;
    let over = opened(run, process, &run.policy).await?;
    if previous.and_then(|previous| previous.upgrade()).is_some() {
        run.counts.overlaps.fetch_add(1, Ordering::Relaxed);
    }
    let issued = run.tick();
    run.answered("a claim", over.claim().await)?;
    run.committed(&over, issued);
    run.checked(process);
    let submission = Submission {
        request_id: plan.id(),
        prompt: Prompt::new(format!("turn {}", plan.turn)),
        hand: None,
        metadata: raw(&json!(null)),
    };
    match run.answered("a submit", over.submit(&submission).await)? {
        Submitted::Accepted { .. } => run.acked(Write::Turn {
            id: plan.id(),
            finished: false,
        }),
        answer => {
            flag(
                &run.wrong,
                format!("handover: turn {} submitted as {answer:?}", plan.id()),
            );
            return None;
        }
    }
    run.answered("a start", over.start(&plan.id()).await)?;
    run.checked(process);
    appended(run, process, &over, plan, "begin").await;
    served(run, &over, plan).await;
    run.checked(process);
    Some(over)
}

async fn tail(run: &Run, process: &Process, over: Option<Arc<OneLogOver>>, plan: Plan) {
    let Some(over) = over else {
        return;
    };
    slept(plan.tail_ms).await;
    appended(run, process, &over, plan, "tail").await;
    let issued = run.tick();
    let finished = over
        .finish(&plan.id(), TurnState::Completed, &Map::new())
        .await;
    if run.answered("a finish", finished).flatten().is_some() {
        run.committed(&over, issued);
        run.acked(Write::Turn {
            id: plan.id(),
            finished: true,
        });
    }
    appended(run, process, &over, plan, "late").await;
    slept(plan.linger_ms).await;
    if plan.late_reclaim {
        run.answered("a late reclaim", over.reclaim().await);
    }
    run.checked(process);
}

async fn beside(run: &Run, process: &Process, plan: Plan) {
    let Some((beside_ms, reclaim)) = plan.beside else {
        return;
    };
    slept(beside_ms).await;
    let policy = if plan.slow { &run.tight } else { &run.policy };
    let Some(over) = opened(run, process, policy).await else {
        return;
    };
    if reclaim {
        run.answered("a beside reclaim", over.reclaim().await);
    } else {
        run.answered("a beside pending read", over.pending().await);
    }
    run.checked(process);
    slept(plan.linger_ms).await;
}

struct Previous {
    over: Arc<OneLogOver>,
    plan: Plan,
}

async fn handover(
    run: &Run,
    process: &Process,
    previous: Option<Previous>,
    plan: Plan,
) -> Option<Previous> {
    let weak = previous
        .as_ref()
        .map(|previous| Arc::downgrade(&previous.over));
    let (tail_plan, held) = match previous {
        Some(Previous { over, plan }) => (plan, Some(over)),
        None => (plan, None),
    };
    let ((), (begun, ())) = join(
        tail(run, process, held, tail_plan),
        join(begun(run, process, plan, weak), beside(run, process, plan)),
    )
    .await;
    begun.map(|over| Previous { over, plan })
}

async fn events(run: &Run, log: &OneLog, events_max: u64) -> Option<Vec<(u64, String)>> {
    let pages_max = events_max / PAGE_EVENTS as u64 + 1;
    let mut seen = Vec::new();
    let mut after = 0;
    for _ in 0..=pages_max {
        let page = run.answered("a page", log.page(after, PAGE_EVENTS).await)?;
        seen.extend(
            page.events
                .iter()
                .map(|logged| (logged.seq, logged.event.get().to_owned())),
        );
        if !page.has_more {
            return Some(seen);
        }
        assert!(page.next_cursor > after, "a page moves its cursor forward");
        after = page.next_cursor;
    }
    flag(
        &run.wrong,
        format!("handover: {THREAD} holds more than {events_max} events"),
    );
    None
}

async fn read(run: &Run, over: &OneLogOver, write: &Write, seen: &[(u64, String)]) -> Option<()> {
    let missing = match write {
        Write::Event { seq, body } => (!seen.iter().any(|(at, held)| at == seq && held == body))
            .then(|| format!("event {seq} {body}")),
        Write::Turn { id, finished } => {
            let record = run.answered("a turn read", over.turn(id).await)?;
            match record {
                Some(record) if !finished || record.state == TurnState::Completed => None,
                record => Some(format!("turn {id} (finished: {finished}) as {record:?}")),
            }
        }
        Write::State { id, payload } => {
            let Some(ServedStore::Legacy(mut store)) =
                run.answered("a served store", over.served_store().await)
            else {
                return None;
            };
            let stored = run.answered("a peek", store.peek(id).await)?;
            (stored.payload.as_deref() != Some(payload.as_str()))
                .then(|| format!("state {id} {payload} as {:?}", stored.payload))
        }
        Write::Cell { cell } => {
            let sink = run.answered("a sink", over.sink().await)?;
            match sink.load_cell(SESSION, *cell).await {
                Ok(Some(_)) => None,
                answer => Some(format!("cell {cell} as {answer:?}")),
            }
        }
    };
    if let Some(missing) = missing {
        flag(
            &run.wrong,
            format!("handover I2: an acknowledged write is not read back: {missing}"),
        );
    }
    Some(())
}

async fn read_back(run: &Run, process: &Process, events_max: u64) -> u64 {
    let Some(over) = opened(run, process, &run.policy).await else {
        return 0;
    };
    let Some(log) = over.legacy() else {
        flag(
            &run.wrong,
            "handover: a legacy thread holds no old writer".to_owned(),
        );
        return 0;
    };
    let Some(seen) = events(run, &log, events_max).await else {
        return 0;
    };
    let acked = run.ledger.read(|ledger| ledger.acked.clone());
    let mut checked = 0;
    for write in &acked {
        if read(run, &over, write, &seen).await.is_none() {
            return checked;
        }
        checked += 1;
    }
    checked
}

async fn moved(run: &Run, holder: &Process, other: &Process, plan: Plan) -> u64 {
    let Some(mut held) = opened(run, holder, &run.policy).await else {
        return 0;
    };
    appended(run, holder, &held, plan, "held").await;
    let effect = raw(&json!({ "turn": plan.turn, "phase": "moved" }));
    let mut reopens = 0;
    for stale_write in [false, true] {
        let Some(old) = held.legacy() else {
            return reopens;
        };
        let Some(written) = opened(run, other, &run.policy).await else {
            return reopens;
        };
        appended(run, other, &written, plan, "elsewhere").await;
        drop(written);
        if run.wrong.read(Option::is_some) {
            return reopens;
        }
        if stale_write {
            match old.effect(&plan.id(), effect.clone()).await {
                Err(StoreError::Fenced) => {}
                answer => {
                    flag(
                        &run.wrong,
                        format!(
                            "handover I2: a writer behind another process's write answered {:?}",
                            answer.map(drop)
                        ),
                    );
                    return reopens;
                }
            }
            if thread_scope_sim::serves(&old) {
                flag(
                    &run.wrong,
                    "handover I2: a writer the store fenced still serves".to_owned(),
                );
                return reopens;
            }
        }
        let Some(reopened) = opened(run, holder, &run.policy).await else {
            return reopens;
        };
        let Some(log) = reopened.legacy() else {
            return reopens;
        };
        if Arc::ptr_eq(&log, &old) {
            flag(
                &run.wrong,
                "handover I2: a reopen after another process's write shared the writer it moved past"
                    .to_owned(),
            );
            return reopens;
        }
        if let Err(error) = log.effect(&plan.id(), effect.clone()).await {
            flag(
                &run.wrong,
                format!("handover I2: a reopen after another process's write appended: {error}"),
            );
            return reopens;
        }
        reopens += 1;
        held = reopened;
    }
    reopens
}

fn stepped(
    world: &World,
    run: &Run,
    process: &Process,
    previous: Option<Previous>,
    plan: Plan,
) -> Option<Result<Option<Previous>, nanocode_platform::Elapsed>> {
    let step = handover(run, process, previous, plan);
    match plan.crash_ms {
        Some(crash_ms) => driven(
            world,
            "a handover with a crash",
            nanocode_platform::timeout(Duration::from_millis(crash_ms), step),
        ),
        None => driven(world, "a handover", async { Ok(step.await) }),
    }
}

fn delayed(rng: &mut Rng) -> Arc<Delayed> {
    Arc::new(Delayed {
        log: MemoryLog::new(),
        seed: rng.draw(),
        calls: AtomicU64::new(0),
        slow_until: Atom::new(None),
    })
}

pub(crate) fn run(rng: &mut Rng, world: &World, stats: &mut ThreadScopeStats) {
    let host = delayed(rng);
    let run = Run {
        wrong: Arc::clone(&world.wrong),
        ledger: Atom::default(),
        counts: Counts::default(),
        policy: Policy {
            host_call_bound: Some(Duration::from_millis(CALL_BOUND_MS)),
            ..Policy::default()
        },
        tight: Policy {
            host_call_bound: Some(Duration::from_millis(TIGHT_BOUND_MS)),
            ..Policy::default()
        },
    };
    let mut generation = 0;
    let mut current = process(world, &host, generation);
    let mut previous = None;
    let turns = rng.range(TURNS.start, TURNS.end);
    for turn in 0..turns {
        let plan = Plan::of(rng, turn, previous.is_none() && turn > 0);
        stats.handover_turns += 1;
        if plan.slow {
            host.slowed();
        }
        match stepped(world, &run, &current, previous.take(), plan) {
            None => return,
            Some(Ok(next)) => previous = next,
            Some(Err(_)) => {
                run.crashed();
                stats.handover_crashes += 1;
                generation += 1;
                current = process(world, &host, generation);
            }
        }
        if world.wrong.read(Option::is_some) {
            return;
        }
    }
    if let Some(last) = previous.take() {
        let issued = run.tick();
        let claimed = driven(world, "a last claim", last.over.claim());
        if claimed
            .and_then(|claimed| run.answered("a last claim", claimed))
            .is_some()
        {
            run.committed(&last.over, issued);
        }
    }
    drop(current);
    let events_max = run.counts.appended.load(Ordering::Relaxed) + LIFECYCLE_EVENTS * turns;
    let reader = process(world, &host, generation + 1);
    let checked = driven(world, "a read back", read_back(&run, &reader, events_max));
    stats.handover_acked += checked.unwrap_or(0);
    stats.handover_overlaps += run.counts.overlaps.load(Ordering::Relaxed);
    stats.handover_shared += run.counts.shared.load(Ordering::Relaxed);
    stats.handover_queued += run.counts.queued.load(Ordering::Relaxed);
    if world.wrong.read(Option::is_some) {
        return;
    }
    let elsewhere = delayed(rng);
    let holder = process(world, &elsewhere, generation + 2);
    let other = process(world, &elsewhere, generation + 3);
    let plan = Plan::of(rng, turns, false);
    let reopens = driven(
        world,
        "a reopen after another process's write",
        moved(&run, &holder, &other, plan),
    );
    stats.handover_moved += reopens.unwrap_or(0);
}
