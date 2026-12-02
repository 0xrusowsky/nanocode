use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode::{
    Agent, Claude, ClaudeClient, DurableAgentExt, PromptRequest,
    claude::{
        ClaudeToolReply, ClaudeTools, ToolDefinition, ToolResultContent,
        durability::{ClaudeExtract, ClaudeFold},
        transport::{HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport},
    },
    durability::DurableSession,
    session_host::{Submission, Submitted, TurnLog, TurnState},
};
use nanocode_durability_core::{DurableFold, StoreError, StoreFuture, fold_facts};
use nanocode_gatelog::{
    AtRisk, ChunkKey, ChunkSink, Codec, ENTRY_HEADER_MAX, Encoded, Entry, GATE_ENVELOPE_MAX,
    GateError, GateStore, Hash, Head, LiveSink, MemoryGates, Session, ThinkingRetention, Tip,
};
use nanocode_gates::{
    GateConfig, GateFacts, GateStateStore, Policy, Tools, UNKNOWN_OUTCOME, Window,
};
use nanocode_sync::Atom;
use nanocode_tool_host::effects::EffectClass;
use serde_json::{Value, json};

use super::{Invariant, Run, workload::Workload};
use crate::{
    executor::{Clock, Ended, Executor, Task},
    rng::Rng,
};

pub const COVERAGE: &[&str] = &[
    "runtime_crash_before_gate",
    "runtime_crash_after_gate",
    "runtime_unknown_outcome",
    "runtime_read_rerun",
    "runtime_reply_kept",
];

const SCOPE: &str = "write-set-runtime";
const SESSION: &str = "0190f5a2-7c1e-7000-8000-0000005a7e53";
const MODEL: &str = "claude-haiku-5-5";
const TOOL: &str = "act";
const DONE: &str = "done";
const TURNS: (u64, u64) = (2, 5);
const ROUNDS: u64 = 3;
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(60);
const EPOCH_LIMIT: Duration = Duration::from_secs(600);

type Bodies = Vec<(u64, u64, String)>;

#[derive(Default)]
struct Shared {
    rounds: Vec<u64>,
    turn: AtomicU64,
    bodies: Atom<Bodies>,
    runs: Atom<BTreeMap<(u64, u64), u64>>,
    published: Atom<BTreeSet<u64>>,
}

impl Shared {
    fn before(&self, turn: u64) -> u64 {
        self.rounds
            .iter()
            .take(usize::try_from(turn).unwrap_or(usize::MAX))
            .sum()
    }

    fn rounds_of(&self, turn: u64) -> u64 {
        usize::try_from(turn)
            .ok()
            .and_then(|turn| self.rounds.get(turn))
            .copied()
            .unwrap_or_default()
    }
}

fn prompt(turn: u64) -> String {
    format!("turn {turn}: act on the world")
}

fn request_id(turn: u64) -> String {
    format!("write-set-turn-{turn}")
}

fn results(body: &Value) -> u64 {
    body["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|block| block["type"] == "tool_result")
        .count() as u64
}

struct Wire(Arc<Shared>);

impl HttpTransport for Wire {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            let text = String::from_utf8_lossy(request.body.as_bytes()).into_owned();
            let body: Value = serde_json::from_str(&text).expect("Claude sends a JSON request");
            let shared = &self.0;
            let turn = shared.turn.load(Ordering::Acquire);
            let answered = results(&body).saturating_sub(shared.before(turn));
            shared
                .bodies
                .update(|bodies| bodies.push((turn, answered, text.clone())));
            let message = format!("msg_{turn}_{answered}");
            let sse = if answered < shared.rounds_of(turn) {
                let input = json!({"turn": turn, "round": answered}).to_string();
                crate::server::events(
                    MODEL,
                    &message,
                    &json!({"type": "tool_use", "id": format!("toolu_{turn}_{answered}"), "name": TOOL, "input": {}}),
                    Some(json!({"type": "input_json_delta", "partial_json": input})),
                    "tool_use",
                )
            } else {
                crate::server::events(
                    MODEL,
                    &message,
                    &json!({"type": "text", "text": ""}),
                    Some(json!({"type": "text_delta", "text": DONE})),
                    "end_turn",
                )
            };
            Ok(HttpResponse::new(
                nanocode_http::types::StatusCode::OK,
                crate::memory::event_stream(),
                Box::pin(nanocode_sync::stream::once(async { Ok(sse.into_bytes()) })),
            ))
        })
    }
}

struct Effects(EffectClass);

impl Tools for Effects {
    fn effect(&self, _tool: &str) -> EffectClass {
        self.0
    }
}

#[derive(Clone, Copy)]
enum Crash {
    Never,
    Before(u64),
    After(u64),
}

struct CrashGates {
    inner: Arc<MemoryGates>,
    crash: Crash,
    appends: AtomicU64,
}

impl CrashGates {
    fn new(inner: Arc<MemoryGates>, crash: Crash) -> Arc<Self> {
        Arc::new(Self {
            inner,
            crash,
            appends: AtomicU64::new(0),
        })
    }
}

impl GateStore for CrashGates {
    fn claim<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Head, StoreError>> {
        self.inner.claim(session)
    }

    fn tip<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Option<Tip>, StoreError>> {
        self.inner.tip(session)
    }

    fn append<'a>(
        &'a self,
        session: &'a Session,
        head: Head,
        gate: &'a Encoded,
    ) -> StoreFuture<'a, Result<Head, GateError>> {
        Box::pin(async move {
            let op = self.appends.fetch_add(1, Ordering::AcqRel);
            match self.crash {
                Crash::Before(at) if at == op => std::future::pending().await,
                Crash::After(at) if at == op => {
                    drop(self.inner.append(session, head, gate).await);
                    std::future::pending().await
                }
                Crash::Never | Crash::Before(_) | Crash::After(_) => {
                    self.inner.append(session, head, gate).await
                }
            }
        })
    }

    fn live<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Head, StoreError>> {
        self.inner.live(session, sink)
    }

    fn chunks<'a>(
        &'a self,
        session: &'a Session,
        keys: &'a [ChunkKey],
        sink: &'a mut dyn ChunkSink,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.inner.chunks(session, keys, sink)
    }

    fn template<'a>(
        &'a self,
        digest: &'a Hash,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        self.inner.template(digest)
    }

    fn put_template<'a>(
        &'a self,
        digest: &'a Hash,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.inner.put_template(digest, body)
    }
}

fn config(store: Arc<dyn GateStore + Send + Sync>, effect: EffectClass) -> GateConfig {
    GateConfig {
        store,
        policy: Policy {
            codec: Codec::Plain,
            at_risk: AtRisk { max: None },
            seen: Window::Turns(TURNS.1),
            thinking: ThinkingRetention::Session,
        },
        extract: Arc::new(ClaudeExtract::new(vec![TOOL.to_owned()])),
        tools: Arc::new(Effects(effect)),
        workspace: None,
    }
}

fn catalog(shared: Arc<Shared>) -> ClaudeTools {
    let definition = ToolDefinition {
        name: TOOL.into(),
        description: "act on the world".into(),
        input_schema: json!({"type": "object"}).into(),
        strict: None,
        defer_loading: false,
        cache_control: None,
    };
    ClaudeTools::new().tool_with_context(definition, move |input: Value, _| {
        let shared = Arc::clone(&shared);
        async move {
            let field = |key: &str| input.get(key).and_then(Value::as_u64).unwrap_or(u64::MAX);
            let key = (field("turn"), field("round"));
            shared
                .runs
                .update(|runs| *runs.entry(key).or_default() += 1);
            Ok(ClaudeToolReply::success(ToolResultContent::Text(format!(
                "ran {}.{}",
                key.0, key.1
            ))))
        }
    })
}

fn submission(turn: u64) -> Submission {
    Submission {
        request_id: request_id(turn),
        prompt: nanocode::backend::Prompt::new(prompt(turn)),
        hand: None,
        metadata: crate::threadscope::raw(&json!({})),
    }
}

async fn session(
    store: Arc<CrashGates>,
    shared: Arc<Shared>,
    effect: EffectClass,
    meter: Option<&RefCell<Vec<u64>>>,
) -> Result<BTreeMap<u64, TurnState>, String> {
    let facts = Arc::new(GateFacts::new(config(
        Arc::clone(&store) as Arc<dyn GateStore + Send + Sync>,
        effect,
    )));
    let state = DurableSession::open(GateStateStore::new(Arc::clone(&facts)), SESSION)
        .await
        .map_err(|error| format!("open the session: {error}"))?;
    let client = ClaudeClient::messages_api(
        "http://model.sim/v1",
        "sk-sim",
        RESPONSE_TIMEOUT,
        RESPONSE_TIMEOUT,
    )
    .map_err(|error| error.to_string())?
    .with_transport(Wire(Arc::clone(&shared)));
    let tools = Arc::clone(&shared);
    let (agent, _): (Agent, _) = Claude::builder(client, MODEL)
        .session_id(SESSION)
        .tools_factory(move |_| Ok(catalog(Arc::clone(&tools))))
        .durability(state)
        .await
        .map_err(|error| format!("durability: {error}"))?
        .build()
        .map_err(|error| format!("build: {error}"))?;
    let log = nanocode_agent::GateLog::open(facts.log(SESSION), SESSION)
        .await
        .map_err(|error| format!("open the gate log: {error}"))?;
    let mut existing = BTreeMap::new();
    for turn in 0..shared.rounds.len() as u64 {
        let before = store.inner.meter().appends;
        shared.turn.store(turn, Ordering::Release);
        let id = request_id(turn);
        match log.submit(&submission(turn)).await {
            Ok(Submitted::Accepted { .. }) => {}
            Ok(Submitted::Existing(record)) => {
                existing.insert(turn, record.state);
                if record.state.is_terminal() {
                    continue;
                }
            }
            answer => return Err(format!("submit turn {turn}: {answer:?}")),
        }
        log.start(&id)
            .await
            .map_err(|error| format!("start turn {turn}: {error}"))?;
        let text = agent
            .prompt(PromptRequest::new(prompt(turn)).request_id(&id))
            .await
            .map_err(|error| format!("prompt turn {turn}: {error}"))?
            .result()
            .await
            .map(|result| result.final_message().to_owned())
            .map_err(|error| format!("turn {turn} result: {error}"))?;
        if text != DONE {
            return Err(format!("turn {turn} answered {text:?}"));
        }
        match log
            .finish(&id, TurnState::Completed, &serde_json::Map::new())
            .await
        {
            Ok(Some(_)) => {}
            answer => return Err(format!("finish turn {turn}: {answer:?}")),
        }
        shared.published.update(|published| published.insert(turn));
        if let Some(meter) = meter {
            meter
                .borrow_mut()
                .push(store.inner.meter().appends - before);
        }
    }
    Ok(existing)
}

fn epoch<T>(
    seed: u64,
    clock: &Arc<Clock>,
    work: impl Future<Output = Result<T, String>>,
) -> (Ended, Option<Result<T, String>>) {
    let result = RefCell::new(None);
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, SCOPE));
    let task: Task<'_> = Box::pin(async {
        result.replace(Some(work.await));
    });
    let limit = u64::try_from(EPOCH_LIMIT.as_nanos()).expect("the deadline fits in u64");
    let ended = executor.run(vec![task], Some(clock.now_ns() + limit));
    while !crate::host::spawned().is_empty() {}
    (ended, result.into_inner())
}

async fn refolded(gates: &MemoryGates, effect: EffectClass) -> Result<Option<Vec<u8>>, String> {
    let facts = GateFacts::new(config(Arc::new(gates.copied()), effect));
    let folded = fold_facts::<ClaudeFold>(&*facts.log(SESSION))
        .await
        .map_err(|error| format!("refold the gate log: {error}"))?;
    if folded.seq() == 0 {
        return Ok(None);
    }
    folded
        .state()
        .request()
        .map(Some)
        .map_err(|error| format!("render the refolded gate log: {error}"))
}

#[derive(Default)]
struct Collected {
    gates: Vec<Vec<u8>>,
}

impl LiveSink for Collected {
    fn head(&mut self, _head: Head) -> Result<(), StoreError> {
        Ok(())
    }

    fn gate(&mut self, _seq: u64, record: &[u8]) -> Result<(), StoreError> {
        self.gates.push(record.to_vec());
        Ok(())
    }
}

async fn collected(gates: &MemoryGates) -> Result<Vec<Vec<u8>>, String> {
    let mut collected = Collected::default();
    gates
        .live(&Session::new(SESSION), &mut collected)
        .await
        .map_err(|error| format!("read the gate log: {error}"))?;
    Ok(collected.gates)
}

fn first_difference(left: &[u8], right: &[u8]) -> usize {
    left.iter()
        .zip(right)
        .take_while(|(left, right)| left == right)
        .count()
}

fn around(text: &[u8], at: usize) -> String {
    String::from_utf8_lossy(&text[at.saturating_sub(80)..(at + 80).min(text.len())]).into_owned()
}

fn d6(run: &mut Run, gates: &[Vec<u8>]) {
    let key = Session::new(SESSION).key();
    for record in gates {
        run.checked(Invariant::D6);
        let decoded = match nanocode_gatelog::decode(key, record) {
            Ok(decoded) => decoded,
            Err(error) => {
                run.fail(
                    Invariant::D6,
                    format!("runtime: a gate does not decode: {error}"),
                );
                continue;
            }
        };
        let payload: usize = decoded.entries.iter().map(Entry::payload_len).sum();
        let allowance = payload + GATE_ENVELOPE_MAX + ENTRY_HEADER_MAX * decoded.entries.len();
        if record.len() > allowance {
            run.fail(
                Invariant::D6,
                format!(
                    "runtime: gate {} holds {} bytes for {payload} bytes of entries in {} entries",
                    decoded.header.seq,
                    record.len(),
                    decoded.entries.len()
                ),
            );
        }
    }
}

fn finished<T>(what: &str, outcome: (Ended, Option<Result<T, String>>)) -> Result<T, String> {
    match outcome {
        (Ended::Finished, Some(Ok(value))) => Ok(value),
        (ended, Some(Err(error))) => Err(format!("{what} ended {ended:?}: {error}")),
        (ended, Some(Ok(_))) => Err(format!("{what} answered but ended {ended:?}")),
        (ended, None) => Err(format!("{what} ended {ended:?} with no answer")),
    }
}

struct Plan {
    turns: u64,
    rounds: Vec<u64>,
    external: bool,
    effect: EffectClass,
}

impl Plan {
    fn shared(&self) -> Arc<Shared> {
        Arc::new(Shared {
            rounds: self.rounds.clone(),
            ..Shared::default()
        })
    }
}

fn reference(run: &mut Run, plan: &Plan, clock: &Arc<Clock>) -> Result<(u64, Bodies), String> {
    let seed = run.seed;
    let shared = plan.shared();
    let live = CrashGates::new(Arc::new(MemoryGates::new()), Crash::Never);
    let per_turn = RefCell::new(Vec::new());
    finished(
        "the crash-free run",
        crate::host::entered(seed, clock, || {
            epoch(
                seed,
                clock,
                session(
                    Arc::clone(&live),
                    Arc::clone(&shared),
                    plan.effect,
                    Some(&per_turn),
                ),
            )
        }),
    )?;
    for (turn, commits) in per_turn.into_inner().into_iter().enumerate() {
        run.checked(Invariant::D7);
        let batches = if plan.external { plan.rounds[turn] } else { 0 };
        if commits != batches + 1 {
            run.fail(
                Invariant::D7,
                format!(
                    "runtime: crash-free turn {turn} committed {commits} gates for {batches} side-effecting batches"
                ),
            );
        }
    }
    let gates = finished(
        "reading the gate log",
        crate::host::entered(seed, clock, || epoch(seed, clock, collected(&live.inner))),
    )?;
    d6(run, &gates);
    Ok((
        live.appends.load(Ordering::Acquire),
        shared.bodies.read(Clone::clone),
    ))
}

fn judge_replies(
    run: &mut Run,
    published: &BTreeSet<u64>,
    existing: &BTreeMap<u64, TurnState>,
    resumed: &[(u64, u64, String)],
) {
    for turn in published {
        run.checked(Invariant::D1);
        run.cover("runtime_reply_kept");
        if existing.get(turn) != Some(&TurnState::Completed) {
            run.fail(
                Invariant::D1,
                format!(
                    "runtime: turn {turn}'s reply was published before the crash, yet the reopened log holds it as {:?}",
                    existing.get(turn)
                ),
            );
        }
        if resumed.iter().any(|(at, _, _)| at == turn) {
            run.fail(
                Invariant::D1,
                format!(
                    "runtime: turn {turn}'s reply was published before the crash, yet the reopened session asked the model again"
                ),
            );
        }
    }
}

fn judge_effects(run: &mut Run, plan: &Plan, runs: &BTreeMap<(u64, u64), u64>, last: &str) -> bool {
    let mut unknown = false;
    for (&(turn, round), &count) in runs {
        if !plan.external {
            if count > 1 {
                run.cover("runtime_read_rerun");
            }
            continue;
        }
        run.checked(Invariant::D3);
        if count > 1 {
            run.fail(
                Invariant::D3,
                format!("runtime: external call {turn}.{round} ran {count} times"),
            );
        }
    }
    if !plan.external {
        return false;
    }
    if last.contains(UNKNOWN_OUTCOME) {
        unknown = true;
        run.cover("runtime_unknown_outcome");
    }
    for turn in 0..plan.turns {
        let rounds = plan.rounds[usize::try_from(turn).unwrap_or(usize::MAX)];
        for round in 0..rounds {
            let ran = runs.contains_key(&(turn, round));
            let own = last.contains(&format!("ran {turn}.{round}"));
            if !ran || own {
                continue;
            }
            run.checked(Invariant::D3);
            if !last.contains(UNKNOWN_OUTCOME) {
                run.fail(
                    Invariant::D3,
                    format!(
                        "runtime: external call {turn}.{round} ran, its result was lost, and the model never saw an unknown outcome"
                    ),
                );
            }
        }
    }
    unknown
}

fn judge_render(
    run: &mut Run,
    expected: Option<&[u8]>,
    resumed: &[(u64, u64, String)],
    live: &Bodies,
    unknown: bool,
) {
    if let (Some(expected), Some((turn, _, first))) = (expected, resumed.first())
        && String::from_utf8_lossy(expected).contains(&prompt(*turn))
    {
        run.checked(Invariant::D5);
        if expected != first.as_bytes() {
            let at = first_difference(expected, first.as_bytes());
            run.fail(
                Invariant::D5,
                format!(
                    "runtime: the first request after the crash differs from the refolded gate log at byte {at}: refolded {:?} sent {:?}",
                    around(expected, at),
                    around(first.as_bytes(), at)
                ),
            );
        }
    }
    if unknown {
        return;
    }
    let live: BTreeMap<(u64, u64), &String> = live
        .iter()
        .map(|(turn, answered, body)| ((*turn, *answered), body))
        .collect();
    for (turn, answered, body) in resumed {
        let Some(live) = live.get(&(*turn, *answered)) else {
            continue;
        };
        run.checked(Invariant::D5);
        if *live != body {
            let at = first_difference(live.as_bytes(), body.as_bytes());
            run.fail(
                Invariant::D5,
                format!(
                    "runtime: turn {turn} call {answered} sent other bytes after the crash than live, from byte {at}: live {:?} resumed {:?}",
                    around(live.as_bytes(), at),
                    around(body.as_bytes(), at)
                ),
            );
        }
    }
}

fn scenario(run: &mut Run) -> Result<(), String> {
    let turns = run.rng.range(TURNS.0, TURNS.1);
    let rounds: Vec<u64> = (0..turns).map(|_| run.rng.below(ROUNDS)).collect();
    let external = run.rng.below(2) == 0;
    let plan = Plan {
        turns,
        rounds,
        external,
        effect: if external {
            EffectClass::External
        } else {
            EffectClass::None
        },
    };
    let clock = Clock::new();
    let seed = run.seed;
    let (total, live) = reference(run, &plan, &clock)?;
    let at = run.rng.below(total);
    let after = run.rng.below(2) == 0;
    run.cover(if after {
        "runtime_crash_after_gate"
    } else {
        "runtime_crash_before_gate"
    });
    let memory = Arc::new(MemoryGates::new());
    let crashing = CrashGates::new(
        Arc::clone(&memory),
        if after {
            Crash::After(at)
        } else {
            Crash::Before(at)
        },
    );
    let shared = plan.shared();
    let first = crate::host::entered(seed, &clock, || {
        epoch(
            seed,
            &clock,
            session(crashing, Arc::clone(&shared), plan.effect, None),
        )
    });
    if !matches!(first, (Ended::Crashed | Ended::Stuck, None)) {
        return Err(format!(
            "the run never crashed at gate append {at}: it ended {:?}",
            first.0
        ));
    }
    let published = shared.published.read(Clone::clone);
    let sent = shared.bodies.read(Vec::len);
    let expected = finished(
        "the refold",
        crate::host::entered(seed, &clock, || {
            epoch(seed, &clock, refolded(&memory, plan.effect))
        }),
    )?;
    let reads = memory.reads();
    let reopened = CrashGates::new(Arc::clone(&memory), Crash::Never);
    let existing = finished(
        &format!(
            "the reopened run (crash {} gate append {at} of {total}, rounds {:?}, external {external})",
            if after { "after" } else { "before" },
            plan.rounds
        ),
        crate::host::entered(seed, &clock, || {
            epoch(
                seed,
                &clock,
                session(reopened, Arc::clone(&shared), plan.effect, None),
            )
        }),
    )?;
    let bodies = shared.bodies.read(Clone::clone);
    let resumed = &bodies[sent..];
    judge_replies(run, &published, &existing, resumed);
    let last = &bodies.last().ok_or("no model request")?.2;
    for turn in 0..turns {
        run.checked(Invariant::D2);
        let held = last.matches(&prompt(turn)).count();
        if held != 1 {
            run.fail(
                Invariant::D2,
                format!("runtime: the last request holds turn {turn}'s prompt {held} times"),
            );
        }
    }
    let runs = shared.runs.read(Clone::clone);
    let unknown = judge_effects(run, &plan, &runs, last);
    judge_render(run, expected.as_deref(), resumed, &live, unknown);
    let read = memory.reads().gate_bytes - reads.gate_bytes;
    let stored = memory.meter().gate_bytes;
    run.checked(Invariant::D8);
    if read > stored {
        run.fail(
            Invariant::D8,
            format!("runtime: the reopen read {read} gate bytes of a {stored} byte log"),
        );
    }
    run.count("runtime_turns", turns);
    run.count("runtime_appends", total);
    run.count("runtime_requests", bodies.len() as u64);
    run.mix(last.as_bytes());
    Ok(())
}

pub fn drive(run: &mut Run, _workload: &Workload) {
    if let Err(error) = scenario(run) {
        run.fail(Invariant::D1, format!("runtime: {error}"));
    }
}
