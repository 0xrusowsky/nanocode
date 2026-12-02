use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode_durability_core::{
    BlockRef, EffectResult, Fact, FactLog, Input, Intent, IntentTarget, Marker, ModelOut, Outcome,
    StoreError, StoreFuture, StoredFact, TurnStatus, Value,
};
use nanocode_gatelog::{
    AtRisk, Block, ChunkKey, ChunkSink, Codec, Content, Encoded, Entry, GateError, GateStore, Hash,
    Head, InputClass, LiveSink, MemoryGates, Session, ThinkingRetention, Tip,
};
use nanocode_gates::{Extract, GateConfig, GateFacts, Messages, Policy, Tools, Window};
use nanocode_subagents::facts::{self, Calls, ChildOf, Recovered, SEND, SPAWN, Tree, Use};
use nanocode_subagents::sim::Mutation as Crate;
use nanocode_tool_host::effects::{EffectClass, Recovered as Recovery};
use nanocode_tool_host::embedded::HostFuture;
use serde_json::{json, value::RawValue};

use super::{Invariant, Run, workload::Workload};
use crate::{
    executor::{Clock, Ended, Executor, Task},
    rng::Rng,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {
    MessageUnkeyed,
    SpawnUnprobed,
    TreeFromResults,
}

pub const ALL: [Mutation; 3] = [
    Mutation::MessageUnkeyed,
    Mutation::SpawnUnprobed,
    Mutation::TreeFromResults,
];

impl Mutation {
    pub const fn name(self) -> &'static str {
        match self {
            Self::MessageUnkeyed => "subagents_message_unkeyed",
            Self::SpawnUnprobed => "subagents_spawn_unprobed",
            Self::TreeFromResults => "subagents_tree_from_results",
        }
    }

    pub const fn target(self) -> Invariant {
        match self {
            Self::MessageUnkeyed => Invariant::D3,
            Self::SpawnUnprobed => Invariant::D3,
            Self::TreeFromResults => Invariant::D1,
        }
    }

    const fn crate_mutation(self) -> Crate {
        match self {
            Self::MessageUnkeyed => Crate::FactsMessageUnkeyed,
            Self::SpawnUnprobed => Crate::FactsSpawnUnprobed,
            Self::TreeFromResults => Crate::FactsTreeFromResults,
        }
    }
}

pub const COVERAGE: &[&str] = &[
    "subagents_crash_before_gate",
    "subagents_crash_after_gate",
    "subagents_spawn_started",
    "subagents_spawn_redispatched",
    "subagents_child_restarted",
    "subagents_child_resumed",
    "subagents_send_delivered",
    "subagents_send_redelivered",
    "subagents_nested",
];

const SCOPE: &str = "write-set-subagents";
const ROOT: &str = "0190f5a2-7c1e-7000-8000-00000005ab7e";
const ROOT_TURN: &str = "root-turn";
const CHILDREN: (u64, u64) = (1, 3);
const SENDS: (u64, u64) = (0, 3);
const SYNC_PPM: u64 = 500_000;
const NESTED_PPM: u64 = 500_000;
const LATE_PPM: u64 = 500_000;
const SEEN_TURNS: u64 = 8;
const EPOCH_LIMIT: Duration = Duration::from_secs(600);

type Local<'a> = Pin<Box<dyn Future<Output = Result<(), String>> + 'a>>;

#[derive(Clone)]
struct Agent {
    state: String,
    parent: String,
    call: String,
    id: u64,
    sync: bool,
    late: bool,
    spawns: Vec<usize>,
}

#[derive(Clone)]
struct Send {
    call: String,
    to: usize,
    sync: bool,
}

#[derive(Clone)]
struct Plan {
    agents: Vec<Agent>,
    roots: Vec<usize>,
    sends: Vec<Send>,
}

fn plan(rng: &mut Rng) -> Plan {
    let mut agents = Vec::new();
    let mut roots = Vec::new();
    for at in 0..rng.range(CHILDREN.0, CHILDREN.1) {
        let call = format!("spawn-{at}");
        roots.push(agents.len());
        agents.push(Agent {
            state: facts::child_state(ROOT, &call),
            parent: ROOT.to_owned(),
            call,
            id: agents.len() as u64 + 1,
            sync: rng.chance(SYNC_PPM),
            late: rng.chance(LATE_PPM),
            spawns: Vec::new(),
        });
    }
    if rng.chance(NESTED_PPM) {
        let parent = agents[0].state.clone();
        let call = "nested-0".to_owned();
        let at = agents.len();
        agents.push(Agent {
            state: facts::child_state(&parent, &call),
            parent,
            call,
            id: at as u64 + 1,
            sync: rng.chance(SYNC_PPM),
            late: false,
            spawns: Vec::new(),
        });
        agents[0].spawns.push(at);
    }
    let sends = (0..rng.range(SENDS.0, SENDS.1))
        .map(|at| Send {
            call: format!("send-{at}"),
            to: roots[rng.pick(roots.len())],
            sync: rng.chance(SYNC_PPM),
        })
        .collect();
    Plan {
        agents,
        roots,
        sends,
    }
}

struct Effects;

impl Tools for Effects {
    fn effect(&self, _tool: &str) -> EffectClass {
        EffectClass::External
    }

    fn recover<'a>(
        &'a self,
        _tool: &'a str,
        _key: &'a nanocode_gatelog::Key,
    ) -> HostFuture<'a, Result<Recovery, String>> {
        Box::pin(async { Ok(Recovery::NotDispatched) })
    }
}

struct Uses(Messages);

impl Calls for Uses {
    fn uses(&self, response: &RawValue) -> Result<Vec<Use>, String> {
        let blocks = self.0.blocks(response)?.blocks;
        Ok((0..blocks.len())
            .filter_map(|at| {
                let Block::ToolUse { id, input, .. } = &blocks[at] else {
                    return None;
                };
                let intended = self.0.intended(&blocks, at)?;
                Some(Use {
                    id: id.clone(),
                    tool: intended.tool,
                    input: input.clone(),
                })
            })
            .collect())
    }

    fn bytes(&self, output: &RawValue) -> Result<Vec<u8>, String> {
        self.0.result(output).map(|(_, bytes)| bytes)
    }
}

fn table() -> Vec<String> {
    vec![SPAWN.to_owned(), SEND.to_owned()]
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

fn gate_facts(store: Arc<CrashGates>) -> GateFacts {
    GateFacts::new(GateConfig {
        store,
        policy: Policy {
            codec: Codec::Plain,
            at_risk: AtRisk { max: None },
            seen: Window::Turns(SEEN_TURNS),
            thinking: ThinkingRetention::Session,
        },
        extract: Arc::new(Messages::new(table())),
        tools: Arc::new(Effects),
        workspace: None,
    })
}

enum Later {
    Start(usize),
    Message(usize, String),
}

#[derive(Default)]
struct World {
    starts: BTreeMap<String, u64>,
    deliveries: BTreeMap<(String, String), u64>,
    later: Vec<Later>,
    last: Vec<Later>,
    covered: BTreeSet<&'static str>,
}

struct Ctx<'a> {
    facts: GateFacts,
    plan: &'a Plan,
    tree: Option<Tree>,
    world: RefCell<World>,
}

fn raw(value: &serde_json::Value) -> Result<Box<RawValue>, String> {
    serde_json::value::to_raw_value(value).map_err(|error| error.to_string())
}

fn stored(input: Input<Box<RawValue>>) -> StoredFact {
    Fact::Input(Input {
        turn: input.turn,
        kind: input.kind,
        value: Value::Inline(input.value),
        metadata: Value::Inline(input.metadata),
        hand: input.hand,
        first: input.first,
    })
}

async fn put(log: &dyn FactLog, last: u64, fact: StoredFact) -> Result<u64, String> {
    log.append(last, Box::new(move |_unseen, sink| sink.append(fact)))
        .await
        .map_err(|error| format!("append: {error}"))
}

#[derive(Default)]
struct Done {
    uses: BTreeSet<String>,
    results: BTreeSet<String>,
    inputs: BTreeSet<String>,
    open: Vec<String>,
    finished: BTreeSet<String>,
}

impl Ctx<'_> {
    async fn append(&self, state: &str, fact: StoredFact) -> Result<u64, String> {
        let log = self.facts.log(state);
        put(&*log, log.last(), fact)
            .await
            .map_err(|error| format!("{state}: {error}"))
    }

    async fn done(&self, state: &str) -> Result<Done, String> {
        if self.tree.is_none() {
            return Ok(Done::default());
        }
        let replay = self
            .facts
            .log(state)
            .replay()
            .await
            .map_err(|error| format!("replay {state}: {error}"))?;
        let uses = Uses(Messages::new(table()));
        let mut done = Done::default();
        for (_, fact) in &replay.facts {
            match fact {
                Fact::Input(input) => {
                    done.inputs.insert(input.turn.clone());
                    done.open.push(input.turn.clone());
                }
                Fact::ModelOut(ModelOut {
                    response: Value::Inline(response),
                    ..
                }) => done
                    .uses
                    .extend(uses.uses(response)?.into_iter().map(|call| call.id)),
                Fact::EffectResult(result) => {
                    done.results.insert(result.call_id.clone());
                }
                Fact::Marker(Marker::Status {
                    status: TurnStatus::Finished { .. },
                    ..
                }) => done.finished.extend(done.open.drain(..)),
                _ => {}
            }
        }
        Ok(done)
    }

    fn cover(&self, point: &'static str) {
        self.world.borrow_mut().covered.insert(point);
    }

    fn recovered(&self, parent: &str, tool: &str, call: &str) -> Option<Recovered> {
        self.tree
            .as_ref()
            .and_then(|tree| facts::recovered(tree, parent, tool, call))
    }

    async fn reply(&self, state: &str, turn: &str, done: &Done) -> Result<(), String> {
        if done.finished.contains(turn) {
            return Ok(());
        }
        let text = json!({"role": "assistant", "content": [{"type": "text", "text": format!("{turn} done")}]});
        self.append(
            state,
            Fact::ModelOut(ModelOut {
                turn: turn.to_owned(),
                response: Value::Inline(raw(&text)?),
                content: None,
            }),
        )
        .await?;
        let last = self.facts.log(state).last();
        self.append(
            state,
            Fact::Marker(Marker::Status {
                turn: turn.to_owned(),
                status: TurnStatus::Finished {
                    last,
                    outcome: Outcome::Completed,
                    result: raw(&json!("done"))?,
                },
            }),
        )
        .await?;
        Ok(())
    }

    fn of(&self, at: usize) -> ChildOf {
        let agent = &self.plan.agents[at];
        ChildOf {
            agent_id: nanocode_subagents::AgentId::new(agent.id),
            parent: agent.parent.clone(),
            call: agent.call.clone(),
        }
    }

    async fn start(&self, at: usize) -> Result<(), String> {
        let agent = &self.plan.agents[at];
        *self
            .world
            .borrow_mut()
            .starts
            .entry(agent.state.clone())
            .or_default() += 1;
        let prompt = raw(&json!(format!("task {}", agent.id)))?;
        let input = facts::started(&self.of(at), prompt).map_err(|error| error.to_string())?;
        self.append(&agent.state, stored(input)).await?;
        if agent.sync {
            self.run_start(at, &Done::default()).await
        } else {
            let mut world = self.world.borrow_mut();
            if agent.late && agent.parent == ROOT {
                world.last.push(Later::Start(at));
            } else {
                world.later.push(Later::Start(at));
            }
            Ok(())
        }
    }

    fn run_start<'a>(&'a self, at: usize, done: &'a Done) -> Local<'a> {
        Box::pin(async move {
            let agent = &self.plan.agents[at];
            self.spawns(&agent.state, &agent.call, &agent.spawns, done)
                .await?;
            self.reply(&agent.state, &agent.call, done).await
        })
    }

    async fn deliver(&self, send: &Send, from: &str) -> Result<(), String> {
        let to = &self.plan.agents[send.to].state;
        *self
            .world
            .borrow_mut()
            .deliveries
            .entry((to.clone(), send.call.clone()))
            .or_default() += 1;
        let prompt = raw(&json!(format!("message {}", send.call)))?;
        let input = facts::delivered(from, &send.call, &send.call, prompt)
            .map_err(|error| error.to_string())?;
        self.append(to, stored(input)).await?;
        let mut world = self.world.borrow_mut();
        if world
            .later
            .iter()
            .chain(&world.last)
            .any(|later| matches!(later, Later::Start(at) if *at == send.to))
        {
            return Ok(());
        }
        let queued = world
            .later
            .iter()
            .position(|later| matches!(later, Later::Message(at, _) if *at == send.to));
        if send.sync {
            if let Some(queued) = queued {
                world.later.remove(queued);
            }
            drop(world);
            self.reply(to, &send.call, &Done::default()).await
        } else {
            if queued.is_none() {
                world.later.push(Later::Message(send.to, send.call.clone()));
            }
            Ok(())
        }
    }

    async fn drain(&self) -> Result<(), String> {
        loop {
            let later = std::mem::take(&mut self.world.borrow_mut().later);
            if later.is_empty() {
                return Ok(());
            }
            for later in later {
                match later {
                    Later::Start(at) => self.run_start(at, &Done::default()).await?,
                    Later::Message(to, turn) => {
                        self.reply(&self.plan.agents[to].state, &turn, &Done::default())
                            .await?;
                    }
                }
            }
        }
    }

    async fn uses(
        &self,
        state: &str,
        turn: &str,
        calls: &[(String, &str, serde_json::Value)],
        done: &Done,
    ) -> Result<(), String> {
        if calls.is_empty() || calls.iter().all(|(id, _, _)| done.uses.contains(id)) {
            return Ok(());
        }
        let content: Vec<serde_json::Value> = calls
            .iter()
            .map(|(id, tool, input)| json!({"type": "tool_use", "id": id, "name": tool, "input": input}))
            .collect();
        let seq = self
            .append(
                state,
                Fact::ModelOut(ModelOut {
                    turn: turn.to_owned(),
                    response: Value::Inline(raw(
                        &json!({"role": "assistant", "content": content}),
                    )?),
                    content: None,
                }),
            )
            .await?;
        for (block, (id, tool, _)) in calls.iter().enumerate() {
            self.append(
                state,
                Fact::Intent(Intent {
                    turn: Some(turn.to_owned()),
                    call_id: id.clone(),
                    tool: (*tool).to_owned(),
                    target: IntentTarget::ToolUse(BlockRef {
                        model_out: seq,
                        block: u32::try_from(block).map_err(|error| error.to_string())?,
                    }),
                }),
            )
            .await?;
        }
        Ok(())
    }

    async fn result(
        &self,
        state: &str,
        call: &str,
        output: serde_json::Value,
    ) -> Result<(), String> {
        self.append(
            state,
            Fact::EffectResult(EffectResult {
                call_id: call.to_owned(),
                output: Value::Inline(raw(&output)?),
            }),
        )
        .await
        .map(drop)
    }

    async fn spawns(
        &self,
        state: &str,
        turn: &str,
        children: &[usize],
        done: &Done,
    ) -> Result<(), String> {
        let calls: Vec<(String, &str, serde_json::Value)> = children
            .iter()
            .map(|&at| {
                let agent = &self.plan.agents[at];
                (agent.call.clone(), SPAWN, json!({"role": format!("role {}", agent.id), "task": format!("task {}", agent.id)}))
            })
            .collect();
        self.uses(state, turn, &calls, done).await?;
        for &at in children {
            let agent = &self.plan.agents[at];
            if done.results.contains(&agent.call) {
                continue;
            }
            match self.recovered(state, SPAWN, &agent.call) {
                Some(Recovered::Started(_)) => self.cover("subagents_spawn_started"),
                Some(Recovered::NotDispatched) => {
                    self.cover("subagents_spawn_redispatched");
                    self.start(at).await?;
                }
                Some(Recovered::Delivered) => {
                    return Err(format!("a spawn of {} recovered as a delivery", agent.call));
                }
                None => self.start(at).await?,
            }
            self.result(
                state,
                &agent.call,
                json!({"agent_id": agent.id, "role": format!("role {}", agent.id), "status": {"state": "running"}}),
            )
            .await?;
        }
        self.drain().await
    }

    async fn sends(&self, done: &Done) -> Result<(), String> {
        let calls: Vec<(String, &str, serde_json::Value)> = self
            .plan
            .sends
            .iter()
            .map(|send| {
                (
                    send.call.clone(),
                    SEND,
                    json!({"agent_id": self.plan.agents[send.to].id, "message": format!("message {}", send.call)}),
                )
            })
            .collect();
        self.uses(ROOT, ROOT_TURN, &calls, done).await?;
        for send in &self.plan.sends {
            if done.results.contains(&send.call) {
                continue;
            }
            match self.recovered(ROOT, SEND, &send.call) {
                Some(Recovered::Delivered) => self.cover("subagents_send_delivered"),
                Some(Recovered::NotDispatched) => {
                    self.cover("subagents_send_redelivered");
                    self.deliver(send, ROOT).await?;
                }
                Some(Recovered::Started(_)) => {
                    return Err(format!("a send {} recovered as a spawn", send.call));
                }
                None => self.deliver(send, ROOT).await?,
            }
            self.result(ROOT, &send.call, json!({"state": "sent"}))
                .await?;
        }
        self.drain().await
    }

    async fn root(&self) -> Result<(), String> {
        let done = self.done(ROOT).await?;
        let prompt = Input {
            turn: ROOT_TURN.to_owned(),
            kind: nanocode_durability_core::InputKind::Prompt,
            value: raw(&json!("orchestrate"))?,
            metadata: raw(&json!({}))?,
            hand: None,
            first: None,
        };
        if !done.inputs.contains(ROOT_TURN) {
            self.append(ROOT, stored(prompt)).await?;
        }
        self.spawns(ROOT, ROOT_TURN, &self.plan.roots, &done)
            .await?;
        self.sends(&done).await?;
        self.reply(ROOT, ROOT_TURN, &done).await?;
        let last = std::mem::take(&mut self.world.borrow_mut().last);
        self.world.borrow_mut().later.extend(last);
        self.drain().await
    }

    async fn children(&self) -> Result<(), String> {
        let Some(tree) = &self.tree else {
            return Ok(());
        };
        for (at, agent) in self.plan.agents.iter().enumerate() {
            let rebuilt = tree
                .children
                .iter()
                .find(|child| child.state == agent.state);
            let done = self.done(&agent.state).await?;
            if !done.inputs.contains(&agent.call) {
                if rebuilt.is_some_and(|child| child.acknowledged) {
                    self.cover("subagents_child_restarted");
                    self.start(at).await?;
                    self.drain().await?;
                }
            } else if !done.finished.contains(&agent.call) {
                self.cover("subagents_child_resumed");
                self.run_start(at, &done).await?;
            } else if let Some(turn) = done.open.last() {
                self.reply(&agent.state, turn, &Done::default()).await?;
            }
            for send in self.plan.sends.iter().filter(|send| send.to == at) {
                if tree
                    .undelivered()
                    .any(|sent| sent.parent == ROOT && sent.call == send.call)
                {
                    self.cover("subagents_send_redelivered");
                    self.deliver(send, ROOT).await?;
                    self.drain().await?;
                }
            }
        }
        Ok(())
    }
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

fn finished<T>(what: &str, outcome: (Ended, Option<Result<T, String>>)) -> Result<T, String> {
    match outcome {
        (Ended::Finished, Some(Ok(value))) => Ok(value),
        (ended, Some(Err(error))) => Err(format!("{what} ended {ended:?}: {error}")),
        (ended, Some(Ok(_))) => Err(format!("{what} answered but ended {ended:?}")),
        (ended, None) => Err(format!("{what} ended {ended:?} with no answer")),
    }
}

#[derive(Default)]
struct Gated {
    gates: Vec<Vec<u8>>,
}

impl LiveSink for Gated {
    fn head(&mut self, _head: Head) -> Result<(), StoreError> {
        Ok(())
    }

    fn gate(&mut self, _seq: u64, record: &[u8]) -> Result<(), StoreError> {
        self.gates.push(record.to_vec());
        Ok(())
    }
}

#[derive(Default)]
struct Durable {
    prompts: u64,
    messages: Vec<Vec<u8>>,
    open: u64,
    empty: u64,
}

async fn durable(memory: &MemoryGates, state: &str) -> Result<Durable, String> {
    let session = Session::new(state);
    let mut durable = Durable::default();
    if memory
        .tip(&session)
        .await
        .map_err(|error| format!("read {state}: {error}"))?
        .is_none()
    {
        return Ok(durable);
    }
    let mut gated = Gated::default();
    memory
        .live(&session, &mut gated)
        .await
        .map_err(|error| format!("read {state}: {error}"))?;
    for record in &gated.gates {
        let decoded = nanocode_gatelog::decode(session.key(), record)
            .map_err(|error| format!("decode a gate of {state}: {error:?}"))?;
        for entry in decoded.entries {
            match entry {
                Entry::Input {
                    class: InputClass::Prompt,
                    ..
                } => {
                    durable.prompts += 1;
                    durable.open += 1;
                }
                Entry::Input {
                    class: InputClass::AgentMessage,
                    content,
                    ..
                } => {
                    durable.open += 1;
                    durable.messages.push(match content {
                        Content::Inline(bytes) => bytes,
                        other => format!("{other:?}").into_bytes(),
                    });
                }
                Entry::Close(_) if durable.open == 0 => durable.empty += 1,
                Entry::Close(_) => durable.open = 0,
                _ => {}
            }
        }
    }
    Ok(durable)
}

async fn everything(memory: &MemoryGates, plan: &Plan) -> Result<Vec<Durable>, String> {
    let mut all = Vec::with_capacity(plan.agents.len());
    for agent in &plan.agents {
        all.push(durable(memory, &agent.state).await?);
    }
    Ok(all)
}

fn store(memory: &Arc<MemoryGates>, crash: Crash) -> Arc<CrashGates> {
    Arc::new(CrashGates {
        inner: Arc::clone(memory),
        crash,
        appends: AtomicU64::new(0),
    })
}

async fn life(ctx: &Ctx<'_>) -> Result<(), String> {
    ctx.children().await?;
    ctx.root().await
}

async fn reopened<'a>(
    memory: &Arc<MemoryGates>,
    plan: &'a Plan,
) -> Result<(Tree, BTreeSet<&'static str>, World), String> {
    let facts = gate_facts(store(memory, Crash::Never));
    let tree = facts::rebuild(&facts, &Uses(Messages::new(table())), ROOT)
        .await
        .map_err(|error| format!("rebuild the task tree: {error}"))?;
    let ctx = Ctx {
        facts,
        plan,
        tree: Some(tree.clone()),
        world: RefCell::new(World::default()),
    };
    life(&ctx).await?;
    let world = ctx.world.into_inner();
    let covered = world.covered.clone();
    Ok((tree, covered, world))
}

fn judge(
    run: &mut Run,
    plan: &Plan,
    before: &[Durable],
    after: &[Durable],
    tree: &Tree,
    world: &World,
) {
    for (at, agent) in plan.agents.iter().enumerate() {
        let messages = plan.sends.iter().filter(|send| send.to == at).count() as u64;
        run.checked(Invariant::D1);
        let rebuilt = tree
            .children
            .iter()
            .find(|child| child.state == agent.state);
        if before[at].prompts > 0
            && rebuilt.is_none_or(|child| {
                !child.started || child.of.agent_id != nanocode_subagents::AgentId::new(agent.id)
            })
        {
            run.fail(
                Invariant::D1,
                format!(
                    "subagents: child {} started durably before the crash, yet the rebuilt task tree holds {rebuilt:?}",
                    agent.call
                ),
            );
        }
        run.checked(Invariant::D1);
        if after[at].prompts != 1
            || after[at].open > 0
            || (after[at].messages.len() as u64) < messages
        {
            run.fail(
                Invariant::D1,
                format!(
                    "subagents: child {} ends with {} durable prompts, {} of {messages} messages and {} inputs no turn answered",
                    agent.call,
                    after[at].prompts,
                    after[at].messages.len(),
                    after[at].open
                ),
            );
        }
        run.checked(Invariant::D2);
        let distinct: BTreeSet<&Vec<u8>> = after[at].messages.iter().collect();
        if distinct.len() != after[at].messages.len() {
            run.fail(
                Invariant::D2,
                format!(
                    "subagents: child {} holds {} messages, {} distinct",
                    agent.call,
                    after[at].messages.len(),
                    distinct.len()
                ),
            );
        }
        run.checked(Invariant::D3);
        if before[at].prompts > 0 && world.starts.contains_key(&agent.state) {
            run.fail(
                Invariant::D3,
                format!(
                    "subagents: child {} started durably before the crash and was dispatched again",
                    agent.call
                ),
            );
        }
        run.checked(Invariant::D3);
        if after[at].empty > 0 {
            run.fail(
                Invariant::D3,
                format!(
                    "subagents: child {} ran {} turns with no new input",
                    agent.call, after[at].empty
                ),
            );
        }
    }
    for ((to, call), _) in &world.deliveries {
        let Some(at) = plan.agents.iter().position(|agent| agent.state == *to) else {
            continue;
        };
        run.checked(Invariant::D3);
        let tag = format!("message {call}");
        if before[at]
            .messages
            .iter()
            .any(|bytes| String::from_utf8_lossy(bytes).contains(&tag))
        {
            run.fail(
                Invariant::D3,
                format!("subagents: {call} reached its child durably before the crash and was delivered again"),
            );
        }
    }
}

fn scenario(run: &mut Run) -> Result<(), String> {
    let plan = plan(&mut run.rng);
    let clock = Clock::new();
    let seed = run.seed;
    let reference = Arc::new(MemoryGates::new());
    let counted = store(&reference, Crash::Never);
    finished(
        "the crash-free run",
        crate::host::entered(seed, &clock, || {
            epoch(seed, &clock, async {
                let ctx = Ctx {
                    facts: gate_facts(Arc::clone(&counted)),
                    plan: &plan,
                    tree: None,
                    world: RefCell::new(World::default()),
                };
                life(&ctx).await
            })
        }),
    )?;
    let total = counted.appends.load(Ordering::Acquire);
    let at = run.rng.below(total);
    let after = run.rng.below(2) == 0;
    run.cover(if after {
        "subagents_crash_after_gate"
    } else {
        "subagents_crash_before_gate"
    });
    let memory = Arc::new(MemoryGates::new());
    let crashing = store(
        &memory,
        if after {
            Crash::After(at)
        } else {
            Crash::Before(at)
        },
    );
    let first = crate::host::entered(seed, &clock, || {
        epoch(seed, &clock, async {
            let ctx = Ctx {
                facts: gate_facts(Arc::clone(&crashing)),
                plan: &plan,
                tree: None,
                world: RefCell::new(World::default()),
            };
            life(&ctx).await
        })
    });
    if !matches!(first, (Ended::Crashed | Ended::Stuck, None)) {
        return Err(format!(
            "the run never crashed at gate append {at}: it ended {:?}",
            first.0
        ));
    }
    let before = finished(
        "reading the crashed logs",
        crate::host::entered(seed, &clock, || {
            epoch(seed, &clock, everything(&memory, &plan))
        }),
    )?;
    let (tree, covered, world) = finished(
        &format!(
            "the reopened run (crash {} gate append {at} of {total})",
            if after { "after" } else { "before" }
        ),
        crate::host::entered(seed, &clock, || {
            epoch(seed, &clock, reopened(&memory, &plan))
        }),
    )?;
    let after_all = finished(
        "reading the resumed logs",
        crate::host::entered(seed, &clock, || {
            epoch(seed, &clock, everything(&memory, &plan))
        }),
    )?;
    for point in covered {
        run.cover(point);
    }
    if plan.agents.len() > plan.roots.len()
        && tree.children.iter().any(|child| child.of.parent != ROOT)
    {
        run.cover("subagents_nested");
    }
    judge(run, &plan, &before, &after_all, &tree, &world);
    run.count("subagents_children", plan.agents.len() as u64);
    run.count("subagents_sends", plan.sends.len() as u64);
    run.count("subagents_appends", total);
    run.mix(format!("{tree:?}").as_bytes());
    Ok(())
}

pub fn drive(run: &mut Run, _workload: &Workload) {
    let mutation = ALL
        .into_iter()
        .find(|mutation| run.is(super::WriteSetMutation::Subagents(*mutation)))
        .map_or(Crate::None, Mutation::crate_mutation);
    nanocode_subagents::sim::mutate(mutation);
    if let Err(error) = scenario(run) {
        run.fail(Invariant::D1, format!("subagents: {error}"));
    }
    nanocode_subagents::sim::mutate(Crate::None);
}
