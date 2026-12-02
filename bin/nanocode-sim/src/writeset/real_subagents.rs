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
    TurnUnlogged,
    ChildUnkeyed,
    ReopenRestarts,
    ReopenForgetsSends,
    ProbeSkipped,
}

pub const ALL: [Mutation; 8] = [
    Mutation::MessageUnkeyed,
    Mutation::SpawnUnprobed,
    Mutation::TreeFromResults,
    Mutation::TurnUnlogged,
    Mutation::ChildUnkeyed,
    Mutation::ReopenRestarts,
    Mutation::ReopenForgetsSends,
    Mutation::ProbeSkipped,
];

impl Mutation {
    pub const fn name(self) -> &'static str {
        match self {
            Self::MessageUnkeyed => "subagents_message_unkeyed",
            Self::SpawnUnprobed => "subagents_spawn_unprobed",
            Self::TreeFromResults => "subagents_tree_from_results",
            Self::TurnUnlogged => "subagents_turn_unlogged",
            Self::ChildUnkeyed => "subagents_child_unkeyed",
            Self::ReopenRestarts => "subagents_reopen_restarts",
            Self::ReopenForgetsSends => "subagents_reopen_forgets_sends",
            Self::ProbeSkipped => "subagents_probe_skipped",
        }
    }

    pub const fn target(self) -> Invariant {
        match self {
            Self::MessageUnkeyed => Invariant::D3,
            Self::SpawnUnprobed => Invariant::D3,
            Self::TreeFromResults => Invariant::D1,
            Self::TurnUnlogged => Invariant::D1,
            Self::ChildUnkeyed => Invariant::D1,
            Self::ReopenRestarts => Invariant::D3,
            Self::ReopenForgetsSends => Invariant::D2,
            Self::ProbeSkipped => Invariant::D6,
        }
    }

    const fn crate_mutation(self) -> Crate {
        match self {
            Self::MessageUnkeyed => Crate::FactsMessageUnkeyed,
            Self::SpawnUnprobed => Crate::FactsSpawnUnprobed,
            Self::TreeFromResults => Crate::FactsTreeFromResults,
            Self::TurnUnlogged => Crate::FactsTurnUnlogged,
            Self::ChildUnkeyed => Crate::FactsChildUnkeyed,
            Self::ReopenRestarts => Crate::FactsReopenRestarts,
            Self::ReopenForgetsSends => Crate::FactsReopenForgetsSends,
            Self::ProbeSkipped => Crate::FactsProbeSkipped,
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
    "subagents_live",
    "subagents_crash_after_child_gate",
    "subagents_live_crashed",
    "subagents_live_reopened_started",
    "subagents_live_redelivered",
    "subagents_live_crash_after_reply",
    "subagents_message_to_root",
    "subagents_message_to_sibling",
    "subagents_message_to_nested",
    "subagents_message_to_parent",
    "subagents_message_folded",
    "subagents_crash_child_absent",
];

const SCOPE: &str = "write-set-subagents";
const ROOT: &str = "0190f5a2-7c1e-7000-8000-00000005ab7e";
const ROOT_TURN: &str = "root-turn";
const CHILDREN: (u64, u64) = (1, 3);
const SENDS: (u64, u64) = (0, 3);
const TELLS: (u64, u64) = (0, 2);
const SYNC_PPM: u64 = 500_000;
const NESTED_PPM: u64 = 500_000;
const LATE_PPM: u64 = 500_000;
const CHILD_CRASH_PPM: u64 = 750_000;
const START_CRASH_PPM: u64 = 750_000;
const ABSENT_PPM: u64 = 500_000;
const REPLY_CRASH_PPM: u64 = 500_000;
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Peer {
    Root,
    Agent(usize),
}

#[derive(Clone)]
struct Tell {
    call: String,
    from: usize,
    to: Peer,
    sync: bool,
}

#[derive(Clone)]
struct Plan {
    agents: Vec<Agent>,
    roots: Vec<usize>,
    sends: Vec<Send>,
    tells: Vec<Tell>,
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
    let mut tells = Vec::new();
    for from in 0..agents.len() {
        let mut peers = vec![Peer::Root];
        peers.extend(agents[from].spawns.iter().map(|&at| Peer::Agent(at)));
        peers.extend(
            agents
                .iter()
                .position(|agent| agent.state == agents[from].parent)
                .map(Peer::Agent),
        );
        if let Some(rank) = roots.iter().position(|&at| at == from) {
            peers.extend(roots[..rank].iter().map(|&at| Peer::Agent(at)));
        }
        for _ in 0..rng.range(TELLS.0, TELLS.1) {
            tells.push(Tell {
                call: format!("tell-{}", tells.len()),
                from,
                to: peers[rng.pick(peers.len())],
                sync: rng.chance(SYNC_PPM),
            });
        }
    }
    Plan {
        agents,
        roots,
        sends,
        tells,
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

struct Tips(Arc<MemoryGates>);

impl facts::Probe for Tips {
    fn holds<'a>(&'a self, state: &'a str) -> StoreFuture<'a, Result<bool, StoreError>> {
        Box::pin(async move { Ok(self.0.tip(&Session::new(state)).await?.is_some()) })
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
    children: nanocode_sync::Atom<Vec<u64>>,
    starts: nanocode_sync::Atom<Vec<(u64, u64)>>,
    ops: nanocode_sync::Atom<Vec<(u64, u64)>>,
    claims: nanocode_sync::Atom<Vec<(u64, u64)>>,
    root_last: AtomicU64,
    dead: std::sync::atomic::AtomicBool,
}

impl GateStore for CrashGates {
    fn claim<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Head, StoreError>> {
        let next = self.appends.load(Ordering::Acquire);
        self.claims.update(|claims| {
            if claims.iter().all(|(key, _)| *key != session.key()) {
                claims.push((session.key(), next));
            }
        });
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
            if self.dead.load(Ordering::Acquire) {
                return std::future::pending().await;
            }
            self.ops.update(|ops| ops.push((session.key(), op)));
            if session.key() == Session::new(ROOT).key() {
                self.root_last.fetch_max(op, Ordering::AcqRel);
            } else {
                self.children.update(|children| children.push(op));
                self.starts.update(|starts| {
                    if starts.iter().all(|(key, _)| *key != session.key()) {
                        starts.push((session.key(), op));
                    }
                });
            }
            match self.crash {
                Crash::Before(at) if at == op => {
                    self.dead.store(true, Ordering::Release);
                    std::future::pending().await
                }
                Crash::After(at) if at == op => {
                    drop(self.inner.append(session, head, gate).await);
                    self.dead.store(true, Ordering::Release);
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
    Message(Peer, String),
}

#[derive(Default)]
struct World {
    starts: BTreeMap<String, u64>,
    deliveries: BTreeMap<(String, String), u64>,
    later: Vec<Later>,
    last: Vec<Later>,
    covered: BTreeSet<&'static str>,
    headed: Vec<String>,
    turns: BTreeMap<String, String>,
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
        let input =
            facts::started(&self.of(at), &agent.call, prompt).map_err(|error| error.to_string())?;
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
            self.world
                .borrow_mut()
                .turns
                .insert(agent.state.clone(), agent.call.clone());
            self.spawns(&agent.state, &agent.call, &agent.spawns, done)
                .await?;
            let tells: Vec<(&str, Peer, bool)> = self
                .plan
                .tells
                .iter()
                .filter(|tell| tell.from == at)
                .map(|tell| (tell.call.as_str(), tell.to, tell.sync))
                .collect();
            self.posts(&agent.state, &agent.call, &tells, done).await?;
            self.reply(&agent.state, &agent.call, done).await?;
            self.world.borrow_mut().turns.remove(&agent.state);
            Ok(())
        })
    }

    fn state(&self, peer: Peer) -> &str {
        match peer {
            Peer::Root => ROOT,
            Peer::Agent(at) => &self.plan.agents[at].state,
        }
    }

    async fn deliver(&self, to: Peer, call: &str, sync: bool, from: &str) -> Result<(), String> {
        let state = self.state(to).to_owned();
        *self
            .world
            .borrow_mut()
            .deliveries
            .entry((state.clone(), call.to_owned()))
            .or_default() += 1;
        let running = self.world.borrow().turns.get(&state).cloned();
        let prompt = raw(&json!(format!("message {call}")))?;
        let input = facts::delivered(
            &[(from.to_owned(), call.to_owned())],
            running.as_deref().unwrap_or(call),
            prompt,
        )
        .map_err(|error| error.to_string())?;
        self.append(&state, stored(input)).await?;
        if running.is_some() {
            self.cover("subagents_message_folded");
            return Ok(());
        }
        let mut world = self.world.borrow_mut();
        if world
            .later
            .iter()
            .chain(&world.last)
            .any(|later| matches!(later, Later::Start(at) if Peer::Agent(*at) == to))
        {
            return Ok(());
        }
        let queued = world
            .later
            .iter()
            .position(|later| matches!(later, Later::Message(peer, _) if *peer == to));
        if sync {
            if let Some(queued) = queued {
                world.later.remove(queued);
            }
            drop(world);
            self.reply(&state, call, &Done::default()).await
        } else {
            if queued.is_none() {
                world.later.push(Later::Message(to, call.to_owned()));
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
                        self.reply(self.state(to), &turn, &Done::default()).await?;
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

    async fn posts(
        &self,
        from: &str,
        turn: &str,
        posts: &[(&str, Peer, bool)],
        done: &Done,
    ) -> Result<(), String> {
        let calls: Vec<(String, &str, serde_json::Value)> = posts
            .iter()
            .map(|&(call, to, _)| {
                let message = format!("message {call}");
                let input = match to {
                    Peer::Root => json!({"message": message}),
                    Peer::Agent(at) => {
                        json!({"agent_id": self.plan.agents[at].id, "message": message})
                    }
                };
                (call.to_owned(), SEND, input)
            })
            .collect();
        self.uses(from, turn, &calls, done).await?;
        for &(call, to, sync) in posts {
            if done.results.contains(call) {
                continue;
            }
            match self.recovered(from, SEND, call) {
                Some(Recovered::Delivered) => self.cover("subagents_send_delivered"),
                Some(Recovered::NotDispatched) => {
                    self.cover("subagents_send_redelivered");
                    self.deliver(to, call, sync, from).await?;
                }
                Some(Recovered::Started(_)) => {
                    return Err(format!("a send {call} recovered as a spawn"));
                }
                None => self.deliver(to, call, sync, from).await?,
            }
            self.result(from, call, json!({"state": "sent"})).await?;
        }
        self.drain().await
    }

    async fn sends(&self, done: &Done) -> Result<(), String> {
        let sends: Vec<(&str, Peer, bool)> = self
            .plan
            .sends
            .iter()
            .map(|send| (send.call.as_str(), Peer::Agent(send.to), send.sync))
            .collect();
        self.posts(ROOT, ROOT_TURN, &sends, done).await
    }

    fn inbound(&self, to: Peer) -> Vec<(&str, &str, bool)> {
        self.plan
            .sends
            .iter()
            .filter(|send| Peer::Agent(send.to) == to)
            .map(|send| (ROOT, send.call.as_str(), send.sync))
            .chain(
                self.plan
                    .tells
                    .iter()
                    .filter(|tell| tell.to == to)
                    .map(|tell| {
                        (
                            self.plan.agents[tell.from].state.as_str(),
                            tell.call.as_str(),
                            tell.sync,
                        )
                    }),
            )
            .collect()
    }

    async fn redeliver(&self, tree: &Tree, to: Peer) -> Result<(), String> {
        for (from, call, sync) in self.inbound(to) {
            if tree
                .undelivered()
                .any(|sent| sent.parent == from && sent.call == call)
            {
                self.cover("subagents_send_redelivered");
                self.deliver(to, call, sync, from).await?;
            }
        }
        self.drain().await
    }

    async fn resumable(&self) -> Result<(), String> {
        if self.tree.is_none() {
            return Ok(());
        }
        let turns = self
            .plan
            .agents
            .iter()
            .map(|agent| (agent.state.as_str(), agent.call.as_str()))
            .chain([(ROOT, ROOT_TURN)]);
        for (state, turn) in turns {
            let done = self.done(state).await?;
            if done.inputs.contains(turn) && !done.finished.contains(turn) {
                self.world
                    .borrow_mut()
                    .turns
                    .insert(state.to_owned(), turn.to_owned());
            }
        }
        Ok(())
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
        if !done.finished.contains(ROOT_TURN) {
            self.world
                .borrow_mut()
                .turns
                .insert(ROOT.to_owned(), ROOT_TURN.to_owned());
        }
        self.spawns(ROOT, ROOT_TURN, &self.plan.roots, &done)
            .await?;
        self.sends(&done).await?;
        self.reply(ROOT, ROOT_TURN, &done).await?;
        self.world.borrow_mut().turns.remove(ROOT);
        if done.finished.contains(ROOT_TURN)
            && let Some(turn) = done.open.last()
        {
            self.reply(ROOT, turn, &Done::default()).await?;
        }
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
            self.redeliver(tree, Peer::Agent(at)).await?;
        }
        self.redeliver(tree, Peer::Root).await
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
    let mut all = Vec::with_capacity(plan.agents.len() + 1);
    for agent in &plan.agents {
        all.push(durable(memory, &agent.state).await?);
    }
    all.push(durable(memory, ROOT).await?);
    Ok(all)
}

async fn absent(
    memory: &MemoryGates,
    plan: &Plan,
    ops: &[(u64, u64)],
    claims: &[(u64, u64)],
) -> Result<Vec<u64>, String> {
    let mut absent = Vec::new();
    for agent in &plan.agents {
        let parent = Session::new(agent.parent.as_str());
        let child = Session::new(agent.state.as_str()).key();
        let Some(&(_, claimed)) = claims.iter().find(|(key, _)| *key == child) else {
            continue;
        };
        let mut gated = Gated::default();
        memory
            .live(&parent, &mut gated)
            .await
            .map_err(|error| format!("read {}: {error}", agent.parent))?;
        let mut spawned = None;
        for (at, record) in gated.gates.iter().enumerate() {
            let decoded = nanocode_gatelog::decode(parent.key(), record)
                .map_err(|error| format!("decode a gate of {}: {error:?}", agent.parent))?;
            if decoded.entries.iter().any(|entry| {
                matches!(entry, Entry::Output { blocks, .. } if blocks.iter().any(|block| matches!(block, Block::ToolUse { id, .. } if *id == agent.call)))
            }) {
                spawned = Some(at);
                break;
            }
        }
        let op = spawned.and_then(|at| {
            ops.iter()
                .filter(|(key, _)| *key == parent.key())
                .nth(at)
                .map(|(_, op)| *op)
        });
        if op.is_some_and(|op| op < claimed) {
            absent.push(claimed - 1);
        }
    }
    Ok(absent)
}

fn store(memory: &Arc<MemoryGates>, crash: Crash) -> Arc<CrashGates> {
    Arc::new(CrashGates {
        inner: Arc::clone(memory),
        crash,
        appends: AtomicU64::new(0),
        children: nanocode_sync::Atom::default(),
        starts: nanocode_sync::Atom::default(),
        ops: nanocode_sync::Atom::default(),
        claims: nanocode_sync::Atom::default(),
        root_last: AtomicU64::new(0),
        dead: std::sync::atomic::AtomicBool::new(false),
    })
}

async fn life(ctx: &Ctx<'_>) -> Result<(), String> {
    ctx.resumable().await?;
    ctx.children().await?;
    ctx.root().await
}

async fn reopened<'a>(
    memory: &Arc<MemoryGates>,
    plan: &'a Plan,
) -> Result<(Tree, BTreeSet<&'static str>, World), String> {
    let facts = gate_facts(store(memory, Crash::Never));
    let mut headless = Vec::new();
    for agent in &plan.agents {
        if memory
            .tip(&Session::new(agent.state.as_str()))
            .await
            .map_err(|error| error.to_string())?
            .is_none()
        {
            headless.push(agent.state.clone());
        }
    }
    let tree = facts::rebuild(
        &facts,
        &Uses(Messages::new(table())),
        Some(&Tips(Arc::clone(memory))),
        ROOT,
    )
    .await
    .map_err(|error| format!("rebuild the task tree: {error}"))?;
    let mut headed = Vec::new();
    for state in headless {
        if memory
            .tip(&Session::new(state.as_str()))
            .await
            .map_err(|error| error.to_string())?
            .is_some()
        {
            headed.push(state);
        }
    }
    let ctx = Ctx {
        facts,
        plan,
        tree: Some(tree.clone()),
        world: RefCell::new(World {
            headed,
            ..World::default()
        }),
    };
    life(&ctx).await?;
    let world = ctx.world.into_inner();
    let covered = world.covered.clone();
    Ok((tree, covered, world))
}

fn ends(run: &mut Run, name: &str, after: &Durable, messages: u64) {
    run.checked(Invariant::D1);
    if after.prompts != 1 || after.open > 0 || (after.messages.len() as u64) < messages {
        run.fail(
            Invariant::D1,
            format!(
                "subagents: {name} ends with {} durable prompts, {} of {messages} messages and {} inputs no turn answered",
                after.prompts,
                after.messages.len(),
                after.open
            ),
        );
    }
    run.checked(Invariant::D2);
    let distinct: BTreeSet<&Vec<u8>> = after.messages.iter().collect();
    if distinct.len() != after.messages.len() {
        run.fail(
            Invariant::D2,
            format!(
                "subagents: {name} holds {} messages, {} distinct",
                after.messages.len(),
                distinct.len()
            ),
        );
    }
    run.checked(Invariant::D3);
    if after.empty > 0 {
        run.fail(
            Invariant::D3,
            format!(
                "subagents: {name} ran {} turns with no new input",
                after.empty
            ),
        );
    }
}

fn inbound(plan: &Plan, to: Peer) -> u64 {
    let sends = plan
        .sends
        .iter()
        .filter(|send| Peer::Agent(send.to) == to)
        .count();
    let tells = plan.tells.iter().filter(|tell| tell.to == to).count();
    (sends + tells) as u64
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
        ends(
            run,
            &format!("child {}", agent.call),
            &after[at],
            inbound(plan, Peer::Agent(at)),
        );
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
    }
    ends(
        run,
        "the root",
        &after[plan.agents.len()],
        inbound(plan, Peer::Root),
    );
    run.checked(Invariant::D6);
    if !world.headed.is_empty() {
        run.fail(
            Invariant::D6,
            format!(
                "subagents: rebuilding the task tree wrote a head for {} child sessions that held no gate",
                world.headed.len()
            ),
        );
    }
    for ((to, call), _) in &world.deliveries {
        let at = plan
            .agents
            .iter()
            .position(|agent| agent.state == *to)
            .unwrap_or(plan.agents.len());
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
    let children = counted.children.get();
    let root_last = counted.root_last.load(Ordering::Acquire);
    let starts: Vec<u64> = counted
        .starts
        .get()
        .iter()
        .map(|(_, op)| *op)
        .filter(|op| *op < root_last)
        .collect();
    let absent = finished(
        "reading the crash-free logs",
        crate::host::entered(seed, &clock, || {
            epoch(
                seed,
                &clock,
                absent(&reference, &plan, &counted.ops.get(), &counted.claims.get()),
            )
        }),
    )?;
    let (at, after) = if !absent.is_empty() && run.rng.chance(ABSENT_PPM) {
        run.cover("subagents_crash_child_absent");
        (absent[run.rng.pick(absent.len())], true)
    } else if !children.is_empty() && run.rng.chance(CHILD_CRASH_PPM) {
        run.cover("subagents_crash_after_child_gate");
        if !starts.is_empty() && run.rng.chance(START_CRASH_PPM) {
            (starts[run.rng.pick(starts.len())], true)
        } else {
            (children[run.rng.pick(children.len())], true)
        }
    } else {
        (run.rng.below(total), run.rng.below(2) == 0)
    };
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
    for tell in &plan.tells {
        run.cover(match tell.to {
            Peer::Root => "subagents_message_to_root",
            Peer::Agent(at) if plan.agents[at].parent == plan.agents[tell.from].state => {
                "subagents_message_to_nested"
            }
            Peer::Agent(at) if plan.agents[tell.from].parent == plan.agents[at].state => {
                "subagents_message_to_parent"
            }
            Peer::Agent(_) => "subagents_message_to_sibling",
        });
    }
    let mut live_plan = plan.clone();
    live_plan.tells.clear();
    live_plan.agents.truncate(plan.roots.len());
    for agent in &mut live_plan.agents {
        agent.spawns.clear();
    }
    live_scenario(run, &live_plan)?;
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

const LIVE_STEPS: u64 = 2;
const LIVE_STEP_MS: (u64, u64) = (1, 5);
const LIVE_POLL: Duration = Duration::from_millis(1);
const LIVE_POLLS: u64 = 60_000;

struct Named(Arc<crate::scripted::Ledger>);

impl nanocode_agent_core::backend::AgentFactory for Named {
    fn spawn(
        &self,
        parent: nanocode_agent_core::AgentHandle,
        options: nanocode_agent_core::SpawnOptions,
        _host_context: Option<Arc<str>>,
    ) -> nanocode_agent_core::backend::BackendFuture<
        nanocode_agent_core::Result<(nanocode_agent_core::Agent, nanocode_agent_core::AgentEvents)>,
    > {
        let ledger = Arc::clone(&self.0);
        Box::pin(async move {
            let session = options
                .session_id
                .unwrap_or_else(|| nanocode_platform::uuid_v7().to_string());
            Ok(ledger.agent(&session, parent.harness_model()))
        })
    }
}

fn live_facts(memory: &Arc<MemoryGates>, crash: Crash) -> (Arc<GateFacts>, Arc<CrashGates>) {
    let crashing = store(memory, crash);
    (Arc::new(gate_facts(Arc::clone(&crashing))), crashing)
}

async fn put_live(facts: &GateFacts, state: &str, fact: StoredFact) -> Result<u64, String> {
    let log = facts.log(state);
    put(&*log, log.last(), fact)
        .await
        .map_err(|error| format!("{state}: {error}"))
}

async fn done_of(facts: &GateFacts, state: &str) -> Result<Done, String> {
    let replay = facts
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
                turn,
                status: TurnStatus::Finished { .. },
            }) => {
                done.finished.insert(turn.clone());
            }
            _ => {}
        }
    }
    Ok(done)
}

type AgentIds = BTreeMap<String, nanocode_subagents::AgentId>;

struct Live {
    facts: Arc<GateFacts>,
    root: nanocode_agent_core::AgentHandle,
    registry: Arc<nanocode_subagents::Registry>,
    control: nanocode_subagents::SubagentControl,
    updates: nanocode_sync::mpsc::UnboundedReceiver<nanocode_subagents::ScopedAgentUpdate>,
    _session: nanocode_durability::DurableSession,
}

async fn open_live(
    seed: u64,
    clock: &Arc<Clock>,
    memory: &Arc<MemoryGates>,
    facts: Arc<GateFacts>,
) -> Result<Live, String> {
    let session = nanocode_durability::DurableSession::open(
        nanocode_gates::GateStateStore::new(Arc::clone(&facts)),
        ROOT,
    )
    .await
    .map_err(|error| format!("open the facts-only root: {error}"))?;
    let ledger = crate::scripted::Ledger::new(
        seed,
        crate::scripted::Script {
            steps_max: LIVE_STEPS,
            step_latency_ms_min: LIVE_STEP_MS.0,
            step_latency_ms_max: LIVE_STEP_MS.1,
            restore_latency_ms_max: 0,
            shutdown_latency_ms_max: 0,
            mutation: crate::agents::AgentsMutation::None,
        },
        Arc::clone(clock),
    );
    let (registry, control, updates) =
        nanocode_subagents::channel(nanocode_subagents::DEFAULT_MAX_SUBAGENTS);
    registry.keep_facts(
        ROOT,
        facts::Host {
            logs: Arc::clone(&facts) as Arc<dyn nanocode_durability_core::FactLogs>,
            calls: Arc::new(Uses(Messages::new(table()))),
            probe: Some(Arc::new(Tips(Arc::clone(memory)))),
        },
    );
    let root = nanocode_agent_core::AgentHandle::new(
        ROOT,
        crate::scripted::simulated_model(),
        Arc::new(Named(ledger)),
    )
    .with_child_journal(Some(session.child_journal()));
    Ok(Live {
        facts,
        root,
        registry,
        control,
        updates,
        _session: session,
    })
}

fn spawn_input(agent: &Agent) -> serde_json::Value {
    json!({"role": format!("role {}", agent.id), "task": format!("task {}", agent.id)})
}

async fn drive_live(live: &Live, plan: &Plan, tree: Option<&Tree>) -> Result<AgentIds, String> {
    let facts = &*live.facts;
    let done = done_of(facts, ROOT).await?;
    let mut ids: AgentIds = tree
        .map(|tree| {
            tree.children
                .iter()
                .filter(|child| child.of.parent == ROOT)
                .map(|child| (child.of.call.clone(), child.of.agent_id))
                .collect()
        })
        .unwrap_or_default();
    if !done.inputs.contains(ROOT_TURN) {
        let prompt = Input {
            turn: ROOT_TURN.to_owned(),
            kind: nanocode_durability_core::InputKind::Prompt,
            value: raw(&json!("orchestrate"))?,
            metadata: raw(&json!({}))?,
            hand: None,
            first: None,
        };
        put_live(facts, ROOT, stored(prompt)).await?;
    }
    let spawns: Vec<serde_json::Value> = plan
        .roots
        .iter()
        .map(|&at| {
            let agent = &plan.agents[at];
            json!({"type": "tool_use", "id": agent.call, "name": SPAWN, "input": spawn_input(agent)})
        })
        .collect();
    if plan.roots.iter().any(|&at| !done.uses.contains(&plan.agents[at].call)) {
        let calls: Vec<(String, &str)> = plan
            .roots
            .iter()
            .map(|&at| (plan.agents[at].call.clone(), SPAWN))
            .collect();
        put_uses(facts, spawns, &calls).await?;
    }
    for &at in &plan.roots {
        let agent = &plan.agents[at];
        if done.results.contains(&agent.call) {
            continue;
        }
        let recovered = tree.and_then(|tree| facts::recovered(tree, ROOT, SPAWN, &agent.call));
        let id = match recovered {
            Some(Recovered::Started(id)) => id,
            Some(Recovered::Delivered) => {
                return Err(format!("a spawn of {} recovered as a delivery", agent.call));
            }
            Some(Recovered::NotDispatched) | None => {
                nanocode_subagents::start_agent_called(
                    &live.root,
                    &live.registry,
                    ROOT,
                    nanocode_subagents::AgentTask {
                        role: format!("role {}", agent.id),
                        task: format!("task {}", agent.id),
                        output_schema: json!({}),
                    },
                    &agent.call,
                )
                .await
                .map_err(|error| format!("spawn {}: {error}", agent.call))?
                .agent_id
            }
        };
        ids.insert(agent.call.clone(), id);
        put_live(
            facts,
            ROOT,
            Fact::EffectResult(EffectResult {
                call_id: agent.call.clone(),
                output: Value::Inline(raw(
                    &json!({"agent_id": id, "role": format!("role {}", agent.id), "status": {"state": "running"}}),
                )?),
            }),
        )
        .await?;
    }
    let to = |send: &Send| {
        ids.get(&plan.agents[send.to].call)
            .copied()
            .ok_or_else(|| format!("{} targets a child with no agent id", send.call))
    };
    let mut sends = Vec::with_capacity(plan.sends.len());
    for send in &plan.sends {
        sends.push(json!({"type": "tool_use", "id": send.call, "name": SEND, "input": {"agent_id": to(send)?, "message": format!("message {}", send.call)}}));
    }
    if plan.sends.iter().any(|send| !done.uses.contains(&send.call)) {
        let calls: Vec<(String, &str)> = plan
            .sends
            .iter()
            .map(|send| (send.call.clone(), SEND))
            .collect();
        put_uses(facts, sends, &calls).await?;
    }
    for send in &plan.sends {
        if done.results.contains(&send.call) {
            continue;
        }
        let recovered = tree.and_then(|tree| facts::recovered(tree, ROOT, SEND, &send.call));
        let redelivered = tree.is_some_and(|tree| {
            tree.undelivered()
                .any(|sent| sent.parent == ROOT && sent.call == send.call)
        });
        if !matches!(recovered, Some(Recovered::Delivered)) && !redelivered {
            live.registry
                .send_message(
                    ROOT,
                    Some(&send.call),
                    to(send)?,
                    nanocode_subagents::MessagePriority::Deferred,
                    nanocode_subagents::MessagePurpose::Coordinate,
                    None,
                    format!("message {}", send.call),
                )
                .await
                .map_err(|error| format!("send {}: {error}", send.call))?;
        }
        put_live(
            facts,
            ROOT,
            Fact::EffectResult(EffectResult {
                call_id: send.call.clone(),
                output: Value::Inline(raw(&json!({"state": "sent"}))?),
            }),
        )
        .await?;
    }
    if !done.finished.contains(ROOT_TURN) {
        let text = json!({"role": "assistant", "content": [{"type": "text", "text": "orchestrated"}]});
        put_live(
            facts,
            ROOT,
            Fact::ModelOut(ModelOut {
                turn: ROOT_TURN.to_owned(),
                response: Value::Inline(raw(&text)?),
                content: None,
            }),
        )
        .await?;
        let last = facts.log(ROOT).last();
        put_live(
            facts,
            ROOT,
            Fact::Marker(Marker::Status {
                turn: ROOT_TURN.to_owned(),
                status: TurnStatus::Finished {
                    last,
                    outcome: Outcome::Completed,
                    result: raw(&json!("done"))?,
                },
            }),
        )
        .await?;
    }
    Ok(ids)
}

async fn put_uses(
    facts: &GateFacts,
    content: Vec<serde_json::Value>,
    calls: &[(String, &str)],
) -> Result<(), String> {
    let seq = put_live(
        facts,
        ROOT,
        Fact::ModelOut(ModelOut {
            turn: ROOT_TURN.to_owned(),
            response: Value::Inline(raw(&json!({"role": "assistant", "content": content}))?),
            content: None,
        }),
    )
    .await?;
    for (block, (id, tool)) in calls.iter().enumerate() {
        put_live(
            facts,
            ROOT,
            Fact::Intent(Intent {
                turn: Some(ROOT_TURN.to_owned()),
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

async fn settle_live(memory: &MemoryGates, plan: &Plan) -> Result<(), String> {
    let quiet = LIVE_STEPS * LIVE_STEP_MS.1
        / u64::try_from(LIVE_POLL.as_millis()).map_err(|error| error.to_string())?
        + 1;
    let mut last = None;
    let mut still = 0;
    for _ in 0..LIVE_POLLS {
        let mut open = 0;
        let mut inputs = 0;
        for &at in &plan.roots {
            let durable = durable(memory, &plan.agents[at].state).await?;
            open += durable.open + u64::from(durable.prompts == 0);
            inputs += durable.prompts + durable.messages.len() as u64;
        }
        still = if last == Some(inputs) { still + 1 } else { 0 };
        last = Some(inputs);
        if open == 0 && still >= quiet {
            return Ok(());
        }
        nanocode_platform::sleep(LIVE_POLL).await;
    }
    let mut seen = Vec::new();
    for &at in &plan.roots {
        let durable = durable(memory, &plan.agents[at].state).await?;
        seen.push((durable.prompts, durable.open, durable.messages.len(), durable.empty));
    }
    Err(format!(
        "the live children's turns never all closed in their gate logs: {seen:?} for {} sends",
        plan.sends.len()
    ))
}

async fn live_run(
    seed: u64,
    clock: &Arc<Clock>,
    plan: &Plan,
    memory: &Arc<MemoryGates>,
    crash: Crash,
) -> Result<(Arc<CrashGates>, AgentIds), String> {
    let (facts, crashing) = live_facts(memory, crash);
    let live = open_live(seed, clock, memory, facts).await?;
    let ids = drive_live(&live, plan, None).await?;
    settle_live(memory, plan).await?;
    live.control
        .close_all(ROOT)
        .await
        .map_err(|error| format!("close the live children: {error}"))?;
    Ok((crashing, ids))
}

async fn live_reopened(
    seed: u64,
    clock: &Arc<Clock>,
    plan: &Plan,
    memory: &Arc<MemoryGates>,
) -> Result<(Tree, Tree, AgentIds, Vec<String>), String> {
    let (facts, _) = live_facts(memory, Crash::Never);
    let mut live = open_live(seed, clock, memory, facts).await?;
    let reopened = nanocode_subagents::reopen_facts(&live.root, &live.registry, ROOT)
        .await
        .map_err(|error| format!("reopen the live task tree: {error}"))?;
    let ids = drive_live(&live, plan, Some(&reopened)).await?;
    settle_live(memory, plan).await?;
    let tree = facts::rebuild(&*live.facts, &Uses(Messages::new(table())), None, ROOT)
        .await
        .map_err(|error| format!("rebuild the live task tree: {error}"))?;
    let mut ran = BTreeSet::new();
    while let Ok(update) = live.updates.try_recv() {
        if let nanocode_subagents::AgentUpdate::Status {
            id,
            status: nanocode_subagents::AgentStatus::Running,
        } = update.update
        {
            ran.insert(id);
        }
    }
    live.control
        .close_all(ROOT)
        .await
        .map_err(|error| format!("close the live children: {error}"))?;
    let rerun: Vec<String> = reopened
        .children
        .iter()
        .filter(|child| child.started && child.open.is_none() && ran.contains(&child.of.agent_id))
        .filter(|child| {
            plan.sends.iter().all(|send| {
                plan.agents[send.to].state != child.state
                    || reopened
                        .delivered
                        .contains(&(child.state.clone(), ROOT.to_owned(), send.call.clone()))
            })
        })
        .map(|child| child.of.call.clone())
        .collect();
    Ok((reopened, tree, ids, rerun))
}

fn judge_live(run: &mut Run, plan: &Plan, tree: &Tree, ids: &AgentIds, logs: &[Durable]) {
    for (at, &index) in plan.roots.iter().enumerate() {
        let agent = &plan.agents[index];
        let call = &agent.call;
        let id = ids.get(call);
        run.checked(Invariant::D1);
        let rebuilt = tree.children.iter().find(|child| child.of.call == *call);
        if rebuilt.is_none_or(|child| {
            !child.started
                || !child.acknowledged
                || child.state != agent.state
                || child.of.parent != ROOT
                || Some(&child.of.agent_id) != id
        }) {
            run.fail(
                Invariant::D1,
                format!("subagents live: the registry spawned agent {id:?} for {call} at {}, yet the gate logs rebuild {rebuilt:?}", agent.state),
            );
        }
        run.checked(Invariant::D3);
        if logs[at].prompts > 1 || logs[at].empty > 0 {
            run.fail(
                Invariant::D3,
                format!(
                    "subagents live: child {call} started {} times and ran {} turns with no new input",
                    logs[at].prompts, logs[at].empty
                ),
            );
        }
        let messages = plan
            .sends
            .iter()
            .filter(|send| send.to == index)
            .filter(|send| {
                tree.delivered
                    .contains(&(agent.state.clone(), ROOT.to_owned(), send.call.clone()))
            })
            .count();
        let expected = plan.sends.iter().filter(|send| send.to == index).count();
        let distinct: BTreeSet<&Vec<u8>> = logs[at].messages.iter().collect();
        run.checked(Invariant::D2);
        if logs[at].prompts != 1
            || messages != expected
            || distinct.len() != logs[at].messages.len()
            || logs[at].open > 0
        {
            run.fail(
                Invariant::D2,
                format!(
                    "subagents live: child {call} logged {} prompts, {messages} of {expected} sends in {} message inputs ({} distinct) and {} unclosed inputs",
                    logs[at].prompts,
                    logs[at].messages.len(),
                    distinct.len(),
                    logs[at].open
                ),
            );
        }
    }
    run.checked(Invariant::D3);
    if tree.undelivered().next().is_some() {
        run.fail(
            Invariant::D3,
            format!(
                "subagents live: sends the registry delivered rebuild as undelivered: {:?}",
                tree.undelivered()
                    .map(|sent| &sent.call)
                    .collect::<Vec<_>>()
            ),
        );
    }
}

async fn live_logs(memory: &MemoryGates, plan: &Plan) -> Result<Vec<Durable>, String> {
    let mut logs = Vec::new();
    for &at in &plan.roots {
        logs.push(durable(memory, &plan.agents[at].state).await?);
    }
    Ok(logs)
}

fn live_scenario(run: &mut Run, plan: &Plan) -> Result<(), String> {
    let clock = Clock::new();
    let seed = run.seed;
    let reference = Arc::new(MemoryGates::new());
    let (counted, _) = finished(
        "the live registry run",
        crate::host::entered(seed, &clock, || {
            epoch(seed, &clock, live_run(seed, &clock, plan, &reference, Crash::Never))
        }),
    )?;
    let total = counted.appends.load(Ordering::Acquire);
    let children = counted.children.get();
    let (at, after) = if !plan.sends.is_empty() && run.rng.chance(REPLY_CRASH_PPM) {
        run.cover("subagents_live_crash_after_reply");
        (counted.root_last.load(Ordering::Acquire), true)
    } else if !children.is_empty() && run.rng.chance(CHILD_CRASH_PPM) {
        (children[run.rng.pick(children.len())], true)
    } else {
        (run.rng.below(total), run.rng.below(2) == 0)
    };
    let memory = Arc::new(MemoryGates::new());
    let crash = if after { Crash::After(at) } else { Crash::Before(at) };
    let crashed = crate::host::entered(seed, &clock, || {
        epoch(seed, &clock, live_run(seed, &clock, plan, &memory, crash))
    });
    if matches!(crashed, (Ended::Finished, Some(Ok(_)))) {
        return Err(format!("the live run never crashed at gate append {at} of {total}"));
    }
    run.cover("subagents_live_crashed");
    let (reopened, tree, ids, rerun) = finished(
        &format!(
            "the reopened live run (crash {} gate append {at} of {total})",
            if after { "after" } else { "before" }
        ),
        crate::host::entered(seed, &clock, || {
            epoch(seed, &clock, live_reopened(seed, &clock, plan, &memory))
        }),
    )?;
    if reopened.children.iter().any(|child| child.started) {
        run.cover("subagents_live_reopened_started");
    }
    if reopened.undelivered().next().is_some() {
        run.cover("subagents_live_redelivered");
    }
    let logs = finished(
        "reading the live logs",
        crate::host::entered(seed, &clock, || epoch(seed, &clock, live_logs(&memory, plan))),
    )?;
    run.cover("subagents_live");
    judge_live(run, plan, &tree, &ids, &logs);
    run.checked(Invariant::D3);
    if !rerun.is_empty() {
        run.fail(
            Invariant::D3,
            format!("subagents live: children {rerun:?} had closed every turn before the crash and ran again after reopening"),
        );
    }
    Ok(())
}

