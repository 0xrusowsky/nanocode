use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use nanocode_durability_core::{
    Append, Decision, Digest, Fact, FactLog, FactLogs, FactSink, FoldError, IntentTarget, Marker,
    Outcome as FactOutcome, OwnedFact, OwnedState, OwnerId, OwnerToken, Replay, StateStore,
    StoreError, StoreFuture, StoreRecord, StoredFact, StoredState, TurnStatus, Value,
};
use nanocode_gatelog::{Block, Call, Effect, GateStore, Key, Outcome, Session, ValueKind, hash};
use nanocode_sync::{AtomMap, Inbox, OnceCell};
use serde_json::value::RawValue;

use crate::effects::Tools;
use crate::extract::Extract;
use crate::input::framed;
use crate::task::GateTask;
use crate::writer::{Batch, GateSession, GatesError, Policy};

pub type SharedGates = Arc<dyn GateStore + Send + Sync>;

#[derive(Clone)]
pub struct GateConfig {
    pub store: SharedGates,
    pub policy: Policy,
    pub extract: Arc<dyn Extract>,
    pub tools: Arc<dyn Tools>,
    pub workspace: bool,
}

#[derive(Debug, Default)]
pub(crate) struct FactState {
    pub(crate) blobs: Vec<Digest>,
    pub(crate) turn: String,
    pub(crate) calls: u64,
    pub(crate) unkeyed: u64,
    pub(crate) uses: HashMap<String, (u64, u64)>,
    pub(crate) resulted: HashSet<(u64, u64)>,
}

impl FactState {
    pub(crate) fn closed(&mut self) {
        let blobs = std::mem::take(&mut self.blobs);
        *self = Self {
            blobs,
            ..Self::default()
        };
    }

    pub(crate) fn output(&mut self, call: u64, blocks: &[Block]) {
        for (block, kind) in blocks.iter().enumerate() {
            if let Block::ToolUse { id, .. } = kind {
                self.uses.insert(id.clone(), (call, block as u64));
            }
        }
        self.calls = call + 1;
    }

    pub(crate) fn id_of(&self, call: u64, block: u64) -> Option<&str> {
        self.uses
            .iter()
            .find(|(_, at)| **at == (call, block))
            .map(|(id, _)| id.as_str())
    }
}

#[derive(Clone)]
pub(crate) struct Appended {
    facts: Vec<StoredFact>,
    blobs: Vec<(Digest, Box<RawValue>)>,
}

const fn kept(fact: &StoredFact) -> bool {
    match fact {
        Fact::Input(_) | Fact::ModelOut(_) | Fact::Intent(_) | Fact::EffectResult(_) => true,
        Fact::Decision(decision) => !matches!(decision, Decision::Host { .. }),
        Fact::Marker(Marker::Status { status, .. }) => {
            matches!(status, TurnStatus::Finished { .. })
        }
        Fact::Marker(Marker::Blob { .. }) => true,
        Fact::Base(_) | Fact::Marker(_) => false,
    }
}

const fn gates(fact: &StoredFact, at_risk: bool) -> bool {
    match fact {
        Fact::Intent(_) => true,
        Fact::Marker(Marker::Status { status, .. }) => {
            matches!(status, TurnStatus::Finished { .. })
        }
        Fact::ModelOut(_) => at_risk,
        _ => false,
    }
}

const fn closing(outcome: &FactOutcome) -> Outcome {
    match outcome {
        FactOutcome::Completed => Outcome::Completed,
        FactOutcome::Failed => Outcome::Failed,
        FactOutcome::Cancelled => Outcome::Cancelled,
    }
}

impl GateSession {
    pub(crate) async fn facts(
        &mut self,
        appended: Vec<Arc<Appended>>,
        extract: &dyn Extract,
        keys: &AtomMap<String, Key>,
    ) -> Result<(), GatesError> {
        for appended in appended {
            let blobs: BTreeMap<Digest, &RawValue> = appended
                .blobs
                .iter()
                .map(|(digest, json)| (*digest, &**json))
                .collect();
            for fact in &appended.facts {
                if let Fact::Marker(Marker::Blob { digest, .. }) = fact {
                    self.facts.blobs.push(*digest);
                    continue;
                }
                if !kept(fact) {
                    continue;
                }
                let owned = self.owned(fact, &blobs)?;
                self.fact(owned, extract, keys).await?;
            }
        }
        Ok(())
    }

    fn owned(
        &self,
        fact: &StoredFact,
        blobs: &BTreeMap<Digest, &RawValue>,
    ) -> Result<OwnedFact<Box<RawValue>>, GatesError> {
        let known = &self.facts.blobs;
        fact.try_map(
            |value| match value {
                Value::Inline(json) => Ok(json.clone()),
                Value::Blob(blob) => known
                    .get(blob.index() as usize)
                    .and_then(|digest| blobs.get(digest))
                    .map(|json| (*json).to_owned())
                    .ok_or_else(|| {
                        GatesError::Facts(format!(
                            "fact names blob {} without its value",
                            blob.index()
                        ))
                    }),
            },
            |decision| Ok(decision.clone()),
        )
    }

    async fn fact(
        &mut self,
        fact: OwnedFact<Box<RawValue>>,
        extract: &dyn Extract,
        keys: &AtomMap<String, Key>,
    ) -> Result<(), GatesError> {
        match fact {
            Fact::Input(input) => {
                self.facts.turn.clone_from(&input.turn);
                let framed = framed(&input, self.facts.unkeyed);
                if !framed.keyed {
                    self.facts.unkeyed += 1;
                }
                self.input(framed.class, framed.id, &framed.bytes)?;
            }
            Fact::ModelOut(out) => {
                let extracted = extract.blocks(&out.response).map_err(GatesError::Facts)?;
                let call = self.facts.calls;
                self.facts.output(call, &extracted.blocks);
                self.output(
                    call,
                    extracted.blocks,
                    extracted.cost,
                    extracted.retrievable,
                )
                .await?;
            }
            Fact::Intent(intent) => {
                let id = match &intent.target {
                    IntentTarget::ToolUse(_) => intent.call_id.as_str(),
                    IntentTarget::Nested { parent, .. } => parent.as_str(),
                };
                self.gate_call(id, keys).await?;
            }
            Fact::EffectResult(result) => {
                let Some(&(call, block)) = self.facts.uses.get(&result.call_id) else {
                    return Ok(());
                };
                if self.facts.resulted.contains(&(call, block)) {
                    return Ok(());
                }
                let (status, bytes) = extract.result(&result.output).map_err(GatesError::Facts)?;
                self.result(call, block, status, &bytes)?;
                self.facts.resulted.insert((call, block));
            }
            Fact::Decision(decision) => match decision {
                Decision::Time { unix_millis } => {
                    self.value(ValueKind::Time, unix_millis.to_le_bytes().to_vec())?;
                }
                Decision::Id { id } => self.value(ValueKind::Id, id.into_bytes())?,
                Decision::Route { model } => self.value(ValueKind::Route, model.into_bytes())?,
                Decision::Host { .. } => {}
                Decision::Backend(body) => {
                    let body = body.get().as_bytes();
                    self.template(hash(body), body).await?;
                }
            },
            Fact::Marker(Marker::Status {
                status: TurnStatus::Finished { outcome, .. },
                ..
            }) => {
                self.reply(closing(&outcome)).await?;
                self.published()?;
                self.facts.closed();
                keys.update(nanocode_sync::Map::clear);
            }
            Fact::Base(_) | Fact::Marker(_) => {}
        }
        Ok(())
    }

    pub(crate) async fn gate_call(
        &mut self,
        id: &str,
        keys: &AtomMap<String, Key>,
    ) -> Result<(), GatesError> {
        if keys.contains_key(id) {
            return Ok(());
        }
        let Some(&(call, _)) = self.facts.uses.get(id) else {
            return Err(GatesError::Facts(format!(
                "call {id} has no tool use in the open turn"
            )));
        };
        let mut calls: Vec<Call> = self
            .facts
            .uses
            .iter()
            .filter(|(_, at)| at.0 == call && !self.facts.resulted.contains(at))
            .map(|(known, at)| Call {
                call: at.0,
                block: at.1,
                effect: if known == id {
                    Effect::External
                } else {
                    Effect::None
                },
            })
            .collect();
        calls.sort_by_key(|call| call.block);
        if let Batch::Gated { keys: gated, .. } = self.batch(calls).await? {
            for (call, key) in gated {
                if let Some(known) = self.facts.id_of(call.call, call.block) {
                    keys.insert(known.to_owned(), key);
                }
            }
        }
        Ok(())
    }
}

struct Collect {
    next: u64,
    facts: Vec<StoredFact>,
    blobs: Vec<(Digest, Box<RawValue>)>,
}

impl FactSink for Collect {
    fn next(&self) -> u64 {
        self.next
    }

    fn put_blob(&mut self, digest: &Digest, json: &RawValue) -> Result<(), FoldError> {
        self.blobs.push((*digest, json.to_owned()));
        Ok(())
    }

    fn put_interned(&mut self, digest: &Digest, json: &RawValue) -> Result<(), FoldError> {
        self.put_blob(digest, json)
    }

    fn append(&mut self, fact: StoredFact) -> Result<u64, FoldError> {
        let seq = self.next;
        self.next += 1;
        self.facts.push(fact);
        Ok(seq)
    }
}

pub(crate) fn stored(error: GatesError) -> StoreError {
    match error {
        GatesError::Fenced(_) => StoreError::Fenced,
        GatesError::Store(error) => error,
        GatesError::Uncommitted => StoreError::NotCommitted(error.to_string()),
        other => StoreError::Backend(other.to_string()),
    }
}

pub struct GateFactLog {
    pub(crate) config: Arc<GateConfig>,
    session: Session,
    task: OnceCell<GateTask>,
    next: AtomicU64,
    buffered: Inbox<Arc<Appended>>,
    pub(crate) keys: Arc<AtomMap<String, Key>>,
}

impl GateFactLog {
    #[must_use]
    pub fn new(config: Arc<GateConfig>, session: Session) -> Self {
        Self {
            config,
            session,
            task: OnceCell::new(),
            next: AtomicU64::new(1),
            buffered: Inbox::default(),
            keys: Arc::new(AtomMap::new()),
        }
    }

    pub async fn task(&self) -> Result<&GateTask, GatesError> {
        self.task
            .get_or_try_init(|| {
                GateTask::open(
                    Arc::clone(&self.config.store) as Arc<dyn GateStore>,
                    self.session.clone(),
                    self.config.policy,
                )
            })
            .await
    }

    pub(crate) async fn apply(&self, call: Option<String>) -> Result<(), GatesError> {
        let task = self.task().await?;
        let drained = self.buffered.drain();
        task.facts(
            drained,
            Arc::clone(&self.config.extract),
            Arc::clone(&self.keys),
            call,
        )
        .await
    }
}

impl FactLog for GateFactLog {
    fn replay(&self) -> StoreFuture<'_, Result<Replay, StoreError>> {
        Box::pin(async move {
            let task = self.task().await.map_err(stored)?;
            let drained = self.buffered.drain();
            let facts = task
                .rebuild(
                    drained,
                    Arc::clone(&self.config.extract),
                    Arc::clone(&self.config.tools),
                    Arc::clone(&self.keys),
                )
                .await
                .map_err(stored)?;
            let facts: Vec<(u64, StoredFact)> = facts
                .iter()
                .zip(1_u64..)
                .map(|(fact, seq)| {
                    let stored: Result<StoredFact, std::convert::Infallible> = fact.try_map(
                        |json| Ok(Value::Inline(json.clone())),
                        |decision| Ok(decision.clone()),
                    );
                    match stored {
                        Ok(stored) => (seq, stored),
                        Err(never) => match never {},
                    }
                })
                .collect();
            self.next.store(facts.len() as u64 + 1, Ordering::Release);
            Ok(Replay {
                snapshot: None,
                facts,
                blobs: BTreeMap::new(),
            })
        })
    }

    fn append(&self, after: u64, write: Append) -> StoreFuture<'_, Result<u64, StoreError>> {
        Box::pin(async move {
            let next = self.next.load(Ordering::Acquire);
            if after + 1 != next {
                return Err(StoreError::NotCommitted(format!(
                    "a fold at fact {after} appends to a gate log at fact {}",
                    next - 1
                )));
            }
            let mut sink = Collect {
                next,
                facts: Vec::new(),
                blobs: Vec::new(),
            };
            let unseen = Replay {
                snapshot: None,
                facts: Vec::new(),
                blobs: BTreeMap::new(),
            };
            let seq = write(unseen, &mut sink).map_err(StoreError::from)?;
            if self
                .next
                .compare_exchange(next, sink.next, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return Err(StoreError::NotCommitted(
                    "another append moved the gate log".to_owned(),
                ));
            }
            let at_risk = self.config.policy.at_risk.max.is_some();
            let gate = sink.facts.iter().any(|fact| gates(fact, at_risk));
            self.buffered.push(Arc::new(Appended {
                facts: sink.facts,
                blobs: sink.blobs,
            }));
            if gate {
                self.apply(None).await.map_err(stored)?;
            }
            Ok(seq)
        })
    }

    fn logs_facts(&self) -> StoreFuture<'_, Result<bool, StoreError>> {
        Box::pin(async { Ok(true) })
    }
}

pub struct GateFacts {
    config: Arc<GateConfig>,
    logs: AtomMap<String, Arc<GateFactLog>>,
}

impl GateFacts {
    #[must_use]
    pub fn new(config: GateConfig) -> Self {
        Self {
            config: Arc::new(config),
            logs: AtomMap::new(),
        }
    }

    #[must_use]
    pub fn log(&self, state: &str) -> Arc<GateFactLog> {
        if let Some(log) = self.logs.get(state) {
            return log;
        }
        let made = Arc::new(GateFactLog::new(
            Arc::clone(&self.config),
            Session::new(state),
        ));
        self.logs.update(|logs| {
            if let Some(log) = logs.get(state) {
                return Arc::clone(log);
            }
            logs.insert(state.to_owned(), Arc::clone(&made));
            Arc::clone(&made)
        })
    }
}

impl FactLogs for GateFacts {
    fn scoped(&self, state: &str, _turns: bool) -> Arc<dyn FactLog> {
        self.log(state)
    }
}

pub struct GateStateStore {
    facts: Arc<GateFacts>,
}

impl GateStateStore {
    #[must_use]
    pub const fn new(facts: Arc<GateFacts>) -> Self {
        Self { facts }
    }
}

fn facts_only() -> StoreError {
    StoreError::Backend(
        "a minimum write set session keeps only facts; state payloads are never written".to_owned(),
    )
}

const EMPTY: StoredState = StoredState {
    revision: 0,
    payload: None,
};

impl StateStore for GateStateStore {
    fn facts(&self) -> Option<Arc<dyn FactLogs>> {
        Some(Arc::clone(&self.facts) as Arc<dyn FactLogs>)
    }

    fn facts_only(&self) -> bool {
        true
    }

    fn read_record<'a>(
        &'a mut self,
        _state_id: &'a str,
        _key: &'a str,
    ) -> StoreFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn peek<'a>(
        &'a mut self,
        _state_id: &'a str,
    ) -> StoreFuture<'a, Result<StoredState, StoreError>> {
        Box::pin(async { Ok(EMPTY) })
    }

    fn acquire<'a>(
        &'a mut self,
        _state_id: &'a str,
        owner_id: OwnerId,
    ) -> StoreFuture<'a, Result<OwnedState, StoreError>> {
        Box::pin(async move {
            Ok(OwnedState {
                owner: OwnerToken::new(owner_id, 0),
                state: EMPTY,
            })
        })
    }

    fn replace<'a>(
        &'a mut self,
        _state_id: &'a str,
        _owner: &'a OwnerToken,
        _expected_revision: u64,
        _payload: &'a str,
        _records: &'a [StoreRecord],
    ) -> StoreFuture<'a, Result<u64, StoreError>> {
        Box::pin(async { Err(facts_only()) })
    }
}
