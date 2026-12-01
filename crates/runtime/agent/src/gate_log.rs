use std::sync::Arc;

use nanocode_gatelog::{
    Accepted, ClientId, Content, Entry, GateStore, ID_BYTES, InputClass, LiveEntry, Outcome,
    Session, ValueKind, hash,
};
use nanocode_gates::{GateSession, GatesError, Policy};
use nanocode_sync::{Actor, Stopped};
use nanocode_tool_host::embedded::HostFuture;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, value::RawValue};

use crate::{
    durability::StoreError,
    input::Prompt,
    one_log::{encoded, logged, raw},
    session_log::{
        LoggedEvent, Started, Submission, Submitted, TurnRecord, TurnState, now,
        submission_digest,
    },
    turn_log::{EventLog, Logged, Recording, TurnLog},
};

type Answered = Option<(TurnRecord, Option<LoggedEvent>)>;

#[derive(Serialize, Deserialize)]
struct Input {
    request_id: String,
    prompt: Prompt,
    hand: Option<String>,
    metadata: Box<RawValue>,
}

#[derive(Serialize, Deserialize)]
struct Withdrawn {
    request_id: String,
    outcome: u8,
}

#[derive(Serialize)]
struct Lifecycle<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    request_id: &'a str,
}

#[derive(Serialize)]
struct Finished<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    request_id: &'a str,
    status: &'static str,
    #[serde(flatten)]
    fields: &'a Map<String, Value>,
}

struct Held {
    id: ClientId,
    record: TurnRecord,
}

struct State {
    gates: GateSession,
    turns: Vec<Held>,
    running: Option<usize>,
    seq: u64,
}

pub struct GateLog {
    state: Actor<State>,
    session_id: Arc<str>,
}

fn refused(error: GatesError) -> StoreError {
    match error {
        GatesError::Store(error) => error,
        error => StoreError::NotCommitted(error.to_string()),
    }
}

fn stopped(_: Stopped) -> StoreError {
    StoreError::NotCommitted("the session's gate writer stopped".to_owned())
}

fn invalid(what: &str, error: &serde_json::Error) -> StoreError {
    StoreError::NotCommitted(format!("{what}: {error}"))
}

fn client(class: InputClass, request_id: &str) -> ClientId {
    let mut bytes = Vec::with_capacity(1 + request_id.len());
    bytes.push(class.byte());
    bytes.extend_from_slice(request_id.as_bytes());
    let mut id = [0; ID_BYTES];
    id.copy_from_slice(&hash(&bytes)[..ID_BYTES]);
    id
}

const fn outcome_of(state: TurnState) -> Option<Outcome> {
    match state {
        TurnState::Completed => Some(Outcome::Completed),
        TurnState::Failed => Some(Outcome::Failed),
        TurnState::Cancelled => Some(Outcome::Cancelled),
        TurnState::Queued | TurnState::Running => None,
    }
}

const fn state_of(outcome: Outcome) -> TurnState {
    match outcome {
        Outcome::Completed => TurnState::Completed,
        Outcome::Cancelled => TurnState::Cancelled,
        Outcome::Failed | Outcome::Interrupted => TurnState::Failed,
    }
}

fn inline(content: &Content) -> Result<&[u8], StoreError> {
    match content {
        Content::Inline(bytes) => Ok(bytes),
        Content::Chunks { .. } | Content::Same { .. } | Content::Workspace { .. } => Err(
            StoreError::NotCommitted("a turn input is not stored inline".to_owned()),
        ),
    }
}

fn queued(input: Input, seq: u64) -> Result<TurnRecord, StoreError> {
    let digest = submission_digest(&input.prompt, input.hand.as_deref())?;
    Ok(TurnRecord {
        request_id: input.request_id,
        state: TurnState::Queued,
        digest,
        prompt: Some(input.prompt),
        hand: input.hand,
        metadata: input.metadata,
        cancel_requested: false,
        note: None,
        first_seq: seq,
        last_seq: None,
        result: None,
        retry: None,
    })
}

fn close(
    record: &mut TurnRecord,
    state: TurnState,
    fields: &Map<String, Value>,
    seq: u64,
) -> Result<LoggedEvent, StoreError> {
    let body = raw(&Finished {
        kind: "result",
        request_id: &record.request_id,
        status: state.as_str(),
        fields,
    })?;
    record.state = state;
    record.prompt = None;
    record.note = None;
    record.retry = None;
    record.last_seq = Some(seq);
    record.result = Some(body.clone());
    Ok(logged(seq, Some(&record.request_id), now(), body))
}

impl State {
    fn rebuilt(gates: GateSession) -> Result<Self, StoreError> {
        let mut state = Self {
            gates,
            turns: Vec::new(),
            running: None,
            seq: 0,
        };
        let entries = state.gates.live().map_err(refused)?.entries().to_vec();
        for LiveEntry { entry, .. } in entries {
            state.replayed(entry)?;
        }
        Ok(state)
    }

    fn replayed(&mut self, entry: Entry) -> Result<(), StoreError> {
        match entry {
            Entry::Input {
                class: InputClass::Prompt,
                id,
                content,
            } => {
                let input: Input = serde_json::from_slice(inline(&content)?)
                    .map_err(|error| invalid("decode a turn input", &error))?;
                let seq = self.next();
                let record = queued(input, seq)?;
                self.turns.push(Held { id, record });
            }
            Entry::Input {
                class: InputClass::Edit,
                content,
                ..
            } => {
                let withdrawn: Withdrawn = serde_json::from_slice(inline(&content)?)
                    .map_err(|error| invalid("decode a withdrawn turn", &error))?;
                let outcome = Outcome::from_byte(withdrawn.outcome).ok_or_else(|| {
                    StoreError::NotCommitted("a withdrawn turn has no outcome".to_owned())
                })?;
                if let Some(index) = self.position(&withdrawn.request_id) {
                    let seq = self.next();
                    close(
                        &mut self.turns[index].record,
                        state_of(outcome),
                        &Map::new(),
                        seq,
                    )?;
                }
            }
            Entry::Value {
                what: ValueKind::Route,
                bytes,
            } => {
                self.running = self.turns.iter().position(|held| held.id[..] == bytes[..]);
                if let Some(index) = self.running {
                    self.turns[index].record.state = TurnState::Running;
                }
            }
            Entry::Close(outcome) => {
                if let Some(index) = self.running.take() {
                    let seq = self.next();
                    close(
                        &mut self.turns[index].record,
                        state_of(outcome),
                        &Map::new(),
                        seq,
                    )?;
                }
            }
            Entry::Input { .. }
            | Entry::Output { .. }
            | Entry::Result { .. }
            | Entry::Template(_)
            | Entry::Value { .. }
            | Entry::Summary(_)
            | Entry::Seen(_) => {}
        }
        Ok(())
    }

    const fn next(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    fn position(&self, request_id: &str) -> Option<usize> {
        self.turns
            .iter()
            .position(|held| held.record.request_id == request_id)
    }

    fn submitted(&mut self, submission: &Submission) -> Result<Submitted, StoreError> {
        let digest = submission_digest(&submission.prompt, submission.hand.as_deref())?;
        if let Some(index) = self.position(&submission.request_id) {
            let record = self.turns[index].record.clone();
            return Ok(if record.digest == digest {
                Submitted::Existing(record)
            } else {
                Submitted::Conflict(record)
            });
        }
        let input = Input {
            request_id: submission.request_id.clone(),
            prompt: submission.prompt.clone(),
            hand: submission.hand.clone(),
            metadata: submission.metadata.clone(),
        };
        let bytes =
            serde_json::to_vec(&input).map_err(|error| invalid("encode a turn input", &error))?;
        let id = client(InputClass::Prompt, &submission.request_id);
        let seq = self.next();
        let mut record = queued(input, seq)?;
        if self
            .gates
            .input(InputClass::Prompt, id, &bytes)
            .map_err(refused)?
            == Accepted::Duplicate
        {
            record.state = TurnState::Completed;
            record.prompt = None;
            return Ok(Submitted::Existing(record));
        }
        let body = raw(&Lifecycle {
            kind: "queued",
            request_id: &record.request_id,
        })?;
        let event = logged(seq, Some(&record.request_id), now(), body);
        self.turns.push(Held {
            id,
            record: record.clone(),
        });
        Ok(Submitted::Accepted { record, event })
    }

    fn started(&mut self, request_id: &str) -> Result<Option<Started>, StoreError> {
        let Some(index) = self.position(request_id) else {
            return Ok(None);
        };
        let previous = self.turns[index].record.state;
        if previous.is_terminal() {
            return Ok(None);
        }
        if previous == TurnState::Queued {
            let id = self.turns[index].id;
            self.gates
                .value(ValueKind::Route, id.to_vec())
                .map_err(refused)?;
            self.running = Some(index);
        }
        let seq = self.next();
        let held = &mut self.turns[index].record;
        held.state = TurnState::Running;
        held.note = None;
        held.retry = None;
        let body = raw(&Lifecycle {
            kind: "running",
            request_id,
        })?;
        Ok(Some(Started {
            previous,
            record: held.clone(),
            event: logged(seq, Some(request_id), now(), body),
        }))
    }

    async fn replied(&mut self, outcome: Outcome) -> Result<(), StoreError> {
        let resending = self.gates.writer().map_err(refused)?.sending().is_some();
        if resending {
            self.gates.flush().await.map_err(refused)?;
        } else {
            self.gates.reply(outcome).await.map_err(refused)?;
        }
        self.gates.published().map_err(refused)
    }

    async fn closed(
        &mut self,
        index: usize,
        state: TurnState,
        fields: &Map<String, Value>,
    ) -> Result<(TurnRecord, LoggedEvent), StoreError> {
        let Some(outcome) = outcome_of(state) else {
            return Err(StoreError::NotCommitted(format!(
                "a turn cannot finish as {}",
                state.as_str()
            )));
        };
        match self.running {
            Some(running) if running != index => {
                let withdrawn = Withdrawn {
                    request_id: self.turns[index].record.request_id.clone(),
                    outcome: outcome.byte(),
                };
                let bytes = serde_json::to_vec(&withdrawn)
                    .map_err(|error| invalid("encode a withdrawn turn", &error))?;
                let id = client(InputClass::Edit, &withdrawn.request_id);
                self.gates
                    .input(InputClass::Edit, id, &bytes)
                    .map_err(refused)?;
            }
            Some(_) => {
                self.replied(outcome).await?;
                self.running = None;
            }
            None => {
                let id = self.turns[index].id;
                self.gates
                    .value(ValueKind::Route, id.to_vec())
                    .map_err(refused)?;
                self.replied(outcome).await?;
            }
        }
        let seq = self.next();
        let record = &mut self.turns[index].record;
        let event = close(record, state, fields, seq)?;
        Ok((record.clone(), event))
    }

    async fn finished(
        &mut self,
        request_id: &str,
        state: TurnState,
        fields: &Map<String, Value>,
    ) -> Result<Option<(TurnRecord, LoggedEvent)>, StoreError> {
        let Some(index) = self.position(request_id) else {
            return Ok(None);
        };
        if self.turns[index].record.state.is_terminal() {
            return Ok(None);
        }
        self.closed(index, state, fields).await.map(Some)
    }

    async fn cancelled(
        &mut self,
        request_id: &str,
        fields: &Map<String, Value>,
    ) -> Result<Answered, StoreError> {
        let Some(index) = self.position(request_id) else {
            return Ok(None);
        };
        let record = &mut self.turns[index].record;
        match record.state {
            TurnState::Queued => {
                let (record, event) = self.closed(index, TurnState::Cancelled, fields).await?;
                Ok(Some((record, Some(event))))
            }
            TurnState::Running => {
                record.cancel_requested = true;
                Ok(Some((record.clone(), None)))
            }
            TurnState::Completed | TurnState::Failed | TurnState::Cancelled => {
                Ok(Some((record.clone(), None)))
            }
        }
    }

    async fn withdrawn(
        &mut self,
        request_id: &str,
        digest: &str,
    ) -> Result<Option<(TurnRecord, LoggedEvent)>, StoreError> {
        let Some(index) = self.position(request_id) else {
            return Ok(None);
        };
        let record = &self.turns[index].record;
        if record.state != TurnState::Queued || record.digest != digest {
            return Ok(None);
        }
        let fields = Map::from_iter([
            ("cancelled".to_owned(), Value::Bool(true)),
            ("steered".to_owned(), Value::Bool(true)),
        ]);
        self.closed(index, TurnState::Cancelled, &fields)
            .await
            .map(Some)
    }
}

impl GateLog {
    pub async fn open(
        store: Arc<dyn GateStore>,
        session_id: &str,
        policy: Policy,
    ) -> Result<Self, StoreError> {
        let gates = GateSession::open(store, Session::new(session_id), policy)
            .await
            .map_err(refused)?;
        let state = State::rebuilt(gates)?;
        let state = Actor::spawn(state).map_err(|error| StoreError::NotCommitted(error.to_string()))?;
        Ok(Self {
            state,
            session_id: Arc::from(session_id),
        })
    }

    #[must_use]
    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub async fn submit(&self, submission: &Submission) -> Result<Submitted, StoreError> {
        let submission = submission.clone();
        self.state
            .run(move |state| Box::pin(async move { state.submitted(&submission) }))
            .await
            .map_err(stopped)?
    }

    async fn recorded(&self, recording: Recording<'_>) -> Result<Vec<LoggedEvent>, String> {
        let encoded = encoded(&recording)?;
        let at = now();
        let first = self
            .state
            .run(move |state| {
                Box::pin(async move {
                    let first = state.seq + 1;
                    state.seq += encoded.len() as u64;
                    (first, encoded)
                })
            })
            .await
            .map_err(|error| stopped(error).to_string())?;
        let (first, encoded) = first;
        Ok(encoded
            .into_iter()
            .zip(first..)
            .map(|((_, live, request_id), seq)| logged(seq, request_id.as_deref(), at, live))
            .collect())
    }
}

impl EventLog for GateLog {
    fn record<'a>(
        &'a self,
        recording: Recording<'a>,
    ) -> HostFuture<'a, Result<Vec<LoggedEvent>, String>> {
        Box::pin(self.recorded(recording))
    }

    fn flush(&self) -> Logged<'_, ()> {
        Box::pin(async { Ok(()) })
    }
}

impl TurnLog for GateLog {
    fn turn<'a>(&'a self, request_id: &'a str) -> Logged<'a, Option<TurnRecord>> {
        let id = request_id.to_owned();
        Box::pin(async move {
            self.state
                .run(move |state| {
                    Box::pin(async move {
                        state
                            .position(&id)
                            .map(|index| state.turns[index].record.clone())
                    })
                })
                .await
                .map_err(stopped)
        })
    }

    fn pending(&self) -> Logged<'_, Vec<TurnRecord>> {
        Box::pin(async move {
            self.state
                .run(|state| {
                    Box::pin(async move {
                        state
                            .turns
                            .iter()
                            .filter(|held| !held.record.state.is_terminal())
                            .map(|held| held.record.clone())
                            .collect()
                    })
                })
                .await
                .map_err(stopped)
        })
    }

    fn start<'a>(&'a self, request_id: &'a str) -> Logged<'a, Option<Started>> {
        let id = request_id.to_owned();
        Box::pin(async move {
            self.state
                .run(move |state| Box::pin(async move { state.started(&id) }))
                .await
                .map_err(stopped)?
        })
    }

    fn finish<'a>(
        &'a self,
        request_id: &'a str,
        state: TurnState,
        fields: &'a Map<String, Value>,
    ) -> Logged<'a, Option<(TurnRecord, LoggedEvent)>> {
        let id = request_id.to_owned();
        let fields = fields.clone();
        Box::pin(async move {
            self.state
                .run(move |held| Box::pin(async move { held.finished(&id, state, &fields).await }))
                .await
                .map_err(stopped)?
        })
    }

    fn cancel<'a>(
        &'a self,
        request_id: &'a str,
        fields: &'a Map<String, Value>,
    ) -> Logged<'a, Answered> {
        let id = request_id.to_owned();
        let fields = fields.clone();
        Box::pin(async move {
            self.state
                .run(move |state| Box::pin(async move { state.cancelled(&id, &fields).await }))
                .await
                .map_err(stopped)?
        })
    }

    fn withdraw_steered<'a>(
        &'a self,
        request_id: &'a str,
        digest: &'a str,
    ) -> Logged<'a, Option<(TurnRecord, LoggedEvent)>> {
        let id = request_id.to_owned();
        let digest = digest.to_owned();
        Box::pin(async move {
            self.state
                .run(move |state| Box::pin(async move { state.withdrawn(&id, &digest).await }))
                .await
                .map_err(stopped)?
        })
    }
}
