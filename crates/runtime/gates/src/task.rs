use std::sync::Arc;

use nanocode_durability_core::OwnedFact;
use nanocode_gatelog::{
    Accepted, Block, Call, ClientId, Committed, Entry, GateStore, Hash, Head, InputClass, Key,
    Outcome, Session, Status, ValueKind,
};
use nanocode_sync::{Actor, AtomMap};
use serde_json::value::RawValue;

use crate::effects::Tools;
use crate::extract::Extract;
use crate::facts::Appended;
use crate::open::{Recovery, Unresolved};
use crate::writer::{Batch, GateSession, GatesError, Policy};

macro_rules! owned {
    ($task:expr, |$session:ident| $body:expr) => {
        $task
            .actor
            .run(move |$session: &mut GateSession| Box::pin(async move { $body }))
            .await
            .map_err(|_| GatesError::Stopped)?
    };
}

#[derive(Clone)]
pub struct GateTask {
    actor: Actor<GateSession>,
}

impl GateTask {
    pub async fn open(
        store: Arc<dyn GateStore>,
        session: Session,
        policy: Policy,
    ) -> Result<Self, GatesError> {
        let opened = GateSession::open(store, session, policy).await?;
        let actor = Actor::spawn(opened).map_err(|_| GatesError::Stopped)?;
        Ok(Self { actor })
    }

    pub async fn fenced(&self) -> Result<Option<Head>, GatesError> {
        Ok(owned!(self, |session| session.fenced()))
    }

    pub async fn head(&self) -> Result<Head, GatesError> {
        owned!(self, |session| session.live().map(|live| live.head()))
    }

    pub async fn input(
        &self,
        class: InputClass,
        id: ClientId,
        bytes: Vec<u8>,
    ) -> Result<Accepted, GatesError> {
        owned!(self, |session| session.input(class, id, &bytes))
    }

    pub async fn template(&self, digest: Hash, body: Vec<u8>) -> Result<(), GatesError> {
        owned!(self, |session| session.template(digest, &body).await)
    }

    pub async fn value(&self, what: ValueKind, bytes: Vec<u8>) -> Result<(), GatesError> {
        owned!(self, |session| session.value(what, bytes))
    }

    pub async fn output(
        &self,
        call: u64,
        blocks: Vec<Block>,
        cost: u64,
        retrievable: bool,
    ) -> Result<Option<Committed>, GatesError> {
        owned!(self, |session| session
            .output(call, blocks, cost, retrievable)
            .await)
    }

    pub async fn batch(&self, calls: Vec<Call>) -> Result<Batch, GatesError> {
        owned!(self, |session| session.batch(calls).await)
    }

    pub async fn result(
        &self,
        call: u64,
        block: u64,
        status: Status,
        bytes: Vec<u8>,
    ) -> Result<(), GatesError> {
        owned!(self, |session| session.result(call, block, status, &bytes))
    }

    pub async fn reply(&self, outcome: Outcome) -> Result<Committed, GatesError> {
        owned!(self, |session| session.reply(outcome).await)
    }

    pub async fn published(&self) -> Result<(), GatesError> {
        owned!(self, |session| session.published())
    }

    pub async fn flush(&self) -> Result<Committed, GatesError> {
        owned!(self, |session| session.flush().await)
    }

    pub async fn unresolved(&self) -> Result<Vec<Unresolved>, GatesError> {
        owned!(self, |session| session.unresolved())
    }

    pub async fn recovered(
        &self,
        open: Unresolved,
        recovery: Recovery,
    ) -> Result<bool, GatesError> {
        owned!(self, |session| session.recovered(open, recovery))
    }

    pub async fn compact(
        &self,
        template: Hash,
        summary: Vec<u8>,
        retained: Vec<Entry>,
    ) -> Result<Committed, GatesError> {
        owned!(self, |session| session
            .compact(template, &summary, retained)
            .await)
    }

    pub(crate) async fn facts(
        &self,
        appended: Vec<Arc<Appended>>,
        extract: Arc<dyn Extract>,
        keys: Arc<AtomMap<String, Key>>,
        call: Option<String>,
    ) -> Result<(), GatesError> {
        owned!(self, |session| {
            session.facts(appended, &*extract, &keys).await?;
            match call {
                Some(call) => session.gate_call(&call, &keys).await,
                None => Ok(()),
            }
        })
    }

    pub(crate) async fn rebuild(
        &self,
        appended: Vec<Arc<Appended>>,
        extract: Arc<dyn Extract>,
        tools: Arc<dyn Tools>,
        keys: Arc<AtomMap<String, Key>>,
    ) -> Result<Vec<OwnedFact<Box<RawValue>>>, GatesError> {
        owned!(self, |session| {
            session.facts(appended, &*extract, &keys).await?;
            session.rebuild(&*extract, &*tools, &keys).await
        })
    }
}
