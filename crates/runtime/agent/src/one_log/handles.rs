use std::{
    future::Future,
    sync::{Arc, Weak},
    time::Duration,
};

use nanocode_sync::{Atom, AtomMap, Signal};

use super::OneLog;
use crate::{durability::StoreError, thread_scope::sim};

#[derive(Default)]
pub(crate) struct Handles {
    scopes: AtomMap<Arc<str>, Writer>,
    fences: AtomMap<Arc<str>, Arc<Flight>>,
}

#[derive(Clone)]
enum Writer {
    Opening(Arc<Flight>),
    Live(Weak<OneLog>),
}

#[derive(Default)]
struct Flight {
    done: Signal,
    failed: Atom<Option<StoreError>>,
}

enum Step {
    Shared(Arc<OneLog>),
    Wait(Arc<Flight>),
    Lead(Arc<Flight>),
}

pub(crate) struct Registration {
    handles: Weak<Handles>,
    scope: Arc<str>,
}

impl Drop for Registration {
    fn drop(&mut self) {
        if let Some(handles) = self.handles.upgrade() {
            handles.released(&self.scope);
        }
    }
}

struct Leading<'a> {
    handles: &'a Handles,
    scope: Arc<str>,
    flight: Arc<Flight>,
}

impl Drop for Leading<'_> {
    fn drop(&mut self) {
        self.handles.scopes.remove_if(
            &self.scope,
            |writer| matches!(writer, Writer::Opening(flight) if Arc::ptr_eq(flight, &self.flight)),
        );
        self.flight.done.fire();
    }
}

fn queued(started: nanocode_platform::Instant) -> StoreError {
    let waited = nanocode_platform::elapsed(started);
    StoreError::Queued {
        ahead: 1,
        depth: 0,
        waited_ms: u64::try_from(waited.as_millis()).unwrap_or(u64::MAX),
    }
}

async fn waited(
    flight: &Flight,
    within: Option<Duration>,
    started: nanocode_platform::Instant,
) -> Result<(), StoreError> {
    let Some(within) = within else {
        flight.done.wait().await;
        return Ok(());
    };
    let left = within.saturating_sub(nanocode_platform::elapsed(started));
    match nanocode_platform::timeout(left, flight.done.wait()).await {
        Ok(()) => Ok(()),
        Err(_) => Err(queued(started)),
    }
}

impl Handles {
    pub(crate) async fn writer<F, Fut>(
        self: &Arc<Self>,
        scope: &str,
        within: Option<Duration>,
        open: F,
    ) -> Result<Arc<OneLog>, StoreError>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<Arc<OneLog>, StoreError>>,
    {
        assert!(!scope.is_empty(), "a turn log writer names its scope");
        let scope: Arc<str> = Arc::from(scope);
        let started = nanocode_platform::now();
        loop {
            match self.step(&scope) {
                Step::Shared(log) if sim::mutated(sim::Mutation::SecondClaimCold) => {
                    drop(log);
                    return open().await;
                }
                Step::Shared(log) if sim::mutated(sim::Mutation::SharesMovedWriter) => {
                    return Ok(log);
                }
                Step::Shared(log) => match log.current().await {
                    Ok(()) if log.serves() => return Ok(log),
                    Ok(()) => {}
                    Err(StoreError::Fenced) => {
                        assert!(!log.serves(), "a writer the store fenced never serves");
                    }
                    Err(error) => return Err(error),
                },
                Step::Lead(flight) => return self.led(scope, flight, open()).await,
                Step::Wait(flight) => {
                    waited(&flight, within, started).await?;
                    if let Some(error) = flight.failed.read(Clone::clone) {
                        return Err(error);
                    }
                }
            }
        }
    }

    fn step(&self, scope: &Arc<str>) -> Step {
        let flight = Arc::new(Flight::default());
        let (step, stale) = self.scopes.update(|scopes| {
            let stale = match scopes.get(scope).cloned() {
                Some(Writer::Opening(running)) => return (Step::Wait(running), None),
                Some(Writer::Live(live)) => match live.upgrade() {
                    Some(log) if log.serves() => return (Step::Shared(log), None),
                    stale => stale,
                },
                None => None,
            };
            scopes.insert(Arc::clone(scope), Writer::Opening(Arc::clone(&flight)));
            (Step::Lead(Arc::clone(&flight)), stale)
        });
        if let Some(stale) = stale {
            stale.supersede();
            assert!(!stale.serves(), "a superseded writer never serves again");
        }
        step
    }

    async fn led(
        self: &Arc<Self>,
        scope: Arc<str>,
        flight: Arc<Flight>,
        opened: impl Future<Output = Result<Arc<OneLog>, StoreError>>,
    ) -> Result<Arc<OneLog>, StoreError> {
        let leading = Leading {
            handles: self,
            scope: Arc::clone(&scope),
            flight: Arc::clone(&flight),
        };
        let log = match opened.await {
            Ok(log) => log,
            Err(error) => {
                flight.failed.set(Some(error.clone()));
                drop(leading);
                return Err(error);
            }
        };
        assert!(log.serves(), "a freshly opened writer serves its scope");
        let published = self.scopes.update(|scopes| match scopes.get(&scope) {
            Some(Writer::Opening(running)) if Arc::ptr_eq(running, &flight) => {
                scopes.insert(Arc::clone(&scope), Writer::Live(Arc::downgrade(&log)));
                true
            }
            _ => false,
        });
        assert!(
            published,
            "only the leader of a scope's open publishes its writer"
        );
        let registration = Registration {
            handles: Arc::downgrade(self),
            scope,
        };
        assert!(
            log.registered.put(registration).is_none(),
            "a writer registers once"
        );
        drop(leading);
        Ok(log)
    }

    pub(crate) async fn fence(&self, scope: &str) -> Result<(), StoreError> {
        let scope: Arc<str> = Arc::from(scope);
        let flight = Arc::new(Flight::default());
        drop(self.fences.insert(Arc::clone(&scope), Arc::clone(&flight)));
        let held = loop {
            let step = self
                .scopes
                .update(|scopes| match scopes.get(&scope).cloned() {
                    Some(Writer::Opening(running)) => Err(running),
                    held => {
                        scopes.insert(Arc::clone(&scope), Writer::Opening(Arc::clone(&flight)));
                        Ok(held)
                    }
                });
            match step {
                Ok(held) => break held,
                Err(running) => running.done.wait().await,
            }
        };
        let Some(Writer::Live(live)) = held else {
            return Ok(());
        };
        let Some(log) = live.upgrade() else {
            return Ok(());
        };
        let sealed = super::over::handed_over(&log).await;
        log.supersede();
        sealed
    }

    pub(crate) fn unfence(&self, scope: &str) {
        let Some(flight) = self.fences.remove_if(scope, |_| true) else {
            return;
        };
        self.scopes.remove_if(
            scope,
            |writer| matches!(writer, Writer::Opening(running) if Arc::ptr_eq(running, &flight)),
        );
        flight.done.fire();
    }

    pub(crate) async fn settled(
        &self,
        scope: &str,
        within: Option<Duration>,
    ) -> Result<(), StoreError> {
        match self.fences.get(scope) {
            Some(flight) => waited(&flight, within, nanocode_platform::now()).await,
            None => Ok(()),
        }
    }

    fn released(&self, scope: &str) {
        self.scopes.remove_if(
            scope,
            |writer| matches!(writer, Writer::Live(live) if live.strong_count() == 0),
        );
    }
}
