use std::sync::{
    Arc,
    atomic::{AtomicU32, Ordering},
};

use nanocode_agent_core::{NanocodeError, Result as AgentResult};
use nanocode_durability::{DurableSession, facts::FactLog};
use nanocode_sync::SwapOption;

use crate::{
    CodexBuilder,
    client::responses::{ResponseHistory, ResponseItem},
    execution::{
        ExecutionAdmission, ExecutionContinuation, ExecutionFuture, ExecutionOutput,
        ExecutionPolicy, ExecutionStepAdmission,
    },
    session::{SessionId, SessionSnapshot},
};

use super::{CodexFacts, CodexFold};

struct Resumed {
    snapshot: SessionSnapshot,
    settings: Option<super::Settings>,
    open: Option<String>,
    logical_turn: (u64, Option<String>),
}

fn invalid(reason: &str) -> NanocodeError {
    NanocodeError::InvalidCheckpoint(format!("a facts-only Codex session {reason}"))
}

fn resumed(fold: &CodexFold, state_id: &str) -> AgentResult<Option<Resumed>> {
    let history = fold.resumable_history();
    if history.is_empty() {
        return Ok(None);
    }
    let model = fold
        .template()
        .and_then(|(template, _)| template.get("model"))
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| invalid("holds history without its request template"))?;
    let (workspace, context) = fold
        .context()
        .ok_or_else(|| invalid("holds history without its canonical context"))?;
    let rendered = fold.rendered_template();
    let prompt_cache_key = rendered.map_or(state_id, |(template, _)| template.prompt_cache_key());
    let open = fold.open_turn().map(str::to_owned);
    let logical_turn = fold
        .logical_turn()
        .map_or((0, None), |(turn, owner)| (turn, owner.map(str::to_owned)));
    let prefix = (!fold.prefix().is_empty()).then(|| Arc::from(fold.prefix().to_vec()));
    Ok(Some(Resumed {
        snapshot: SessionSnapshot::from_facts(
            model.to_owned(),
            state_id.to_owned(),
            prompt_cache_key.to_owned(),
            workspace.to_owned(),
            prefix,
            context.clone(),
            ResponseHistory::new(history),
            fold.client_authored().clone(),
            fold.settings(),
            fold.reasoning().cloned().unwrap_or_default(),
        )
        .continuing(
            fold.continuation()
                .filter(|_| !crate::sim::mutated(crate::sim::Mutation::ContinuationUnrestored)),
        ),
        settings: fold
            .settings()
            .filter(|_| !crate::sim::mutated(crate::sim::Mutation::SettingsUnrestored)),
        open,
        logical_turn,
    }))
}

pub(super) async fn keep_only_facts<F>(
    mut builder: CodexBuilder<F>,
    state: &DurableSession,
    log: Arc<dyn FactLog>,
) -> AgentResult<CodexBuilder<F>> {
    let state_id = state.state_id().to_owned();
    builder = builder.child_journal(state.child_journal());
    if builder.explicit_session_id().is_none()
        && let Ok(session_id) = state_id.parse::<SessionId>()
    {
        builder = builder.session_id(session_id);
    }
    builder = builder.default_prompt_cache_key(state_id.clone());
    let facts = CodexFacts::open(log)?.keeping_only_facts(true);
    let resumed = facts
        .read({
            let state_id = state_id.clone();
            move |fold| resumed(fold, &state_id)
        })
        .await??;
    let (open, logical_turn) = match resumed {
        Some(resumed) => {
            builder = builder.resume_native_snapshot(resumed.snapshot);
            if let Some(settings) = resumed.settings {
                builder = builder
                    .thinking(settings.thinking)
                    .service_tier(settings.service_tier)
                    .reasoning_mode(settings.reasoning_mode);
            }
            (resumed.open, resumed.logical_turn)
        }
        None => (None, (0, None)),
    };
    let policy = FactsExecution {
        state_id,
        facts,
        open: SwapOption::empty(),
        logical_turn,
        steers: AtomicU32::new(0),
    };
    if let Some(open) = open {
        policy.open.store(Some(Arc::new(open)));
    }
    Ok(builder.execution_policy(Arc::new(policy)))
}

struct FactsExecution {
    state_id: String,
    facts: CodexFacts,
    open: SwapOption<String>,
    logical_turn: (u64, Option<String>),
    steers: AtomicU32,
}

impl FactsExecution {
    fn resumes(&self, operation_id: &str) -> bool {
        !crate::sim::mutated(crate::sim::Mutation::FactsResumeExecutes)
            && self
                .open
                .load_full()
                .is_some_and(|open| *open == operation_id)
    }
}

fn done<'a>() -> ExecutionFuture<'a, AgentResult<()>> {
    Box::pin(async { Ok(()) })
}

impl ExecutionPolicy for FactsExecution {
    fn durable_state_id(&self) -> Option<String> {
        Some(self.state_id.clone())
    }

    fn facts(&self) -> Option<&CodexFacts> {
        Some(&self.facts)
    }

    fn logical_turn(&self) -> Option<(u64, Option<String>)> {
        if crate::sim::mutated(crate::sim::Mutation::FactsTurnUnseeded) {
            return None;
        }
        Some(self.logical_turn.clone())
    }

    fn commit_checkpoint<'a>(
        &'a self,
        _snapshot: SessionSnapshot,
    ) -> ExecutionFuture<'a, AgentResult<()>> {
        done()
    }

    fn admit<'a>(
        &'a self,
        operation_id: String,
        _input_json: String,
    ) -> ExecutionFuture<'a, AgentResult<ExecutionAdmission>> {
        Box::pin(async move {
            Ok(if self.resumes(&operation_id) {
                ExecutionAdmission::Resume
            } else {
                ExecutionAdmission::Execute
            })
        })
    }

    fn admit_automatic<'a>(
        &'a self,
        candidate_operation_id: String,
        _input_json: String,
    ) -> ExecutionFuture<'a, AgentResult<(String, ExecutionAdmission)>> {
        Box::pin(async move { Ok((candidate_operation_id, ExecutionAdmission::Execute)) })
    }

    fn release<'a>(&'a self, _operation_id: String) -> ExecutionFuture<'a, ()> {
        Box::pin(async {})
    }

    fn cancel<'a>(
        &'a self,
        _operation_id: String,
        _snapshot: Option<SessionSnapshot>,
    ) -> ExecutionFuture<'a, AgentResult<()>> {
        done()
    }

    fn begin_attempt<'a>(&'a self, _operation_id: String) -> ExecutionFuture<'a, AgentResult<()>> {
        done()
    }

    fn accept_steer<'a>(
        &'a self,
        _operation_id: String,
        _accepted_after_model_call_index: u32,
        _input_json: String,
    ) -> ExecutionFuture<'a, AgentResult<u32>> {
        Box::pin(async { Ok(self.steers.fetch_add(1, Ordering::Relaxed)) })
    }

    fn withdraw_steer<'a>(
        &'a self,
        _operation_id: String,
        _steer_index: u32,
    ) -> ExecutionFuture<'a, AgentResult<()>> {
        done()
    }

    fn bind_steer<'a>(
        &'a self,
        _operation_id: String,
        _steer_index: u32,
        _model_call_index: u32,
    ) -> ExecutionFuture<'a, AgentResult<()>> {
        done()
    }

    fn continuation<'a>(
        &'a self,
        operation_id: String,
    ) -> ExecutionFuture<'a, AgentResult<Option<ExecutionContinuation>>> {
        Box::pin(async move {
            if !self.resumes(&operation_id) {
                return Ok(None);
            }
            self.open.store(None);
            Ok(Some(ExecutionContinuation {
                state_json: String::new(),
                history: Vec::new(),
                prefix: Vec::new(),
            }))
        })
    }

    fn advance<'a>(
        &'a self,
        _operation_id: String,
        _continuation: ExecutionContinuation,
    ) -> ExecutionFuture<'a, AgentResult<()>> {
        done()
    }

    fn advance_history<'a>(
        &'a self,
        _operation_id: String,
        _state_json: String,
        _history: ResponseHistory,
        _prefix: Arc<[ResponseItem]>,
        _next_step: Option<(String, String, String)>,
    ) -> ExecutionFuture<'a, AgentResult<Option<ExecutionStepAdmission>>> {
        Box::pin(async { Ok(None) })
    }

    fn begin_step<'a>(
        &'a self,
        _operation_id: String,
        _step_id: String,
        _kind: String,
        _input_json: String,
    ) -> ExecutionFuture<'a, AgentResult<ExecutionStepAdmission>> {
        Box::pin(async { Ok(ExecutionStepAdmission::Execute) })
    }

    fn complete_step<'a>(
        &'a self,
        _operation_id: String,
        _step_id: String,
        _output_json: String,
    ) -> ExecutionFuture<'a, AgentResult<()>> {
        done()
    }

    fn complete<'a>(
        &'a self,
        _operation_id: String,
        _snapshot: SessionSnapshot,
        _output: ExecutionOutput,
    ) -> ExecutionFuture<'a, AgentResult<()>> {
        done()
    }

    fn fail_attempt<'a>(
        &'a self,
        _operation_id: String,
        _error: String,
    ) -> ExecutionFuture<'a, AgentResult<()>> {
        done()
    }

    fn fail<'a>(
        &'a self,
        _operation_id: String,
        _snapshot: SessionSnapshot,
        _error: String,
    ) -> ExecutionFuture<'a, AgentResult<()>> {
        done()
    }
}
