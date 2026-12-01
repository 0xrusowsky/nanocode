use super::*;
use nanocode_agent_core::events::AgentEventKind;

const FIRST_ROUND: &str = "antigravity-first-round";
const STEER_ID: &str = "antigravity-first-round-steer";
const STEER_TEXT: &str = "FIRSTMARK use the second ledger";
const STEER_MARK: &str = "FIRSTMARK";
const NOTED: &str = "noted";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Start {
    Fresh,
    Recovered,
}

#[derive(Default)]
struct SteerWire {
    calls: AtomicU64,
    holding: Signal,
    steered: Signal,
    bodies: Atom<Vec<String>>,
    hang: AtomicBool,
}

struct SteerSender {
    wire: Arc<SteerWire>,
    start: Start,
}

impl nanocode_http::layer::Sender for SteerSender {
    fn send(
        &self,
        request: nanocode_http::layer::Request,
    ) -> nanocode_http::layer::BoxFuture<
        '_,
        Result<nanocode_http::layer::Response, nanocode_http::layer::Error>,
    > {
        Box::pin(async move {
            let wire = &self.wire;
            let call = wire.calls.fetch_add(1, Ordering::AcqRel);
            let body = String::from_utf8_lossy(&request.body.collect().await?).into_owned();
            wire.bodies.update(|bodies| bodies.push(body.clone()));
            let held = match self.start {
                Start::Fresh => 0,
                Start::Recovered => 1,
            };
            let parts = match call {
                0 if self.start == Start::Recovered => {
                    vec![json!({"functionCall": {"name": HOLD, "args": {}}})]
                }
                call if call == held => {
                    wire.holding.fire();
                    wire.steered.wait().await;
                    vec![json!({"text": NOTED})]
                }
                _ => vec![json!({"text": DONE})],
            };
            Ok(model_response(parts, true))
        })
    }
}

struct SteerHold(Arc<SteerWire>);

impl nanocode::FunctionHandler for SteerHold {
    fn call<'a>(
        &'a self,
        _name: &'a str,
        _input: Value,
        _context: nanocode::tools::ToolContext<'a>,
    ) -> nanocode::HostFuture<'a, Result<Value, String>> {
        Box::pin(async move {
            if self.0.hang.swap(false, Ordering::AcqRel) {
                loop {
                    nanocode_platform::sleep(POLL).await;
                }
            }
            Ok(Value::String(format!("{HOLD} output")))
        })
    }
}

struct Unknown;

impl nanocode::ToolRecovery for Unknown {
    fn recover<'a>(
        &'a self,
        _name: &'a str,
        _context: nanocode::tools::ToolContext<'a>,
    ) -> nanocode::HostFuture<'a, Option<nanocode_tool_runtime::ToolOutput>> {
        Box::pin(async { None })
    }
}

fn steer_tools(
    wire: &Arc<SteerWire>,
    parts: Option<&nanocode::turnlog::Parts>,
) -> Result<Tools, String> {
    let builder = Tools::builder()
        .without_defaults()
        .tool(nanocode::FunctionTool::new(
            HOLD,
            "Run a simulated step",
            json!({"type": "object", "properties": {}}),
            Arc::new(SteerHold(Arc::clone(wire))),
        ))
        .tool_recovery(Arc::new(Unknown));
    match parts {
        Some(parts) => builder.effect_gate(Arc::clone(&parts.gate)),
        None => builder,
    }
    .build()
    .map_err(|error| error.to_string())
}

async fn run(
    wire: Arc<SteerWire>,
    media: &Media,
    store: Store,
    start: Start,
    resumed: bool,
) -> Result<(), String> {
    let (session, parts) = media.open(store).await?;
    let sender = SteerSender {
        wire: Arc::clone(&wire),
        start,
    };
    let tools = steer_tools(&wire, parts.as_ref())?;
    let runtime = runtime(Arc::new(sender), session, tools, true)?;
    let (agent, mut events) = match resumed {
        false => runtime.spawn().session_id(SESSION).build().await,
        true => runtime.open_session(SESSION).await,
    }
    .map_err(|error| format!("open: {error}"))?;
    let request = match resumed {
        false => PromptRequest::new(PROMPT),
        true => PromptRequest::new(
            runtime
                .durable_prompt(&agent, FIRST_ROUND)
                .await
                .map_err(|error| format!("durable prompt: {error}"))?
                .ok_or("the moved turn's prompt is not stored")?,
        ),
    };
    let turn = agent
        .prompt(request.request_id(FIRST_ROUND))
        .await
        .map_err(|error| format!("admit: {error}"))?;
    if start == Start::Fresh || resumed {
        wire.holding.wait().await;
        let steered = turn
            .control()
            .steer_with_id(STEER_ID.to_owned(), Prompt::new(STEER_TEXT))
            .await;
        wire.steered.fire();
        steered.map_err(|error| {
            format!(
                "antigravity_steer_boundary_per_process: a steer in the first model round of a {start:?} process was refused: {error}"
            )
        })?;
    }
    let done = turn
        .result()
        .await
        .map_err(|error| format!("turn: {error}"))?;
    if done.final_message != DONE {
        return Err(format!(
            "the steered turn ended with {:?}",
            done.final_message
        ));
    }
    let mut steered = 0;
    while let Some(event) = events.try_recv() {
        let payload: Value = serde_json::from_str(event.payload.get()).unwrap_or(Value::Null);
        if event.kind == AgentEventKind::RunSteered
            && payload["message_id"].as_str() == Some(STEER_ID)
        {
            steered += 1;
        }
    }
    if steered != 1 {
        return Err(format!(
            "antigravity_run_steered_missing: the steer was reported read {steered} times, not once"
        ));
    }
    Ok(())
}

fn simulate_start(seed: u64, store: Store, start: Start) -> (u64, Vec<String>) {
    let clock = Clock::new();
    crate::host::enter(seed, &clock);
    let media = media(seed, &clock);
    let wire = Arc::new(SteerWire::default());
    wire.hang
        .store(start == Start::Recovered, Ordering::Release);
    let label = format!("antigravity steers {store:?} {start:?}");
    let mut wrong = Vec::new();
    let mut resumed = false;
    for number in 0..EPOCHS_MAX {
        let work = run(Arc::clone(&wire), &media, store, start, resumed);
        match epoch(seed, &clock, &format!("{label} {number}"), work) {
            (_, Some(Ok(()))) => break,
            (Ended::Crashed | Ended::Stuck, None) if !resumed => resumed = true,
            (_, Some(Err(error))) => {
                wrong.push(format!("{label}: {error}"));
                break;
            }
            (ended, None) => {
                wrong.push(format!(
                    "{label}: epoch {number} ended {ended:?} without a result"
                ));
                break;
            }
        }
    }
    let bodies = wire.bodies.get();
    let marked = bodies
        .last()
        .map_or(0, |body| body.matches(STEER_MARK).count());
    if wrong.is_empty() && marked != 1 {
        wrong.push(format!(
            "{label}: the last model request held the steer {marked} times, not once"
        ));
    }
    (wire.calls.load(Ordering::Acquire), wrong)
}

pub(super) fn simulate(seed: u64) -> (u64, Vec<String>) {
    let mut calls = 0;
    let mut wrong = Vec::new();
    for store in [Store::Kv, Store::Log] {
        for start in [Start::Fresh, Start::Recovered] {
            let (made, errors) = simulate_start(seed, store, start);
            calls += made;
            wrong.extend(errors);
        }
    }
    (calls, wrong)
}
