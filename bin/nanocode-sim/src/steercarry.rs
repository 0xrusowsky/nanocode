use std::{
    collections::VecDeque,
    future::Future,
    ops::Range,
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode::{
    ClaudeClient, Nanocode, PromptRequest, Thinking, Tools,
    backend::Prompt,
    claude::transport::{HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport},
    durability::SessionStore,
};
use nanocode_durability_core::KeyValueStore;
use nanocode_sync::Atom;
use serde_json::{Value, json};

use crate::{
    disk::Disk,
    executor::{Clock, Ended, Executor, Task},
    faults::{Durability, Profile},
    rng::{FNV_OFFSET, Rng, fnv},
    store::{Mutation as StoreMutation, SimKv},
    turnlog::SimHost,
};

const SESSION: &str = "0190f5a2-7c1e-7000-8000-00000057ee12";
pub(crate) const TOOL: &str = "hold";
const COMPACTION_TRIGGER: &str = "\"type\":\"compaction_trigger\"";
const SET_THINKING: Thinking = Thinking::High;
const SET_EFFORT: &str = "\"effort\":\"high\"";
const OPEN_THINKING: Thinking = Thinking::Low;
const OPEN_EFFORT: &str = "\"effort\":\"low\"";
const SIDE_QUESTION: &str = "SIDEQUESTION which ledger";
const CUSTOM_MODEL: &str = "sim-custom";
const LONG_RESULT: &str = "held ledger line ";
const LONG_RESULT_REPEATS: usize = nanocode_backend_codex::client::session::TOOL_OUTPUT_TOKEN_LIMIT;
const CONTINUED: &str = "\"previous_response_id\"";
const HELD_IMAGE: &str = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==";
const CLAUDE_MODEL: &str = "claude-haiku-5-5";
const BASE_URL: &str = "http://model.sim/v1";
const STEER_ID: &str = "steer-carried";
const STEER_TEXT: &str = "STEERMARK use the second ledger";
const STEER_MARK: &str = "STEERMARK";
const FIRST_REQUEST: &str = "turn-first";
const NEXT_REQUEST: &str = "turn-next";
const AGAIN_REQUEST: &str = "turn-again";
const OTHER_REQUEST: &str = "turn-other";
const FACTS_TURN: &str = "NEXTTURN facts-only";
const TURN_ID_KEY: &str = "turn_id";
const CRASH_AFTER: Duration = Duration::from_secs(600);
const POLL: Duration = Duration::from_millis(5);
const EPOCHS_MAX: u64 = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CarryMutation {
    None,
    CarryAsText,
    IgnoresEarlierRead,
    IgnoresPrunedReceipts,
    CodexFactDropped,
    CodexRenderTurnDropped,
    CodexExtractUnshifted,
    GateDropped,
    SteerWaitsRound,
    PassEndSkipsSteerRead,
    CodexSamplingSteerPreemptsCell,
    CodexToolSteerWaits,
    CodexFactsResumeExecutes,
    CodexFactsTurnUnseeded,
    CodexCompactionUnclassified,
    CodexCompactionTurnUncounted,
    CodexSettingsUnrestored,
    CodexContinuationUnrestored,
    CodexResultUntruncated,
    CodexFactsRedispatches,
    CodexFactsRoundUnreplayed,
    CodexFoldedSettingsOverride,
    CodexFactsSteerReceiptsUnsupported,
    CodexFactsSteerUnwritten,
    CodexFactsSteerFoldIgnored,
    CodexFactsPlacedSteerCarried,
    ClaudeFactsSteerUnwritten,
    ClaudeFactsSteerFoldIgnored,
    ClaudeFactsPlacedSteerCarried,
    ClaudeFactsSteersUnconsumed,
    ClaudeFactsRedispatches,
    GatesSeenIgnored,
}

impl CarryMutation {
    const ALL: [Self; 32] = [
        Self::None,
        Self::CarryAsText,
        Self::IgnoresEarlierRead,
        Self::IgnoresPrunedReceipts,
        Self::CodexFactDropped,
        Self::CodexRenderTurnDropped,
        Self::CodexExtractUnshifted,
        Self::GateDropped,
        Self::SteerWaitsRound,
        Self::PassEndSkipsSteerRead,
        Self::CodexSamplingSteerPreemptsCell,
        Self::CodexToolSteerWaits,
        Self::CodexFactsResumeExecutes,
        Self::CodexFactsTurnUnseeded,
        Self::CodexCompactionUnclassified,
        Self::CodexCompactionTurnUncounted,
        Self::CodexSettingsUnrestored,
        Self::CodexContinuationUnrestored,
        Self::CodexResultUntruncated,
        Self::CodexFactsRedispatches,
        Self::CodexFactsRoundUnreplayed,
        Self::CodexFoldedSettingsOverride,
        Self::CodexFactsSteerReceiptsUnsupported,
        Self::CodexFactsSteerUnwritten,
        Self::CodexFactsSteerFoldIgnored,
        Self::CodexFactsPlacedSteerCarried,
        Self::ClaudeFactsSteerUnwritten,
        Self::ClaudeFactsSteerFoldIgnored,
        Self::ClaudeFactsPlacedSteerCarried,
        Self::ClaudeFactsSteersUnconsumed,
        Self::ClaudeFactsRedispatches,
        Self::GatesSeenIgnored,
    ];

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|mutation| mutation.name() == name)
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::CarryAsText => "carry_steer_as_text",
            Self::IgnoresEarlierRead => "carry_ignores_earlier_read",
            Self::IgnoresPrunedReceipts => "carry_ignores_pruned_receipts",
            Self::CodexFactDropped => "codex_fact_dropped",
            Self::CodexRenderTurnDropped => "codex_render_turn_dropped",
            Self::CodexExtractUnshifted => "codex_extract_unshifted",
            Self::GateDropped => "carry_gate_dropped",
            Self::SteerWaitsRound => "steer_waits_round",
            Self::PassEndSkipsSteerRead => "pass_end_skips_steer_read",
            Self::CodexSamplingSteerPreemptsCell => "codex_sampling_steer_preempts_cell",
            Self::CodexToolSteerWaits => "codex_tool_steer_waits",
            Self::CodexFactsResumeExecutes => "codex_facts_resume_executes",
            Self::CodexFactsTurnUnseeded => "codex_facts_turn_unseeded",
            Self::CodexCompactionUnclassified => "codex_compaction_unclassified",
            Self::CodexCompactionTurnUncounted => "codex_compaction_turn_uncounted",
            Self::CodexSettingsUnrestored => "codex_settings_unrestored",
            Self::CodexContinuationUnrestored => "codex_continuation_unrestored",
            Self::CodexResultUntruncated => "codex_result_untruncated",
            Self::CodexFactsRedispatches => "codex_facts_redispatches",
            Self::CodexFactsRoundUnreplayed => "codex_facts_round_unreplayed",
            Self::CodexFoldedSettingsOverride => "codex_folded_settings_override",
            Self::CodexFactsSteerReceiptsUnsupported => "codex_facts_steer_receipts_unsupported",
            Self::CodexFactsSteerUnwritten => "codex_facts_steer_unwritten",
            Self::CodexFactsSteerFoldIgnored => "codex_facts_steer_fold_ignored",
            Self::CodexFactsPlacedSteerCarried => "codex_facts_placed_steer_carried",
            Self::ClaudeFactsSteerUnwritten => "claude_facts_steer_unwritten",
            Self::ClaudeFactsSteerFoldIgnored => "claude_facts_steer_fold_ignored",
            Self::ClaudeFactsPlacedSteerCarried => "claude_facts_placed_steer_carried",
            Self::ClaudeFactsSteersUnconsumed => "claude_facts_steers_unconsumed",
            Self::ClaudeFactsRedispatches => "claude_facts_redispatches",
            Self::GatesSeenIgnored => "gates_seen_ignored",
        }
    }

    const fn durability(self) -> nanocode_durability::sim::Mutation {
        match self {
            Self::IgnoresEarlierRead => nanocode_durability::sim::Mutation::CarryIgnoresEarlierRead,
            Self::IgnoresPrunedReceipts => {
                nanocode_durability::sim::Mutation::CarryIgnoresPrunedReceipts
            }
            Self::None
            | Self::CarryAsText
            | Self::CodexFactDropped
            | Self::CodexRenderTurnDropped
            | Self::CodexExtractUnshifted
            | Self::GateDropped
            | Self::SteerWaitsRound
            | Self::PassEndSkipsSteerRead
            | Self::CodexSamplingSteerPreemptsCell
            | Self::CodexToolSteerWaits
            | Self::CodexFactsResumeExecutes
            | Self::CodexFactsTurnUnseeded
            | Self::CodexCompactionUnclassified
            | Self::CodexCompactionTurnUncounted
            | Self::CodexSettingsUnrestored
            | Self::CodexContinuationUnrestored
            | Self::CodexResultUntruncated
            | Self::CodexFactsRedispatches
            | Self::CodexFactsRoundUnreplayed
            | Self::CodexFoldedSettingsOverride
            | Self::CodexFactsSteerReceiptsUnsupported
            | Self::CodexFactsSteerUnwritten
            | Self::CodexFactsSteerFoldIgnored
            | Self::CodexFactsPlacedSteerCarried
            | Self::ClaudeFactsSteerUnwritten
            | Self::ClaudeFactsSteerFoldIgnored
            | Self::ClaudeFactsPlacedSteerCarried
            | Self::ClaudeFactsSteersUnconsumed
            | Self::ClaudeFactsRedispatches
            | Self::GatesSeenIgnored => nanocode_durability::sim::Mutation::None,
        }
    }

    const fn gates(self) -> nanocode_gates::sim::Mutation {
        match self {
            Self::GatesSeenIgnored => nanocode_gates::sim::Mutation::SeenIgnored,
            _ => nanocode_gates::sim::Mutation::None,
        }
    }

    const fn claude(self) -> nanocode::claude::sim::Mutation {
        match self {
            Self::SteerWaitsRound => nanocode::claude::sim::Mutation::SteerWaitsRound,
            Self::ClaudeFactsSteerUnwritten => nanocode::claude::sim::Mutation::FactsSteerUnwritten,
            Self::ClaudeFactsSteerFoldIgnored => {
                nanocode::claude::sim::Mutation::FactsSteerFoldIgnored
            }
            Self::ClaudeFactsPlacedSteerCarried => {
                nanocode::claude::sim::Mutation::FactsPlacedSteerCarried
            }
            Self::ClaudeFactsSteersUnconsumed => {
                nanocode::claude::sim::Mutation::FactsSteersUnconsumed
            }
            Self::ClaudeFactsRedispatches => nanocode::claude::sim::Mutation::FactsRedispatches,
            _ => nanocode::claude::sim::Mutation::None,
        }
    }

    const fn codex(self) -> nanocode_backend_codex::sim::Mutation {
        match self {
            Self::CodexSamplingSteerPreemptsCell => {
                nanocode_backend_codex::sim::Mutation::SamplingSteerPreemptsCell
            }
            Self::CodexToolSteerWaits => nanocode_backend_codex::sim::Mutation::ToolSteerWaits,
            Self::CodexExtractUnshifted => nanocode_backend_codex::sim::Mutation::ExtractUnshifted,
            Self::CodexFactsResumeExecutes => {
                nanocode_backend_codex::sim::Mutation::FactsResumeExecutes
            }
            Self::CodexFactsTurnUnseeded => {
                nanocode_backend_codex::sim::Mutation::FactsTurnUnseeded
            }
            Self::CodexCompactionUnclassified => {
                nanocode_backend_codex::sim::Mutation::CompactionUnclassified
            }
            Self::CodexCompactionTurnUncounted => {
                nanocode_backend_codex::sim::Mutation::CompactionTurnUncounted
            }
            Self::CodexSettingsUnrestored => {
                nanocode_backend_codex::sim::Mutation::SettingsUnrestored
            }
            Self::CodexContinuationUnrestored => {
                nanocode_backend_codex::sim::Mutation::ContinuationUnrestored
            }
            Self::CodexResultUntruncated => {
                nanocode_backend_codex::sim::Mutation::ResultUntruncated
            }
            Self::CodexFactsRedispatches => {
                nanocode_backend_codex::sim::Mutation::FactsRedispatches
            }
            Self::CodexFactsRoundUnreplayed => {
                nanocode_backend_codex::sim::Mutation::FactsRoundUnreplayed
            }
            Self::CodexFoldedSettingsOverride => {
                nanocode_backend_codex::sim::Mutation::FoldedSettingsOverride
            }
            Self::CodexFactsSteerReceiptsUnsupported => {
                nanocode_backend_codex::sim::Mutation::FactsSteerReceiptsUnsupported
            }
            Self::CodexFactsSteerUnwritten => {
                nanocode_backend_codex::sim::Mutation::FactsSteerUnwritten
            }
            Self::CodexFactsSteerFoldIgnored => {
                nanocode_backend_codex::sim::Mutation::FactsSteerFoldIgnored
            }
            Self::CodexFactsPlacedSteerCarried => {
                nanocode_backend_codex::sim::Mutation::FactsPlacedSteerCarried
            }
            _ => nanocode_backend_codex::sim::Mutation::None,
        }
    }

    const fn inbox(self) -> nanocode::session_host::inbox_sim::Mutation {
        match self {
            Self::PassEndSkipsSteerRead => {
                nanocode::session_host::inbox_sim::Mutation::PassEndSkipsSteerRead
            }
            _ => nanocode::session_host::inbox_sim::Mutation::None,
        }
    }

    pub fn names() -> String {
        Self::ALL
            .iter()
            .skip(1)
            .map(|mutation| mutation.name())
            .collect::<Vec<_>>()
            .join("|")
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct CarryStats {
    pub seeds: u64,
    pub cases: u64,
    pub epochs: u64,
    pub crashes: u64,
    pub model_calls: u64,
    pub fact_requests: u64,
    pub compactions: u64,
    pub gates: u64,
    pub gates_read: u64,
}

impl CarryStats {
    pub const fn add(&mut self, other: &Self) {
        self.seeds += other.seeds;
        self.cases += other.cases;
        self.epochs += other.epochs;
        self.crashes += other.crashes;
        self.model_calls += other.model_calls;
        self.fact_requests += other.fact_requests;
        self.compactions += other.compactions;
        self.gates += other.gates;
        self.gates_read += other.gates_read;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Backend {
    Claude,
    Codex,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum First {
    Read,
    Unread,
    Rejected,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Crash {
    Never,
    BetweenTurns,
    WhileCarrying,
    WhileHolding,
}

const BACKENDS: [Backend; 2] = [Backend::Claude, Backend::Codex];
const FIRSTS: [First; 3] = [First::Read, First::Unread, First::Rejected];
const CRASHES: [Crash; 3] = [Crash::Never, Crash::BetweenTurns, Crash::WhileCarrying];
const FACTS_CRASHES: [Crash; 4] = [
    Crash::Never,
    Crash::BetweenTurns,
    Crash::WhileCarrying,
    Crash::WhileHolding,
];

#[derive(Default)]
struct Wire {
    bodies: Atom<Vec<(String, bool)>>,
    script: Atom<VecDeque<bool>>,
    hang: AtomicBool,
    failing: AtomicBool,
    entered: AtomicBool,
    released: AtomicBool,
    calls: AtomicU64,
    long: AtomicBool,
    image: AtomicBool,
}

impl Wire {
    async fn reply(&self, body: &[u8]) -> Option<bool> {
        self.calls.fetch_add(1, Ordering::AcqRel);
        let failing = self.failing.load(Ordering::Acquire);
        self.bodies.update(|bodies| {
            bodies.push((String::from_utf8_lossy(body).into_owned(), !failing));
        });
        if self.hang.swap(false, Ordering::AcqRel) {
            std::future::pending::<()>().await;
        }
        (!failing).then(|| self.script.update(VecDeque::pop_front).unwrap_or(false))
    }

    fn plan(&self, replies: &[bool]) {
        self.failing.store(false, Ordering::Release);
        self.script.set(replies.iter().copied().collect());
        self.entered.store(false, Ordering::Release);
        self.released.store(false, Ordering::Release);
    }
}

struct Hold(Arc<Wire>);

impl nanocode::FunctionHandler for Hold {
    fn call<'a>(
        &'a self,
        _name: &'a str,
        _input: Value,
        _context: nanocode::tools::ToolContext<'a>,
    ) -> nanocode::HostFuture<'a, Result<Value, String>> {
        Box::pin(async move {
            self.0.entered.store(true, Ordering::Release);
            while !self.0.released.load(Ordering::Acquire) {
                nanocode_platform::sleep(POLL).await;
            }
            if self.0.image.load(Ordering::Acquire) {
                return Ok(json!({"content": [
                    {"type": "input_text", "text": "held"},
                    {"type": "input_image", "image_url": HELD_IMAGE, "detail": "auto"},
                ]}));
            }
            if self.0.long.load(Ordering::Acquire) {
                return Ok(Value::String(LONG_RESULT.repeat(LONG_RESULT_REPEATS)));
            }
            Ok(Value::String("held".to_owned()))
        })
    }
}

fn tools(
    wire: &Arc<Wire>,
    gate: Option<Arc<dyn nanocode::turnlog::EffectGate>>,
    content: bool,
) -> Tools {
    let builder = Tools::builder().without_defaults().tool(
        nanocode::FunctionTool::new(
            TOOL,
            "Wait until the operator releases the hold",
            json!({"type": "object", "properties": {}}),
            Arc::new(Hold(Arc::clone(wire))),
        )
        .content_results(content),
    );
    match gate {
        Some(gate) => builder.effect_gate(gate),
        None => builder,
    }
    .build()
    .expect("the steer carry tools build")
}

struct ClaudeWire(Arc<Wire>);

impl HttpTransport for ClaudeWire {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            let Some(tool) = self.0.reply(request.body.as_bytes()).await else {
                return Ok(HttpResponse::new(
                    nanocode_http::types::StatusCode::BAD_REQUEST,
                    json_headers(),
                    Box::pin(nanocode_sync::stream::once(async move {
                        Ok(json!({"type": "error", "error": {"type": "invalid_request_error", "message": "simulated rejection"}}).to_string().into_bytes())
                    })),
                ));
            };
            drop(request);
            let number = self.0.calls.load(Ordering::Acquire);
            let (block, delta, stop) = if tool {
                (
                    json!({"type": "tool_use", "id": format!("toolu_carry{number}"), "name": TOOL, "input": {}}),
                    json!({"type": "input_json_delta", "partial_json": "{}"}),
                    "tool_use",
                )
            } else {
                (
                    json!({"type": "text", "text": ""}),
                    json!({"type": "text_delta", "text": "done"}),
                    "end_turn",
                )
            };
            let sse = crate::server::events(
                CLAUDE_MODEL,
                &format!("carry{number}"),
                &block,
                Some(delta),
                stop,
            );
            Ok(HttpResponse::new(
                nanocode_http::types::StatusCode::OK,
                event_stream(),
                Box::pin(nanocode_sync::stream::once(
                    async move { Ok(sse.into_bytes()) },
                )),
            ))
        })
    }
}

struct CodexWire(Arc<Wire>);

impl nanocode::http::Layer for CodexWire {
    fn send<'a>(
        &'a self,
        request: nanocode::http::Request,
        _next: nanocode::http::Next<'a>,
    ) -> nanocode::http::BoxFuture<'a, Result<nanocode::http::Response, nanocode::http::Error>>
    {
        Box::pin(async move {
            let body = request.body.collect().await?;
            let Some(tool) = self.0.reply(&body).await else {
                return Ok(nanocode::http::Response::new(
                    nanocode_http::types::StatusCode::BAD_REQUEST,
                    json_headers(),
                    Box::pin(nanocode_sync::stream::once(async move {
                        Ok(json!({"error": {"type": "invalid_request_error", "message": "simulated rejection"}}).to_string().into_bytes())
                    })),
                ));
            };
            drop(request);
            let number = self.0.calls.load(Ordering::Acquire);
            let id = format!("resp_carry{number}");
            let compacting = String::from_utf8_lossy(&body).contains(COMPACTION_TRIGGER);
            let item = if compacting {
                json!({
                    "type": "compaction",
                    "id": format!("cmp_carry{number}"),
                    "encrypted_content": format!("COMPACTED{number}"),
                })
            } else if tool {
                json!({
                    "type": "function_call",
                    "id": format!("fc_carry{number}"),
                    "call_id": format!("call_carry{number}"),
                    "name": TOOL,
                    "arguments": "{}",
                })
            } else {
                json!({
                    "type": "message",
                    "id": format!("msg_carry{number}"),
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": "done"}],
                })
            };
            let events = [
                json!({"type": "response.created", "response": {"id": id}}),
                json!({"type": "response.output_item.done", "output_index": 0, "item": item}),
                json!({"type": "response.completed", "response": {"id": id, "status": "completed", "output": [], "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}}}),
            ];
            let sse: String = events
                .iter()
                .map(|event| {
                    format!(
                        "event: {}\ndata: {event}\n\n",
                        event
                            .get("type")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                    )
                })
                .collect();
            Ok(nanocode::http::Response::new(
                nanocode_http::types::StatusCode::OK,
                event_stream(),
                Box::pin(nanocode_sync::stream::once(
                    async move { Ok(sse.into_bytes()) },
                )),
            ))
        })
    }
}

fn json_headers() -> nanocode_http::types::HeaderMap {
    let mut headers = nanocode_http::types::HeaderMap::new();
    headers.insert(
        nanocode_http::types::header::CONTENT_TYPE,
        nanocode_http::types::HeaderValue::from_static("application/json"),
    );
    headers
}

pub(crate) fn event_stream() -> nanocode_http::types::HeaderMap {
    let mut headers = nanocode_http::types::HeaderMap::new();
    headers.insert(
        nanocode_http::types::header::CONTENT_TYPE,
        nanocode_http::types::HeaderValue::from_static("text/event-stream"),
    );
    headers.insert(
        "request-id",
        nanocode_http::types::HeaderValue::from_static("req_sim"),
    );
    headers
}

fn runtime(
    backend: Backend,
    wire: &Arc<Wire>,
    store: SessionStore,
    gate: Option<Arc<dyn nanocode::turnlog::EffectGate>>,
    explicit: bool,
    stored: bool,
    images: Option<nanocode::SharedBlobStore>,
) -> Result<Nanocode, String> {
    let builder = Nanocode::builder()
        .tools(tools(wire, gate, images.is_some()))
        .runner_management(false);
    let builder = match images {
        Some(store) => builder.images(nanocode::ImageHistory::default().with_blob_store(store)),
        None => builder,
    };
    let builder = if explicit {
        builder.thinking(Thinking::Low)
    } else {
        builder
    }
    .workspace(std::env::temp_dir())
    .durability(store);
    match backend {
        Backend::Claude => {
            let client = ClaudeClient::messages_api(
                BASE_URL,
                "sk-sim",
                Duration::from_secs(10),
                Duration::from_secs(600),
            )
            .map_err(|error| format!("claude client: {error}"))?
            .with_transport(ClaudeWire(Arc::clone(wire)));
            builder.claude(nanocode::ClaudeHarness::new(client).direct_tools_for(|_| true))
        }
        Backend::Codex => {
            let openai = nanocode::OpenAi::builder(nanocode::codex::OpenAiAuth::api_key("sk-sim"))
                .api_base_url(BASE_URL)
                .transport(nanocode::codex::transport::ResponsesTransport::Https)
                .http_layer(CodexWire(Arc::clone(wire)))
                .model(codex_model(stored))
                .store(stored)
                .build()
                .map_err(|error| format!("openai client: {error}"))?;
            builder.openai(nanocode::CodexHarness::new(openai).direct_tools_for(|_| true))
        }
    }
    .build()
    .map_err(|error| format!("runtime build: {error}"))
}

fn codex_model(stored: bool) -> nanocode::codex::Model {
    if stored {
        nanocode::codex::Model::Custom(nanocode::CustomModel::new(CUSTOM_MODEL))
    } else {
        nanocode::codex::Model::Luna
    }
}

async fn open(
    runtime: &Nanocode,
    backend: Backend,
    fresh: bool,
    stored: bool,
    thinking: Option<Thinking>,
) -> Result<nanocode::Agent, String> {
    let opened = if fresh {
        let spawn = runtime.spawn().session_id(SESSION);
        match backend {
            Backend::Claude => {
                spawn
                    .backend::<nanocode::Claude>()
                    .model(nanocode::ClaudeModel::Haiku55)
                    .build()
                    .await
            }
            Backend::Codex => {
                let spawn = spawn
                    .backend::<nanocode::Codex>()
                    .model(codex_model(stored));
                match thinking {
                    Some(thinking) => spawn.thinking(thinking),
                    None => spawn,
                }
                .build()
                .await
            }
        }
    } else {
        runtime.open_session(SESSION).await
    };
    let (agent, events) = opened.map_err(|error| format!("open: {error}"))?;
    drop(events);
    Ok(agent)
}

async fn first_turn(agent: &nanocode::Agent, wire: &Wire, first: First) -> Result<(), String> {
    wire.plan(match first {
        First::Read => &[true, false],
        First::Unread | First::Rejected => &[true],
    });
    let turn = agent
        .prompt(PromptRequest::new("FIRSTTURN look up the balance").request_id(FIRST_REQUEST))
        .await
        .map_err(|error| format!("first turn: {error}"))?;
    while !wire.entered.load(Ordering::Acquire) {
        nanocode_platform::sleep(POLL).await;
    }
    turn.steer_with_id(STEER_ID.to_owned(), Prompt::new(STEER_TEXT))
        .await
        .map_err(|error| format!("steer: {error}"))?;
    if first == First::Unread {
        turn.cancel()
            .await
            .map_err(|error| format!("cancel: {error}"))?;
    }
    if first == First::Rejected {
        wire.failing.store(true, Ordering::Release);
    }
    wire.released.store(true, Ordering::Release);
    let result = turn.result().await;
    match (first, result) {
        (First::Read, Err(error)) => Err(format!("first turn result: {error}")),
        _ => Ok(()),
    }
}

async fn settled_first(log: &nanocode::turnlog::OneLog) -> Result<(), String> {
    settled(log, "the first turn").await
}

async fn settled(log: &nanocode::turnlog::OneLog, what: &str) -> Result<(), String> {
    let open = log
        .read(|fold| {
            fold.intents()
                .map(|(call_id, _, _)| call_id.to_owned())
                .collect::<Vec<_>>()
        })
        .await;
    if open.is_empty() {
        return Ok(());
    }
    Err(format!(
        "{what} ended with intents {open:?} and no result for them"
    ))
}

async fn carry_turn(
    agent: &nanocode::Agent,
    wire: &Wire,
    mutation: CarryMutation,
    request_id: &str,
    hang: bool,
    hold: bool,
    facts: bool,
) -> Result<(), String> {
    wire.plan(if hold { &[true, false] } else { &[false] });
    wire.hang.store(hang, Ordering::Release);
    let request = match mutation {
        _ if facts => PromptRequest::new(format!("{FACTS_TURN} {request_id}"))
            .carry_steer(STEER_ID, Prompt::new(STEER_TEXT)),
        CarryMutation::None
        | CarryMutation::CodexFactDropped
        | CarryMutation::CodexRenderTurnDropped
        | CarryMutation::CodexExtractUnshifted
        | CarryMutation::GateDropped
        | CarryMutation::SteerWaitsRound
        | CarryMutation::PassEndSkipsSteerRead
        | CarryMutation::CodexSamplingSteerPreemptsCell
        | CarryMutation::CodexToolSteerWaits
        | CarryMutation::CodexFactsResumeExecutes
        | CarryMutation::CodexFactsTurnUnseeded
        | CarryMutation::CodexCompactionUnclassified
        | CarryMutation::CodexCompactionTurnUncounted
        | CarryMutation::CodexSettingsUnrestored
        | CarryMutation::CodexContinuationUnrestored
        | CarryMutation::CodexResultUntruncated
        | CarryMutation::CodexFactsRedispatches
        | CarryMutation::CodexFactsRoundUnreplayed
        | CarryMutation::CodexFoldedSettingsOverride
        | CarryMutation::CodexFactsSteerReceiptsUnsupported
        | CarryMutation::CodexFactsSteerUnwritten
        | CarryMutation::CodexFactsSteerFoldIgnored
        | CarryMutation::CodexFactsPlacedSteerCarried
        | CarryMutation::ClaudeFactsSteerUnwritten
        | CarryMutation::ClaudeFactsSteerFoldIgnored
        | CarryMutation::ClaudeFactsPlacedSteerCarried
        | CarryMutation::ClaudeFactsSteersUnconsumed
        | CarryMutation::ClaudeFactsRedispatches
        | CarryMutation::GatesSeenIgnored => {
            PromptRequest::new("NEXTTURN continue").carry_steer(STEER_ID, Prompt::new(STEER_TEXT))
        }
        CarryMutation::IgnoresEarlierRead | CarryMutation::IgnoresPrunedReceipts => {
            PromptRequest::new("NEXTTURN continue").carry_steer(STEER_ID, Prompt::new(STEER_TEXT))
        }
        CarryMutation::CarryAsText => {
            PromptRequest::new(format!("NEXTTURN continue\n{STEER_TEXT}"))
        }
    }
    .request_id(request_id);
    let turn = agent
        .prompt(request)
        .await
        .map_err(|error| format!("{request_id}: {error}"))?;
    turn.result()
        .await
        .map(drop)
        .map_err(|error| format!("{request_id} result: {error}"))
}

async fn plain_turn(agent: &nanocode::Agent, wire: &Wire) -> Result<(), String> {
    wire.plan(&[false]);
    let turn = agent
        .prompt(PromptRequest::new("OTHERTURN unrelated").request_id(OTHER_REQUEST))
        .await
        .map_err(|error| format!("other turn: {error}"))?;
    turn.result()
        .await
        .map(drop)
        .map_err(|error| format!("other turn result: {error}"))
}

async fn steer_inputs(log: &Arc<nanocode::turnlog::OneLog>) -> Result<usize, String> {
    let store = log.store();
    let logs = nanocode_durability_core::StateStore::facts(&store)
        .ok_or("a facts-only store serves no fact logs")?;
    let replay = logs
        .scoped(SESSION, true)
        .replay()
        .await
        .map_err(|error| format!("steer facts unreadable: {error}"))?;
    Ok(replay
        .facts
        .iter()
        .filter(|(_, fact)| match fact {
            nanocode_durability_core::Fact::Input(input) => {
                input.kind
                    == nanocode_durability_core::InputKind::Steer {
                        message_id: Some(STEER_ID.to_owned()),
                    }
            }
            _ => false,
        })
        .count())
}

async fn read(store: &SessionStore) -> Result<Option<bool>, String> {
    store
        .steer_read(SESSION, STEER_ID)
        .await
        .map_err(|error| format!("steer_read: {error}"))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Fresh,
    BetweenTurns,
    Compacted,
    Carrying,
    Again,
    Done,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Store {
    Kv,
    Log,
    PrunedKv,
    FactsLog,
    FactsStored,
    FactsImaged,
}

impl Store {
    const fn facts_only(self) -> bool {
        matches!(self, Self::FactsLog | Self::FactsStored | Self::FactsImaged)
    }
}

struct FactsOnly<S>(S);

impl<S: nanocode_durability_core::StateStore> nanocode_durability_core::StateStore
    for FactsOnly<S>
{
    fn child_scopes(&self) -> Option<Arc<dyn nanocode_durability_core::ChildScopes>> {
        self.0.child_scopes()
    }

    fn memory_budgeted(&self) -> Option<Arc<dyn nanocode_durability_core::MemoryBudgeted>> {
        self.0.memory_budgeted()
    }

    fn facts(&self) -> Option<Arc<dyn nanocode_durability_core::FactLogs>> {
        self.0.facts()
    }

    fn facts_only(&self) -> bool {
        true
    }

    fn read_record<'a>(
        &'a mut self,
        state_id: &'a str,
        key: &'a str,
    ) -> nanocode_durability_core::StoreFuture<
        'a,
        Result<Option<String>, nanocode_durability_core::StoreError>,
    > {
        self.0.read_record(state_id, key)
    }

    fn read_records<'a>(
        &'a mut self,
        state_id: &'a str,
        keys: &'a [String],
    ) -> nanocode_durability_core::StoreFuture<
        'a,
        Result<Vec<Option<String>>, nanocode_durability_core::StoreError>,
    > {
        self.0.read_records(state_id, keys)
    }

    fn peek<'a>(
        &'a mut self,
        state_id: &'a str,
    ) -> nanocode_durability_core::StoreFuture<
        'a,
        Result<nanocode_durability_core::StoredState, nanocode_durability_core::StoreError>,
    > {
        self.0.peek(state_id)
    }

    fn list_states<'a>(
        &'a mut self,
        limit: usize,
    ) -> nanocode_durability_core::StoreFuture<
        'a,
        Result<Vec<String>, nanocode_durability_core::StoreError>,
    > {
        self.0.list_states(limit)
    }

    fn list_records<'a>(
        &'a mut self,
        state_id: &'a str,
    ) -> nanocode_durability_core::StoreFuture<
        'a,
        Result<Vec<String>, nanocode_durability_core::StoreError>,
    > {
        self.0.list_records(state_id)
    }

    fn owner<'a>(
        &'a mut self,
        state_id: &'a str,
    ) -> nanocode_durability_core::StoreFuture<
        'a,
        Result<Option<nanocode_durability_core::OwnerToken>, nanocode_durability_core::StoreError>,
    > {
        self.0.owner(state_id)
    }

    fn acquire<'a>(
        &'a mut self,
        state_id: &'a str,
        owner_id: nanocode_durability_core::OwnerId,
    ) -> nanocode_durability_core::StoreFuture<
        'a,
        Result<nanocode_durability_core::OwnedState, nanocode_durability_core::StoreError>,
    > {
        self.0.acquire(state_id, owner_id)
    }

    fn replace<'a>(
        &'a mut self,
        state_id: &'a str,
        owner: &'a nanocode_durability_core::OwnerToken,
        expected_revision: u64,
        payload: &'a str,
        records: &'a [nanocode_durability_core::StoreRecord],
    ) -> nanocode_durability_core::StoreFuture<'a, Result<u64, nanocode_durability_core::StoreError>>
    {
        self.0
            .replace(state_id, owner, expected_revision, payload, records)
    }

    fn commit<'a>(
        &'a mut self,
        state_id: &'a str,
        owner: &'a nanocode_durability_core::OwnerToken,
        expected_revision: u64,
        commit: nanocode_durability_core::StateCommit<'a>,
    ) -> nanocode_durability_core::StoreFuture<
        'a,
        Result<nanocode_durability_core::Committed, nanocode_durability_core::StoreError>,
    > {
        self.0.commit(state_id, owner, expected_revision, commit)
    }

    fn collect_unreachable<'a>(
        &'a mut self,
        state_id: &'a str,
    ) -> nanocode_durability_core::StoreFuture<'a, Result<(), nanocode_durability_core::StoreError>>
    {
        self.0.collect_unreachable(state_id)
    }

    fn flush(
        &mut self,
    ) -> nanocode_durability_core::StoreFuture<'_, Result<(), nanocode_durability_core::StoreError>>
    {
        self.0.flush()
    }

    fn put_records<'a>(
        &'a mut self,
        state_id: &'a str,
        records: &'a [nanocode_durability_core::StoreRecord],
    ) -> nanocode_durability_core::StoreFuture<'a, Result<bool, nanocode_durability_core::StoreError>>
    {
        self.0.put_records(state_id, records)
    }
}

struct Case {
    backend: Backend,
    first: First,
    crash: Crash,
    store: Store,
}

struct Media {
    kv: SimKv,
    disk: Arc<Disk>,
    blobs: nanocode::SharedBlobStore,
}

impl Media {
    async fn open(
        &self,
        store: Store,
    ) -> Result<(SessionStore, Option<nanocode::turnlog::Parts>), String> {
        match store {
            Store::Kv | Store::PrunedKv => {
                let opened = nanocode::session_store(KeyValueStore::new(self.kv.clone()))
                    .map_err(|error| format!("session store: {error}"))?;
                Ok((
                    if store == Store::PrunedKv {
                        opened.with_terminal_receipt_limit(1)
                    } else {
                        opened
                    },
                    None,
                ))
            }
            Store::Log | Store::FactsLog | Store::FactsStored | Store::FactsImaged => {
                let host: Arc<dyn nanocode::turnlog::LogHost> =
                    Arc::new(SimHost::new(Arc::clone(&self.disk)));
                let policy = nanocode::turnlog::Policy {
                    chain_bytes_max: None,
                    effects: nanocode::turnlog::Effects::default(),
                    host_call_bound: None,
                    max_row_bytes: None,
                    max_tail_bytes: None,
                    max_tail_rows: None,
                    snapshot_cost_ratio: None,
                    restarts: u64::MAX,
                    retain_finished: None,
                    retired_max: None,
                    snapshot_ratio: 2,
                    snapshot_rows: None,
                    wakes_max: None,
                };
                let parts = if store.facts_only() {
                    facts_only_parts(host, policy).await
                } else {
                    crate::onelog::parts(host, "sim", policy).await
                }
                .map_err(|error| format!("turn log: {error}"))?;
                parts.log.settle_durably();
                Ok((parts.store.clone(), Some(parts)))
            }
        }
    }
}

#[derive(Default)]
struct Run {
    wrong: Vec<String>,
    epochs: u64,
    crashes: u64,
    fact_requests: u64,
    compactions: u64,
    gates: u64,
    gates_read: u64,
}

struct Seen {
    stage: Atom<Stage>,
    first_read: Atom<Option<Option<bool>>>,
    refused: Atom<Option<String>>,
    explicit_from: Atom<Option<usize>>,
}

async fn epoch_work(
    case: &Case,
    mutation: CarryMutation,
    wire: &Arc<Wire>,
    media: &Media,
    seen: &Seen,
    explicit: bool,
) -> Result<(), String> {
    let (store, parts) = media.open(case.store).await?;
    let gate = parts
        .as_ref()
        .filter(|_| mutation != CarryMutation::GateDropped)
        .map(|parts| Arc::clone(&parts.gate));
    let runtime = runtime(
        case.backend,
        wire,
        store.clone(),
        gate,
        !case.store.facts_only(),
        case.store == Store::FactsStored,
        (case.store == Store::FactsImaged).then(|| Arc::clone(&media.blobs)),
    )?;
    let at = *seen.stage.get();
    let facts = case.store.facts_only();
    let imaged = case.store == Store::FactsImaged;
    wire.long
        .store(case.store.facts_only() && !imaged, Ordering::Release);
    wire.image.store(imaged, Ordering::Release);
    let reopened = explicit && at != Stage::Fresh;
    if reopened && seen.explicit_from.get().is_none() {
        seen.explicit_from
            .set(Some(wire.bodies.read(|bodies| bodies.len())));
    }
    let agent = open(
        &runtime,
        case.backend,
        at == Stage::Fresh || case.store.facts_only(),
        case.store == Store::FactsStored,
        reopened.then_some(OPEN_THINKING),
    )
    .await?;
    if case.store.facts_only() && at != Stage::Fresh {
        let receipt = agent
            .steer_receipt(STEER_ID.to_owned(), Prompt::new(STEER_TEXT))
            .await
            .map_err(|error| format!("steer_receipt: {error}"))?;
        let held = match &parts {
            Some(parts) => steer_inputs(&parts.log).await?,
            None => 0,
        };
        let expected = match held {
            0 => nanocode::SteerReceiptStatus::Absent,
            _ => nanocode::SteerReceiptStatus::Accepted,
        };
        if receipt != expected {
            return Err(format!(
                "a reopened facts-only session answered {receipt:?} for a steer its log holds {held} times"
            ));
        }
    }
    if at == Stage::Fresh {
        first_turn(&agent, wire, case.first).await?;
        if let Some(parts) = &parts {
            settled_first(&parts.log).await?;
        }
        seen.first_read.set(Some(read(&store).await?));
        seen.stage.set(Stage::BetweenTurns);
        if case.crash == Crash::BetweenTurns && case.store != Store::FactsLog {
            return Ok(());
        }
    }
    if case.store == Store::FactsStored && *seen.stage.get() == Stage::BetweenTurns {
        wire.plan(&[false]);
        agent
            .side_question(SIDE_QUESTION)
            .await
            .map_err(|error| format!("side question: {error}"))?;
    }
    if case.store == Store::FactsLog && *seen.stage.get() == Stage::BetweenTurns {
        wire.plan(&[]);
        agent
            .set_thinking(SET_THINKING)
            .await
            .map_err(|error| format!("set thinking: {error}"))?;
        agent
            .compact()
            .await
            .map_err(|error| format!("compact: {error}"))?;
        seen.stage.set(Stage::Compacted);
        if case.crash == Crash::BetweenTurns {
            return Ok(());
        }
    }
    if case.store == Store::PrunedKv {
        plain_turn(&agent, wire).await?;
        if let Err(error) =
            carry_turn(&agent, wire, mutation, NEXT_REQUEST, false, false, false).await
        {
            seen.refused.set(Some(error));
        }
        seen.stage.set(Stage::Done);
        return Ok(());
    }
    if *seen.stage.get() != Stage::Again {
        let before = matches!(*seen.stage.get(), Stage::BetweenTurns | Stage::Compacted);
        let hang = case.crash == Crash::WhileCarrying && before;
        let hold = case.crash == Crash::WhileHolding && before;
        seen.stage.set(Stage::Carrying);
        carry_turn(&agent, wire, mutation, NEXT_REQUEST, hang, hold, facts).await?;
        seen.stage.set(Stage::Again);
    }
    carry_turn(
        &agent,
        wire,
        mutation,
        AGAIN_REQUEST,
        false,
        false,
        facts,
    )
    .await?;
    seen.stage.set(Stage::Done);
    Ok(())
}

pub(crate) fn epoch<T>(
    seed: u64,
    clock: &Arc<Clock>,
    label: &str,
    work: impl Future<Output = Result<T, String>>,
) -> (Ended, Option<Result<T, String>>) {
    let result = std::cell::RefCell::new(None);
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, label));
    let task: Task<'_> = Box::pin(async {
        result.replace(Some(work.await));
    });
    let crash_at = clock.now_ns() + u64::try_from(CRASH_AFTER.as_nanos()).unwrap_or(u64::MAX);
    let ended = executor.run(vec![task], Some(crash_at));
    drop(executor);
    loop {
        let spawned = crate::host::spawned();
        if spawned.is_empty() {
            break;
        }
        drop(spawned);
    }
    (ended, result.into_inner())
}

fn simulate_case(seed: u64, case: &Case, mutation: CarryMutation) -> (Run, u64) {
    let clock = Clock::new();
    crate::host::enter(seed, &clock);
    let mut profile = Profile::of(seed);
    profile.before_ppm = 0;
    profile.after_ppm = 0;
    profile.torn_ppm = 0;
    profile.read_ppm = 0;
    profile.durability = Durability::OnAck;
    let media = Media {
        kv: SimKv::new(
            seed,
            profile,
            StoreMutation::None,
            false,
            Arc::clone(&clock),
        ),
        disk: Disk::new(),
        blobs: Arc::new(nanocode_durability::MemoryBlobStore::new()),
    };
    let wire = Arc::new(Wire::default());
    let seen = Seen {
        stage: Atom::new(Stage::Fresh),
        first_read: Atom::new(None),
        refused: Atom::new(None),
        explicit_from: Atom::new(None),
    };
    let explicit = case.store == Store::FactsLog && case.backend == Backend::Codex && seed % 2 == 1;
    let mut run = Run::default();
    let label = format!(
        "steer_carry {:?} {:?} {:?} {:?}",
        case.backend, case.first, case.crash, case.store
    );
    for number in 0..EPOCHS_MAX {
        run.epochs += 1;
        let (ended, result) = epoch(
            seed,
            &clock,
            &format!("{label} {number}"),
            epoch_work(case, mutation, &wire, &media, &seen, explicit),
        );
        match (ended, result) {
            (Ended::Finished, Some(Ok(()))) if *seen.stage.get() == Stage::Done => break,
            (Ended::Finished, Some(Ok(()))) | (Ended::Crashed | Ended::Stuck, _) => {
                run.crashes += 1;
            }
            (Ended::Finished, Some(Err(error))) => {
                run.wrong.push(format!("epoch {number}: {error}"));
                break;
            }
            (Ended::Finished, None) => {
                run.wrong
                    .push(format!("epoch {number} ended without a result"));
                break;
            }
        }
    }
    let calls = wire.calls.load(Ordering::Acquire);
    if !run.wrong.is_empty() {
        return (run, calls);
    }
    if (case.store == Store::Log || case.store.facts_only()) && case.backend == Backend::Codex {
        let bodies = wire.bodies.get();
        let checked = epoch(seed, &clock, &format!("{label} facts"), async {
            let (_, parts) = media.open(case.store).await?;
            let parts = parts.ok_or("a log store opened without its turn log")?;
            let checked = crate::codexfacts::check(
                &parts.log,
                SESSION,
                &bodies,
                match mutation {
                    CarryMutation::CodexFactDropped => Some(&crate::codexfacts::AUTHORED[..]),
                    CarryMutation::CodexRenderTurnDropped => Some(&crate::codexfacts::RENDERED[..]),
                    _ => None,
                },
                case.store.facts_only(),
            )
            .await?;
            if case.store.facts_only() {
                settled(&parts.log, "a facts-only session").await?;
                let held = steer_inputs(&parts.log).await?;
                if held != 1 {
                    return Err(format!(
                        "a facts-only session's log holds the carried steer {held} times, not once"
                    ));
                }
            }
            Ok(checked)
        });
        match checked {
            (Ended::Finished, Some(Ok(checked))) => {
                run.fact_requests += checked.matched;
                if let Some(gated) = checked.gated {
                    run.compactions += gated.compactions;
                    run.gates += gated.gates;
                    run.gates_read += gated.read;
                }
            }
            (Ended::Finished, Some(Err(error))) => {
                run.wrong.push(error);
                return (run, calls);
            }
            (ended, _) => {
                run.wrong
                    .push(format!("the fact check ended {ended:?} without a result"));
                return (run, calls);
            }
        }
    }
    if case.store.facts_only() && case.backend == Backend::Claude {
        let held = epoch(seed, &clock, &format!("{label} steers"), async {
            let (_, parts) = media.open(case.store).await?;
            let parts = parts.ok_or("a log store opened without its turn log")?;
            steer_inputs(&parts.log).await
        });
        match held {
            (Ended::Finished, Some(Ok(1))) => {}
            (Ended::Finished, Some(Ok(held))) => {
                run.wrong.push(format!(
                    "a facts-only session's log holds the carried steer {held} times, not once"
                ));
                return (run, calls);
            }
            (Ended::Finished, Some(Err(error))) => {
                run.wrong.push(error);
                return (run, calls);
            }
            (ended, _) => {
                run.wrong
                    .push(format!("the steer check ended {ended:?} without a result"));
                return (run, calls);
            }
        }
    }
    let stage = *seen.stage.get();
    if stage != Stage::Done {
        run.wrong.push(format!(
            "the carrying turns stopped at {stage:?} after {EPOCHS_MAX} epochs"
        ));
        return (run, calls);
    }
    if case.store.facts_only() {
        let marks = [
            STEER_MARK.to_owned(),
            "FIRSTTURN".to_owned(),
            format!("{FACTS_TURN} {NEXT_REQUEST}\""),
            format!("{FACTS_TURN} {AGAIN_REQUEST}\""),
        ];
        for mark in marks {
            let most = wire.bodies.read(|bodies| {
                bodies
                    .iter()
                    .map(|(body, _)| body.matches(&mark).count())
                    .max()
                    .unwrap_or(0)
            });
            if most > 1 {
                run.wrong.push(format!(
                    "a facts-only session's model request held {mark} {most} times"
                ));
            }
        }
        let held = wire
            .bodies
            .read(|bodies| bodies.iter().any(|(body, _)| body.contains(STEER_MARK)));
        if !held {
            run.wrong
                .push("no facts-only model request held the carried steer".to_owned());
        }
        let answered = wire.bodies.read(|bodies| {
            bodies
                .iter()
                .any(|(body, answered)| *answered && body.contains(STEER_MARK))
        });
        if !answered && case.first != First::Rejected {
            run.wrong.push(
                "no facts-only model request that got an answer held the carried steer".to_owned(),
            );
        }
        let turns = wire.bodies.read(|bodies| {
            bodies
                .iter()
                .filter(|(body, _)| !body.contains(SIDE_QUESTION))
                .filter_map(|(body, _)| {
                    logical_turn(body).map(|turn| (turn, body.contains(COMPACTION_TRIGGER)))
                })
                .collect::<Vec<_>>()
        });
        if let Some(pair) = turns.windows(2).find(|pair| pair[1].0 < pair[0].0) {
            run.wrong.push(format!(
                "a facts-only session sent logical turn {} after turn {}",
                pair[1].0, pair[0].0
            ));
        }
        let side = wire.bodies.read(|bodies| {
            bodies
                .iter()
                .filter(|(body, _)| body.contains(SIDE_QUESTION) && body.contains(CONTINUED))
                .count()
        });
        if side > 0 {
            run.wrong.push(format!(
                "{side} side questions of a stored facts-only session continued its main response"
            ));
        }
        let restarted = wire.bodies.read(|bodies| {
            bodies
                .iter()
                .filter(|(body, _)| !body.contains(SIDE_QUESTION))
                .skip(1)
                .filter(|(body, _)| !body.contains(CONTINUED))
                .count()
        });
        if case.store == Store::FactsStored && case.first == First::Read && restarted > 0 {
            run.wrong.push(format!(
                "{restarted} requests of a stored facts-only session sent its whole history instead of continuing"
            ));
        }
        let opened = seen.explicit_from.get().unwrap_or(usize::MAX);
        let unset = wire.bodies.read(|bodies| {
            bodies
                .iter()
                .take(opened)
                .skip_while(|(body, _)| !body.contains(COMPACTION_TRIGGER))
                .filter(|(body, _)| !body.contains(SET_EFFORT))
                .count()
        });
        if unset > 0 {
            run.wrong.push(format!(
                "{unset} facts-only requests after the session set its thinking to {SET_THINKING:?} sent another effort"
            ));
        }
        let unopened = wire.bodies.read(|bodies| {
            bodies
                .iter()
                .skip(opened)
                .filter(|(body, _)| !body.contains(OPEN_EFFORT))
                .count()
        });
        if unopened > 0 {
            run.wrong.push(format!(
                "{unopened} facts-only requests after a reopen that asked for thinking {OPEN_THINKING:?} sent another effort"
            ));
        }
        if let Some(pair) = turns
            .windows(2)
            .find(|pair| pair[0].1 && !pair[1].1 && pair[1].0 <= pair[0].0)
        {
            run.wrong.push(format!(
                "a facts-only session sent turn {} after a compaction in turn {}",
                pair[1].0, pair[0].0
            ));
        }
        return (run, calls);
    }
    let expected = Some(Some(case.first != First::Unread));
    let before = *seen.first_read.get();
    if before != expected {
        run.wrong.push(format!(
            "after the first turn steer_read was {before:?}, expected {expected:?}"
        ));
    }
    let most = wire.bodies.read(|bodies| {
        bodies
            .iter()
            .map(|(body, _)| body.matches(STEER_MARK).count())
            .max()
            .unwrap_or(0)
    });
    if case.store == Store::PrunedKv {
        let refused = seen.refused.get();
        if !refused
            .as_deref()
            .is_some_and(|error| error.contains("cannot be carried"))
        {
            run.wrong.push(format!(
                "carrying a steer whose read receipt was pruned ended {refused:?}, not refused"
            ));
        }
        if most > 1 {
            run.wrong.push(format!(
                "after pruning, a model request held the steer {most} times"
            ));
        }
        return (run, calls);
    }
    if most != 1 {
        run.wrong.push(format!(
            "the session's model requests held the steer at most {most} times, not once"
        ));
    }
    let answered = wire.bodies.read(|bodies| {
        bodies
            .iter()
            .any(|(body, answered)| *answered && body.contains(STEER_MARK))
    });
    if !answered && case.first != First::Rejected {
        run.wrong
            .push("no model request that got an answer held the steer".to_owned());
    }
    let after = check_read(seed, &clock, &media, case.store);
    if after != Some(true) {
        run.wrong
            .push(format!("after the carrying turns steer_read was {after:?}"));
    }
    (run, calls)
}

fn logical_turn(body: &str) -> Option<u64> {
    let start = body.find(TURN_ID_KEY)? + TURN_ID_KEY.len();
    let id = body[start..]
        .trim_start_matches(['\\', '"', ':'])
        .split(['\\', '"'])
        .next()?;
    id.rsplit(':').next()?.parse().ok()
}

async fn facts_only_parts(
    host: Arc<dyn nanocode::turnlog::LogHost>,
    policy: nanocode::turnlog::Policy,
) -> nanocode::durability::Result<nanocode::turnlog::Parts> {
    let log = nanocode::turnlog::thread_scope_sim::open(host, "sim", policy).await?;
    let store = nanocode::session_store(FactsOnly(log.store()))?.with_logged_prompts();
    let journals = log.journals().await?;
    Ok(nanocode::turnlog::Parts {
        gate: log.gate(),
        journals,
        log,
        store,
    })
}

fn check_read(seed: u64, clock: &Arc<Clock>, media: &Media, store: Store) -> Option<bool> {
    let seen = Atom::new(None);
    let (_, result) = epoch(seed, clock, "steer_carry read", async {
        let (opened, _parts) = media.open(store).await?;
        seen.set(read(&opened).await?);
        Ok(())
    });
    result.and_then(Result::ok).and(*seen.get())
}

struct Outcome {
    digest: u64,
    stats: CarryStats,
    wrong: Option<String>,
}

fn simulate(seed: u64, mutation: CarryMutation) -> Outcome {
    nanocode_durability::sim::mutate(mutation.durability());
    nanocode::claude::sim::mutate(mutation.claude());
    nanocode_backend_codex::sim::mutate(mutation.codex());
    nanocode::session_host::inbox_sim::mutate(mutation.inbox());
    nanocode_gates::sim::mutate(mutation.gates());
    let mut stats = CarryStats {
        seeds: 1,
        ..CarryStats::default()
    };
    let mut digest = FNV_OFFSET;
    let mut wrong = Vec::new();
    let mut cases = Vec::new();
    for store in [Store::Kv, Store::Log] {
        for backend in BACKENDS {
            for first in FIRSTS {
                for crash in CRASHES {
                    cases.push(Case {
                        backend,
                        first,
                        crash,
                        store,
                    });
                }
            }
        }
    }
    for backend in BACKENDS {
        cases.push(Case {
            backend,
            first: First::Read,
            crash: Crash::Never,
            store: Store::PrunedKv,
        });
    }
    for store in [Store::FactsLog, Store::FactsStored, Store::FactsImaged] {
        for first in FIRSTS {
            for crash in FACTS_CRASHES {
                cases.push(Case {
                    backend: Backend::Codex,
                    first,
                    crash,
                    store,
                });
            }
        }
    }
    for first in FIRSTS {
        for crash in FACTS_CRASHES {
            cases.push(Case {
                backend: Backend::Claude,
                first,
                crash,
                store: Store::FactsLog,
            });
        }
    }
    for case in &cases {
        let (run, calls) = simulate_case(seed, case, mutation);
        stats.cases += 1;
        stats.epochs += run.epochs;
        stats.crashes += run.crashes;
        stats.model_calls += calls;
        stats.fact_requests += run.fact_requests;
        stats.compactions += run.compactions;
        stats.gates += run.gates;
        stats.gates_read += run.gates_read;
        let name = format!(
            "{:?} {:?} {:?} {:?}",
            case.backend, case.first, case.crash, case.store
        );
        digest = fnv(
            digest,
            format!("{name} {} {} {calls}", run.epochs, run.crashes).as_bytes(),
        );
        if !run.wrong.is_empty() {
            wrong.push(format!("{name}: {}", run.wrong.join("; ")));
        }
    }
    let clock = Clock::new();
    crate::host::enter(seed, &clock);
    stats.cases += 1;
    match crate::steerorder::check(seed, &clock) {
        Ok(calls) => {
            stats.model_calls += calls;
            digest = fnv(digest, format!("steer_order {calls}").as_bytes());
        }
        Err(error) => wrong.push(error),
    }
    stats.cases += 1;
    match crate::steerpreempt::check(seed, &clock) {
        Ok(calls) => {
            stats.model_calls += calls;
            digest = fnv(digest, format!("steer_preempt {calls}").as_bytes());
        }
        Err(error) => wrong.push(error),
    }
    stats.cases += 1;
    match crate::steerread::check(seed) {
        Ok((calls, read)) => {
            stats.model_calls += calls;
            digest = fnv(digest, format!("steer_read {calls} {read:016x}").as_bytes());
        }
        Err(error) => wrong.push(error),
    }
    Outcome {
        digest,
        stats,
        wrong: (!wrong.is_empty()).then(|| wrong.join(" | ")),
    }
}

pub fn judge(
    seed: u64,
    mutation: CarryMutation,
    twice: bool,
    verbose: bool,
    totals: &mut CarryStats,
) -> Option<String> {
    let first = simulate(seed, mutation);
    totals.add(&first.stats);
    if verbose {
        println!("seed {seed} digest {:016x} {:?}", first.digest, first.stats);
    }
    if first.wrong.is_some() || !twice {
        return first.wrong;
    }
    let second = simulate(seed, mutation);
    (second.digest != first.digest || second.wrong.is_some()).then(|| {
        format!(
            "nondeterminism: digest {:016x} then {:016x}",
            first.digest, second.digest
        )
    })
}

pub fn replay(seed: u64, mutation: CarryMutation) -> String {
    let mut command = format!("nanocode-sim --scenario steer_carry --seed {seed}");
    if mutation != CarryMutation::None {
        command.push_str(" --mutation ");
        command.push_str(mutation.name());
    }
    command
}

pub fn report(
    seeds: &Range<u64>,
    passed: u64,
    failed: u64,
    twice: bool,
    mutation: CarryMutation,
    totals: &CarryStats,
) -> ExitCode {
    println!(
        "RESULT seeds={}..{} scenario=steer_carry mutation={} passed={passed} failed={failed} twice={twice} stats={totals:?}",
        seeds.start,
        seeds.end,
        mutation.name()
    );
    match mutation {
        CarryMutation::None if failed == 0 => ExitCode::SUCCESS,
        CarryMutation::None => ExitCode::FAILURE,
        _ if failed > 0 => {
            println!("MUTATION {} caught by {failed} seeds", mutation.name());
            ExitCode::SUCCESS
        }
        _ => {
            println!("MUTATION {} NOT caught", mutation.name());
            ExitCode::FAILURE
        }
    }
}
