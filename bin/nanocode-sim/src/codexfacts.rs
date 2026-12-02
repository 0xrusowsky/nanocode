use nanocode_backend_codex::durability::CodexFold;
use nanocode_durability_core::{
    Decision, Digest, Fact, FoldError, Folded, InputKind, Marker, StoredFact,
};
use serde_json::Value;

const RESPONSE_PREFIX: &str = "resp_carry";
const FUNCTIONS_NAMESPACE: &str = "functions";
pub const AUTHORED: [&str; 3] = ["{\"items\"", "{\"splice\"", "{\"prefix\""];
pub const RENDERED: [&str; 1] = ["{\"logical_turn\""];

pub struct Checked {
    pub calls: u64,
    pub matched: u64,
}

fn flattened(tools: &[Value]) -> Vec<Value> {
    tools
        .iter()
        .flat_map(|tool| match tool.get("tools").and_then(Value::as_array) {
            Some(children)
                if tool["type"] == "namespace" && tool["name"] == FUNCTIONS_NAMESPACE =>
            {
                children.clone()
            }
            _ => vec![tool.clone()],
        })
        .collect()
}

fn input(value: &Value) -> Value {
    let mut input = value.get("input").cloned().unwrap_or(Value::Null);
    for item in input.as_array_mut().into_iter().flatten() {
        if item["type"] == "additional_tools"
            && let Some(tools) = item.get("tools").and_then(Value::as_array)
        {
            item["tools"] = Value::Array(flattened(tools));
        }
    }
    input
}

fn extracted(
    facts: &[(u64, StoredFact)],
    digests: &[Digest],
    blobs: &std::collections::BTreeMap<Digest, Box<serde_json::value::RawValue>>,
) -> Result<(), String> {
    use nanocode_gates::Extract as _;
    let mut tools = facts
        .iter()
        .filter_map(|(_, fact)| match fact {
            Fact::Intent(intent) => Some(intent.tool.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    tools.sort();
    tools.dedup();
    let extract = nanocode_backend_codex::durability::CodexExtract::new(false, tools);
    let mut outputs = std::collections::BTreeMap::new();
    for (seq, fact) in facts {
        match fact {
            Fact::ModelOut(out) => {
                let response = crate::claudefacts::json(&out.response, digests, blobs).ok_or(
                    "codex_extract_blob_missing: a model output names a blob the log lacks",
                )?;
                let extracted = extract
                    .blocks(response)
                    .map_err(|error| format!("codex_extract_unreadable at fact {seq}: {error}"))?;
                let again = extract
                    .response(&extracted.blocks)
                    .map_err(|error| format!("codex_extract_unrendered at fact {seq}: {error}"))?;
                if again.get() != response.get() {
                    return Err(format!(
                        "codex_extract_differs: fact {seq} holds {} and its blocks render {}",
                        response.get(),
                        again.get()
                    ));
                }
                outputs.insert(*seq, extracted.blocks);
            }
            Fact::Intent(intent) => {
                let nanocode_durability_core::IntentTarget::ToolUse(target) = &intent.target else {
                    continue;
                };
                let blocks = outputs.get(&target.model_out).ok_or_else(|| {
                    format!("codex_extract_intent_orphan: intent at fact {seq} names no output")
                })?;
                let at = blocks.iter().position(|block| {
                    matches!(block, nanocode_gatelog::Block::ToolUse { id, .. } if *id == intent.call_id)
                });
                let intended = at.and_then(|at| extract.intended(blocks, at));
                if intended
                    .as_ref()
                    .map(|intended| (intended.tool.as_str(), intended.block))
                    != Some((intent.tool.as_str(), target.block))
                {
                    return Err(format!(
                        "codex_extract_intent_differs: intent at fact {seq} names {} at block {} where its blocks give {:?}",
                        intent.tool,
                        target.block,
                        intended.map(|intended| (intended.tool, intended.block))
                    ));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

pub async fn check(
    log: &std::sync::Arc<nanocode::turnlog::OneLog>,
    state: &str,
    bodies: &[(String, bool)],
    drop_decision: Option<&[&str]>,
    exact: bool,
) -> Result<Checked, String> {
    let store = log.store();
    let logs = nanocode_durability_core::StateStore::facts(&store)
        .ok_or("a log store serves no fact logs")?;
    let replay = logs
        .scoped(state, true)
        .replay()
        .await
        .map_err(|error| format!("codex_facts_unreadable: {error}"))?;
    let mut facts: Vec<(u64, StoredFact)> = replay.facts;
    if let Some(kinds) = drop_decision
        && let Some(at) = facts
            .iter()
            .position(|(_, fact)| match fact {
                Fact::Decision(Decision::Backend(decision)) => {
                    kinds.iter().any(|kind| decision.get().starts_with(kind))
                }
                Fact::Input(input) if matches!(input.kind, InputKind::Harness) => {
                    matches!(&input.value, nanocode_durability_core::Value::Inline(json) if kinds.iter().any(|kind| json.get().starts_with(kind)))
                }
                _ => false,
            })
    {
        facts.remove(at);
    }
    let digests = facts
        .iter()
        .filter_map(|(_, fact)| match fact {
            Fact::Marker(Marker::Blob { digest, .. }) => Some(*digest),
            _ => None,
        })
        .collect::<Vec<Digest>>();
    let blobs = &replay.blobs;
    let lookup = |digest: &Digest| {
        blobs
            .get(digest)
            .map(|json| &**json)
            .ok_or(FoldError::MissingBlob { digest: *digest })
    };
    extracted(&facts, &digests, blobs)?;
    let mut checked = Checked {
        calls: 0,
        matched: 0,
    };
    for at in 0..facts.len() {
        let Fact::ModelOut(out) = &facts[at].1 else {
            continue;
        };
        let response = crate::claudefacts::json(&out.response, &digests, blobs)
            .ok_or("codex_facts_blob_missing: a model output names a blob the log lacks")?;
        let response: Value = serde_json::from_str(response.get())
            .map_err(|error| format!("codex_facts_response_unreadable: {error}"))?;
        let Some(number) = response["id"]
            .as_str()
            .and_then(|id| id.strip_prefix(RESPONSE_PREFIX))
            .and_then(|number| number.parse::<usize>().ok())
        else {
            return Err(format!("codex_facts_response_unknown: {}", response["id"]));
        };
        let Some((body, true)) = number.checked_sub(1).and_then(|index| bodies.get(index)) else {
            return Err(format!(
                "codex_facts_request_missing: no answered request produced response {number}"
            ));
        };
        let sent: Value = serde_json::from_str(body)
            .map_err(|error| format!("codex_facts_request_unreadable: {error}"))?;
        let (folded, _) =
            Folded::<CodexFold>::open(None, facts[..at].to_vec(), lookup).map_err(|error| {
                format!(
                    "codex_facts_refold_failed before fact {}: {error}",
                    facts[at].0
                )
            })?;
        let rendered = folded.request().ok();
        if exact && rendered.as_deref() != Some(body.as_bytes()) {
            return Err(format!(
                "codex_facts_body_differs: the fold of the log before response {number} (fact {}) renders {} where the model received {body}",
                facts[at].0,
                rendered.map_or_else(
                    || "nothing".to_owned(),
                    |bytes| String::from_utf8_lossy(&bytes).into_owned()
                ),
            ));
        }
        let request = rendered
            .and_then(|request| serde_json::from_slice::<Value>(&request).ok())
            .ok_or_else(|| {
                format!(
                    "codex_facts_request_unencodable before fact {}",
                    facts[at].0
                )
            })?;
        checked.calls += 1;
        let (folded, received) = (input(&request), input(&sent));
        if folded != received {
            return Err(format!(
                "codex_facts_request_differs: the fold of the log before response {number} (fact {}) builds input {folded} where the model received {received}",
                facts[at].0
            ));
        }
        checked.matched += 1;
    }
    Ok(checked)
}
