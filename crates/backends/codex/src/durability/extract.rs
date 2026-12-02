use nanocode_gatelog::Block;
use nanocode_gates::{Extract, Extracted, Intended};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::client::responses::ResponseItem;

const TOOL_SEARCH: &str = "tool_search";

pub struct CodexExtract {
    stored: bool,
    tools: Vec<String>,
}

impl CodexExtract {
    #[must_use]
    pub const fn new(stored: bool, tools: Vec<String>) -> Self {
        Self { stored, tools }
    }

    fn tool(&self, name: &str) -> Option<u64> {
        self.tools
            .iter()
            .position(|known| known == name)
            .and_then(|index| u64::try_from(index).ok())
    }
}

#[derive(Deserialize)]
struct Read {
    id: String,
    output: Vec<Box<RawValue>>,
}

#[derive(Serialize)]
struct Written<'a> {
    id: &'a str,
    output: Vec<&'a RawValue>,
}

fn item(raw: &[u8]) -> Result<ResponseItem, String> {
    serde_json::from_slice(raw)
        .map_err(|error| format!("a Codex output item does not decode: {error}"))
}

fn called(item: &ResponseItem) -> Option<(&str, String)> {
    match item {
        ResponseItem::FunctionCall {
            name,
            namespace,
            call_id,
            ..
        }
        | ResponseItem::CustomToolCall {
            name,
            namespace,
            call_id,
            ..
        } => Some((
            call_id,
            crate::client::tower::qualified_tool_name(name, namespace.as_deref()),
        )),
        ResponseItem::ToolSearchCall {
            call_id: Some(call_id),
            execution,
            ..
        } if &**execution == "client" => Some((
            call_id,
            crate::client::tower::qualified_tool_name(TOOL_SEARCH, None),
        )),
        _ => None,
    }
}

fn raw(bytes: &[u8]) -> Result<&RawValue, String> {
    std::str::from_utf8(bytes)
        .map_err(|error| error.to_string())
        .and_then(|text| serde_json::from_str::<&RawValue>(text).map_err(|error| error.to_string()))
}

impl Extract for CodexExtract {
    fn blocks(&self, response: &RawValue) -> Result<Extracted, String> {
        let read: Read = serde_json::from_str(response.get())
            .map_err(|error| format!("a Codex response does not decode: {error}"))?;
        let mut cost = 0_u64;
        let mut blocks = Vec::with_capacity(read.output.len() + 1);
        blocks.push(Block::Retrieve(read.id.into_bytes()));
        for output in read.output {
            let bytes = output.get().as_bytes();
            let decoded = item(bytes)?;
            cost = cost.saturating_add(crate::client::session::estimate_item_tokens(&decoded));
            blocks.push(
                match called(&decoded).and_then(|(id, name)| Some((id, self.tool(&name)?))) {
                    Some((id, tool)) => Block::ToolUse {
                        id: id.to_owned(),
                        tool,
                        input: bytes.to_vec(),
                    },
                    None => Block::Native(bytes.to_vec()),
                },
            );
        }
        Ok(Extracted {
            blocks,
            cost,
            retrievable: self.stored,
        })
    }

    fn response(&self, blocks: &[Block]) -> Result<Box<RawValue>, String> {
        let Some((Block::Retrieve(id), output)) = blocks.split_first() else {
            return Err("a Codex response starts with its response id".to_owned());
        };
        let id = std::str::from_utf8(id).map_err(|error| error.to_string())?;
        let output = output
            .iter()
            .map(|block| match block {
                Block::Native(bytes) | Block::ToolUse { input: bytes, .. } => raw(bytes),
                _ => Err("a Codex response holds only output items".to_owned()),
            })
            .collect::<Result<Vec<_>, _>>()?;
        serde_json::value::to_raw_value(&Written { id, output }).map_err(|error| error.to_string())
    }

    fn intended(&self, blocks: &[Block], block: usize) -> Option<Intended> {
        let Block::ToolUse { tool, .. } = blocks.get(block)? else {
            return None;
        };
        let provider = if crate::sim::mutated(crate::sim::Mutation::ExtractUnshifted) {
            block
        } else {
            block.checked_sub(1)?
        };
        Some(Intended {
            tool: self.tools.get(usize::try_from(*tool).ok()?)?.clone(),
            block: u32::try_from(provider).ok()?,
        })
    }
}
