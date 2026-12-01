use nanocode_gatelog::{Block, Status};
use nanocode_tool_contracts::ToolOutput;
use serde_json::value::RawValue;
use serde_json::{Map, Value, json};

pub struct Extracted {
    pub blocks: Vec<Block>,
    pub cost: u64,
    pub retrievable: bool,
}

pub struct Intended {
    pub tool: String,
    pub block: u32,
}

pub trait Extract: Send + Sync {
    fn blocks(&self, response: &RawValue) -> Result<Extracted, String>;

    fn response(&self, blocks: &[Block]) -> Result<Box<RawValue>, String>;

    fn intended(&self, blocks: &[Block], block: usize) -> Option<Intended>;

    fn result(&self, output: &RawValue) -> Result<(Status, Vec<u8>), String> {
        Ok((Status::Ok, output.get().as_bytes().to_vec()))
    }

    fn output(&self, _status: Status, bytes: &[u8]) -> Result<Box<RawValue>, String> {
        let text = std::str::from_utf8(bytes).map_err(|error| error.to_string())?;
        RawValue::from_string(text.to_owned()).map_err(|error| error.to_string())
    }

    fn recovered(&self, _output: &ToolOutput) -> Option<Box<RawValue>> {
        None
    }

    fn failed(&self, text: &str) -> Result<Box<RawValue>, String> {
        serde_json::value::to_raw_value(text).map_err(|error| error.to_string())
    }

    fn summary(&self, _bytes: &[u8]) -> Result<Vec<Box<RawValue>>, String> {
        Err("this backend rebuilds no compaction summary from a gate log".to_owned())
    }
}

const CONTENT: &str = "content";
const USAGE: &str = "usage";
const OUTPUT_TOKENS: &str = "output_tokens";
const KIND: &str = "type";
const TEXT_FIELDS: usize = 2;

pub struct Messages {
    tools: Vec<String>,
}

impl Messages {
    #[must_use]
    pub const fn new(tools: Vec<String>) -> Self {
        Self { tools }
    }

    fn tool(&self, name: &str) -> Option<u64> {
        self.tools
            .iter()
            .position(|known| known == name)
            .map(|index| index as u64)
    }

    fn native(block: &Value) -> Result<Block, String> {
        serde_json::to_vec(block)
            .map(Block::Native)
            .map_err(|error| error.to_string())
    }

    fn block(&self, block: &Value) -> Result<Block, String> {
        let text = |field: &str| block.get(field).and_then(Value::as_str).map(str::to_owned);
        let plain = block
            .as_object()
            .is_some_and(|object| object.len() == TEXT_FIELDS);
        match block.get(KIND).and_then(Value::as_str) {
            Some("text") if plain => text("text")
                .map(Block::Text)
                .ok_or_else(|| "a text block has no text".to_owned()),
            Some("tool_use") => {
                match (text("id"), text("name").and_then(|name| self.tool(&name))) {
                    (Some(id), Some(tool)) => Ok(Block::ToolUse {
                        id,
                        tool,
                        input: serde_json::to_vec(block.get("input").unwrap_or(&Value::Null))
                            .map_err(|error| error.to_string())?,
                    }),
                    _ => Self::native(block),
                }
            }
            Some("thinking") => Ok(Block::Thinking {
                text: text("thinking").unwrap_or_default(),
                signature: text("signature").unwrap_or_default().into_bytes(),
            }),
            Some("redacted_thinking") => Ok(Block::Redacted(
                text("data").unwrap_or_default().into_bytes(),
            )),
            _ => Self::native(block),
        }
    }

    fn rendered(&self, block: &Block) -> Result<Value, String> {
        Ok(match block {
            Block::Text(text) => json!({"type": "text", "text": text}),
            Block::ToolUse { id, tool, input } => {
                let name = usize::try_from(*tool)
                    .ok()
                    .and_then(|tool| self.tools.get(tool))
                    .ok_or("a tool_use block names a tool outside the table")?;
                let input: Value =
                    serde_json::from_slice(input).map_err(|error| error.to_string())?;
                json!({"type": "tool_use", "id": id, "name": name, "input": input})
            }
            Block::Thinking { text, signature } => json!({
                "type": "thinking",
                "thinking": text,
                "signature": String::from_utf8_lossy(signature),
            }),
            Block::Redacted(data) => {
                json!({"type": "redacted_thinking", "data": String::from_utf8_lossy(data)})
            }
            Block::Native(native) | Block::Retrieve(native) => {
                serde_json::from_slice(native).map_err(|error| error.to_string())?
            }
        })
    }
}

impl Extract for Messages {
    fn blocks(&self, response: &RawValue) -> Result<Extracted, String> {
        let Value::Object(mut envelope) =
            serde_json::from_str(response.get()).map_err(|error| error.to_string())?
        else {
            return Err("a model response is not an object".to_owned());
        };
        let Some(Value::Array(content)) = envelope.remove(CONTENT) else {
            return Err("a model response has no content array".to_owned());
        };
        let cost = envelope
            .remove(USAGE)
            .and_then(|usage| usage.get(OUTPUT_TOKENS).and_then(Value::as_u64))
            .unwrap_or_default();
        let mut blocks = Vec::with_capacity(content.len() + 1);
        blocks.push(Self::native(&Value::Object(envelope))?);
        for block in &content {
            blocks.push(self.block(block)?);
        }
        Ok(Extracted {
            blocks,
            cost,
            retrievable: false,
        })
    }

    fn response(&self, blocks: &[Block]) -> Result<Box<RawValue>, String> {
        let Some((Block::Native(envelope), content)) = blocks.split_first() else {
            return Err("a model output starts with no response envelope".to_owned());
        };
        let mut envelope: Map<String, Value> =
            serde_json::from_slice(envelope).map_err(|error| error.to_string())?;
        let content = content
            .iter()
            .map(|block| self.rendered(block))
            .collect::<Result<Vec<_>, _>>()?;
        envelope.insert(CONTENT.to_owned(), Value::Array(content));
        envelope.insert(
            USAGE.to_owned(),
            json!({"input_tokens": 0, OUTPUT_TOKENS: 0}),
        );
        serde_json::value::to_raw_value(&envelope).map_err(|error| error.to_string())
    }

    fn intended(&self, blocks: &[Block], block: usize) -> Option<Intended> {
        let Block::ToolUse { tool, .. } = blocks.get(block)? else {
            return None;
        };
        let tool = self.tools.get(usize::try_from(*tool).ok()?)?.clone();
        let block = u32::try_from(block.checked_sub(1)?).ok()?;
        Some(Intended { tool, block })
    }
}
