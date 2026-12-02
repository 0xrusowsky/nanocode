use nanocode_gatelog::{Block, Status};
use nanocode_gates::{Extract, Extracted, Intended, Messages};
use nanocode_tool_host::{ToolOutput, contract::ToolOutputWire};
use serde_json::value::RawValue;

pub struct ClaudeExtract {
    messages: Messages,
}

impl ClaudeExtract {
    #[must_use]
    pub const fn new(tools: Vec<String>) -> Self {
        Self {
            messages: Messages::new(tools),
        }
    }
}

fn written(output: ToolOutput) -> Result<Box<RawValue>, String> {
    let reply = crate::claude_tools::tool_reply(output)?;
    let wire = super::tool_output(&reply.content, reply.is_error, reply.metadata.as_ref())
        .map_err(|error| error.to_string())?;
    serde_json::value::to_raw_value(&wire).map_err(|error| error.to_string())
}

impl Extract for ClaudeExtract {
    fn blocks(&self, response: &RawValue) -> Result<Extracted, String> {
        self.messages.blocks(response)
    }

    fn response(&self, blocks: &[Block]) -> Result<Box<RawValue>, String> {
        self.messages.response(blocks)
    }

    fn intended(&self, blocks: &[Block], block: usize) -> Option<Intended> {
        self.messages.intended(blocks, block)
    }

    fn result(&self, output: &RawValue) -> Result<(Status, Vec<u8>), String> {
        let wire: ToolOutputWire =
            serde_json::from_str(output.get()).map_err(|error| error.to_string())?;
        let status = if wire.success {
            Status::Ok
        } else {
            Status::Error
        };
        Ok((status, output.get().as_bytes().to_vec()))
    }

    fn recovered(&self, output: &ToolOutput) -> Option<Box<RawValue>> {
        let structured = serde_json::value::to_raw_value(&output.structured_result()).ok()?;
        let owned = ToolOutput::from_wire(ToolOutputWire {
            output: output.output.clone(),
            success: output.success,
            structured_result: Some(structured),
            metadata: output.metadata.clone(),
            process_trace: output.process_trace().copied().map(Into::into),
        })
        .ok()?;
        written(owned).ok()
    }

    fn failed(&self, text: &str) -> Result<Box<RawValue>, String> {
        written(ToolOutput::error(text))
    }
}
