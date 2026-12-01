use nanocode_gatelog::{Key, Status, Turn};

use crate::writer::{GateSession, GatesError};

pub const UNKNOWN_OUTCOME: &str = "Tool execution interrupted by a host crash; outcome unknown. Do not assume it did not run or automatically repeat it.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unresolved {
    pub seq: u64,
    pub call: u64,
    pub block: u64,
    pub key: Key,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Recovery {
    Recovered { status: Status, bytes: Vec<u8> },
    NotDispatched,
    Unknown,
}

impl GateSession {
    pub fn unresolved(&self) -> Result<Vec<Unresolved>, GatesError> {
        let writer = self.writer()?;
        let Turn::Reconciling { seq, unresolved } = writer.turn() else {
            return Ok(Vec::new());
        };
        Ok(unresolved
            .iter()
            .filter_map(|(call, block)| {
                writer.recovery_key(*call, *block).map(|key| Unresolved {
                    seq: *seq,
                    call: *call,
                    block: *block,
                    key,
                })
            })
            .collect())
    }

    pub fn recovered(&mut self, open: Unresolved, recovery: Recovery) -> Result<bool, GatesError> {
        let (status, bytes) = match recovery {
            Recovery::Recovered { status, bytes } => (status, bytes),
            Recovery::NotDispatched => return Ok(true),
            Recovery::Unknown => (Status::Unknown, UNKNOWN_OUTCOME.as_bytes().to_vec()),
        };
        self.result(open.call, open.block, status, &bytes)?;
        Ok(false)
    }
}
