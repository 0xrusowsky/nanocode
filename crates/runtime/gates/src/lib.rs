mod compact;
mod open;
mod writer;

pub use compact::Window;
pub use open::{Recovery, UNKNOWN_OUTCOME, Unresolved};
pub use writer::{Batch, GateSession, GatesError, Policy};

const _: () = assert!(nanocode_gatelog::ID_BYTES == nanocode_tool_contracts::EFFECT_KEY_BYTES);
