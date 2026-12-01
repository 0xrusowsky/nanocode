mod compact;
mod open;
mod task;
mod writer;

pub use compact::Window;
pub use open::{Recovery, UNKNOWN_OUTCOME, Unresolved};
pub use task::GateTask;
pub use writer::{Batch, GateSession, GatesError, Policy};

const _: () = assert!(nanocode_gatelog::ID_BYTES == nanocode_tool_contracts::EFFECT_KEY_BYTES);
