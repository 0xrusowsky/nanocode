use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Mutation {
    None,
    ReplyBeforeGate,
    RedispatchOnResume,
    RecoverSkipped,
}

impl Mutation {
    pub const ALL: [Self; 4] = [
        Self::None,
        Self::ReplyBeforeGate,
        Self::RedispatchOnResume,
        Self::RecoverSkipped,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::ReplyBeforeGate => "runtime_reply_before_gate",
            Self::RedispatchOnResume => "runtime_redispatch_on_resume",
            Self::RecoverSkipped => "runtime_recover_skipped",
        }
    }
}

static MUTATION: AtomicU8 = AtomicU8::new(Mutation::None as u8);

pub fn mutate(mutation: Mutation) {
    MUTATION.store(mutation as u8, Ordering::SeqCst);
}

pub fn mutated(mutation: Mutation) -> bool {
    MUTATION.load(Ordering::Relaxed) == mutation as u8
}
