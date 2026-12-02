use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Mutation {
    None,
    ReplyBeforeGate,
    RedispatchOnResume,
    RecoverSkipped,
    CompactionIgnored,
}

impl Mutation {
    pub const ALL: [Self; 5] = [
        Self::None,
        Self::ReplyBeforeGate,
        Self::RedispatchOnResume,
        Self::RecoverSkipped,
        Self::CompactionIgnored,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::ReplyBeforeGate => "runtime_reply_before_gate",
            Self::RedispatchOnResume => "runtime_redispatch_on_resume",
            Self::RecoverSkipped => "runtime_recover_skipped",
            Self::CompactionIgnored => "runtime_compaction_ignored",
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
