use super::{
    Invariant,
    record::{self, Entry, Gate, Kind},
    store::{Crashed, Head, Store},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {}

pub const ALL: [Mutation; 0] = [];

pub const COVERAGE: &[&str] = &[];

impl Mutation {
    pub const fn name(self) -> &'static str {
        match self {}
    }

    pub const fn target(self) -> Invariant {
        match self {}
    }
}

#[derive(Clone, Debug, Default)]
pub struct Live {
    pub root: u64,
    pub entries: Vec<(u64, Entry)>,
    pub plain: u64,
    pub turn: u64,
    pub closed: bool,
    pub epoch: u64,
}

impl Live {
    pub fn apply(&mut self, seq: u64, gate: Gate) {
        if gate.kind == Kind::Compaction {
            self.entries.clear();
            self.plain = 0;
            self.root = seq;
        }
        self.turn = gate.turn;
        self.epoch = gate.epoch;
        self.closed = gate
            .entries
            .iter()
            .any(|entry| matches!(entry, Entry::Close { .. }));
        for entry in gate.entries {
            self.plain += entry.payload() as u64;
            self.entries.push((seq, entry));
        }
    }

    pub fn next_turn(&self) -> u64 {
        self.turn + u64::from(self.closed)
    }
}

pub struct Resumed {
    pub head: Head,
    pub live: Live,
    pub torn: u64,
}

pub fn resume(store: &mut dyn Store, key: u64) -> Result<Resumed, Crashed> {
    let mut live = Live::default();
    let mut torn = 0;
    let head = store.live(&mut |seq, bytes| match record::decode(bytes, key) {
        Some(gate) if gate.seq == seq && torn == 0 => live.apply(seq, gate),
        Some(_) | None => torn += 1,
    })?;
    Ok(Resumed { head, live, torn })
}
