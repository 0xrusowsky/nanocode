use std::collections::{BTreeMap, BTreeSet};

use super::{Invariant, record::ID_BYTES};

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
pub struct World {
    pub acked: BTreeSet<[u8; ID_BYTES]>,
    pub replied: BTreeMap<[u8; ID_BYTES], u64>,
    pub effects: BTreeMap<[u8; ID_BYTES], u64>,
    pub receipts: BTreeMap<[u8; ID_BYTES], Vec<u8>>,
}

impl World {
    pub fn dispatch(&mut self, key: [u8; ID_BYTES], output: &[u8]) -> Vec<u8> {
        *self.effects.entry(key).or_default() += 1;
        self.receipts.insert(key, output.to_vec());
        output.to_vec()
    }

    pub fn reply(&mut self, id: [u8; ID_BYTES], seq: u64) {
        self.replied.insert(id, seq);
    }

    pub fn ack(&mut self, id: [u8; ID_BYTES]) {
        self.acked.insert(id);
    }
}
