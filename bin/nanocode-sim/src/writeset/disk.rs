use std::collections::BTreeMap;

use super::Invariant;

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

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key {
    pub table: u8,
    pub a: u64,
    pub b: u64,
}

#[derive(Clone, Debug, Default)]
pub struct Disk {
    state: BTreeMap<Key, Vec<u8>>,
    unsynced: Vec<(Key, Option<Vec<u8>>)>,
    pub written: u64,
    pub syncs: u64,
}

impl Disk {
    pub fn put(&mut self, key: Key, value: Vec<u8>) {
        self.written += value.len() as u64;
        let before = self.state.insert(key, value);
        self.unsynced.push((key, before));
    }

    pub fn sync(&mut self) {
        self.unsynced.clear();
        self.syncs += 1;
    }

    pub fn lose(&mut self) {
        while let Some((key, before)) = self.unsynced.pop() {
            match before {
                Some(value) => self.state.insert(key, value),
                None => self.state.remove(&key),
            };
        }
    }

    pub fn get(&self, key: &Key) -> Option<&[u8]> {
        self.state.get(key).map(Vec::as_slice)
    }

    pub fn table(&self, table: u8, from: u64) -> impl DoubleEndedIterator<Item = (&Key, &Vec<u8>)> {
        self.state.range(
            Key {
                table,
                a: from,
                b: 0,
            }..Key {
                table,
                a: u64::MAX,
                b: u64::MAX,
            },
        )
    }

    pub fn bytes(&self) -> u64 {
        self.state.values().map(|value| value.len() as u64).sum()
    }
}
