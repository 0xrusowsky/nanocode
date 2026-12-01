use super::{
    Invariant, WriteSetMutation, disk::Disk, record::HASH_BYTES, store_do::DoStore,
    store_pg::PgStore,
};
use crate::rng::Rng;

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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct Head {
    pub epoch: u64,
    pub last: u64,
    pub root: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Appended {
    Durable,
    Fenced,
    Uncertain,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Crashed;

#[derive(Clone, Debug)]
pub struct Chunk {
    pub hash: [u8; HASH_BYTES],
    pub body: Vec<u8>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct StoreMeter {
    pub ops: u64,
    pub round_trips: u64,
    pub statements: u64,
    pub rows: u64,
    pub written: u64,
    pub read: u64,
    pub wal: u64,
    pub disk: u64,
}

pub trait Store {
    fn claim(&mut self) -> Result<Head, Crashed>;
    fn append(
        &mut self,
        epoch: u64,
        seq: u64,
        root: bool,
        gate: &[u8],
        chunks: &[Chunk],
    ) -> Result<Appended, Crashed>;
    fn head(&mut self) -> Result<Option<Head>, Crashed>;
    fn live(&mut self, sink: &mut dyn FnMut(u64, &[u8])) -> Result<Head, Crashed>;
    fn chunk(&mut self, hash: &[u8; HASH_BYTES]) -> Result<Option<Vec<u8>>, Crashed>;
    fn crash(&mut self);
    fn arm(&mut self, at: Option<u64>);
    fn meter(&self) -> StoreMeter;
    fn fork(&self) -> Box<dyn Store>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    Pg,
    Do,
    DoShard,
}

impl Shape {
    const PICKED: [Self; 2] = [Self::Pg, Self::Do];

    pub fn parse(name: &str) -> Option<Self> {
        [Self::Pg, Self::Do, Self::DoShard]
            .into_iter()
            .find(|shape| shape.name() == name)
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::Pg => "pg",
            Self::Do => "do",
            Self::DoShard => "do_shard",
        }
    }

    pub fn pick(rng: &mut Rng) -> Self {
        Self::PICKED[rng.pick(Self::PICKED.len())]
    }
}

pub struct Ops {
    pub meter: StoreMeter,
    crash_at: Option<u64>,
}

impl Ops {
    pub const fn new() -> Self {
        Self {
            meter: StoreMeter {
                ops: 0,
                round_trips: 0,
                statements: 0,
                rows: 0,
                written: 0,
                read: 0,
                wal: 0,
                disk: 0,
            },
            crash_at: None,
        }
    }

    pub const fn fork(&self) -> Self {
        Self {
            meter: self.meter,
            crash_at: None,
        }
    }

    pub const fn arm(&mut self, at: Option<u64>) {
        self.crash_at = at;
    }

    pub fn step(&mut self) -> Result<(), Crashed> {
        self.meter.ops += 1;
        self.meter.round_trips += 1;
        match self.crash_at {
            Some(at) if at == self.meter.ops => {
                self.crash_at = None;
                Err(Crashed)
            }
            _ => Ok(()),
        }
    }
}

pub fn open(shape: Shape, mutation: WriteSetMutation) -> Box<dyn Store> {
    match shape {
        Shape::Pg => Box::new(PgStore::new(Disk::default(), mutation)),
        Shape::Do | Shape::DoShard => Box::new(DoStore::new(Disk::default(), mutation)),
    }
}
