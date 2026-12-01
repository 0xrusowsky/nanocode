use super::{
    Invariant, WriteSetMutation,
    disk::{Disk, Key},
    record::HASH_BYTES,
    store::{Appended, Chunk, Crashed, Head, Ops, Store, StoreMeter},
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

const GATES: u8 = 0;
const META: u8 = 1;
const CONTENT: u8 = 2;
const ROOT_KEY: Key = Key {
    table: META,
    a: 0,
    b: 0,
};

pub struct DoStore {
    disk: Disk,
    ops: Ops,
    instance: u64,
    mutation: WriteSetMutation,
}

impl DoStore {
    pub const fn new(disk: Disk, mutation: WriteSetMutation) -> Self {
        Self {
            disk,
            ops: Ops::new(),
            instance: 0,
            mutation,
        }
    }

    fn read_head(&self) -> Head {
        let root = self.disk.get(&ROOT_KEY).map_or(0, |bytes| {
            u64::from_le_bytes(bytes.try_into().expect("a root is one word"))
        });
        let last = self
            .disk
            .table(GATES, 0)
            .next_back()
            .map_or(0, |(key, _)| key.a);
        Head {
            epoch: self.instance,
            last,
            root,
        }
    }
}

impl Store for DoStore {
    fn claim(&mut self) -> Result<Head, Crashed> {
        self.ops.step()?;
        self.instance += 1;
        Ok(self.read_head())
    }

    fn append(
        &mut self,
        epoch: u64,
        seq: u64,
        root: bool,
        gate: &[u8],
        chunks: &[Chunk],
    ) -> Result<Appended, Crashed> {
        self.ops.step()?;
        let head = self.read_head();
        if epoch != self.instance || head.last + 1 != seq {
            return Ok(Appended::Fenced);
        }
        self.disk.put(
            Key {
                table: GATES,
                a: seq,
                b: 0,
            },
            gate.to_vec(),
        );
        for (ord, chunk) in chunks.iter().enumerate() {
            self.disk.put(
                Key {
                    table: CONTENT,
                    a: seq,
                    b: ord as u64,
                },
                [chunk.hash.as_slice(), &chunk.body].concat(),
            );
        }
        if root {
            self.disk.put(ROOT_KEY, seq.to_le_bytes().to_vec());
        }
        self.disk.sync();
        self.ops.meter.rows += 1 + chunks.len() as u64 + u64::from(root);
        self.ops.meter.written += (gate.len()
            + chunks
                .iter()
                .map(|chunk| HASH_BYTES + chunk.body.len())
                .sum::<usize>()) as u64;
        Ok(Appended::Durable)
    }

    fn head(&mut self) -> Result<Option<Head>, Crashed> {
        self.ops.step()?;
        Ok(Some(self.read_head()))
    }

    fn live(&mut self, sink: &mut dyn FnMut(u64, &[u8])) -> Result<Head, Crashed> {
        self.ops.step()?;
        let head = self.read_head();
        for (key, body) in self.disk.table(GATES, head.root) {
            self.ops.meter.read += body.len() as u64;
            sink(key.a, body);
        }
        Ok(head)
    }

    fn chunk(&mut self, hash: &[u8; HASH_BYTES]) -> Result<Option<Vec<u8>>, Crashed> {
        self.ops.step()?;
        let found = self
            .disk
            .table(CONTENT, 0)
            .find(|(_, body)| body.starts_with(hash))
            .map(|(_, body)| body[HASH_BYTES..].to_vec());
        Ok(found)
    }

    fn crash(&mut self) {
        self.disk.lose();
        self.ops.arm(None);
    }

    fn arm(&mut self, at: Option<u64>) {
        self.ops.arm(at);
    }

    fn meter(&self) -> StoreMeter {
        StoreMeter {
            disk: self.disk.bytes(),
            ..self.ops.meter
        }
    }

    fn fork(&self) -> Box<dyn Store> {
        Box::new(Self {
            disk: self.disk.clone(),
            ops: self.ops.fork(),
            instance: self.instance,
            mutation: self.mutation,
        })
    }
}
