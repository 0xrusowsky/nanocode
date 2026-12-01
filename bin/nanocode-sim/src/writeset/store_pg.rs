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

const HEAD: u8 = 0;
const GATE: u8 = 1;
const CHUNK: u8 = 2;
const HEAD_KEY: Key = Key {
    table: HEAD,
    a: 0,
    b: 0,
};
const WORD: usize = 8;

fn head_bytes(head: Head) -> Vec<u8> {
    [head.epoch, head.last, head.root]
        .iter()
        .flat_map(|word| word.to_le_bytes())
        .collect()
}

fn head_of(bytes: &[u8]) -> Option<Head> {
    let mut words = bytes
        .chunks_exact(WORD)
        .map(|word| u64::from_le_bytes(word.try_into().expect("a word is eight bytes")));
    Some(Head {
        epoch: words.next()?,
        last: words.next()?,
        root: words.next()?,
    })
}

pub struct PgStore {
    disk: Disk,
    ops: Ops,
    mutation: WriteSetMutation,
}

impl PgStore {
    pub const fn new(disk: Disk, mutation: WriteSetMutation) -> Self {
        Self {
            disk,
            ops: Ops::new(),
            mutation,
        }
    }

    fn read_head(&self) -> Option<Head> {
        head_of(self.disk.get(&HEAD_KEY)?)
    }
}

impl Store for PgStore {
    fn claim(&mut self) -> Result<Head, Crashed> {
        self.ops.step()?;
        self.ops.meter.statements += 1;
        let mut head = self.read_head().unwrap_or_default();
        head.epoch += 1;
        self.disk.put(HEAD_KEY, head_bytes(head));
        self.disk.sync();
        Ok(head)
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
        self.ops.meter.statements += 1;
        let Some(mut head) = self.read_head() else {
            return Ok(Appended::Fenced);
        };
        if head.epoch != epoch || head.last + 1 != seq {
            return Ok(Appended::Fenced);
        }
        self.disk.put(
            Key {
                table: GATE,
                a: seq,
                b: 0,
            },
            gate.to_vec(),
        );
        for (ord, chunk) in chunks.iter().enumerate() {
            self.disk.put(
                Key {
                    table: CHUNK,
                    a: seq,
                    b: ord as u64,
                },
                [chunk.hash.as_slice(), &chunk.body].concat(),
            );
        }
        head.last = seq;
        if root {
            head.root = seq;
        }
        self.disk.put(HEAD_KEY, head_bytes(head));
        self.disk.sync();
        self.ops.meter.rows += 1 + chunks.len() as u64;
        self.ops.meter.written += (gate.len()
            + chunks
                .iter()
                .map(|chunk| HASH_BYTES + chunk.body.len())
                .sum::<usize>()) as u64;
        Ok(Appended::Durable)
    }

    fn head(&mut self) -> Result<Option<Head>, Crashed> {
        self.ops.step()?;
        self.ops.meter.statements += 1;
        Ok(self.read_head())
    }

    fn live(&mut self, sink: &mut dyn FnMut(u64, &[u8])) -> Result<Head, Crashed> {
        self.ops.step()?;
        self.ops.meter.statements += 1;
        let head = self.read_head().unwrap_or_default();
        for (key, body) in self.disk.table(GATE, head.root) {
            if key.a > head.last {
                break;
            }
            self.ops.meter.read += body.len() as u64;
            sink(key.a, body);
        }
        Ok(head)
    }

    fn chunk(&mut self, hash: &[u8; HASH_BYTES]) -> Result<Option<Vec<u8>>, Crashed> {
        self.ops.step()?;
        self.ops.meter.statements += 1;
        let found = self
            .disk
            .table(CHUNK, 0)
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
            mutation: self.mutation,
        })
    }
}
