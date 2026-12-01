use super::{
    Invariant, WriteSetMutation,
    disk::{Disk, Key},
    record::HASH_BYTES,
    store::{Appended, Audit, Chunk, Crashed, Fault, Head, Ops, Request, Store, StoreMeter},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {
    DoTwoInstances,
}

pub const ALL: [Mutation; 1] = [Mutation::DoTwoInstances];

pub const COVERAGE: &[&str] = &["do_overflow_page"];

impl Mutation {
    pub const fn name(self) -> &'static str {
        match self {
            Self::DoTwoInstances => "do_two_instances",
        }
    }

    pub const fn target(self) -> Invariant {
        match self {
            Self::DoTwoInstances => Invariant::D4,
        }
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
const SQLITE_PAGE: u64 = 4096;
const SQLITE_WAL_FRAME_HEADER: u64 = 24;
const ROWID: u64 = 8;

pub const fn pages(row: u64) -> u64 {
    let pages = (ROWID + row).div_ceil(SQLITE_PAGE);
    if pages == 0 { 1 } else { pages }
}

pub const fn replicated(pages: u64) -> u64 {
    pages * (SQLITE_PAGE + SQLITE_WAL_FRAME_HEADER)
}

fn read_head(disk: &Disk, instance: u64) -> Head {
    let root = disk.get(&ROOT_KEY).map_or(0, |bytes| {
        u64::from_le_bytes(bytes.try_into().expect("a root is one word"))
    });
    let last = disk.table(GATES, 0).next_back().map_or(0, |(key, _)| key.a);
    Head {
        epoch: instance,
        last,
        root,
    }
}

pub struct DoStore {
    disk: Disk,
    ops: Ops,
    instance: u64,
    overflow: bool,
    mutation: WriteSetMutation,
}

fn land(
    disk: &mut Disk,
    instance: u64,
    overflow: &mut bool,
    mutation: WriteSetMutation,
    request: &Request,
    meter: &mut StoreMeter,
) -> Appended {
    let head = read_head(disk, instance);
    let single = request.epoch == instance || mutation == WriteSetMutation::Do(Mutation::DoTwoInstances);
    if !single || head.last + 1 != request.seq {
        return Appended::Fenced;
    }
    let mut dirty = 0;
    for (ord, chunk) in request.chunks.iter().enumerate() {
        let body = [chunk.hash.as_slice(), &chunk.body].concat();
        dirty += pages(body.len() as u64);
        disk.put(
            Key {
                table: CONTENT,
                a: request.seq,
                b: ord as u64,
            },
            body,
        );
    }
    let gate = pages(request.gate.len() as u64);
    *overflow |= gate > 1;
    dirty += gate;
    disk.put(
        Key {
            table: GATES,
            a: request.seq,
            b: 0,
        },
        request.gate.clone(),
    );
    if request.root {
        dirty += pages(ROWID);
        disk.put(ROOT_KEY, request.seq.to_le_bytes().to_vec());
    }
    disk.sync();
    meter.rows += 1 + request.chunks.len() as u64 + u64::from(request.root);
    meter.wal += replicated(dirty);
    meter.written += (request.gate.len()
        + request
            .chunks
            .iter()
            .map(|chunk| HASH_BYTES + chunk.body.len())
            .sum::<usize>()) as u64;
    Appended::Durable
}

impl DoStore {
    pub const fn new(disk: Disk, mutation: WriteSetMutation) -> Self {
        Self {
            disk,
            ops: Ops::new(),
            instance: 0,
            overflow: false,
            mutation,
        }
    }
}

impl Store for DoStore {
    fn claim(&mut self) -> Result<Head, Crashed> {
        self.ops.step()?;
        self.instance += 1;
        let head = read_head(&self.disk, self.instance);
        self.ops.claimed(head);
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
        let request = Request {
            epoch,
            seq,
            root,
            gate: gate.to_vec(),
            chunks: chunks.to_vec(),
        };
        let (disk, instance, overflow, mutation) =
            (&mut self.disk, self.instance, &mut self.overflow, self.mutation);
        let appended = self.ops.append(request, &mut |request, meter| {
            land(disk, instance, overflow, mutation, request, meter)
        });
        if self.overflow {
            self.ops.cover("do_overflow_page");
        }
        appended
    }

    fn head(&mut self) -> Result<Option<Head>, Crashed> {
        self.ops.step()?;
        self.ops.resolve();
        Ok(Some(read_head(&self.disk, self.instance)))
    }

    fn live(&mut self, sink: &mut dyn FnMut(u64, &[u8])) -> Result<Head, Crashed> {
        self.ops.step()?;
        let head = read_head(&self.disk, self.instance);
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

    fn fault(&mut self, at: u64, fault: Fault) {
        self.ops.fault(at, fault);
    }

    fn audit(&mut self) -> Audit {
        self.ops.take()
    }

    fn meter(&self) -> StoreMeter {
        StoreMeter {
            disk: self.disk.bytes(),
            ..self.ops.meter
        }
    }

    fn disk(&mut self) -> &mut Disk {
        &mut self.disk
    }

    fn fork(&self) -> Box<dyn Store> {
        Box::new(Self {
            disk: self.disk.clone(),
            ops: self.ops.fork(),
            instance: self.instance,
            overflow: self.overflow,
            mutation: self.mutation,
        })
    }
}
