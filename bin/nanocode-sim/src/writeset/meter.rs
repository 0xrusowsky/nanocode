use super::{
    Invariant, Run,
    record::{CHUNK_ENVELOPE, ENTRY_ENVELOPE_MAX, GATE_ENVELOPE_MAX, Gate, Kind},
    store::StoreMeter,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {}

pub const ALL: [Mutation; 0] = [];

impl Mutation {
    pub const fn name(self) -> &'static str {
        match self {}
    }

    pub const fn target(self) -> Invariant {
        match self {}
    }
}

#[derive(Clone, Debug, Default)]
pub struct GateMeter {
    pub turn: u64,
    pub reply: bool,
    pub compaction: bool,
    pub plain: u64,
    pub must: u64,
    pub entries: u64,
    pub derivable: u64,
    pub allowance: u64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct TurnMeter {
    pub turn: u64,
    pub batches: u64,
    pub crashed: bool,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ResumeMeter {
    pub read: u64,
    pub live: u64,
    pub envelope: u64,
    pub peak: u64,
    pub bound: u64,
}

#[derive(Clone, Debug, Default)]
pub struct Meter {
    pub gates: Vec<GateMeter>,
    pub turns: Vec<TurnMeter>,
    pub store: StoreMeter,
    pub resumes: Vec<ResumeMeter>,
}

impl Meter {
    pub fn gate(&mut self, gate: &Gate, plain: usize, chunks: usize) {
        self.gates.push(GateMeter {
            turn: gate.turn,
            reply: gate.kind == Kind::Reply,
            compaction: gate.kind == Kind::Compaction,
            plain: plain as u64,
            must: gate
                .entries
                .iter()
                .filter(|entry| !entry.derivable())
                .map(|entry| entry.payload() as u64)
                .sum(),
            entries: gate.entries.len() as u64,
            derivable: gate
                .entries
                .iter()
                .filter(|entry| entry.derivable())
                .count() as u64,
            allowance: (GATE_ENVELOPE_MAX
                + ENTRY_ENVELOPE_MAX * gate.entries.len()
                + CHUNK_ENVELOPE * chunks) as u64,
        });
    }
}

pub fn judge(run: &mut Run) {
    super::writer::judge(run);
    super::resume::judge(run);
    let gates = run.meter.gates.len() as u64;
    let plain = run.meter.gates.iter().map(|gate| gate.plain).sum();
    let must = run.meter.gates.iter().map(|gate| gate.must).sum();
    let entries = run.meter.gates.iter().map(|gate| gate.entries).sum();
    let derivable = run.meter.gates.iter().map(|gate| gate.derivable).sum();
    let replies = run.meter.gates.iter().filter(|gate| gate.reply).count() as u64;
    let store = run.meter.store;
    run.count("gates", gates);
    run.count("reply_gates", replies);
    run.count("plain_bytes", plain);
    run.count("must_bytes", must);
    run.count("entries", entries);
    run.count("derivable_entries", derivable);
    run.count("store_ops", store.ops);
    run.count("store_rows", store.rows);
    run.count("store_written", store.written);
    run.count("store_read", store.read);
    run.count("disk_bytes", store.disk);
    run.count("wal_bytes", store.wal);
    let allowance = run.meter.gates.iter().map(|gate| gate.allowance).sum();
    run.count("envelope_allowance", allowance);
}
