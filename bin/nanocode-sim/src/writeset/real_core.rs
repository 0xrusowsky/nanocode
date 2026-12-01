use nanocode_digest::blake3;
use nanocode_gatelog as gatelog;

use super::{
    Invariant, Run, disk,
    record::{self, HASH_BYTES, ID_BYTES, InputClass},
    render,
    resume::Live,
    store::{self, Appended, Chunk, Crashed, Store},
    workload::{Effect, Turn, Workload},
    world::World,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {
    ChecksumSkipped,
    TornAccepted,
    EntryRewritten,
}

pub const ALL: [Mutation; 3] = [
    Mutation::ChecksumSkipped,
    Mutation::TornAccepted,
    Mutation::EntryRewritten,
];

impl Mutation {
    pub const fn name(self) -> &'static str {
        self.crate_mutation().name()
    }

    pub const fn target(self) -> Invariant {
        match self {
            Self::ChecksumSkipped | Self::TornAccepted => Invariant::D10,
            Self::EntryRewritten => Invariant::D6,
        }
    }

    const fn crate_mutation(self) -> gatelog::sim::Mutation {
        match self {
            Self::ChecksumSkipped => gatelog::sim::Mutation::ChecksumSkipped,
            Self::TornAccepted => gatelog::sim::Mutation::TornAccepted,
            Self::EntryRewritten => gatelog::sim::Mutation::EntryRewritten,
        }
    }
}

const TEMPLATE: &[u8] = b"write_set template v1";
const SESSION: &str = "write_set";

enum Stop {
    Crashed,
    Fenced,
    Writer(gatelog::WriterError),
    Live(gatelog::LiveError),
}

impl std::fmt::Display for Stop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Crashed => f.write_str("crashed"),
            Self::Fenced => f.write_str("fenced"),
            Self::Writer(error) => write!(f, "{error}"),
            Self::Live(error) => write!(f, "{error}"),
        }
    }
}

impl From<Crashed> for Stop {
    fn from(_: Crashed) -> Self {
        Self::Crashed
    }
}

impl From<gatelog::WriterError> for Stop {
    fn from(error: gatelog::WriterError) -> Self {
        Self::Writer(error)
    }
}

const fn class(class: InputClass) -> gatelog::InputClass {
    match class {
        InputClass::Prompt => gatelog::InputClass::Prompt,
        InputClass::Steer => gatelog::InputClass::Steer,
        InputClass::Edit => gatelog::InputClass::Edit,
        InputClass::Harness => gatelog::InputClass::Harness,
        InputClass::AgentMessage => gatelog::InputClass::AgentMessage,
    }
}

const fn effect(effect: Effect) -> gatelog::Effect {
    match effect {
        Effect::None => gatelog::Effect::None,
        Effect::Idempotent => gatelog::Effect::Idempotent,
        Effect::External => gatelog::Effect::External,
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).expect("the workload writes ASCII")
}

struct Core {
    writer: gatelog::Writer,
    mirror: Live,
    written: u64,
}

fn torn(run: &mut Run, bytes: &[u8]) {
    run.checked(Invariant::D10);
    let key = run.key;
    let cut = usize::try_from(run.rng.below(bytes.len() as u64)).expect("a record length fits");
    if gatelog::decode(key, &bytes[..cut]).is_ok() {
        run.fail(
            Invariant::D10,
            format!(
                "the decoder accepts a record torn at byte {cut} of {}",
                bytes.len()
            ),
        );
    }
    let mut flipped = bytes.to_vec();
    let last = bytes.len() - gatelog::CHECK_BYTES - 1;
    flipped[last] ^= 1;
    if gatelog::decode(key, &flipped).is_ok() {
        run.fail(
            Invariant::D10,
            format!("the decoder accepts a record with byte {last} flipped"),
        );
    }
}

impl Core {
    fn recent(&self, window: usize) -> Vec<[u8; ID_BYTES]> {
        let mut ids: Vec<_> = self
            .mirror
            .entries
            .iter()
            .flat_map(|(_, entry)| match entry {
                record::Entry::Input { class, id, .. } if *class != InputClass::Harness => {
                    vec![*id]
                }
                record::Entry::Seen { ids } => ids.clone(),
                _ => Vec::new(),
            })
            .collect();
        let skip = ids.len().saturating_sub(window);
        ids.drain(..skip);
        ids
    }

    fn commit(&mut self, run: &mut Run, store: &mut dyn Store) -> Result<u64, Stop> {
        let gate = self
            .writer
            .sending()
            .cloned()
            .ok_or(Stop::Writer(gatelog::WriterError::NotSending))?;
        let head = self.writer.live().head();
        let seq = gate.header.seq;
        let compaction = gate.header.kind == gatelog::Kind::Compaction;
        let chunks: Vec<Chunk> = gate
            .chunks
            .iter()
            .map(|row| Chunk {
                hash: row.hash,
                body: row.body.clone(),
            })
            .collect();
        let Some(decoded) = record::decode(&gate.bytes, run.key) else {
            run.fail(
                Invariant::D6,
                format!("the model decoder refuses the real gate {seq}"),
            );
            return Err(Stop::Fenced);
        };
        if !compaction {
            self.written += decoded
                .entries
                .iter()
                .filter(|entry| !matches!(entry, record::Entry::Template { .. }))
                .count() as u64;
        }
        torn(run, &gate.bytes);
        run.meter.gate(&decoded, gate.bytes.len(), chunks.len());
        run.mix(&gate.bytes);
        loop {
            match store.append(head.epoch, seq, compaction, &gate.bytes, &chunks)? {
                Appended::Durable => break,
                Appended::Fenced => return Err(Stop::Fenced),
                Appended::Uncertain => match store.head()? {
                    Some(stored) if stored.epoch == head.epoch && stored.last == seq => break,
                    Some(stored) if stored.epoch == head.epoch && stored.last + 1 == seq => {}
                    Some(_) | None => return Err(Stop::Fenced),
                },
            }
        }
        self.writer.committed(head.after(gate.header.kind, seq))?;
        self.mirror.apply(seq, decoded);
        self.mirror
            .chunks
            .extend(chunks.into_iter().map(|chunk| (chunk.hash, chunk.body)));
        render::check(
            run,
            store,
            &mut self.mirror,
            &gate.bytes,
            &render::Workspace::new(),
        );
        Ok(seq)
    }

    fn turn(
        &mut self,
        run: &mut Run,
        store: &mut dyn Store,
        world: &mut World,
        workload: &Workload,
        turn: &Turn,
    ) -> Result<(), Stop> {
        if self.writer.live().seen(&turn.id) {
            run.count("deduped", 1);
            return Ok(());
        }
        if self.mirror.plain > workload.compact_at {
            let digest = *blake3(TEMPLATE).as_bytes();
            let seen = self.recent(workload.seen_window);
            self.writer
                .compact(digest, &turn.summary, Vec::new(), seen)?;
            self.commit(run, store)?;
            run.count("compactions", 1);
        }
        self.written = 0;
        let digest: [u8; HASH_BYTES] = *blake3(TEMPLATE).as_bytes();
        self.writer.template(digest)?;
        self.writer
            .input(class(turn.class), turn.id, &turn.prompt)?;
        for (at, harness) in turn.harness.iter().enumerate() {
            let mut id = turn.id;
            id[0] ^= u8::try_from(at + 1).expect("a few harness entries per turn");
            self.writer
                .input(gatelog::InputClass::Harness, id, harness)?;
        }
        for (call_at, call) in turn.calls.iter().enumerate() {
            let mut blocks = Vec::new();
            if let Some((thinking, signature)) = &call.thinking {
                blocks.push(gatelog::Block::Thinking {
                    text: text(thinking),
                    signature: signature.clone(),
                });
            }
            blocks.push(gatelog::Block::Text(text(&call.text)));
            let first = blocks.len();
            blocks.extend(call.tools.iter().map(|tool| gatelog::Block::ToolUse {
                id: text(&tool.id),
                tool: tool.tool,
                input: tool.input.clone(),
            }));
            let call_at = call_at as u64;
            self.writer.output(call_at, blocks, 0, true)?;
            if call.tools.is_empty() {
                continue;
            }
            let calls: Vec<gatelog::Call> = call
                .tools
                .iter()
                .enumerate()
                .map(|(at, tool)| gatelog::Call {
                    call: call_at,
                    block: (first + at) as u64,
                    effect: effect(tool.effect),
                })
                .collect();
            let gated = self.writer.batch(calls)?.is_some();
            let (keys, gate) = if gated {
                let gate = self.commit(run, store)?;
                (self.writer.dispatch()?, gate)
            } else {
                (Vec::new(), 0)
            };
            for (at, tool) in call.tools.iter().enumerate() {
                let block = (first + at) as u64;
                let key = keys
                    .iter()
                    .find(|(known, _)| {
                        known.block == block && known.effect == gatelog::Effect::External
                    })
                    .map(|(_, key)| *key);
                let output = match key {
                    Some(key) => {
                        world.dispatch(run, key, gate, &tool.id, &tool.output, tool.receipt)?
                    }
                    None => tool.output.clone(),
                };
                self.writer
                    .result(call_at, block, gatelog::Status::Ok, &output)?;
            }
        }
        self.writer.reply(gatelog::Outcome::Completed)?;
        let seq = self.commit(run, store)?;
        let expected = 2
            + turn.harness.len() as u64
            + turn
                .calls
                .iter()
                .map(|call| 1 + call.tools.len() as u64)
                .sum::<u64>();
        run.checked(Invariant::D6);
        if self.written != expected {
            run.fail(
                Invariant::D6,
                format!(
                    "turn wrote {} entries where its inputs, outputs, results and close are {expected}",
                    self.written
                ),
            );
        }
        world.reply(turn.id, seq);
        world.ack(turn.id);
        self.writer.published()?;
        Ok(())
    }
}

fn open(run: &mut Run, store: &mut dyn Store) -> Result<Core, Stop> {
    let claimed = store.claim()?;
    let session = gatelog::Session::new(SESSION);
    run.key = session.key();
    let mut resume = gatelog::Resume::new(session.key());
    let mut mirror = Live::default();
    let before = store.head()?.unwrap_or_default();
    let started = before.last > 0;
    if started {
        let _ = gatelog::LiveSink::head(
            &mut resume,
            gatelog::Head {
                epoch: claimed.epoch,
                last: before.last,
                root: before.root,
            },
        );
    }
    let mut failed = None;
    let stored = store.live(&mut |seq, bytes| {
        if gatelog::LiveSink::gate(&mut resume, seq, bytes).is_err() {
            failed.get_or_insert(seq);
        }
        if let Some(gate) = record::decode(bytes, run.key) {
            mirror.apply(seq, gate);
        }
    })?;
    disk::bodies(store, &mut mirror)?;
    if let Some(seq) = failed {
        run.fail(
            Invariant::D10,
            format!("the real decoder refused gate {seq} on resume"),
        );
    }
    let head = gatelog::Head {
        epoch: claimed.epoch,
        last: stored.last,
        root: stored.root,
    };
    let live = if started {
        resume.finish(head).map_err(Stop::Live)?
    } else {
        gatelog::LiveContext::new(head)
    };
    let writer = gatelog::Writer::new(
        session,
        live,
        gatelog::Codec::Plain,
        gatelog::AtRisk::default(),
    );
    Ok(Core {
        writer,
        mirror,
        written: 0,
    })
}

pub fn drive(run: &mut Run, workload: &Workload) {
    let mutation = ALL
        .into_iter()
        .find(|mutation| run.is(super::WriteSetMutation::Core(*mutation)))
        .map_or(gatelog::sim::Mutation::None, Mutation::crate_mutation);
    let mut store = store::open(run.shape, run.args.mutation, run.seed);
    drive_on(run, workload, store.as_mut(), mutation);
}

pub fn drive_on(
    run: &mut Run,
    workload: &Workload,
    store: &mut dyn Store,
    mutation: gatelog::sim::Mutation,
) {
    gatelog::sim::mutate(mutation);
    let mut core = match open(run, store) {
        Ok(core) => core,
        Err(stop) => {
            run.fail(Invariant::D1, format!("the first open stopped: {stop}"));
            return;
        }
    };
    let mut world = World::default();
    for turn in &workload.turns {
        if let Err(stop) = core.turn(run, store, &mut world, workload, turn) {
            run.fail(
                Invariant::D1,
                format!("a turn stopped ({stop}) with no fault armed"),
            );
            break;
        }
    }
    gatelog::sim::mutate(gatelog::sim::Mutation::None);
    run.count("replies", world.replied.len() as u64);
    run.count("acks", world.acked.len() as u64);
    run.count("effects", world.effects.values().sum());
    run.meter.store = store.meter();
}
