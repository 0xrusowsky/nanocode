use nanocode_digest::blake3;

use super::{
    Invariant, Run, WriteSetMutation, disk,
    record::{self, Block, Content, Entry, Gate, HASH_BYTES, ID_BYTES, InputClass, Kind, Status},
    render,
    resume::{self, Live},
    store::{self, Appended, Crashed, Head, Store},
    workload::{Effect, Turn, Workload},
    world::World,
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

const TEMPLATE: &[u8] = b"write_set template v1";
const COMPLETED: u8 = 0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    Crashed,
    Fenced,
}

impl From<Crashed> for Stop {
    fn from(_: Crashed) -> Self {
        Self::Crashed
    }
}

pub struct Writer {
    pub epoch: u64,
    pub head: Head,
    pub live: Live,
    pending: Vec<Entry>,
}

impl Writer {
    pub const fn new(head: Head, live: Live) -> Self {
        Self {
            epoch: head.epoch,
            head,
            live,
            pending: Vec::new(),
        }
    }

    fn template() -> [u8; HASH_BYTES] {
        *blake3(TEMPLATE).as_bytes()
    }

    fn seen(&self, id: &[u8; ID_BYTES]) -> bool {
        self.live.entries.iter().any(|(_, entry)| match entry {
            Entry::Input { class, id: at, .. } => *class != InputClass::Harness && at == id,
            Entry::Seen { ids } => ids.contains(id),
            _ => false,
        })
    }

    fn recent(&self, window: usize) -> Vec<[u8; ID_BYTES]> {
        let mut ids: Vec<_> = self
            .live
            .entries
            .iter()
            .flat_map(|(_, entry)| match entry {
                Entry::Input { class, id, .. } if *class != InputClass::Harness => vec![*id],
                Entry::Seen { ids } => ids.clone(),
                _ => Vec::new(),
            })
            .collect();
        let skip = ids.len().saturating_sub(window);
        ids.drain(..skip);
        ids
    }

    fn templated(&self) -> bool {
        self.live
            .entries
            .iter()
            .any(|(_, entry)| matches!(entry, Entry::Template { .. }))
    }

    fn key(&self, run: &Run, seq: u64, block: usize) -> [u8; ID_BYTES] {
        let mut input = Vec::new();
        for word in [
            run.key,
            self.epoch,
            self.live.next_turn(),
            seq,
            block as u64,
        ] {
            input.extend_from_slice(&word.to_le_bytes());
        }
        let mut key = [0; ID_BYTES];
        key.copy_from_slice(&blake3(&input).as_bytes()[..ID_BYTES]);
        key
    }

    fn gate(&mut self, run: &mut Run, store: &mut dyn Store, kind: Kind) -> Result<u64, Stop> {
        let seq = self.head.last + 1;
        let gate = Gate {
            kind,
            epoch: self.epoch,
            seq,
            turn: self.live.next_turn(),
            entries: std::mem::take(&mut self.pending),
        };
        let bytes = record::encode(&gate, run.key);
        run.meter.gate(&gate, bytes.len(), 0);
        run.mix(&bytes);
        let compaction = kind == Kind::Compaction;
        disk::power(
            run,
            store,
            &self.live,
            &disk::Append {
                epoch: self.epoch,
                seq,
                root: compaction,
                gate: &bytes,
                chunks: &[],
            },
        );
        loop {
            match store.append(self.epoch, seq, compaction, &bytes, &[])? {
                Appended::Durable => break,
                Appended::Fenced => return Err(Stop::Fenced),
                Appended::Uncertain
                    if run.is(WriteSetMutation::Store(store::Mutation::UncertainRetriedBlind)) => {}
                Appended::Uncertain => match store.head()? {
                    Some(head) if head.epoch == self.epoch && head.last == seq => break,
                    Some(head) if head.epoch == self.epoch && head.last + 1 == seq => {}
                    Some(_) | None => return Err(Stop::Fenced),
                },
            }
        }
        self.head.last = seq;
        if compaction {
            self.head.root = seq;
        }
        self.live.apply(seq, gate);
        render::check(run, store, &self.live);
        Ok(seq)
    }

    fn compact(
        &mut self,
        run: &mut Run,
        store: &mut dyn Store,
        workload: &Workload,
        turn: &Turn,
    ) -> Result<(), Stop> {
        let ids = self.recent(workload.seen_window);
        self.pending = vec![
            Entry::Template {
                digest: Self::template(),
            },
            Entry::Summary {
                content: Content::Inline(turn.summary.clone()),
            },
            Entry::Seen { ids },
        ];
        self.gate(run, store, Kind::Compaction)?;
        run.count("compactions", 1);
        Ok(())
    }

    fn turn(
        &mut self,
        run: &mut Run,
        store: &mut dyn Store,
        world: &mut World,
        workload: &Workload,
        turn: &Turn,
    ) -> Result<(), Stop> {
        if self.seen(&turn.id) {
            run.count("deduped", 1);
            return Ok(());
        }
        if self.live.plain > workload.compact_at {
            self.compact(run, store, workload, turn)?;
        }
        if !self.templated() {
            self.pending.push(Entry::Template {
                digest: Self::template(),
            });
        }
        self.pending.push(Entry::Input {
            class: turn.class,
            id: turn.id,
            content: Content::Inline(turn.prompt.clone()),
        });
        for (at, harness) in turn.harness.iter().enumerate() {
            let mut id = turn.id;
            id[0] ^= u8::try_from(at + 1).expect("a few harness entries per turn");
            self.pending.push(Entry::Input {
                class: InputClass::Harness,
                id,
                content: Content::Inline(harness.clone()),
            });
        }
        for (call_at, call) in turn.calls.iter().enumerate() {
            let mut blocks = Vec::new();
            if let Some((text, signature)) = &call.thinking {
                blocks.push(Block::Thinking {
                    text: text.clone(),
                    signature: signature.clone(),
                });
            }
            blocks.push(Block::Text(call.text.clone()));
            let first = blocks.len();
            blocks.extend(call.tools.iter().map(|tool| Block::ToolUse {
                id: tool.id.clone(),
                tool: tool.tool,
                input: tool.input.clone(),
            }));
            let call_at = call_at as u64;
            self.pending.push(Entry::Output {
                call: call_at,
                blocks,
            });
            if call.tools.is_empty() {
                continue;
            }
            let gated = if call
                .tools
                .iter()
                .any(|tool| tool.effect == Effect::External)
            {
                Some(self.gate(run, store, Kind::Effect)?)
            } else {
                None
            };
            for (at, tool) in call.tools.iter().enumerate() {
                let block = first + at;
                let output = match (tool.effect, gated) {
                    (Effect::External, Some(seq)) => {
                        world.dispatch(self.key(run, seq, block), &tool.output)
                    }
                    _ => tool.output.clone(),
                };
                self.pending.push(Entry::Result {
                    call: call_at,
                    block: block as u64,
                    status: Status::Ok,
                    content: Content::Inline(output),
                });
            }
        }
        self.pending.push(Entry::Close { outcome: COMPLETED });
        let seq = self.gate(run, store, Kind::Reply)?;
        world.reply(turn.id, seq);
        world.ack(turn.id);
        Ok(())
    }
}

fn open(run: &mut Run, store: &mut dyn Store) -> Result<Writer, Crashed> {
    let head = store.claim()?;
    let resumed = resume::resume(store, run.key)?;
    run.count("resume_torn", resumed.torn);
    Ok(Writer::new(
        Head {
            epoch: head.epoch,
            ..resumed.head
        },
        resumed.live,
    ))
}

pub fn drive(run: &mut Run, workload: &Workload) {
    let mut store = store::open(run.shape, run.args.mutation, run.seed);
    let Ok(mut writer) = open(run, store.as_mut()) else {
        run.fail(
            Invariant::D1,
            "the first claim crashed with no fault armed".to_owned(),
        );
        return;
    };
    store::takeover(run, store.as_mut(), &mut writer.epoch, &mut writer.head, workload.turns.len() as u64);
    let mut world = World::default();
    for turn in &workload.turns {
        match writer.turn(run, store.as_mut(), &mut world, workload, turn) {
            Ok(()) => {}
            Err(stop) => {
                run.fail(
                    Invariant::D1,
                    format!("a turn stopped ({stop:?}) with no fault armed"),
                );
                store::audit(run, store.as_mut());
                return;
            }
        }
    }
    run.count("replies", world.replied.len() as u64);
    run.count("acks", world.acked.len() as u64);
    run.count("effects", world.effects.values().sum());
    run.meter.store = store.meter();
    store::audit(run, store.as_mut());
}
