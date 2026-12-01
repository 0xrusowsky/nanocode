use super::{
    Invariant, Run,
    record::{ID_BYTES, InputClass},
    scale,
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

const PROMPT_BYTES: (u64, u64) = (128, 1_024);
const HARNESS_BYTES: (u64, u64) = (64, 512);
const TEXT_BYTES: (u64, u64) = (16, 256);
const TOOL_INPUT_BYTES: (u64, u64) = (32, 128);
const TOOL_OUTPUT_BYTES: (u64, u64) = (64, 4_096);
const THINKING_BYTES: (u64, u64) = (256, 4_000);
const SIGNATURE_BYTES: (u64, u64) = (64, 256);
const SUMMARY_BYTES: (u64, u64) = (512, 2_048);
const CALLS: (u64, u64) = (1, 3);
const TOOLS: (u64, u64) = (1, 3);
const TOOL_TABLE: u64 = 12;
const HARNESS_PPM: u64 = 250_000;
const THINKING_PPM: u64 = 250_000;
const COMPACT_AT: (u64, u64) = (16 << 10, 64 << 10);
const SEEN_WINDOW: (u64, u64) = (2, 8);
const LETTERS: &[u8] = b"abcdefghijklmnopqrstuvwxyz ";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Effect {
    None,
    Idempotent,
    External,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recording {
    Reproducible,
    Recorded,
}

#[derive(Clone, Debug)]
pub struct Tool {
    pub id: Vec<u8>,
    pub tool: u64,
    pub input: Vec<u8>,
    pub effect: Effect,
    pub recording: Recording,
    pub output: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct Call {
    pub text: Vec<u8>,
    pub thinking: Option<(Vec<u8>, Vec<u8>)>,
    pub tools: Vec<Tool>,
}

#[derive(Clone, Debug)]
pub struct Turn {
    pub id: [u8; ID_BYTES],
    pub class: InputClass,
    pub prompt: Vec<u8>,
    pub harness: Vec<Vec<u8>>,
    pub calls: Vec<Call>,
    pub summary: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct Workload {
    pub turns: Vec<Turn>,
    pub compact_at: u64,
    pub seen_window: usize,
}

fn sized(rng: &mut Rng, (low, high): (u64, u64)) -> Vec<u8> {
    let count = rng.range(low, high);
    (0..count)
        .map(|_| LETTERS[rng.pick(LETTERS.len())])
        .collect()
}

fn id(rng: &mut Rng) -> [u8; ID_BYTES] {
    let mut id = [0; ID_BYTES];
    id[..8].copy_from_slice(&rng.draw().to_le_bytes());
    id[8..].copy_from_slice(&rng.draw().to_le_bytes());
    id
}

fn tool(rng: &mut Rng, turn: usize, call: usize, at: u64) -> Tool {
    let effect = [Effect::None, Effect::Idempotent, Effect::External][rng.pick(3)];
    let recording = match effect {
        Effect::External => Recording::Recorded,
        Effect::None | Effect::Idempotent => {
            [Recording::Reproducible, Recording::Recorded][rng.pick(2)]
        }
    };
    Tool {
        id: format!("toolu_{turn}_{call}_{at}").into_bytes(),
        tool: rng.below(TOOL_TABLE),
        input: sized(rng, TOOL_INPUT_BYTES),
        effect,
        recording,
        output: sized(rng, TOOL_OUTPUT_BYTES),
    }
}

pub fn turns(run: &mut Run) -> Workload {
    let count = scale::turns(run);
    let thinking = run.rng.chance(THINKING_PPM);
    let rng = &mut run.rng;
    let compact_at = rng.range(COMPACT_AT.0, COMPACT_AT.1);
    let seen_window =
        usize::try_from(rng.range(SEEN_WINDOW.0, SEEN_WINDOW.1)).expect("a small window fits");
    let turns = (0..usize::try_from(count).expect("a turn count fits"))
        .map(|turn| {
            let calls = rng.range(CALLS.0, CALLS.1);
            Turn {
                id: id(rng),
                class: InputClass::Prompt,
                prompt: sized(rng, PROMPT_BYTES),
                harness: if rng.chance(HARNESS_PPM) {
                    vec![sized(rng, HARNESS_BYTES)]
                } else {
                    Vec::new()
                },
                calls: (0..calls)
                    .map(|call| {
                        let at = usize::try_from(call).expect("a call index fits");
                        Call {
                            text: sized(rng, TEXT_BYTES),
                            thinking: thinking
                                .then(|| (sized(rng, THINKING_BYTES), sized(rng, SIGNATURE_BYTES))),
                            tools: if call + 1 == calls {
                                Vec::new()
                            } else {
                                (0..rng.range(TOOLS.0, TOOLS.1))
                                    .map(|tool_at| tool(rng, turn, at, tool_at))
                                    .collect()
                            },
                        }
                    })
                    .collect(),
                summary: sized(rng, SUMMARY_BYTES),
            }
        })
        .collect();
    Workload {
        turns,
        compact_at,
        seen_window,
    }
}
