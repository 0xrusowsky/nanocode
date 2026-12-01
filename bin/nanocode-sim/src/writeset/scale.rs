use super::{Invariant, Run};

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

const TURNS: (u64, u64) = (8, 48);

pub fn turns(run: &mut Run) -> u64 {
    match run.args.scale {
        Some(turns) => turns,
        None => run.rng.range(TURNS.0, TURNS.1),
    }
}

pub fn judge(run: &mut Run) {
    let turns = run.meter.gates.last().map_or(0, |gate| gate.turn + 1);
    run.count("turns", turns);
}
