use super::{Invariant, Run, workload::Workload};

pub const FAILING: [Invariant; 4] = [Invariant::D6, Invariant::D7, Invariant::D8, Invariant::D9];

pub fn drive(run: &mut Run, workload: &Workload) {
    run.count("current_turns", workload.turns.len() as u64);
}
