use std::{collections::VecDeque, ops::Range, sync::Arc};

use nanocode_durability_core::StoreError;
use nanocode_turnlog::{Extension, LogHost};

use super::World;
use crate::rng::Rng;

const RACES: Range<u64> = 1..5;
const BASE_ROWS: Range<u64> = 1..4;
const AHEAD: u64 = 3;
const APPEND_ROWS: Range<u64> = 1..3;
const EXTEND_PPM: u64 = 500_000;
const BEHIND_PPM: u64 = 200_000;
const FIRST: Writer = Writer {
    tag: "first",
    tail: "QUJD",
};
const SECOND: Writer = Writer {
    tag: "second",
    tail: "REVG",
};

#[derive(Clone, Copy)]
struct Writer {
    tag: &'static str,
    tail: &'static str,
}

#[derive(Clone, Copy, Debug)]
enum Race {
    Append { first: u64, rows: u64 },
    Extend { row: u64, seq: u64 },
}

impl Race {
    fn draw(rng: &mut Rng, last: u64) -> Self {
        if rng.chance(EXTEND_PPM) {
            let row = if rng.chance(BEHIND_PPM) {
                last - 1
            } else {
                last
            };
            Self::Extend {
                row,
                seq: row + rng.range(1, AHEAD + 1),
            }
        } else {
            Self::Append {
                first: rng.range(last, last + AHEAD + 1),
                rows: rng.range(APPEND_ROWS.start, APPEND_ROWS.end),
            }
        }
    }

    async fn run(self, host: &dyn LogHost, scope: &str, writer: Writer) -> Result<(), StoreError> {
        match self {
            Self::Append { first, rows } => {
                let rows = (first..first + rows)
                    .map(|seq| (seq, format!("{}-{seq}", writer.tag)))
                    .collect::<Vec<_>>();
                host.append(scope, &rows).await
            }
            Self::Extend { row, seq } => {
                let extension = Extension {
                    cut: 0,
                    row,
                    seq,
                    tail: writer.tail,
                };
                match host.extend(scope, extension) {
                    Some(extended) => extended.await,
                    None => Err(StoreError::Backend(
                        "the SQL log does not extend".to_owned(),
                    )),
                }
            }
        }
    }

    fn left(self, rows: &[(u64, String)], writer: Writer) -> bool {
        match self {
            Self::Append { first, rows: count } => (first..first + count)
                .all(|seq| rows.contains(&(seq, format!("{}-{seq}", writer.tag)))),
            Self::Extend { row, seq } => {
                rows.contains(&(seq, format!("base-{row}{}", writer.tail)))
            }
        }
    }
}

fn seqs(rows: &[(u64, String)]) -> Vec<u64> {
    rows.iter().map(|(seq, _)| *seq).collect()
}

impl World {
    pub(super) async fn raced(&mut self, rng: &mut Rng) -> Result<(), String> {
        self.faults(&VecDeque::new());
        let host = Arc::clone(&self.host);
        for round in 0..rng.range(RACES.start, RACES.end) {
            let scope = format!("scope-race-{round}");
            let last = rng.range(BASE_ROWS.start, BASE_ROWS.end);
            let base = (1..=last)
                .map(|seq| (seq, format!("base-{seq}")))
                .collect::<Vec<_>>();
            host.append(&scope, &base)
                .await
                .map_err(|error| format!("the base rows of {scope}: {error}"))?;
            let (first, second) = (Race::draw(rng, last), Race::draw(rng, last));
            let before = self.model.database.read(|database| database.rows.clone());
            let mut serial = Vec::new();
            for (one, other) in [
                ((first, FIRST), (second, SECOND)),
                ((second, SECOND), (first, FIRST)),
            ] {
                let _ = one.0.run(&*host, &scope, one.1).await;
                let _ = other.0.run(&*host, &scope, other.1).await;
                serial.push(self.stored(&scope));
                self.model
                    .database
                    .update(|database| database.rows.clone_from(&before));
            }
            self.model
                .database
                .update(|database| database.hold_next = true);
            let mut held = std::pin::pin!(first.run(&*host, &scope, FIRST));
            let polled =
                std::future::poll_fn(|context| std::task::Poll::Ready(held.as_mut().poll(context)))
                    .await;
            let early = match polled {
                std::task::Poll::Ready(Ok(())) => {
                    return Err(format!(
                        "{first:?} on {scope} answered Ok before its transaction committed"
                    ));
                }
                std::task::Poll::Ready(Err(error)) => Some(Err(error)),
                std::task::Poll::Pending => None,
            };
            let answered = second.run(&*host, &scope, SECOND).await;
            let held_answer = match early {
                Some(answer) => answer,
                None => held.await,
            };
            let landed = self.stored(&scope);
            if !serial.contains(&landed) {
                return Err(format!(
                    "{first:?} held open under READ COMMITTED while {second:?} ran on {scope} (rows 1..={last}) left rows {:?}; one after the other they leave {:?} or {:?}",
                    seqs(&landed),
                    seqs(&serial[0]),
                    seqs(&serial[1])
                ));
            }
            for (race, writer, answer) in
                [(first, FIRST, &held_answer), (second, SECOND, &answered)]
            {
                if answer.is_ok() != race.left(&landed, writer) {
                    return Err(format!(
                        "{race:?} raced on {scope} answered {answer:?} but left rows {:?}",
                        seqs(&landed)
                    ));
                }
            }
            self.stats.races += 1;
            self.stats.race_refusals +=
                u64::from(held_answer.is_err()) + u64::from(answered.is_err());
        }
        Ok(())
    }
}
