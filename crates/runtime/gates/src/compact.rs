use nanocode_gatelog::{ClientId, Committed, Entry, Hash};

use crate::writer::{GateSession, GatesError};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Window {
    Turns(u64),
}

impl Window {
    const fn holds(self, turn: u64, now: u64) -> bool {
        match self {
            Self::Turns(turns) => now.saturating_sub(turn) < turns,
        }
    }
}

impl GateSession {
    pub fn seen_window(&self) -> Result<Vec<ClientId>, GatesError> {
        let writer = self.writer()?;
        let now = writer.ordinal();
        let window = self.policy().seen;
        let mut ids: Vec<ClientId> = writer
            .live()
            .entries()
            .iter()
            .filter(|live| window.holds(live.turn, now))
            .flat_map(|live| match &live.entry {
                Entry::Input { id, .. } => std::slice::from_ref(id),
                Entry::Seen(ids) => ids.as_slice(),
                _ => &[],
            })
            .copied()
            .collect();
        ids.sort_unstable();
        ids.dedup();
        Ok(ids)
    }

    pub async fn compact(
        &mut self,
        template: Hash,
        summary: &[u8],
        retained: Vec<Entry>,
    ) -> Result<Committed, GatesError> {
        let seen = self.seen_window()?;
        self.writing()?.compact(template, summary, retained, seen)?;
        self.flush().await
    }
}
