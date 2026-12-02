use nanocode_gatelog::{ClientId, Committed, Content, Entry, Hash, Turn};
use serde_json::value::RawValue;

use crate::extract::Extract;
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

    async fn retained(&self, template: Hash) -> Result<Vec<Entry>, GatesError> {
        let writer = self.writer()?;
        let turn = writer.ordinal();
        let open: Vec<Entry> = writer
            .live()
            .entries()
            .iter()
            .filter(|live| live.turn == turn)
            .filter(|live| match &live.entry {
                Entry::Summary(_) | Entry::Seen(_) | Entry::Close(_) => false,
                Entry::Template(digest) => *digest != template,
                _ => true,
            })
            .map(|live| live.entry.clone())
            .collect();
        let mut retained = Vec::with_capacity(open.len());
        for mut entry in open {
            if let Entry::Input { content, .. } | Entry::Result { content, .. } = &mut entry
                && !matches!(content, Content::Workspace { .. })
            {
                *content = Content::Inline(self.bytes(content).await?);
            }
            retained.push(entry);
        }
        Ok(retained)
    }

    pub(crate) async fn compacted(
        &mut self,
        decision: &RawValue,
        response: &RawValue,
        extract: &dyn Extract,
    ) -> Result<Committed, GatesError> {
        let summary = extract
            .compaction(decision, response)
            .map_err(GatesError::Facts)?;
        let template = self
            .facts
            .template
            .or_else(|| {
                self.writer()
                    .ok()
                    .and_then(|writer| writer.live().template())
            })
            .ok_or_else(|| GatesError::Facts("a compaction names no template".to_owned()))?;
        let writer = self.writer()?;
        let unplaced = writer
            .pending()
            .iter()
            .any(|entry| entry.content().is_some());
        if unplaced && *writer.turn() == Turn::Pending {
            self.writing()?.at_risk()?;
            self.flush().await?;
        }
        let retained = self.retained(template).await?;
        self.compact(template, &summary, retained).await
    }
}
