use std::sync::Arc;

use nanocode_sync::{OrdMap, Vector};
use nanocode_turnlog::{Formats, Layout};
use serde::Serialize;

use super::{
    sim::{self, Mutation},
    state::{FinishedFilter, Legacy, Probing, invalid},
};
use crate::durability::StoreError;

const KEY_BYTES: usize = 16;
const ID_PREFIX: char = 'i';
const TAG_PREFIX: char = 't';

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Key {
    Id(u128),
    Tag(u128),
}

impl Key {
    pub(crate) fn id(id: &str) -> Self {
        let digest = nanocode_digest::blake3(id.as_bytes());
        let bytes: [u8; KEY_BYTES] = digest
            .as_bytes()
            .get(..KEY_BYTES)
            .and_then(|head| head.try_into().ok())
            .expect("a digest holds a key's bytes");
        Self::Id(u128::from_le_bytes(bytes))
    }

    const fn value(self) -> u128 {
        match self {
            Self::Id(value) | Self::Tag(value) => value,
        }
    }

    const fn halves(self) -> (u64, u64) {
        let value = self.value();
        (value as u64, (value >> 64) as u64)
    }

    fn named(self) -> String {
        let prefix = match self {
            Self::Id(_) => ID_PREFIX,
            Self::Tag(_) => TAG_PREFIX,
        };
        format!("{prefix}{:032x}", self.value())
    }

    fn parse(name: &str) -> Result<Self, StoreError> {
        let mut chars = name.chars();
        let prefix = chars.next();
        let value = u128::from_str_radix(chars.as_str(), 16)
            .map_err(|error| invalid(format!("moved turn key {name}: {error}")))?;
        match prefix {
            Some(ID_PREFIX) => Ok(Self::Id(value)),
            Some(TAG_PREFIX) => Ok(Self::Tag(value)),
            _ => Err(invalid(format!("moved turn key {name} names no kind"))),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Span {
    key: Key,
    from: u64,
    to: u64,
}

impl Span {
    pub(crate) fn new(key: Key, from: u64, to: u64) -> Self {
        assert!(from <= to, "a moved turn's rows end after they start");
        assert!(to > 0, "a moved turn lies below a row");
        Self { key, from, to }
    }

    fn probing(self, id: &str, legacy: Option<Legacy>) -> Probing {
        if self.from < self.to {
            return Probing {
                request_id: id.to_owned(),
                from: self.from,
                to: self.to,
                legacy: None,
            };
        }
        assert!(
            legacy.is_some(),
            "a turn moved inside the old writer's log belongs to an adopted thread"
        );
        Probing {
            request_id: id.to_owned(),
            from: self.from,
            to: self.to,
            legacy,
        }
    }

    pub(crate) fn listed(self) -> (String, u64, u64) {
        (self.key.named(), self.from, self.to)
    }

    pub(crate) fn parsed(listed: &(String, u64, u64)) -> Result<Self, StoreError> {
        let (name, from, to) = listed;
        if from > to || *to == 0 {
            return Err(invalid(format!(
                "moved turn {name} spans rows {from}..{to}"
            )));
        }
        Ok(Self::new(Key::parse(name)?, *from, *to))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Filter {
    hashes: u32,
    turns: u64,
    bits: Arc<Vec<u8>>,
}

impl Filter {
    fn new(geometry: FinishedFilter) -> Self {
        assert!(
            geometry.bytes > 0,
            "a finished turn filter holds at least one byte"
        );
        assert!(
            geometry.hashes > 0,
            "a finished turn filter sets at least one bit per turn"
        );
        Self {
            hashes: geometry.hashes,
            turns: 0,
            bits: Arc::new(vec![0; geometry.bytes]),
        }
    }

    pub(crate) fn of(hashes: u32, turns: u64, bits: Vec<u8>) -> Self {
        assert!(!bits.is_empty(), "a decoded filter holds its bytes");
        assert!(hashes > 0, "a decoded filter sets bits for every turn");
        Self {
            hashes,
            turns,
            bits: Arc::new(bits),
        }
    }

    fn positions(&self, key: Key) -> impl Iterator<Item = (usize, u8)> + use<> {
        let (low, high) = key.halves();
        let high = high | 1;
        let bits = self.bits.len() as u64 * 8;
        (0..u64::from(self.hashes)).map(move |at| {
            let bit = low.wrapping_add(at.wrapping_mul(high)) % bits;
            ((bit / 8) as usize, 1_u8 << (bit % 8))
        })
    }

    fn may_hold(&self, key: Key) -> bool {
        self.positions(key)
            .all(|(byte, mask)| self.bits.get(byte).is_some_and(|held| held & mask != 0))
    }

    fn insert(&mut self, key: Key) {
        let positions: Vec<(usize, u8)> = self.positions(key).collect();
        let bits = Arc::make_mut(&mut self.bits);
        for (byte, mask) in positions {
            let held = bits
                .get_mut(byte)
                .expect("a filter position lies in its bytes");
            *held |= mask;
        }
        self.turns += 1;
        assert!(self.may_hold(key), "a filter holds every turn it took");
    }

    pub(crate) const fn hashes(&self) -> u32 {
        self.hashes
    }

    pub(crate) const fn turns(&self) -> u64 {
        self.turns
    }

    pub(crate) fn bits(&self) -> &[u8] {
        &self.bits
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Fixed {
    filter: Filter,
    below: u64,
}

impl Fixed {
    pub(crate) const fn of(filter: Filter, below: u64) -> Self {
        Self { filter, below }
    }

    pub(crate) const fn filter(&self) -> &Filter {
        &self.filter
    }

    pub(crate) const fn below(&self) -> u64 {
        self.below
    }

    fn holds(&self, id: Key, tag: Option<Key>) -> bool {
        self.filter.may_hold(id) || tag.is_some_and(|tag| self.filter.may_hold(tag))
    }
}

#[derive(Clone, Debug)]
struct Index {
    geometry: FinishedFilter,
    capacity: u64,
    pages: Vector<Filter>,
    spans: Vector<Span>,
    latest: OrdMap<Key, u64>,
    below: u64,
}

impl Index {
    fn new(geometry: FinishedFilter) -> Self {
        Self {
            geometry,
            capacity: geometry.turns_per_page(),
            pages: Vector::new(),
            spans: Vector::new(),
            latest: OrdMap::new(),
            below: 0,
        }
    }

    fn push(&mut self, span: Span) {
        let fixed = sim::mutated(Mutation::FilterFixedSize) && !self.pages.is_empty();
        let open = self
            .pages
            .back()
            .is_some_and(|page| page.turns < self.capacity);
        if !fixed && !open {
            self.pages.push_back(Filter::new(self.geometry));
        }
        let last = self.pages.len() - 1;
        let page = self
            .pages
            .get_mut(last)
            .expect("an index takes a turn into an open page");
        page.insert(span.key);
        let at = self.spans.len() as u64;
        self.spans.push_back(span);
        self.latest.insert(span.key, at);
        self.below = self.below.max(span.to);
        assert_eq!(
            self.latest.get(&span.key).copied(),
            Some(at),
            "an index answers a key with its latest span"
        );
    }

    fn span(&self, key: Key) -> Option<(u64, Span)> {
        if !self.pages.iter().any(|page| page.may_hold(key)) {
            return None;
        }
        let at = *self.latest.get(&key)?;
        let span = *self
            .spans
            .get(at as usize)
            .expect("an index position names one of its spans");
        assert_eq!(span.key, key, "an index position names its key's span");
        Some((at, span))
    }

    fn latest(&self, id: Key, tag: Option<Key>) -> Option<Span> {
        let by_id = self.span(id);
        let by_tag = tag.and_then(|tag| self.span(tag));
        match (by_id, by_tag) {
            (Some((at, span)), Some((tag_at, _))) if at > tag_at => Some(span),
            (_, Some((_, span))) | (Some((_, span)), None) => Some(span),
            (None, None) => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Moved {
    fixed: Option<Fixed>,
    index: Index,
}

impl PartialEq for Moved {
    fn eq(&self, other: &Self) -> bool {
        self.fixed == other.fixed && self.index.spans == other.index.spans
    }
}

impl Eq for Moved {}

#[derive(Serialize)]
pub(crate) struct Listed<'a> {
    fixed: Option<(u64, u64, u32, &'a [u8])>,
    spans: Vec<(String, u64, u64)>,
}

impl Moved {
    pub(crate) fn new(geometry: FinishedFilter) -> Self {
        Self {
            fixed: None,
            index: Index::new(geometry),
        }
    }

    pub(crate) fn of(
        geometry: FinishedFilter,
        fixed: Option<Fixed>,
        spans: impl IntoIterator<Item = Span>,
    ) -> Self {
        let mut moved = Self::new(geometry);
        moved.fixed = fixed;
        for span in spans {
            moved.index.push(span);
        }
        moved
    }

    pub(crate) fn took(&mut self, key: Key, from: u64, to: u64) {
        let span = Span::new(key, from, to);
        if Formats::writes(Layout::FinishedIndex) {
            self.index.push(span);
            return;
        }
        let geometry = self.index.geometry;
        let fixed = self.fixed.get_or_insert_with(|| Fixed {
            filter: Filter::new(geometry),
            below: 0,
        });
        fixed.filter.insert(key);
        fixed.below = fixed.below.max(to);
    }

    #[must_use]
    pub fn turns(&self) -> u64 {
        self.fixed.as_ref().map_or(0, |fixed| fixed.filter.turns) + self.index.spans.len() as u64
    }

    #[must_use]
    pub fn below(&self) -> u64 {
        self.fixed
            .as_ref()
            .map_or(0, |fixed| fixed.below)
            .max(self.index.below)
    }

    #[must_use]
    pub const fn indexed(&self) -> u64 {
        self.index.spans.len() as u64
    }

    #[must_use]
    pub const fn filtered(&self) -> bool {
        self.fixed.is_some()
    }

    pub fn pages(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        self.index
            .pages
            .iter()
            .map(|page| (page.turns, self.index.capacity))
    }

    pub(crate) fn probing(&self, id: &str, legacy: Option<Legacy>) -> Option<Probing> {
        let key = Key::id(id);
        let tag = legacy.map(|_| Key::Tag(nanocode_turnlog::tag(id)));
        let span = self.index.latest(key, tag);
        let floor = legacy.map_or(0, |legacy| legacy.next);
        if let Some(fixed) = &self.fixed
            && fixed.holds(key, tag)
            && span.is_none_or(|span| span.from < fixed.below)
        {
            return Some(Probing {
                request_id: id.to_owned(),
                from: floor,
                to: fixed.below.max(floor),
                legacy,
            });
        }
        let span = span?;
        if sim::mutated(Mutation::ProbeScansHistory) {
            return Some(Probing {
                request_id: id.to_owned(),
                from: floor,
                to: self.below().max(floor),
                legacy,
            });
        }
        Some(span.probing(id, legacy))
    }

    pub(crate) fn holds(&self, id: &str) -> bool {
        let key = Key::id(id);
        self.index.latest(key, None).is_some()
            || self
                .fixed
                .as_ref()
                .is_some_and(|fixed| fixed.holds(key, None))
    }

    pub(crate) const fn fixed(&self) -> Option<&Fixed> {
        self.fixed.as_ref()
    }

    pub(crate) fn spans(&self) -> impl Iterator<Item = Span> + '_ {
        self.index.spans.iter().copied()
    }

    pub(crate) fn listed(&self) -> Listed<'_> {
        Listed {
            fixed: self.fixed.as_ref().map(|fixed| {
                (
                    fixed.filter.turns,
                    fixed.below,
                    fixed.filter.hashes,
                    fixed.filter.bits.as_slice(),
                )
            }),
            spans: self.spans().map(Span::listed).collect(),
        }
    }

    pub(crate) fn weight(&self) -> usize {
        let fixed = self
            .fixed
            .as_ref()
            .map_or(0, |fixed| fixed.filter.bits.len());
        let pages: usize = self.index.pages.iter().map(|page| page.bits.len()).sum();
        let spans = self.index.spans.len()
            * (std::mem::size_of::<Span>() + std::mem::size_of::<(Key, u64)>());
        fixed + pages + spans
    }
}
