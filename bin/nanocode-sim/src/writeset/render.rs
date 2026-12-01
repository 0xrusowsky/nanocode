use super::{
    Invariant, Run,
    record::{Block, Content, Entry},
    resume::{self, Live},
    store::Store,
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

fn content(live: &Live, content: &Content, out: &mut Vec<u8>) {
    match content {
        Content::Inline(bytes) => out.extend_from_slice(bytes),
        Content::Same { seq, entry } => {
            let found = live
                .entries
                .iter()
                .filter(|(at, _)| at == seq)
                .nth(usize::try_from(*entry).expect("an entry index fits"));
            match found {
                Some((
                    _,
                    Entry::Input {
                        content: Content::Inline(bytes),
                        ..
                    }
                    | Entry::Result {
                        content: Content::Inline(bytes),
                        ..
                    },
                )) => {
                    out.extend_from_slice(bytes);
                }
                _ => out.extend_from_slice(b"<missing>"),
            }
        }
        Content::Chunks { refs, .. } => {
            for (hash, _) in refs {
                out.extend_from_slice(hash);
            }
        }
        Content::Workspace { hash, .. } => out.extend_from_slice(hash),
    }
}

pub fn render(live: &Live) -> Vec<u8> {
    let mut out = Vec::new();
    for (_, entry) in &live.entries {
        match entry {
            Entry::Template { digest } => {
                out.push(b'T');
                out.extend_from_slice(digest);
            }
            Entry::Input { content: body, .. } => {
                out.push(b'U');
                content(live, body, &mut out);
            }
            Entry::Summary { content: body } => {
                out.push(b'S');
                content(live, body, &mut out);
            }
            Entry::Output { blocks, .. } => {
                out.push(b'A');
                for block in blocks {
                    match block {
                        Block::Text(bytes) | Block::Redacted(bytes) | Block::Native(bytes) => {
                            out.extend_from_slice(bytes);
                        }
                        Block::ToolUse { id, input, .. } => {
                            out.extend_from_slice(id);
                            out.extend_from_slice(input);
                        }
                        Block::Thinking { text, signature } => {
                            out.extend_from_slice(text);
                            out.extend_from_slice(signature);
                        }
                        Block::Retrieve(id) => out.extend_from_slice(id),
                    }
                }
            }
            Entry::Result { content: body, .. } => {
                out.push(b'R');
                content(live, body, &mut out);
            }
            Entry::Value { bytes, .. } => out.extend_from_slice(bytes),
            Entry::Seen { .. } | Entry::Close { .. } | Entry::Derivable { .. } => {}
        }
    }
    out
}

pub fn check(run: &mut Run, store: &dyn Store, live: &Live) {
    run.checked(Invariant::D5);
    let mut fork = store.fork();
    match resume::resume(fork.as_mut(), run.key) {
        Ok(resumed) if render(&resumed.live) == render(live) => {}
        Ok(resumed) => run.fail(
            Invariant::D5,
            format!(
                "render after resume at seq {} differs from the live render ({} entries resumed, {} live)",
                resumed.head.last,
                resumed.live.entries.len(),
                live.entries.len()
            ),
        ),
        Err(_) => run.fail(Invariant::D5, "a resume read crashed with no fault armed".to_owned()),
    }
}
