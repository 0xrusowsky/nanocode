use std::collections::BTreeMap;

use nanocode::turnlog::LogHost;
use nanocode_turnlog::{Record, rows};

use super::LOG_SCOPE;

pub(super) async fn linked_max(host: &dyn LogHost) -> Result<usize, String> {
    let stored = host
        .load(LOG_SCOPE)
        .await
        .map_err(|error| format!("the log does not load: {error}"))?;
    let decoded = rows(&stored).map_err(|error| format!("the log does not decode: {error}"))?;
    let plain: BTreeMap<u64, usize> = decoded
        .iter()
        .map(|row| (row.seq, row.plain.len()))
        .collect();
    let mut chains: BTreeMap<u64, usize> = BTreeMap::new();
    let mut linked_max = 0;
    for row in &decoded {
        let records = row
            .records()
            .map_err(|error| format!("turn log row {} does not decode: {error}", row.seq))?;
        for record in records {
            let Record::Placed {
                chain: Some(keyframe),
                row: first,
                ..
            } = record
            else {
                continue;
            };
            let link = plain
                .get(&first)
                .copied()
                .ok_or_else(|| format!("turn log row {first} holds no placed section"))?;
            let before = chains.entry(keyframe).or_insert(0);
            linked_max = linked_max.max(*before);
            *before += link;
        }
    }
    Ok(linked_max)
}
