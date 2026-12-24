//! Pagination over immutable receipt manifests. Recovery can move a source
//! timestamp across many windows, so source times cannot be binary searched.
use super::{ListOrder, ListQuery, Snapshot, TimeBasis, WindowSummary};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, OnceLock},
};

// At most 625 KiB of positions on a 64-bit host. Never keep a reference to
// the manifest or its archives after the request returns.
const ENTRIES: usize = 8;
const MAX_POSITIONS: usize = 10_000;

#[derive(Clone, Default)]
pub(super) struct Cache(Arc<Mutex<VecDeque<Arc<Selection>>>>);

struct Selection {
    // The version is the server's random per-stream generation, never the
    // caller's optional pin. A repair, clear or withdrawal changes this key.
    key: (u128, u64, u64),
    positions: Box<[usize]>,
    summary: OnceLock<WindowSummary>,
}

impl Cache {
    fn source(&self, list: &[Snapshot], version: u128, from: u64, to: u64) -> Arc<Selection> {
        let key = (version, from, to);
        {
            let mut entries = self.0.lock().unwrap();
            if let Some(i) = entries.iter().position(|s| s.key == key) {
                let hit = entries.remove(i).unwrap();
                entries.push_front(hit.clone());
                return hit;
            }
        }
        // Scan outside the lock. Keep unknown source times in the result.
        let selected = Arc::new(Selection {
            key,
            positions: list
                .iter()
                .enumerate()
                .filter_map(|(i, s)| s.source_overlap(from, to).then_some(i))
                .collect(),
            summary: OnceLock::new(),
        });
        if selected.positions.len() <= MAX_POSITIONS {
            let mut entries = self.0.lock().unwrap();
            if let Some(hit) = entries.iter().find(|s| s.key == key) {
                return hit.clone();
            }
            if entries.len() == ENTRIES {
                entries.pop_back();
            }
            entries.push_front(selected.clone());
        }
        selected
    }

    pub(super) fn page(
        &self,
        list: &[Snapshot],
        version: u128,
        q: &ListQuery,
        from: u64,
        to: u64,
        limit: usize,
    ) -> (Vec<Snapshot>, usize, Option<WindowSummary>) {
        if matches!(q.time_basis, TimeBasis::SourceMs) {
            let selected = self.source(list, version, from, to);
            let positions = &selected.positions;
            let summary = q.summary.then(|| {
                *selected
                    .summary
                    .get_or_init(|| totals(positions.iter().map(|&i| &list[i])))
            });
            let rows = slice_page(
                positions,
                q,
                limit,
                |&i| list[i].start_ms,
                |&i| list[i].clone(),
            );
            (rows, positions.len(), summary)
        } else {
            let range = list.partition_point(|s| s.end_ms <= from)
                ..list.partition_point(|s| s.start_ms < to);
            let matching = &list[range];
            let summary = q.summary.then(|| totals(matching.iter()));
            let rows = slice_page(matching, q, limit, |s| s.start_ms, Snapshot::clone);
            (rows, matching.len(), summary)
        }
    }
}

fn totals<'a>(matches: impl Iterator<Item = &'a Snapshot>) -> WindowSummary {
    let mut summary = WindowSummary::default();
    for s in matches {
        summary.include(s);
    }
    summary
}

// Both selections are ordered by receipt start. Include one lookahead row
// for next_after_start_ms without paying to clone the rest of the result.
fn slice_page<T>(
    rows: &[T],
    q: &ListQuery,
    limit: usize,
    start: impl Fn(&T) -> u64,
    snapshot: impl Fn(&T) -> Snapshot,
) -> Vec<Snapshot> {
    if q.order == ListOrder::Desc {
        let end = q.after_start_ms.map_or(rows.len(), |cursor| {
            rows.partition_point(|s| start(s) < cursor)
        });
        rows[..end]
            .iter()
            .rev()
            .take(limit + 1)
            .map(snapshot)
            .collect()
    } else {
        let begin = q
            .after_start_ms
            .map_or(0, |cursor| rows.partition_point(|s| start(s) <= cursor));
        rows[begin..].iter().take(limit + 1).map(snapshot).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_pages_reuse_only_the_same_bounds_and_revision() -> anyhow::Result<()> {
        let mut list = crate::api::selection_tests::sealed_windows()?;
        let cache = Cache::default();
        let mut query: ListQuery = serde_json::from_str(r#"{"time_basis":"source_ms"}"#)?;
        let all = cache.source(&list, 1, 0, u64::MAX);
        assert_eq!(all.positions.len(), 2);
        assert!(all.summary.get().is_none());
        query.after_start_ms = Some(list[0].start_ms);
        query.summary = true;
        let (rows, count, sum) = cache.page(&list, 1, &query, 0, u64::MAX, 1);
        assert_eq!((count, rows.len()), (2, 1));
        assert_eq!(rows[0].start_ms, list[1].start_ms);
        assert_eq!(sum.unwrap().rows, all.summary.get().unwrap().rows);
        assert!(Arc::ptr_eq(&all, &cache.source(&list, 1, 0, u64::MAX)));
        let cutoff = list.iter().filter_map(|s| s.source_max_ms).max().unwrap() + 1;
        assert!(
            cache
                .source(&list, 1, cutoff, u64::MAX)
                .positions
                .is_empty()
        );
        // A changed revision with incomplete source metadata must stay visible.
        list[1].source_rows = None;
        let changed = cache.source(&list, 2, cutoff, u64::MAX);
        assert_eq!(&*changed.positions, &[1]);
        for revision in 3..=20 {
            cache.source(&list, revision, 0, u64::MAX);
        }
        assert_eq!(cache.0.lock().unwrap().len(), ENTRIES);
        assert!(!Arc::ptr_eq(&all, &cache.source(&list, 1, 0, u64::MAX)));
        Ok(())
    }
}
