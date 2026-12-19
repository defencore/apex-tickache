//! Recovery runs separately from both the network reader and the disk writer.
//! The writer alone publishes a checked revision, in FIFO order with clear,
//! expiry and shutdown. No recovered trade enters the live latency sample.
use super::{Command, Stats};
use crate::{
    model::{Exchange, Feed, Market, Snapshot, Subscription, Trade},
    storage::repair,
};
use anyhow::{Context, Result, ensure};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    sync::{Semaphore, mpsc, oneshot},
    time::sleep,
};

const PAGE: u64 = 1000;
const BATCH: usize = 4000;
// Bound parallel CPU and disk work even when many sockets reconnect together.
pub(super) static DISK: Semaphore = Semaphore::const_new(1);

#[derive(Clone, Serialize)]
pub(super) struct Status {
    state: &'static str,
    last_error: Option<String>,
}
impl Default for Status {
    fn default() -> Self {
        Self {
            state: "idle",
            last_error: None,
        }
    }
}

pub(super) fn set_status(stats: &Stats, state: &'static str, error: Option<String>) {
    *stats.recovery.lock().unwrap() = Status {
        state,
        last_error: error,
    };
}

// The writer records disjoint, ascending ranges of skipped IDs.
fn next_gap(gaps: &[(u64, u64)], id: u64) -> Option<(u64, u64)> {
    gaps.get(gaps.partition_point(|&(_, end)| end < id))
        .copied()
}

#[derive(Default)]
struct Progress {
    next: u64,
    // A valid empty response delays retries for that gap only.
    // Transport errors and rate limits still block the entire window.
    empty_through: Option<u64>,
    failures: u32,
    retry_at: Option<Instant>,
    error: Option<String>,
    // Fetch short-lived history immediately, even if the window stays open
    // for hours. Any holes beyond this limit are revisited after publication.
    staged: Vec<Trade>,
}

impl Progress {
    fn ready(&self) -> bool {
        self.retry_at.is_none_or(|at| Instant::now() >= at)
    }

    fn stage_page(&self, gaps: &[(u64, u64)], tail_only: bool) -> Option<(u64, u64)> {
        let count = PAGE.min(BATCH.saturating_sub(self.staged.len()) as u64);
        let latest = gaps.last()?.1;
        let from = match self.empty_through {
            Some(end) if end < latest => end + 1,
            _ if self.ready() => self.next,
            _ => return None,
        };
        if count == 0 || from > latest {
            return None;
        }
        // One recent-trades request can cover multiple holes. Give the
        // newest IDs priority before they leave the public rolling tail.
        let from = if tail_only {
            from.max(latest.saturating_sub(count - 1))
        } else {
            from
        };
        let (first, last) = next_gap(gaps, from)?;
        let first = first.max(from);
        let last = if tail_only {
            latest
        } else {
            last.min(first.saturating_add(count - 1))
        };
        Some((first, last))
    }

    fn advance(&mut self, added: bool) {
        // Advancing the scan cursor alone must not reset exponential backoff.
        if added {
            self.failures = 0;
            self.error = None;
            self.retry_at = None;
        }
    }

    fn defer(&mut self, message: String) {
        self.failures = self.failures.saturating_add(1);
        let seconds = match self.failures {
            1 => 5,
            2 => 30,
            3 => 120,
            _ => 900,
        };
        self.retry_at = Some(Instant::now() + Duration::from_secs(seconds));
        self.error = Some(message);
        // Do not repeatedly fetch and stage the same successful pages
        // when a later range is unavailable in the open window.
        if self.staged.is_empty() {
            self.next = 0;
        }
    }
}

enum Job {
    Stage {
        start: u64,
        first: u64,
        last: u64,
        gaps: Vec<(u64, u64)>,
    },
    Closed(Snapshot),
}

struct Service {
    dir: PathBuf,
    config: Subscription,
    adapter: Arc<dyn Exchange>,
    tx: mpsc::Sender<Command>,
    stats: Arc<Stats>,
}

impl Service {
    fn choose(&self, work: &mut BTreeMap<u64, Progress>) -> Option<Job> {
        let cache = self.stats.cache.lock().unwrap();
        if cache.gaps == 0 && cache.current_gaps == 0 {
            work.clear();
            set_status(&self.stats, "idle", None);
            return None;
        }
        let active = cache.active_gaps.as_ref();
        work.retain(|start, _| {
            active.is_some_and(|(id, _)| id == start)
                || cache
                    .snapshots
                    .binary_search_by_key(start, |s| s.start_ms)
                    .is_ok_and(|i| cache.snapshots[i].gaps > 0)
        });
        if let Some((start, ranges)) = active {
            let entry = work.entry(*start).or_default();
            if let Some((first, last)) = entry.stage_page(ranges, self.tail_only()) {
                return Some(Job::Stage {
                    start: *start,
                    first,
                    last,
                    gaps: ranges.clone(),
                });
            }
        }
        for snapshot in cache.snapshots.iter().rev().filter(|s| s.gaps > 0) {
            let job = work.entry(snapshot.start_ms).or_default();
            // Publish the fills already in memory as soon as the archive
            // closes, even if another range is still in backoff.
            if !job.staged.is_empty() || job.ready() {
                return Some(Job::Closed(snapshot.clone()));
            }
        }
        if let Some(p) = work.values().find(|p| p.error.is_some()) {
            set_status(
                &self.stats,
                if p.failures >= 3 {
                    "unavailable"
                } else {
                    "retrying"
                },
                p.error.clone(),
            );
        } else {
            set_status(&self.stats, "pending", None);
        }
        None
    }

    fn tail_only(&self) -> bool {
        self.config.exchange == "binance"
            && self.config.market == Market::Futures
            && self.config.feed == Feed::Trades
    }

    async fn page(&self, first: u64, last: u64) -> Result<Vec<Trade>> {
        let rows = self.adapter.backfill(&self.config, first, last).await?;
        ensure!(
            rows.len() as u64 <= last - first + 1
                && rows
                    .iter()
                    .all(|t| t.recovered
                        && t.id.number().is_some_and(|id| (first..=last).contains(&id))),
            "Unexpected historical trade response"
        );
        Ok(rows)
    }

    async fn closed(&self, snapshot: Snapshot, progress: &mut Progress) -> Result<bool> {
        let mut recovered = std::mem::take(&mut progress.staged);
        if recovered.is_empty() {
            let from = progress.next;
            let dir = self.dir.clone();
            let meta = snapshot.clone();
            let permit = DISK.acquire().await?;
            let gaps = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                repair::ranges(&dir, &meta, from)
            })
            .await??;
            ensure!(
                !gaps.is_empty(),
                "Exchange history did not cover all missing IDs"
            );
            let mut requests = 0;
            let mut more_pages = false;
            // Amortize a streaming rewrite over multiple pages. Never reserve
            // space proportional to the size of an observed gap.
            'ranges: for (mut first, last) in gaps {
                if self.tail_only() {
                    first = first.max(last.saturating_sub(PAGE - 1));
                }
                while first <= last {
                    if requests >= 4 {
                        more_pages = true;
                        break 'ranges;
                    }
                    let end = last.min(first.saturating_add(PAGE - 1));
                    let rows = match self.page(first, end).await {
                        Ok(rows) => rows,
                        // Commit the successful part before retrying. A
                        // failing page must not block the preceding pages.
                        Err(_) if !recovered.is_empty() => break 'ranges,
                        Err(e) => return Err(e),
                    };
                    requests += 1;
                    progress.next = end.saturating_add(1);
                    recovered.extend(rows);
                    first = progress.next;
                }
            }
            if recovered.is_empty() {
                // Advance past a permanently unavailable range so that it
                // cannot starve later holes in this window.
                if more_pages {
                    return Ok(false);
                }
                anyhow::bail!("Missing IDs are unavailable in the exchange's public history");
            }
        } else {
            progress.next = 0;
        }
        let dir = self.dir.clone();
        let permit = DISK.acquire().await?;
        let candidate = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            repair::prepare(&dir, &snapshot, recovered)
        })
        .await??;
        let added = candidate.snapshot.recovered - candidate.base_recovered;
        ensure!(added > 0, "No missing IDs found in the recovery page");
        let (reply, done) = oneshot::channel();
        self.tx
            .send(Command::Repair(Box::new(candidate), reply))
            .await
            .context("Writer closed")?;
        let committed = done.await??;
        if committed {
            tracing::info!(stream=%self.config.id(),added,"Recovered missing exchange trades");
        }
        Ok(committed)
    }
}

pub(super) async fn run(
    dir: PathBuf,
    config: Subscription,
    adapter: Arc<dyn Exchange>,
    tx: mpsc::Sender<Command>,
    stats: Arc<Stats>,
) {
    let service = Service {
        dir,
        config,
        adapter,
        tx,
        stats,
    };
    let mut work = BTreeMap::new();
    loop {
        if service.tx.is_closed() {
            return;
        }
        let Some(job) = service.choose(&mut work) else {
            sleep(Duration::from_millis(500)).await;
            continue;
        };
        set_status(&service.stats, "fetching", None);
        let start = match &job {
            Job::Stage { start, .. } => *start,
            Job::Closed(s) => s.start_ms,
        };
        let progress = work.entry(start).or_default();
        progress.empty_through = None;
        let result = match job {
            Job::Stage {
                first, last, gaps, ..
            } => service.page(first, last).await.and_then(|mut rows| {
                // Grouped tail requests can also return already observed IDs.
                rows.retain(|trade| {
                    trade
                        .id
                        .number()
                        .is_some_and(|id| next_gap(&gaps, id).is_some_and(|(start, _)| start <= id))
                });
                if rows.is_empty() {
                    progress.empty_through = next_gap(&gaps, last).map(|(_, end)| end);
                    anyhow::bail!("No matching trades in public history yet");
                }
                progress.staged.extend(rows);
                progress.next = last.saturating_add(1);
                Ok(true)
            }),
            Job::Closed(snapshot) => service.closed(snapshot, progress).await,
        };
        match result {
            Err(error) => {
                let message = format!("{error:#}");
                tracing::warn!(stream=%service.config.id(),start,%message,"Could not recover all exchange IDs");
                progress.defer(message);
            }
            Ok(added) => progress.advance(added),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fresh_gaps_bypass_empty_pages_but_respect_transport_backoff() {
        let mut progress = Progress::default();
        progress.defer(String::new());
        let gaps = [(1, 3), (5, 6), (9, 9)];
        assert_eq!(progress.stage_page(&gaps, true), None);
        progress.empty_through = Some(3);
        assert_eq!(progress.stage_page(&gaps[..1], true), None);
        assert_eq!(progress.stage_page(&gaps, true), Some((5, 9)));
        assert_eq!(progress.stage_page(&gaps, false), Some((5, 6)));
    }

    #[test]
    fn recent_pages_prioritize_the_newest_ids() {
        let progress = Progress::default();
        let gaps = [(1, PAGE * 2)];
        assert_eq!(progress.stage_page(&gaps, true), Some((PAGE + 1, PAGE * 2)));
        assert_eq!(progress.stage_page(&gaps, false), Some((1, PAGE)));
    }

    #[test]
    fn cursor_only_progress_preserves_backoff() {
        let mut progress = Progress::default();
        for failures in 1..=4 {
            progress.defer(String::new());
            progress.advance(false);
            assert_eq!(progress.failures, failures);
            assert!(!progress.ready());
        }
        progress.advance(true);
        assert_eq!(progress.failures, 0);
        assert!(progress.ready());
    }
}
