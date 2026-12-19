//! Opaque IDs identify fills, never a numerical distance. The writer records
//! both ends of an interruption. Only a continuous history between those
//! exact keys can verify the interval.
use super::{
    Command, Stats,
    recovery::{DISK, set_status},
};
use crate::{
    model::{
        Exchange, HistoryMode, Interruption, Snapshot, Subscription, Trade, TradeId, TradeKey,
    },
    storage::reconcile,
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    sync::{mpsc, oneshot},
    task::spawn_blocking,
    time::sleep,
};

const MAX_FILLS: usize = 4_000;

#[derive(Serialize, Deserialize)]
struct History {
    gap: Interruption,
    rows: Vec<Trade>,
    complete: bool,
}

impl History {
    fn new(gap: &Interruption) -> Self {
        Self {
            gap: gap.clone(),
            rows: Vec::new(),
            complete: false,
        }
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            self.rows.len() <= MAX_FILLS
                && self.rows.iter().all(|t| t.recovered
                    && t.id != TradeId::Absent
                    && t.event_ms.is_none()
                    && (self.gap.before.trade_ms..=self.gap.after.trade_ms).contains(&t.trade_ms)),
            "Invalid exchange recovery records"
        );
        Ok(())
    }

    // History is newest first. Equal-time trades keep their native order.
    fn finish(mut self) -> Result<Self> {
        if !self.complete {
            // Without an exact lower bound there is no safe way to place
            // same-millisecond prints relative to that missing boundary.
            self.rows.retain(|t| t.trade_ms > self.gap.before.trade_ms);
        }
        self.rows.reverse();
        self.validate()?;
        Ok(self)
    }
}

fn matches(t: &Trade, key: &TradeKey) -> bool {
    t.trade_ms == key.trade_ms && t.id == key.id
}

async fn paged(adapter: &dyn Exchange, cfg: &Subscription, gap: &Interruption) -> Result<History> {
    let mut history = History::new(gap);
    let mut cursor = gap.after.id.clone();
    for _ in 0..40 {
        let page = adapter.history(cfg, Some(&cursor)).await?;
        let Some(last) = page.last() else { break };
        ensure!(last.id != cursor, "History cursor did not advance");
        cursor = last.id.clone();
        for t in page {
            if matches(&t, &gap.before) {
                history.complete = true;
                return history.finish();
            }
            if t.trade_ms < gap.before.trade_ms || history.rows.len() == MAX_FILLS {
                return history.finish();
            }
            history.rows.push(t);
        }
    }
    history.finish()
}

// A reconnect replay can extend the public REST tail. Join pages only on
// an exact native key. Never sort hash IDs or assume a timestamp is unique.
fn recent(gap: &Interruption, mut page: Vec<Trade>, replay: &[Trade]) -> Result<History> {
    let mut history = History::new(gap);
    let upper = page.iter().position(|t| matches(t, &gap.after));
    if let Some(index) = upper {
        page.drain(..=index);
    } else {
        page.retain(|t| t.trade_ms < gap.after.trade_ms);
    }
    let mut connected = upper.is_some();
    if !replay.is_empty() && !page.iter().any(|t| matches(t, &gap.before)) {
        if let Some(index) = page.last().and_then(|last| {
            replay
                .iter()
                .position(|t| t.trade_ms == last.trade_ms && t.id == last.id)
        }) {
            page.extend_from_slice(&replay[index + 1..]);
        } else {
            connected = false;
            page.extend_from_slice(replay);
            page.sort_by_key(|t| std::cmp::Reverse(t.trade_ms));
        }
    }
    let mut seen = HashSet::new();
    for t in page {
        if matches(&t, &gap.before) {
            history.complete = connected;
            break;
        }
        if t.trade_ms < gap.before.trade_ms {
            break;
        }
        if t.trade_ms > gap.after.trade_ms || (upper.is_none() && t.trade_ms == gap.after.trade_ms)
        {
            continue;
        }
        if seen.insert(t.key()) {
            history.rows.push(t);
        }
    }
    history.finish()
}

async fn fetch(
    adapter: &dyn Exchange,
    cfg: &Subscription,
    gap: &Interruption,
    replay: &[Trade],
) -> Result<History> {
    if gap.before.trade_ms > gap.after.trade_ms {
        return Ok(History::new(gap));
    }
    if adapter.history_mode(cfg.market, cfg.feed) == HistoryMode::Paged {
        return paged(adapter, cfg, gap).await;
    }
    // The public page may trail the socket very briefly. A missing boundary
    // after it has already rolled out cannot be addressed by repeated polling.
    for delay in [0, 200, 500, 1000] {
        if delay > 0 {
            sleep(Duration::from_millis(delay)).await;
        }
        let page = adapter.history(cfg, None).await?;
        if delay == 1000
            || page.iter().any(|t| matches(t, &gap.after))
            || page.last().is_some_and(|t| t.trade_ms > gap.after.trade_ms)
        {
            return recent(gap, page, replay);
        }
    }
    unreachable!()
}

struct Job {
    start: u64,
    gap: Interruption,
    closed: Option<(Snapshot, Option<Snapshot>)>,
}

#[derive(Default)]
struct Progress {
    staged: bool,
    retry_at: Option<Instant>,
    failures: u32,
    start: u64,
}

fn choose(stats: &Stats, work: &mut HashMap<Interruption, Progress>) -> Option<Job> {
    let cache = stats.cache.lock().unwrap();
    let active = cache.active_checks.as_ref();
    if cache.pending_checks == 0 && active.is_none() {
        work.clear();
        return None;
    }
    work.retain(|_, p| {
        active.is_some_and(|(start, _)| p.start == *start)
            || cache
                .snapshots
                .binary_search_by_key(&p.start, |s| s.start_ms)
                .is_ok_and(|i| !cache.snapshots[i].interruptions.is_empty())
    });
    let ready = |gap: &Interruption, closed: bool| {
        work.get(gap).is_none_or(|p| {
            (closed || !p.staged) && p.retry_at.is_none_or(|at| at <= Instant::now())
        })
    };
    if let Some((start, checks)) = active
        && let Some(gap) = checks.iter().rev().find(|g| ready(g, false))
    {
        return Some(Job {
            start: *start,
            gap: gap.clone(),
            closed: None,
        });
    }
    if cache.pending_checks != 0 {
        for (i, s) in cache.snapshots.iter().enumerate().rev() {
            if let Some(gap) = s.interruptions.first().filter(|g| ready(g, true)) {
                let previous = i.checked_sub(1).map(|i| cache.snapshots[i].clone());
                return Some(Job {
                    start: s.start_ms,
                    gap: gap.clone(),
                    closed: Some((s.clone(), previous)),
                });
            }
        }
    }
    None
}

struct Service {
    dir: PathBuf,
    cfg: Subscription,
    adapter: Arc<dyn Exchange>,
    tx: mpsc::Sender<Command>,
}

impl Service {
    async fn process(&self, job: Job, progress: &mut Progress, replay: &[Trade]) -> Result<()> {
        let folder = self.dir.join(if job.closed.is_none() {
            "current".to_owned()
        } else {
            job.start.to_string()
        });
        let path = reconcile::stage_path(&folder, &job.gap);
        let history = match tokio::fs::read(&path).await {
            Ok(bytes) => {
                let stored: History = serde_json::from_slice(&bytes)?;
                ensure!(stored.gap == job.gap, "Stale recovery page");
                stored.validate()?;
                stored
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                fetch(&*self.adapter, &self.cfg, &job.gap, replay).await?
            }
            Err(e) => return Err(e.into()),
        };
        let Some((snapshot, previous)) = job.closed else {
            let bytes = spawn_blocking(move || serde_json::to_vec(&history)).await??;
            let (reply, done) = oneshot::channel();
            self.tx
                .send(Command::Stage {
                    start: job.start,
                    gap: job.gap,
                    bytes,
                    reply,
                })
                .await
                .context("Writer closed")?;
            done.await??;
            progress.staged = true;
            return Ok(());
        };
        let dir = self.dir.clone();
        let permit = DISK.acquire().await?;
        let revision = spawn_blocking(move || {
            let _permit = permit;
            reconcile::prepare(
                &dir,
                &snapshot,
                previous.as_ref(),
                history.rows,
                history.complete,
            )
        })
        .await??;
        let added = revision.snapshot.recovered - revision.base_recovered;
        let (reply, done) = oneshot::channel();
        self.tx
            .send(Command::Repair(Box::new(revision), reply))
            .await
            .context("Writer closed")?;
        if done.await?? {
            let _ = tokio::fs::remove_file(path).await;
            tracing::info!(stream=%self.cfg.id(), start=job.start, added, "Checked interrupted trade history");
        }
        Ok(())
    }
}

pub(super) async fn run(
    dir: PathBuf,
    cfg: Subscription,
    adapter: Arc<dyn Exchange>,
    tx: mpsc::Sender<Command>,
    stats: Arc<Stats>,
) {
    let service = Service {
        dir,
        cfg,
        adapter,
        tx,
    };
    let mut work = HashMap::new();
    while !service.tx.is_closed() {
        let Some(job) = choose(&stats, &mut work) else {
            if work.values().all(|p| p.retry_at.is_none()) {
                set_status(
                    &stats,
                    if work.is_empty() { "idle" } else { "pending" },
                    None,
                );
            }
            tokio::select! {
                _ = stats.wake.notified() => (),
                _ = sleep(Duration::from_secs(1)), if work.values().any(|p| p.retry_at.is_some()) => (),
                _ = service.tx.closed() => return,
            }
            continue;
        };
        let closed = job.closed.is_some();
        let key = job.gap.clone();
        let progress = work.entry(key.clone()).or_insert_with(|| Progress {
            start: job.start,
            ..Default::default()
        });
        // A reconnect can supply a replay even if REST is delayed. Bound
        // retained replay memory to the most recent connection per stream.
        let replay = stats
            .replay
            .lock()
            .unwrap()
            .take_if(|(gap, _)| *gap == key)
            .map(|(_, rows)| rows)
            .unwrap_or_default();
        set_status(&stats, "fetching", None);
        match service.process(job, progress, &replay).await {
            Ok(()) if closed => {
                work.remove(&key);
            }
            Ok(()) => {
                progress.retry_at = None;
            }
            Err(error) => {
                if !replay.is_empty() {
                    stats.replay.lock().unwrap().get_or_insert((key, replay));
                }
                progress.failures += 1;
                let delay = match progress.failures {
                    1 => 1,
                    2 => 5,
                    3 => 30,
                    _ => 300,
                };
                progress.retry_at = Some(Instant::now() + Duration::from_secs(delay));
                let message = format!("{error:#}");
                tracing::warn!(stream=%service.cfg.id(),%message,"Trade history check failed");
                set_status(
                    &stats,
                    if progress.failures < 3 {
                        "retrying"
                    } else {
                        "unavailable"
                    },
                    Some(message),
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_overlap_requires_both_boundaries_and_preserves_ties() -> Result<()> {
        #[derive(Deserialize)]
        struct Capture {
            stream: String,
            trades: Vec<Trade>,
        }
        let captures: Vec<Capture> =
            serde_json::from_str(include_str!("../../../tests/data/venue-trades.json"))?;
        let mut fills = captures
            .into_iter()
            .find(|s| s.stream.starts_with("hyperliquid-"))
            .unwrap()
            .trades;
        let gap = Interruption {
            before: fills[0].key(),
            after: fills[5].key(),
        };
        assert_eq!(fills[3].trade_ms, fills[4].trade_ms);
        for fill in &mut fills {
            fill.recovered = true;
        }
        let page =
            |start: usize, end: usize| fills[start..end].iter().rev().cloned().collect::<Vec<_>>();
        let joined = recent(&gap, page(3, 6), &page(0, 4))?;
        assert!(joined.complete);
        assert_eq!(
            joined.rows.iter().map(Trade::key).collect::<Vec<_>>(),
            fills[1..5].iter().map(Trade::key).collect::<Vec<_>>()
        );
        let truncated = recent(&gap, page(3, 6), &[])?;
        assert!(!truncated.complete);
        assert_eq!(truncated.rows.len(), 2);
        let disconnected = recent(&gap, page(4, 6), &page(0, 3))?;
        assert!(!disconnected.complete);
        let out_of_range = recent(&gap, Vec::new(), &[])?;
        assert!(!out_of_range.complete && out_of_range.rows.is_empty());
        Ok(())
    }
}
