//! Reuse independent gzip members in retained, immutable sequential exports.
//! The index owns no additional files. A reader pins the source reservation
//! only while it is reading that member. Removing the source stops new hits.
use super::{Artifact, Conversion, Job, Plan, Progress, Queue, State, TTL};
use crate::{
    exchange::archives::{Archive, Availability},
    model::{Feed, now_ms},
};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, atomic::Ordering::Relaxed};

#[derive(Clone, Copy, Serialize, Deserialize)]
pub(super) struct Block {
    schema: u8,
    start_ms: u64,
    end_ms: u64,
    created_ms: u64,
    offset: u64,
    length: u64,
    files: u64,
    rows: u64,
    spill: bool,
    sha256: [u8; 32],
}

impl Block {
    fn valid(&self, limit: u64) -> bool {
        self.length > 0
            && self
                .offset
                .checked_add(self.length)
                .is_some_and(|end| end <= limit)
            && (1..=100).contains(&self.files)
            && self.rows > 0
    }

    fn matches(&self, file: &Archive, source: &Job, plan: &Plan, now: u64) -> bool {
        if self.start_ms != file.start_ms
            || self.end_ms != file.end_ms
            || self.schema != plan.schema_version
            || self.created_ms > now
            || now - self.created_ms >= TTL.as_millis() as u64
        {
            return false;
        }
        // Books can filter inside the stateful decoder before a row reaches
        // the sink. Use the full accepted timestamp envelope for those files
        // and for sources observed to cross their nominal date.
        let pad = if self.spill
            || matches!(
                source.request.feed,
                Feed::OrderBook | Feed::OrderBookL2 | Feed::BookTicker
            ) {
            3_600_000
        } else {
            0
        };
        let clip = |window: std::ops::Range<u64>| {
            window.start.max(file.start_ms - pad)..window.end.min(file.end_ms + pad)
        };
        clip(source.request.window()) == clip(plan.request.window())
    }
}

pub(in crate::api::history) struct Member {
    pub artifact: Arc<Artifact>,
    block: Block,
}

impl Member {
    pub fn range(&self) -> std::ops::Range<u64> {
        self.block.offset..self.block.offset + self.block.length
    }

    pub fn digest(&self) -> [u8; 32] {
        self.block.sha256
    }
}

impl Queue {
    pub(in crate::api::history) fn member(&self, plan: &Plan, file: &Archive) -> Option<Member> {
        if file.status == Availability::Missing || plan.request.conversion != Conversion::Sequential
        {
            return None;
        }
        let mut entries = self.entries.lock().unwrap();
        self.trim(&mut entries);
        let now = now_ms();
        entries.iter().rev().find_map(|entry| {
            let State::Finished {
                result: Ok(artifact),
                ..
            } = &entry.state
            else {
                return None;
            };
            let source = &entry.job;
            if source.conversion != Conversion::Sequential || !source.same_stream(plan) {
                return None;
            }
            let block = *source
                .members
                .lock()
                .unwrap()
                .iter()
                .find(|b| b.matches(file, source, plan, now) && b.valid(artifact.length))?;
            Some(Member {
                artifact: artifact.clone(),
                block,
            })
        })
    }
}

impl Job {
    pub fn mark_spill(&self) {
        self.spill.store(true, Relaxed);
    }

    pub(super) fn committed_members(&self, cp: Progress) -> Vec<Block> {
        self.members
            .lock()
            .unwrap()
            .iter()
            .copied()
            .filter(|b| b.valid(cp.bytes))
            .collect()
    }

    pub(super) fn restore_members(&self, blocks: Vec<Block>, plan: &Plan, cp: Progress) {
        // An old queue can lack the index. Ignore incompatible hints without
        // sacrificing a valid download or a resumable checkpoint.
        if self.conversion != Conversion::Sequential || blocks.len() > cp.periods {
            return;
        }
        let mut end = 0;
        let mut last_ms = 0;
        for b in &blocks {
            if !b.valid(cp.bytes)
                || b.offset < end
                || b.start_ms <= last_ms
                || b.schema != self.schema_version
                || b.rows > cp.rows
                || !plan
                    .archives
                    .iter()
                    .take(cp.periods)
                    .any(|f| f.start_ms == b.start_ms && f.end_ms == b.end_ms)
            {
                return;
            }
            end = b.offset + b.length;
            last_ms = b.start_ms;
        }
        *self.members.lock().unwrap() = blocks;
    }

    // Called only after all parts have passed validation and the new output
    // has been synced. A cache hit keeps the original age and spill flag.
    pub(in crate::api::history) fn commit_period(
        &self,
        file: &Archive,
        done: usize,
        digest: [u8; 32],
        hit: Option<Member>,
    ) {
        let mut checkpoint = self.checkpoint.lock().unwrap();
        let offset = checkpoint.bytes;
        let spill = self.spill.swap(false, Relaxed);
        if let Some(hit) = hit {
            let b = hit.block;
            self.reused_periods.fetch_add(1, Relaxed);
            self.reused_files.fetch_add(b.files, Relaxed);
            self.reused_bytes.fetch_add(b.length, Relaxed);
            self.files.fetch_add(b.files - 1, Relaxed);
            self.downloaded.fetch_add(b.files, Relaxed);
            self.converted.fetch_add(b.files, Relaxed);
            self.add_rows(b.rows);
            self.add_output(b.length);
            self.members.lock().unwrap().push(Block { offset, ..b });
        } else {
            let progress = self.progress(done);
            if progress.bytes > offset {
                self.members.lock().unwrap().push(Block {
                    schema: self.schema_version,
                    start_ms: file.start_ms,
                    end_ms: file.end_ms,
                    created_ms: now_ms(),
                    offset,
                    length: progress.bytes - offset,
                    files: progress.files - checkpoint.files,
                    rows: progress.rows - checkpoint.rows,
                    spill,
                    sha256: digest,
                });
            }
        }
        *checkpoint = self.progress(done);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exchange::archives::{DAY, Kind, Priority, Request};
    use crate::model::Market;

    #[test]
    fn matches_only_the_same_effective_window_and_unexpired_schema() {
        let queue = Queue::configured().unwrap();
        let start = 1_746_403_200_000;
        let now = now_ms();
        let plan = Request {
            exchange: "binance".into(),
            market: Market::Futures,
            feed: Feed::OpenInterest,
            symbol: "SOLUSDT".into(),
            source: Some(Kind::Archive),
            from_ms: start,
            to_ms: Some(start + DAY),
            priority: Priority::Low,
            conversion: Conversion::Sequential,
        }
        .plan(now)
        .unwrap();
        let slot = queue.submit(&plan, false).unwrap();
        let file = &plan.archives[0];
        let mut wider = plan.request.clone();
        wider.to_ms = Some(start + 2 * DAY);
        let mut wider = wider.plan(now).unwrap();
        // Exercise only metadata matching. No market rows are constructed.
        let mut block = Block {
            schema: plan.schema_version,
            start_ms: file.start_ms,
            end_ms: file.end_ms,
            created_ms: now,
            offset: 0,
            length: 1,
            files: 1,
            rows: 1,
            spill: false,
            sha256: [0; 32],
        };
        assert!(block.matches(file, &slot.job, &wider, now));
        assert!(!block.matches(file, &slot.job, &wider, now + TTL.as_millis() as u64));
        assert!(!block.matches(file, &slot.job, &wider, now - 1));
        block.spill = true;
        assert!(!block.matches(file, &slot.job, &wider, now));
        assert!(block.matches(file, &slot.job, &plan, now));
        block.spill = false;
        wider.request.from_ms += 1;
        assert!(!block.matches(file, &slot.job, &wider, now));
        wider.request.from_ms -= 1;
        wider.schema_version += 1;
        assert!(!block.matches(file, &slot.job, &wider, now));
        assert!(!slot.job.same_stream(&wider));
        wider.schema_version -= 1;
        wider.request.symbol = "BTCUSDT".into();
        assert!(!slot.job.same_stream(&wider));
        block.offset = u64::MAX;
        assert!(!block.valid(u64::MAX));
    }
}
