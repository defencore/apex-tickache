//! One bit per closed candle. Receipt windows can overlap in candle time:
//! union their masks instead of counting a late final twice.
use super::{MarketData, Observation, candle_ms};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) const LOOKBACK: u64 = 60;

// Allow the REST settlement period plus two six-second poll cycles.
// This is shorter than the smallest supported interval (one minute).
pub(crate) const CLOSE_GRACE_MS: u64 = 30_000;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct CandleIndex {
    step_ms: u64,
    first_ms: u64,
    // Each key is the UTC opening time of a group of 64 slots.
    blocks: BTreeMap<u64, u64>,
}

#[derive(Serialize)]
pub(crate) struct Coverage {
    pub from_open_ms: u64,
    pub through_open_ms: Option<u64>,
    pub last_finalized_open_ms: Option<u64>,
    pub missing_intervals: u64,
    pub pending_intervals: u64,
    pub overdue_intervals: u64,
}

/// Earliest expanded and ordinary REST poll openings on the UTC grid.
pub(crate) fn poll_bounds(active: u64, step: u64, retention: u64) -> (u64, u64) {
    let oldest = active.saturating_sub((retention / step).clamp(1, LOOKBACK) * step);
    (oldest, active.saturating_sub(2 * step).max(oldest))
}

impl CandleIndex {
    // Historical exports do not have a live receipt horizon. Apply these
    // checks only to the recorder, including replay of the active journal.
    pub(crate) fn validate_live(row: &Observation, expected: &str) -> Result<()> {
        let MarketData::Kline {
            interval, open_ms, ..
        } = &row.data
        else {
            anyhow::bail!("Expected a candle observation");
        };
        ensure!(
            interval == expected,
            "Candle interval differs from subscription"
        );
        Self::check_receipt(*open_ms, row.received_ms, candle_ms(interval)?)
    }

    fn check_receipt(t: u64, received: u64, step_ms: u64) -> Result<()> {
        ensure!(
            t <= received && received - t < (LOOKBACK + 2) * step_ms,
            "Invalid live candle receipt time"
        );
        Ok(())
    }

    pub(crate) fn observe(index: &mut Option<Box<Self>>, row: &Observation) -> Result<()> {
        let MarketData::Kline {
            interval,
            open_ms,
            closed,
            ..
        } = &row.data
        else {
            anyhow::bail!("Expected a candle observation");
        };
        let step_ms = candle_ms(interval)?;
        let t = *open_ms;
        Self::check_receipt(t, row.received_ms, step_ms)?;
        let idx = index.get_or_insert_with(|| {
            Box::new(Self {
                step_ms,
                first_ms: t,
                blocks: BTreeMap::new(),
            })
        });
        ensure!(step_ms == idx.step_ms, "Mixed candle intervals");
        idx.first_ms = idx.first_ms.min(t);
        if *closed {
            let (base, bit) = idx.position(t);
            *idx.blocks.entry(base).or_default() |= bit;
        }
        Ok(())
    }

    fn position(&self, ms: u64) -> (u64, u64) {
        let slot = ms / self.step_ms;
        (slot / 64 * 64 * self.step_ms, 1 << (slot % 64))
    }

    pub(crate) fn has_final(&self, open_ms: u64) -> bool {
        let (base, bit) = self.position(open_ms);
        self.blocks.get(&base).is_some_and(|mask| mask & bit != 0)
    }

    pub(crate) fn matches_step(&self, step: u64) -> bool {
        self.step_ms == step
    }

    pub(crate) fn first_open(&self) -> u64 {
        self.first_ms
    }

    pub(crate) fn valid(&self, window_start: u64, window_end: u64) -> bool {
        let step = self.step_ms;
        (60_000..=86_400_000).contains(&step)
            && step.is_multiple_of(60_000)
            && self.first_ms.is_multiple_of(step)
            && self.first_ms >= window_start.saturating_sub((LOOKBACK + 2) * step)
            && self.first_ms < window_end
            && self.blocks.len() <= 26
            && self.blocks.iter().all(|(&base, &mask)| {
                mask != 0
                    && base.is_multiple_of(64 * step)
                    && base.saturating_add(mask.trailing_zeros() as u64 * step) >= self.first_ms
                    && base.saturating_add((64 - mask.leading_zeros()) as u64 * step) < window_end
            })
    }

    pub(crate) fn merge(dest: &mut Option<Box<Self>>, incoming: &Self) {
        let Some(out) = dest else {
            *dest = Some(Box::new(incoming.clone()));
            return;
        };
        if out.step_ms != incoming.step_ms {
            return;
        }
        out.first_ms = out.first_ms.min(incoming.first_ms);
        for (&base, &bits) in &incoming.blocks {
            *out.blocks.entry(base).or_default() |= bits;
        }
    }

    pub(crate) fn tail(&self, now: u64) -> (u64, BTreeSet<u64>) {
        let active = now / self.step_ms * self.step_ms;
        let recent = (0..=LOOKBACK)
            .filter_map(|i| {
                let ms = active.checked_sub(i * self.step_ms)?;
                let (base, bit) = self.position(ms);
                (self.blocks.get(&base)? & bit != 0).then_some(ms)
            })
            .collect();
        (self.first_ms, recent)
    }

    /// The tracking marker survives a failed first poll and expiry of
    /// every receipt file. Report the same grid and close grace in both cases.
    pub(crate) fn tracked_coverage(
        index: Option<&Self>,
        tracking: Option<u64>,
        interval: Option<&str>,
        retention: u64,
        now: u64,
    ) -> Option<Coverage> {
        if let Some(index) = index {
            return Some(index.coverage(now, tracking.map(|start| (start, retention))));
        }
        let start = tracking?;
        let step_ms = candle_ms(interval.unwrap_or("1m")).ok()?;
        let end = now / step_ms * step_ms;
        let oldest = end.saturating_sub((retention / step_ms).max(1) * step_ms);
        let empty = Self {
            step_ms,
            first_ms: start.max(oldest),
            blocks: BTreeMap::new(),
        };
        Some(empty.coverage(now, None))
    }

    pub(crate) fn coverage(&self, now: u64, tracking: Option<(u64, u64)>) -> Coverage {
        let step = self.step_ms;
        let end = now / step * step;
        // Only extend the observed range back to the retained UTC grid.
        // A still-retained receipt window may itself contain older closes.
        let first = tracking.map_or(self.first_ms, |(started, retention)| {
            let oldest = end.saturating_sub((retention / step).max(1) * step);
            self.first_ms.min(started.max(oldest))
        });
        let mut completed = 0;
        let mut last = None;
        for (&base, &mask) in self.blocks.range(..end) {
            let n = ((end - base) / step).min(64);
            let valid = mask & (u64::MAX >> (64 - n));
            if valid != 0 {
                completed += valid.count_ones() as u64;
                last = Some(base + (63 - valid.leading_zeros()) as u64 * step);
            }
        }
        let through = (end > first).then(|| end - step);
        let missing = (end.saturating_sub(first) / step).saturating_sub(completed);
        // Only the newest elapsed opening can still be settling. An older
        // hole must remain overdue even if the latest close is already final.
        let pending = u64::from(missing > 0 && now - end < CLOSE_GRACE_MS && last != through);
        Coverage {
            from_open_ms: first,
            through_open_ms: through,
            last_finalized_open_ms: last,
            missing_intervals: missing,
            pending_intervals: pending,
            overdue_intervals: missing - pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_candle_tracking_obeys_retention_and_the_exact_grace_boundary() {
        let step = candle_ms("1m").unwrap();
        let end = 100 * step;
        let coverage =
            |start, now| CandleIndex::tracked_coverage(None, start, Some("1m"), 3 * step, now);
        assert!(coverage(None, end).is_none());
        let fresh = coverage(Some(end), end).unwrap();
        assert_eq!((fresh.missing_intervals, fresh.through_open_ms), (0, None));
        let waiting = coverage(Some(step), end + CLOSE_GRACE_MS - 1).unwrap();
        assert_eq!(waiting.from_open_ms, end - 3 * step);
        assert_eq!(
            (
                waiting.missing_intervals,
                waiting.pending_intervals,
                waiting.overdue_intervals
            ),
            (3, 1, 2)
        );
        let overdue = coverage(Some(step), end + CLOSE_GRACE_MS).unwrap();
        assert_eq!(
            (overdue.pending_intervals, overdue.overdue_intervals),
            (0, 3)
        );
    }
}
