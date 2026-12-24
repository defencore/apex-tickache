//! A pair of adjacent OKX day files may share trades in the two-hour
//! overlap of their accepted timestamp envelopes. Keep exact native IDs
//! from that overlap only. Never assume an ID gap means a missing trade.
use crate::model::TradeId;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub(super) const HOUR: u64 = 3_600_000;

// Long contiguous runs cost one entry, including in the worker protocol.
// Pathologically fragmented input must not grow with the archive unboundedly.
const MAX_ENTRIES: usize = 12_000;

#[derive(Default, Serialize, Deserialize)]
pub(in crate::api::history) struct Ids {
    ranges: BTreeMap<u64, u64>,
    other: BTreeSet<String>,
}

impl Ids {
    // Bind a resumed join to the exact IDs used by the committed prefix.
    // Canonical ranges and sorted strings make this independent of row order.
    pub(super) fn digest(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        for (&start, &end) in &self.ranges {
            hash.update([0]);
            hash.update(start.to_le_bytes());
            hash.update(end.to_le_bytes());
        }
        for id in &self.other {
            hash.update([1]);
            hash.update((id.len() as u64).to_le_bytes());
            hash.update(id.as_bytes());
        }
        hash.finalize().into()
    }

    // Preserve leading zeroes and IDs wider than u64 byte for byte.
    fn numeric(id: &str) -> Option<u64> {
        if id.len() > 1 && id.starts_with('0') {
            None
        } else {
            id.parse().ok()
        }
    }

    pub(super) fn contains(&self, id: &TradeId) -> bool {
        let TradeId::Text(text) = id else {
            return false;
        };
        if let Some(n) = Self::numeric(text) {
            self.ranges
                .range(..=n)
                .next_back()
                .is_some_and(|(_, &end)| n <= end)
        } else {
            self.other.contains(text)
        }
    }

    pub(super) fn observe(&mut self, id: &TradeId) -> Result<()> {
        let TradeId::Text(text) = id else {
            anyhow::bail!("Expected a native OKX ID")
        };
        if let Some(n) = Self::numeric(text) {
            let mut start = n;
            if let Some((&before, &last)) = self.ranges.range(..=n).next_back() {
                if n <= last {
                    return Ok(());
                }
                if n == last + 1 {
                    start = before;
                }
            }
            let end = n
                .checked_add(1)
                .and_then(|after| self.ranges.remove(&after))
                .unwrap_or(n);
            self.ranges.insert(start, end);
        } else {
            self.other.insert(text.clone());
        }
        ensure!(
            self.ranges.len() + self.other.len() <= MAX_ENTRIES,
            "OKX boundary index exceeds limit"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn captured_ids_join_across_tied_or_repeated_file_boundaries() -> Result<()> {
        let captures: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/data/venue-trades.json"))?;
        let sample = captures
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["stream"] == "okx-futures-BTCUSDT-agg_trades")
            .unwrap();
        let ids = sample["trades"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| serde_json::from_value::<TradeId>(v["id"].clone()))
            .collect::<serde_json::Result<Vec<_>>>()?;
        assert!(ids.len() > 2);
        let mut join = Ids::default();
        for i in (0..ids.len()).step_by(2) {
            join.observe(&ids[i])?;
        }
        for (i, id) in ids.iter().enumerate() {
            assert_eq!(join.contains(id), i % 2 == 0);
        }
        let partial = join.digest();
        for id in ids.iter().rev() {
            join.observe(id)?;
        }
        let round_trip: Ids = serde_json::from_slice(&serde_json::to_vec(&join)?)?;
        assert_eq!(round_trip.digest(), join.digest());
        assert_ne!(round_trip.digest(), partial);
        assert!(ids.iter().all(|id| round_trip.contains(id)));
        assert!(round_trip.ranges.len() < ids.len());
        Ok(())
    }
}
