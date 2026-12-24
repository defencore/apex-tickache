//! An archive's receipt window and the exchange candle step are independent.
//! Check the subscription step before exposing any restored closure index.
use super::{MAX_ROW, Snapshot, Store, repair::MemberReader};
use crate::model::{Feed, Observation, Subscription, candle_ms, candles::CandleIndex};
use anyhow::{Result, ensure};
use flate2::bufread::GzDecoder;
use std::{
    fs,
    io::{BufRead, BufReader, ErrorKind, Read},
    path::Path,
};

const START: &str = ".kline-start";
const INDEX: &str = ".kline-index";
const MAX_INDEX_BYTES: u64 = 4096;

// A disposable cache for legacy archives. Bind it to the exact published
// member and receipt bounds. Never use it in place of archive verification.
#[derive(Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize)]
struct IndexKey<'a> {
    sha256: &'a str,
    start_ms: u64,
    end_ms: u64,
    rows: u64,
    bytes: u64,
}

impl<'a> IndexKey<'a> {
    fn new(snapshot: &'a Snapshot) -> Option<Self> {
        Some(Self {
            sha256: snapshot.sha256.as_deref()?,
            start_ms: snapshot.start_ms,
            end_ms: snapshot.end_ms,
            rows: snapshot.rows,
            bytes: snapshot.bytes,
        })
    }
}

fn load_index(path: &Path, key: IndexKey<'_>, step: u64) -> Option<Box<CandleIndex>> {
    let meta = fs::symlink_metadata(path).ok()?;
    if !meta.is_file() || meta.len() > MAX_INDEX_BYTES {
        return None;
    }
    let bytes = fs::read(path).ok()?;
    let (payload, crc) = bytes.split_at(bytes.len().checked_sub(4)?);
    if crc32fast::hash(payload).to_le_bytes() != crc {
        return None;
    }
    let (saved, index): (IndexKey<'_>, Box<CandleIndex>) = serde_json::from_slice(payload).ok()?;
    (saved == key && index.matches_step(step) && index.valid(key.start_ms, key.end_ms))
        .then_some(index)
}

fn save_index(path: &Path, key: IndexKey<'_>, index: &CandleIndex) -> Result<()> {
    let mut bytes = serde_json::to_vec(&(key, index))?;
    bytes.extend_from_slice(&crc32fast::hash(&bytes).to_le_bytes());
    ensure!(
        bytes.len() as u64 <= MAX_INDEX_BYTES,
        "Oversized Kline index"
    );
    crate::files::replace(path, &bytes)
}

pub(super) fn read_start(dir: &Path, config: &Subscription) -> Result<Option<u64>> {
    if config.feed != Feed::Kline {
        return Ok(None);
    }
    let step = candle_ms(config.kline_interval.as_deref().unwrap_or("1m"))?;
    let path = dir.join(START);
    let meta = match fs::symlink_metadata(&path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    ensure!(meta.is_file(), "Invalid candle start file");
    if meta.len() <= 64
        && let Ok((saved_step, first)) = serde_json::from_slice::<(u64, u64)>(&fs::read(path)?)
        && saved_step == step
        && first.is_multiple_of(step)
    {
        return Ok(Some(first));
    }
    tracing::warn!(stream = %config.id(), "Invalid candle start, restoring from retained observations");
    Ok(None)
}

impl Store {
    // Called behind a writer barrier. Clock synchronization can move UTC
    // back after startup, before the first successful poll. Rewind an empty
    // store's receipt floor too, otherwise every new row would be late.
    pub(crate) fn prepare_candle_clock(&mut self, started: u64, now: u64) -> Result<Option<u64>> {
        let future = self.candle_start.is_some_and(|first| first > now);
        if future || self.floor_ms > now {
            ensure!(
                self.active.is_none() && self.snapshots.is_empty() && !self.expiry.due(),
                "Kline clock skew: UTC precedes retained data. Check the host clock."
            );
            tracing::warn!(
                stream = %self.stream, ?self.candle_start, self.floor_ms, now,
                "Correcting the empty candle cache after a clock rollback"
            );
            self.floor_ms = now / self.interval * self.interval;
            self.opened_ms = now;
        }
        Ok((future || self.candle_start.is_none()).then_some(started.min(now)))
    }

    // Persist the subscription's first expected opening independently of
    // any returned row. A poll crossing UTC rollover may only record the
    // next provisional candle before the recorder stops.
    pub(crate) fn track_candles(&mut self, started: u64) -> Result<()> {
        let step = candle_ms(self.candle_interval.as_deref().unwrap_or("1m"))?;
        let first = self
            .snapshots
            .iter()
            .filter_map(|s| s.candle_index.as_deref())
            .chain(self.active_candles())
            .map(CandleIndex::first_open)
            .fold(started / step * step, u64::min);
        crate::files::replace(&self.dir.join(START), &serde_json::to_vec(&(step, first))?)?;
        self.candle_start = Some(first);
        Ok(())
    }

    pub(super) fn clear_candle_start(&mut self) -> Result<()> {
        if let Err(error) = fs::remove_file(self.dir.join(START))
            && error.kind() != ErrorKind::NotFound
        {
            return Err(error.into());
        }
        self.candle_start = None;
        Ok(())
    }
}

pub(super) fn restore(
    dir: &Path,
    snapshot: &mut Snapshot,
    config: &Subscription,
    now: u64,
) -> Result<()> {
    if config.feed != Feed::Kline {
        ensure!(snapshot.candle_index.is_none(), "Unexpected candle index");
        return Ok(());
    }
    let expected = config.kline_interval.as_deref().unwrap_or("1m");
    let step = candle_ms(expected)?;
    if let Some(index) = &snapshot.candle_index {
        ensure!(
            index.matches_step(step),
            "Unexpected archive candle interval"
        );
        return Ok(());
    }
    // Recovery can fetch only a short tail, but coverage spans *all*
    // retained windows. An absent legacy index cannot mean zero closes.
    let retained = snapshot.end_ms > now.saturating_sub(config.retention_ms());
    // Avoid a file and two syncs per small window. Only cache large scans
    // when the original metadata authenticates a specific gzip member.
    let cache = IndexKey::new(snapshot)
        .filter(|key| retained && (key.rows >= 256 || key.bytes >= 64 * 1024))
        .map(|key| (dir.join(key.start_ms.to_string()).join(INDEX), key));
    if let Some((path, key)) = &cache
        && let Some(index) = load_index(path, *key, step)
    {
        snapshot.candle_index = Some(index);
        return Ok(());
    }
    let member = MemberReader::open(dir, snapshot)?;
    let mut reader = BufReader::new(GzDecoder::new(BufReader::new(member)));
    let mut index = None;
    let mut line = Vec::new();
    let mut count = 0;
    loop {
        line.clear();
        let n = reader
            .by_ref()
            .take(MAX_ROW as u64 + 1)
            .read_until(b'\n', &mut line)?;
        if n == 0 {
            break;
        }
        ensure!(
            n <= MAX_ROW && line.ends_with(b"\n"),
            "Invalid legacy Kline record"
        );
        let row: Observation = serde_json::from_slice(&line)?;
        row.validate(Feed::Kline)?;
        ensure!(
            (snapshot.start_ms..snapshot.end_ms).contains(&row.received_ms),
            "Invalid receipt window"
        );
        if count == 0 {
            CandleIndex::validate_live(&row, expected)?;
            if !retained {
                return Ok(());
            }
        }
        CandleIndex::observe(&mut index, &row)?;
        count += 1;
        if count % 2048 == 0 {
            crate::watchdog::restore_progress();
        }
    }
    ensure!(count == snapshot.rows, "Legacy Kline row count mismatch");
    let mut input = reader.into_inner().into_inner();
    ensure!(
        input.fill_buf()?.is_empty(),
        "Trailing data in legacy Kline member"
    );
    input.into_inner().finish(snapshot)?;
    if let Some((path, key)) = cache
        && let Some(bitmap) = index.as_deref()
        && let Err(error) = save_index(&path, key, bitmap)
    {
        tracing::warn!(%error, start_ms = snapshot.start_ms, "Could not cache legacy Kline index");
    }
    snapshot.candle_index = index;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        model::{IdPolicy, Market, Record, Subscription, candles::LOOKBACK},
        storage::{Store, archive_path},
    };

    fn captured() -> Result<(Subscription, Observation)> {
        let catalog: serde_json::Value =
            serde_json::from_str(include_str!("../../web/schemas.json"))?;
        let example = &catalog["binance"]["futures.kline"]["example"];
        let row: Observation = serde_json::from_str(example["row"].as_str().unwrap())?;
        row.validate(Feed::Kline)?;
        let config = Subscription {
            exchange: "binance".into(),
            market: Market::Futures,
            symbol: example["symbol"].as_str().unwrap().to_owned(),
            feed: Feed::Kline,
            kline_interval: Some("1m".into()),
            interval_minutes: 1,
            retention_hours: 24,
            depth: None,
            update_ms: None,
        };
        Ok((config, row))
    }

    #[test]
    fn a_corrected_clock_reanchors_only_empty_candle_caches() -> Result<()> {
        let (mut cfg, row) = captured()?;
        let at = row.received_ms;
        let step = candle_ms("1m")?;
        let active = at / step * step;
        let record = Record::Observation(row);
        cfg.interval_minutes = 1440;
        cfg.retention_hours = 48;
        let ahead = at + cfg.interval_ms();
        for restart in [false, true] {
            let dir = tempfile::tempdir()?;
            let reopen = |now| Store::open(dir.path(), &cfg, now, IdPolicy::Observation);
            let mut store = reopen(ahead)?;
            store.track_candles(ahead)?;
            let started = if restart {
                drop(store);
                store = reopen(at)?;
                at
            } else {
                ahead
            };
            let corrected = store.prepare_candle_clock(started, at)?.unwrap();
            store.track_candles(corrected)?;
            assert_eq!(store.candle_start, Some(active));
            assert!(store.prepare_candle_clock(started, at)?.is_none());
            assert!(store.append_record(&record)?);
            assert!(store.prepare_candle_clock(started, active - 1).is_err());
            store.shutdown()?;
            drop(store);
            let mut store = reopen(at)?;
            assert_eq!(store.candle_start, Some(active));
            assert_eq!(store.current_rows(), 1);
            store.tick(ahead)?;
            assert!(store.prepare_candle_clock(started, at).is_err());
            assert_eq!(store.snapshots().len(), 1);
            assert_eq!(store.candle_start, Some(active));
        }
        Ok(())
    }

    #[test]
    fn first_expected_opening_survives_an_empty_start_replay_seal_and_clear() -> Result<()> {
        let (cfg, row) = captured()?;
        let at = row.received_ms;
        let step = cfg.interval_ms();
        let active = at / step * step;
        let first = active - step;
        let dir = tempfile::tempdir()?;
        let reopen = |now| Store::open(dir.path(), &cfg, now, IdPolicy::Observation);
        // Start immediately before the first captured response's UTC minute.
        let mut store = reopen(active - 1)?;
        store.track_candles(active - 1)?;
        drop(store);
        let mut store = reopen(at)?;
        assert_eq!(store.candle_start, Some(first));
        store.append_record(&Record::Observation(row))?;
        store.shutdown()?;
        drop(store);

        let mut store = reopen(at)?;
        let index = store.active_candles().unwrap();
        let tracking = store.candle_start.map(|t| (t, cfg.retention_ms()));
        let coverage = index.coverage(at, tracking);
        assert_eq!(coverage.from_open_ms, first);
        assert_eq!(coverage.missing_intervals, 1);
        assert_eq!(
            index
                .coverage(active + step, Some((first, step)))
                .from_open_ms,
            active
        );
        store.tick(active + step)?;
        drop(store);
        let mut store = reopen(active + step)?;
        assert_eq!(store.candle_start, Some(first));
        let index = store.snapshots()[0].candle_index.as_ref().unwrap();
        assert_eq!(index.coverage(active + step, tracking).missing_intervals, 2);
        store.clear(active + step)?;
        assert!(store.candle_start.is_none());
        drop(store);
        assert!(reopen(active + step)?.candle_start.is_none());
        Ok(())
    }

    #[test]
    fn wrong_candle_interval_is_quarantined_even_for_matching_daily_windows() -> Result<()> {
        let (mut cfg, row) = captured()?;
        cfg.interval_minutes = 1440;
        cfg.retention_hours = 48;
        let at = row.received_ms;
        let next = at / cfg.interval_ms() * cfg.interval_ms() + cfg.interval_ms();
        let record = Record::Observation(row);
        let mut other = cfg.clone();
        other.kline_interval = Some("5m".into());
        for compact in [false, true] {
            for legacy in [false, true] {
                let dir = tempfile::tempdir()?;
                let mut store = Store::open(dir.path(), &cfg, at, IdPolicy::Observation)?;
                store.settings.compact = compact;
                store.append_record(&record)?;
                if legacy {
                    store.active.as_mut().unwrap().stats.candle_index = None;
                }
                store.tick(next)?;
                drop(store);
                let restored = Store::open(dir.path(), &other, next, IdPolicy::Observation)?;
                assert!(restored.snapshots().is_empty());
                assert_eq!(restored.integrity.quarantined_windows, 1);
            }
        }
        Ok(())
    }

    #[test]
    fn legacy_closes_stay_visible_beyond_the_live_repair_horizon() -> Result<()> {
        let catalog: serde_json::Value =
            serde_json::from_str(include_str!("../../web/history-schemas.json"))?;
        let example = &catalog["htx.spot.kline.samples"]["example"];
        let row: Observation = serde_json::from_str(example["row"].as_str().unwrap())?;
        let (mut config, _) = captured()?;
        config.exchange = "htx".into();
        config.market = Market::Spot;
        config.symbol = example["symbol"].as_str().unwrap().into();
        let open = row.source_ms.unwrap();
        let step = config.interval_ms();
        let next = (row.received_ms / step + 1) * step;
        let later = next + (LOOKBACK + 2) * step;
        let dir = tempfile::tempdir()?;
        let reopen = |now| Store::open(dir.path(), &config, now, IdPolicy::Observation);
        let mut store = reopen(open)?;
        store.track_candles(open)?;
        store.append_record(&Record::Observation(row))?;
        store.active.as_mut().unwrap().stats.candle_index = None;
        store.tick(next)?;
        drop(store);
        for now in [next, later] {
            let store = reopen(now)?;
            let s = &store.snapshots()[0];
            let index = s.candle_index.as_deref().unwrap();
            let tracking = store.candle_start.map(|t| (t, config.retention_ms()));
            let coverage = index.coverage(now, tracking);
            assert_eq!(coverage.last_finalized_open_ms, Some(open));
            assert_eq!(coverage.missing_intervals, (now - open) / step - 1);
            // Also exercise the cache codec without duplicating real rows
            // just to reach the size threshold for an automatic write.
            let path = dir.path().join(s.start_ms.to_string()).join(INDEX);
            let key = IndexKey::new(s).unwrap();
            save_index(&path, key, index)?;
            let cached = load_index(&path, key, step).unwrap();
            assert_eq!(
                cached.coverage(now, tracking).last_finalized_open_ms,
                Some(open)
            );
            assert!(load_index(&path, key, step * 5).is_none());
            let mut stale = key;
            stale.rows += 1;
            assert!(load_index(&path, stale, step).is_none());
            let mut bytes = fs::read(&path)?;
            bytes[0] ^= 1;
            fs::write(&path, bytes)?;
            assert!(load_index(&path, key, step).is_none());
        }
        Ok(())
    }

    #[test]
    fn legacy_candle_tail_is_indexed_without_rewriting_archives() -> Result<()> {
        let (config, row) = captured()?;
        let at = row.received_ms;
        let next = at / 60_000 * 60_000 + 60_000;
        let record = Record::Observation(row);
        for compact in [false, true] {
            let dir = tempfile::tempdir()?;
            let mut store = Store::open(dir.path(), &config, at, IdPolicy::Observation)?;
            store.settings.compact = compact;
            store.append_record(&record)?;
            // Publish the original metadata layout, before closure indexes.
            store.active.as_mut().unwrap().stats.candle_index = None;
            store.tick(next)?;
            // Even outside the repair horizon the one row we inspect must
            // have been received before the exclusive end of this window.
            let mut older = store.snapshots()[0].clone();
            let beyond = next + (LOOKBACK + 2) * config.interval_ms();
            restore(dir.path(), &mut older, &config, beyond)?;
            assert!(older.candle_index.is_some());
            older.candle_index = None;
            older.end_ms = at;
            assert_eq!(
                restore(dir.path(), &mut older, &config, beyond)
                    .unwrap_err()
                    .to_string(),
                "Invalid receipt window"
            );
            let file = archive_path(dir.path(), &store.snapshots()[0]);
            let before = std::fs::read(&file)?;
            drop(store);
            let restored = Store::open(dir.path(), &config, next, IdPolicy::Observation)?;
            let index = restored.snapshots()[0].candle_index.as_ref().unwrap();
            assert_eq!(index.coverage(next, None).missing_intervals, 1);
            assert_eq!(index.coverage(next, None).from_open_ms, next - 60_000);
            assert_eq!(std::fs::read(file)?, before);
        }
        Ok(())
    }
}
