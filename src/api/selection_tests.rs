use super::*;
use crate::{exchange::recorded_trades, model::IdPolicy, storage::Store};

fn sealed_windows() -> anyhow::Result<Vec<Snapshot>> {
    let dir = tempfile::tempdir()?;
    let config = Subscription {
        exchange: "binance".into(),
        market: Market::Futures,
        symbol: "SOLUSDT".into(),
        feed: Feed::Trades,
        interval_minutes: 1,
        retention_hours: 48,
        depth: None,
        update_ms: None,
    };
    let rows = recorded_trades();
    let mut store = Store::open(
        dir.path(),
        &config,
        rows[0].received_ms,
        IdPolicy::Sequential,
    )?;
    for row in &rows {
        assert!(store.append(row)?);
    }
    store.tick(rows.last().unwrap().received_ms + config.interval_ms())?;
    Ok(store.snapshots().to_vec())
}

#[test]
fn inclusive_source_extrema_overlap_half_open_queries() -> anyhow::Result<()> {
    let mut window = sealed_windows()?.remove(0);
    let first = window.source_min_ms.unwrap();
    let last = window.source_max_ms.unwrap();
    assert!(!window.source_overlap(0, first));
    assert!(window.source_overlap(first, first + 1));
    assert!(window.source_overlap(last, last + 1));
    assert!(!window.source_overlap(last + 1, u64::MAX));

    // With incomplete coverage or old metadata the same filter must keep it.
    window.source_rows = Some(window.rows - 1);
    assert!(window.source_overlap(0, first));
    window.source_rows = None;
    window.source_min_ms = None;
    window.source_max_ms = None;
    assert!(window.source_overlap(last + 1, u64::MAX));
    Ok(())
}

#[test]
fn if_match_requires_an_exact_strong_tag_or_wildcard() -> anyhow::Result<()> {
    let windows = sealed_windows()?;
    let tag = format!("\"{}\"", windows[0].sha256.as_deref().unwrap());
    let other = format!("\"{}\"", windows[1].sha256.as_deref().unwrap());
    let mut headers = axum::http::HeaderMap::new();
    assert!(matches_revision(&headers, None));
    headers.insert(header::IF_MATCH, HeaderValue::from_static("*"));
    assert!(matches_revision(&headers, None));
    headers.insert(header::IF_MATCH, format!("W/{tag}, {other}").parse()?);
    assert!(!matches_revision(&headers, Some(&tag)));
    headers.append(header::IF_MATCH, format!("{other}, {tag}").parse()?);
    assert!(matches_revision(&headers, Some(&tag)));
    assert!(!matches_revision(&headers, None));
    Ok(())
}

#[test]
fn revision_tracks_metadata_without_changing_the_archive_etag() -> anyhow::Result<()> {
    let mut window = sealed_windows()?.remove(0);
    let first = SnapshotInfo::from(window.clone());
    assert_eq!(first.revision, SnapshotInfo::from(window.clone()).revision);
    window.partial = !window.partial;
    let changed = SnapshotInfo::from(window);
    assert_ne!(first.revision, changed.revision);
    assert_eq!(first.snapshot.sha256, changed.snapshot.sha256);
    Ok(())
}
