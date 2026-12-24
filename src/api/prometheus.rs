//! Prometheus text exposition. No sampling thread, per-tick labels or history.
use super::{
    ApiError, App, IntoResponse, Response, State, StatusCode, Value, header, recorder_report,
    render_report,
};
use std::fmt::Write;
use tokio::sync::Semaphore;

static SCRAPES: Semaphore = Semaphore::const_new(1);

fn value(output: &mut String, name: &str, labels: &str, v: &Value) {
    match v {
        Value::Bool(b) => writeln!(output, "tickache_{name}{labels} {}", u8::from(*b)).unwrap(),
        Value::Number(n) => writeln!(output, "tickache_{name}{labels} {n}").unwrap(),
        _ => {} // No observation yet. A measured zero has different semantics.
    }
}

pub(super) async fn scrape(State(app): State<App>) -> Result<Response, ApiError> {
    let permit = SCRAPES.try_acquire().map_err(|_| {
        ApiError::new(
            StatusCode::TOO_MANY_REQUESTS,
            "Metrics collection in progress",
        )
    })?;
    render_report(app, permit, |app, views| {
        encode(&recorder_report(app, views, None))
    })
    .await
}

fn encode(report: &Value) -> Response {
    let mut out = String::with_capacity(4096);
    for (name, field) in [
        ("uptime_milliseconds", "/uptime_ms"),
        ("history_ready", "/history_ready"),
        ("live_burst_reserved_bytes", "/live_burst/reserved_bytes"),
        ("live_burst_limit_bytes", "/live_burst/limit_bytes"),
        ("process_cpu_percent", "/cpu_percent"),
        ("process_memory_bytes", "/memory_bytes"),
        ("disk_free_bytes", "/disk_free_bytes"),
        ("capture_suspended", "/storage_pressure/suspended"),
        (
            "cache_limit_eta_milliseconds",
            "/storage_forecast/cache_limit_eta_ms",
        ),
        (
            "disk_reserve_eta_milliseconds",
            "/storage_forecast/disk_reserve_eta_ms",
        ),
        (
            "shared_socket_queue_used_bytes",
            "/shared_socket_queue/used_bytes",
        ),
        (
            "shared_socket_queue_limit_bytes",
            "/shared_socket_queue/limit_bytes",
        ),
        (
            "shared_socket_queue_rejected_payloads_total",
            "/shared_socket_queue/rejected_payloads",
        ),
        (
            "shared_socket_queue_full_readers_total",
            "/shared_socket_queue/full_readers",
        ),
        ("writer_queue_used_bytes", "/writer_queue/used_bytes"),
        ("writer_queue_limit_bytes", "/writer_queue/limit_bytes"),
        ("writer_queue_waits_total", "/writer_queue/waits"),
        ("receive_p999_milliseconds", "/receive_p999_ms"),
    ] {
        if let Some(sample) = report.pointer(field) {
            value(&mut out, name, "", sample);
        }
    }
    // A stream ID comes from the normalized configuration. Never export
    // upstream messages, user input, tokens, timestamps or cursors as labels.
    let streams = report["subscriptions"]
        .as_array()
        .expect("status subscriptions");
    let labels: Vec<_> = streams
        .iter()
        .map(|s| format!("{{stream={}}}", s["id"]))
        .collect();
    for (name, field) in [
        ("stream_ready", "/freshness/ready"),
        ("stream_suspended", "/suspended"),
        (
            "stream_watchdog_reconnects_total",
            "/freshness/watchdog_reconnects",
        ),
        ("stream_live_short_span", "/live_delivery/short_span"),
        (
            "stream_live_burst_denials_total",
            "/live_delivery/burst_denials",
        ),
        (
            "stream_live_trimmed_events_total",
            "/live_delivery/trimmed_events",
        ),
        (
            "stream_admitted_short_span",
            "/admitted_delivery/short_span",
        ),
        (
            "stream_admitted_burst_denials_total",
            "/admitted_delivery/burst_denials",
        ),
        (
            "stream_admitted_trimmed_events_total",
            "/admitted_delivery/trimmed_events",
        ),
        (
            "stream_receipt_age_milliseconds",
            "/freshness/receive_age_ms",
        ),
        ("stream_source_age_milliseconds", "/freshness/source_age_ms"),
        ("stream_received_total", "/received"),
        ("stream_clock_skew", "/quality/clock_skew"),
        (
            "stream_clock_skew_rows_total",
            "/quality/clock_skew_rows_total",
        ),
        ("stream_gaps", "/gaps"),
        ("stream_pending_checks", "/pending_checks"),
        (
            "stream_quarantined_windows",
            "/integrity/quarantined_windows",
        ),
        (
            "stream_quarantined_journals",
            "/integrity/quarantined_journals",
        ),
        (
            "stream_verified_windows_total",
            "/integrity/verified_windows",
        ),
        ("stream_verified_bytes_total", "/integrity/verified_bytes"),
        ("stream_check_errors_total", "/integrity/check_errors"),
        ("stream_pending_revisions", "/integrity/pending_revisions"),
        ("stream_deferred_revisions", "/integrity/deferred_revisions"),
        (
            "stream_book_reserve_refills_total",
            "/book_sync/reserve_refills",
        ),
        (
            "stream_book_sequence_gaps_total",
            "/book_sync/sequence_gaps",
        ),
        ("stream_book_resyncs_total", "/book_sync/resync_count"),
        (
            "stream_book_checksum_errors_total",
            "/book_sync/checksum_errors",
        ),
        ("stream_reconnects_total", "/reconnects"),
        ("stream_late_rows_total", "/late_rows"),
        ("stream_queue_depth", "/queue_depth"),
        ("stream_queue_capacity", "/queue_capacity"),
        (
            "stream_timer_promotions_total",
            "/queue_activity/timer_promotions",
        ),
        (
            "stream_queue_recent_peak_rows",
            "/queue_activity/recent_peak_rows",
        ),
        (
            "stream_queue_oldest_milliseconds",
            "/queue_activity/oldest_ms",
        ),
        (
            "stream_queue_recent_max_wait_milliseconds",
            "/queue_activity/recent_max_wait_ms",
        ),
        (
            "stream_queue_high_milliseconds_total",
            "/queue_activity/high_total_ms",
        ),
        ("stream_shared_frames_total", "/timing/shared_frames"),
        ("stream_append_samples_total", "/timing/append_samples"),
        (
            "stream_barrier_append_samples_total",
            "/timing/barrier_append_samples",
        ),
        ("stream_input_p999_milliseconds", "/timing/input_p999_ms"),
        (
            "stream_normalize_p999_milliseconds",
            "/timing/normalize_p999_ms",
        ),
        (
            "stream_shared_dispatch_p999_milliseconds",
            "/timing/shared_dispatch_p999_ms",
        ),
        (
            "stream_barrier_append_p999_milliseconds",
            "/timing/barrier_append_p999_ms",
        ),
        (
            "stream_live_retained_events",
            "/live_delivery/retained_events",
        ),
        (
            "stream_live_retained_bytes",
            "/live_delivery/retained_bytes",
        ),
        (
            "stream_live_retained_milliseconds",
            "/live_delivery/retained_ms",
        ),
        ("stream_live_limit_events", "/live_delivery/limit_events"),
        ("stream_live_limit_bytes", "/live_delivery/limit_bytes"),
        (
            "stream_live_evicted_events_total",
            "/live_delivery/evicted_events",
        ),
        (
            "stream_live_evicted_by_bytes_total",
            "/live_delivery/evicted_by_bytes",
        ),
        (
            "stream_live_expired_cursors_total",
            "/live_delivery/expired_cursors",
        ),
        (
            "stream_admitted_retained_events",
            "/admitted_delivery/retained_events",
        ),
        (
            "stream_admitted_retained_bytes",
            "/admitted_delivery/retained_bytes",
        ),
        (
            "stream_admitted_retained_milliseconds",
            "/admitted_delivery/retained_ms",
        ),
        (
            "stream_admitted_limit_events",
            "/admitted_delivery/limit_events",
        ),
        (
            "stream_admitted_limit_bytes",
            "/admitted_delivery/limit_bytes",
        ),
        (
            "stream_admitted_evicted_events_total",
            "/admitted_delivery/evicted_events",
        ),
        (
            "stream_admitted_evicted_by_bytes_total",
            "/admitted_delivery/evicted_by_bytes",
        ),
        (
            "stream_admitted_expired_cursors_total",
            "/admitted_delivery/expired_cursors",
        ),
        ("stream_cache_bytes", "/cache_bytes"),
        ("stream_receive_p999_milliseconds", "/receive_p999_ms"),
        (
            "stream_receive_outlier_rows_total",
            "/timing/receive_outliers/rows_total",
        ),
        (
            "stream_receive_worst_outlier_milliseconds",
            "/timing/receive_outliers/worst/total_ms",
        ),
        (
            "stream_prepare_p999_milliseconds",
            "/timing/prepare_p999_ms",
        ),
        (
            "stream_admission_p999_milliseconds",
            "/timing/admission_p999_ms",
        ),
        ("stream_queue_p999_milliseconds", "/timing/queue_p999_ms"),
        ("stream_append_p999_milliseconds", "/timing/append_p999_ms"),
        ("stream_sync_samples_total", "/timing/sync_samples"),
        ("stream_live_samples_total", "/timing/live_samples"),
        ("stream_admitted_samples_total", "/timing/admitted_samples"),
        ("stream_admitted_readers", "/admitted_delivery/readers"),
        (
            "stream_admitted_pending_events",
            "/admitted_delivery/max_pending_events",
        ),
        (
            "stream_admitted_lag_resets_total",
            "/admitted_delivery/lag_resets",
        ),
        (
            "stream_disk_permit_p999_milliseconds",
            "/timing/disk_permit_p999_ms",
        ),
        (
            "stream_disk_dispatch_p999_milliseconds",
            "/timing/disk_dispatch_p999_ms",
        ),
        (
            "stream_disk_work_p999_milliseconds",
            "/timing/disk_work_p999_ms",
        ),
        (
            "stream_disk_encode_p999_milliseconds",
            "/timing/disk_encode_p999_ms",
        ),
        (
            "stream_disk_write_p999_milliseconds",
            "/timing/disk_write_p999_ms",
        ),
        (
            "stream_disk_sync_p999_milliseconds",
            "/timing/disk_sync_p999_ms",
        ),
        (
            "stream_disk_encode_samples_total",
            "/timing/disk_encode_samples",
        ),
        (
            "stream_disk_write_samples_total",
            "/timing/disk_write_samples",
        ),
        (
            "stream_disk_sync_samples_total",
            "/timing/disk_sync_samples",
        ),
        (
            "stream_disk_wait_samples_total",
            "/timing/disk_wait_samples",
        ),
        (
            "stream_disk_wait_p999_milliseconds",
            "/timing/disk_wait_p999_ms",
        ),
        (
            "stream_seal_sync_milliseconds",
            "/storage/last_seal_sync_ms",
        ),
        ("stream_seal_samples_total", "/timing/seal_samples"),
        ("stream_seal_p999_milliseconds", "/timing/seal_p999_ms"),
        (
            "stream_receive_to_admitted_p999_milliseconds",
            "/timing/receive_to_admitted_p999_ms",
        ),
        (
            "stream_receive_to_append_p999_milliseconds",
            "/timing/receive_to_append_p999_ms",
        ),
        (
            "stream_receive_to_live_p999_milliseconds",
            "/timing/receive_to_live_p999_ms",
        ),
        (
            "stream_oldest_to_sync_p999_milliseconds",
            "/timing/oldest_to_sync_p999_ms",
        ),
        ("stream_live_readers", "/live_delivery/readers"),
        (
            "stream_live_pending_events",
            "/live_delivery/max_pending_events",
        ),
        ("stream_live_lag_resets_total", "/live_delivery/lag_resets"),
        (
            "stream_publication_lag_milliseconds",
            "/storage/last_publication_lag_ms",
        ),
        (
            "stream_missing_candles",
            "/kline_coverage/missing_intervals",
        ),
        (
            "stream_pending_candles",
            "/kline_coverage/pending_intervals",
        ),
        (
            "stream_overdue_candles",
            "/kline_coverage/overdue_intervals",
        ),
    ] {
        for (stream, label) in streams.iter().zip(&labels) {
            if let Some(sample) = stream.pointer(field) {
                value(&mut out, name, label, sample);
            }
        }
    }
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        out,
    )
        .into_response()
}
