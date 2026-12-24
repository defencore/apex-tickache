# Observing a recorder for 24–72 hours

Use [soak.py](../deploy/soak.py) on the target VPS while real subscriptions and downstream readers are running. It calls only `GET /api/v1/status` and `GET /api/v1/readiness`. It leaves the workload and recorder settings unchanged. Run it under the user that can read the [reader token](../README.md#read-only-access). Linux and macOS require only Python 3.9+ and the standard library.

## Choose the workload

Use the [short capacity test](performance.md#test-a-release-build) to try settings in an isolated process. For the longer run, keep the recorder on its intended exchange mix, book depths, retention and UTC window sizes. Include normal live readers and concurrent downloads. Schedule enough time to observe several simultaneous window closures and at least one retention cycle.

For small VPS comparisons, repeat the same workload on 1 vCPU with 512 MiB, 1 vCPU with 1 GiB and 2 vCPUs with 2 GiB if available. Record CPU throttling, peak memory including the History worker, free disk space and per-stream latency for each run. Use measured results to set per-host limits.

Keep the same subscriptions active throughout a run. Both scripts save the first active set as `expected_stream_ids`, excluding paused streams. Each poll compares IDs from status and readiness. Inspect `workload_changed_polls` and `first_workload_change` for missing or unexpected IDs. A later recovery leaves the mismatch on record. Start a new run after changing the workload.

Record the build and writer thread count alongside the report. Check `subscriptions[].storage` in `GET /api/v1/status` for `journal_codec`, `journal_format`, `journal_sync_ms`, `compact_snapshots` and `adaptive_batching`. The monitor records the batch target in bytes. It omits these configuration fields. The supplied Linux unit selects indexed gzip (ATJ3), compact snapshots and a pool of two writer threads. A resumed window can still use an older journal format until rotation.

### Include History in a mixed workload

Measure a live-only interval first. Then [queue a sequential archive export](../README.md#queue-historical-exports) while the same streams run, followed by a second export that extends the first interval by one complete period. Keep the first result ready. Compare the two jobs' network input, reused periods and completion times. Follow the [export comparison procedure](performance.md#history-exports-during-live-recording) to separate network input from reused output.

Record the job times and `GET /api/v1/history/jobs` limits separately. The soak monitor does not poll this endpoint. Watch `pressure`, `effective_cpu_percent`, `effective_download_bps`, `output_bps` and `used_bytes` alongside live admission delay, publication and disk space. If pressure becomes critical, check `pressure_age_ms` for stale measurements. If deleting an export does not release space, check `pending_removals` and active downloads. With a separate worker, also sample the [worker cgroup](history-limits.md) on Linux. Recorder process memory alone excludes that worker.

## Run

From the repository root, use a private output directory outside the cache. Keep the terminal session alive for the selected duration. Adjust the token path for your deployment. With a local development recorder the default reader path is `data/reader-token`.

```sh
umask 077
RUN=$(mktemp -d "$HOME/tickache-soak.XXXXXXXX")
echo "$RUN/summary.json"
python3 deploy/soak.py \
  --token-file /var/lib/apex-tickache/reader-token \
  --output "$RUN/summary.json" \
  --duration-seconds 86400 --interval-seconds 30
```

For 72 hours set `--duration-seconds 259200`. First try `--duration-seconds 7 --interval-seconds 2` in a fresh directory to check access. Each run requires a new output file. The default origin is `http://127.0.0.1:8787`. For a remote recorder use `--api https://your-api-host` with a trusted certificate. Plain HTTP is restricted to loopback. The monitor ignores proxy settings and never follows redirects.

The token must be a private regular file (mode 0400 or 0600). The script rereads it at each poll. Keep credentials out of arguments and shell history. The output contains subscription IDs and numeric summaries. It excludes the token, API bodies, error text and market records. A mode 0600 JSON file is atomically replaced after each poll. The monitor keeps summaries for the first 128 distinct stream IDs. It limits ordinary responses to 2 MiB and status requests with histograms to 8 MiB. Histogram bins stay in memory during the run.

## Latency checks

Both scripts report receive p99.9 per stream and group the results by exchange. Add `--strict` to make latency failures return exit status 1 after saving the report. The default limit is **below 2 ms for every eligible stream**. The overall service percentile can hide slow streams.

Both scripts apply [stream integrity checks](#stream-integrity) in strict mode. For the long-running monitor, `--strict` also requires a nonempty, stable set of active IDs, uninterrupted readiness, no storage suspension and no detected recorder restart. The capacity test always fails on an active ID change. Both scripts also flag a change of `config_version` for a stable ID, or a `received` counter that decreases or disappears. Check `first_workload_change.reconfigured` and `first_workload_change.counter_resets`. Inspect the final top-level `passed` and `failures` alongside `complete` in the soak report. A completed run can fail even with good latency.

```sh
python3 deploy/soak.py \
  --token-file /var/lib/apex-tickache/reader-token \
  --output "$RUN/latency.json" --duration-seconds 86400 --interval-seconds 30 \
  --strict --receive-window 5m --p999-ms 2 --min-samples 1000
```

| Option | Behavior |
| --- | --- |
| `--receive-window total` | On an existing recorder, measure only samples received since the first poll. The capacity test starts a new process and includes its startup. Both check the growing measurement interval at every active poll. |
| `--receive-window 1m`, `5m` or `15m` | Inspect rolling histograms at each poll. Both tools default to `1m`. The soak monitor requires an increase in received samples since the previous poll and enough new rows since the baseline to account for the entire rolling histogram. Use at least two polls and allow the selected window to fill. Older servers without histogram export can still use the rolling windows they expose. |
| `--p999-ms 2` | Set the exclusive limit for every stream. A reading equal to the limit fails. |
| `--exchange-p999-ms okx=1.8` | Override the default for every stream on one exchange. Use the exchange prefix from the stream ID. Repeat for additional exchanges. |
| `--stream-p999-ms binance-futures-BTCUSDT-agg_trades=1.5` | Override the exchange and default limits for an exact stream ID. Repeat for additional streams. |
| `--min-samples 1000` | Require at least this many samples in the same histogram as the p99.9 reading. Smaller samples are reported as insufficient. A stream qualifies when at least one reading qualifies. |
| `--insufficient fail` or `warn` | Strict mode defaults to failing if any active stream has no qualifying reading. Use `warn` to report sparse streams separately. A latency run with no qualifying streams, an unmatched override or untracked streams still fails. Explicit per-ID policies below are evaluated separately. Paused streams are skipped. |
| `--stream-freshness-ms okx-futures-BTCUSDT-open_interest=15000` | Optionally check freshness at every poll for one exact ID. Repeat for other streams. Choose the bound from the expected publication cadence and acceptable delay. |
| `--freshness-only okx-futures-BTCUSDT-open_interest=15000` | Replace the percentile requirement for this ID with the freshness and progress requirement. A stalled counter, missing stream, clock skew or stale observation fails the check. Other streams retain their sample requirements. |
| `--availability-only binance-futures-BTCUSDT-liquidations` | Only for liquidation streams. Require at least two polls, a live and ready stream at every poll, no reset and no reported clock skew. Quiet periods need no events. |

These two exceptions must use distinct IDs, with no overlapping per-stream freshness or percentile flags. A run containing only explicit exceptions can pass their checks without measuring a percentile. Each exchange reports `freshness_only` and `availability_only` separately from latency passes. Review `latency.freshness` for outcomes.

Read `latency.streams[ID]` for the applied limit, largest eligible p99.9 and number of eligible readings. Any eligible breach remains visible through the end of the run. The counts and `worst_p999_ms` in `latency.exchanges` summarize individual results. They never average percentiles. `latency.admission_passed` tracks the percentile policy. `latency.passed` also includes the explicit exceptions. Additional age requirements set with `--stream-freshness-ms` are evaluated in `latency.freshness_passed`. Inspect readiness, coverage and delivery separately.

### Measure an existing recorder

Use `--receive-window total` when a rolling window cannot hold enough samples. A stream publishing every ten seconds needs roughly 2 hours and 47 minutes to accumulate 1,000 new events. Allow additional time for polling and quiet periods.

The monitor requests `GET /api/v1/status?receive_histogram=true`. At the root and on each subscription, `receive_histogram.bins` lists nonempty buckets in increasing order. Each pair holds an inclusive upper bound in milliseconds and a count for that bucket alone. On each poll, the monitor subtracts the first counts by upper bound. It discards the highest `floor(new_samples / 1000)` measurements and reports the next bucket ceiling as p99.9. Subtracting two percentile values would give an incorrect result.

Check `latency.streams[ID].new_samples`, `last_p999_ms` and `peak_p999_ms`. Only the peak requires the minimum sample count. The process summary uses `service.measured_samples` and `service.measured_receive_p999_ms`. The existing `receive_p999_ms` summaries remain cumulative for the recorder or stream lifetime.

Changing the histogram epoch or decreasing any bucket count resets that baseline and fails strict checks. Review `latency.histogram_reset_streams` and `latency.service_histogram_resets`. A missing or inconsistent histogram stops a total run with `histogram_error`. Use a supported rolling window on older recorders.

### Stream integrity

In a strict soak, a `stream integrity` failure points to `streams[ID].integrity.issues`. In a capacity report, look under `integrity_issues[ID]`. Both scripts retain evidence from active streams across polls. Paused streams are excluded.

| Observation | Strict acceptance rule |
| --- | --- |
| `gaps`, `missing_intervals` | Any observed trade gap or overdue Kline interval fails the run. The report keeps the peak after repair or expiry. A close pending for less than 30 seconds only increments `pending_candle_polls`. Older recorders without the breakdown use the full missing count. |
| `pending_checks` | Trade continuity checks may finish during the run. Any remaining at the last observation fail the check. |
| `reconciliation_partial_polls`, `reconciliation_unrecoverable_polls` | Any observed partial or unrecoverable trade check fails strict mode, including a retained result at the first poll. The report counts affected polls, even if the window later expires. Verified and recovered results alone do not fail the check. |
| `late_rows`, `sequence_gaps`, `checksum_errors` | Fail on an increase in late rows, L2 sequence gaps or L2 checksum errors. |
| `quarantined_windows`, `quarantined_journals`, `check_errors` | Fail on an increase in quarantines or archive verification errors, including I/O failures. |
| `lag_resets`, `admitted_lag_resets` | Fail if a written or provisional reader experiences a new lag reset. |
| `suspended_polls` | Any observed stream suspension fails the run, even if the recorder remains available. |

The soak monitor uses each counter's first available reading as the baseline. A capacity run starts a fresh process and counts from zero. Subsequent increases are added once. A lower value becomes the new baseline. Missing optional counters on older recorders cannot establish a clean result for those signals. Polls can miss incidents between readings.

Background archive verification has a separate backlog. Inspect `pending_revisions`, `deferred_revisions`, `verified_bytes`, `verified_windows` and `last_verified_at_ms` for progress. A nonempty verification backlog alone does not fail strict mode.

### Low-frequency streams

A feed updating every ten seconds provides about 90 observations in a 15-minute histogram, even during a 24-hour run. Keep the sample floor for admission latency. Use `--strict --freshness-only okx-futures-BTCUSDT-open_interest=15000` for that one stream. Alternatively, `--insufficient warn` relaxes the sample requirement across the workload. Check the list of unqualified IDs before accepting the result.

`latency.freshness[ID]` reports peak age at sampled polls, missing and failed polls, counter resets and polls with progress. Each selected stream must be present, active and ready at every poll. For both age policies, receipt and exchange source ages must be known and below the limit, with the Kline exception described below. The liquidation availability policy skips age and progress requirements. Clock skew reported by the quality check fails the poll. The report counts `clock_skew_polls`, `stale_polls`, `unready_polls` and `invalid_polls` separately. Several reasons can apply to the same poll. For age checks the progress counter must increase at least once and never decrease. Most feeds use the received count. Kline checks only the age of the latest successful current-candle poll and uses `quality.last_poll_ms` for progress. Unchanged candles can have no new rows. Check `kline_coverage` separately for missing closes.

Use at least two polls and sample faster than the desired age threshold. Brief stalls between polls may be missed. In strict mode both `latency.freshness_passed` and `latency.passed` must hold. With no freshness options, the former is true. Passing `--stream-freshness-ms` leaves an under-sampled p99.9 marked `insufficient`. Only explicitly named exceptions replace a latency requirement.

### Diagnose a capacity run

For Binance L2, compare `reserve_refills` with `sequence_gaps`, `resync_count` and `checksum_errors`. A refill extends hidden price levels at a verified live update ID. It preserves the current book. A resynchronization replaces the book and can leave an interval with unknown changes. Inspect the corresponding partial windows before using them for historical analysis.

The [capacity test](../deploy/capacity.py) prints streams that breached their limits, ordered by the largest eligible receive p99.9. In `latency.diagnostics`, compare `breaches` with `eligible_streams` and `total_streams`. The separate `sparse_crossings` list identifies streams that reached the limit only when their sample count was too low. A stream can pass on eligible readings and still appear in this list.

Each breach row shows the selected receive window and limit beside cumulative p99.9 values for preparation, admission wait, writer queue wait, append and receipt through append. Only preparation and admission happen before the record enters the writer queue. Use `latency.diagnostics.stage_peaks` to locate the largest cumulative reading per stage across all measured streams. The report identifies one stream at that value, the number tied and the sample count for that stream when available. A null count means the recorder exports no separate count for the stage. For example, three sealing samples show only the largest observed bucket at p99.9.

Different stages can peak on different records. For a breach, the script also prints the slowest single receive since stream startup when available. Find its [individual stages](performance.md#investigate-a-slow-admission) in `streams[ID].timing.receive_outliers.worst`. The recorder's 2 ms diagnostic threshold stays fixed when you override the script's acceptance limit. In a soak report, compare `streams[ID].receive_outlier_rows_total.first` and `.last` before attributing `worst_receive_outlier` or `latest_receive_outlier` to the run. Check `received_ms` because an existing recorder can retain earlier samples.

For queue pressure between rotations, inspect `streams[ID].queue_polls`. It records the largest sampled depth, the count of nonempty polls and the current and longest runs of consecutive nonempty polls. The two-second polls can miss a burst entirely. Use `queue_polls.recent_peak_rows` and `queue_polls.recent_max_wait_ms` for the largest recent readings seen during the run, and `queue_polls.high_total_ms` for cumulative time above or at 75% row capacity. The recorder keeps the current one-second bucket and two previous buckets. `storage.peak_queue_depth` includes control commands. A large `queue_p999_ms` delays written delivery even when local admission remains fast.

On a single slow row, `shared_dispatch_ms` or `inflate_ms` and the remaining `decode_ms` break down `input_ms` when the route provides these timings. Do not add them to the input total.

For a slow `prepare_p999_ms`, compare `input_p999_ms` and `normalize_p999_ms`. Shared socket or ticker feeds also expose `shared_dispatch_p999_ms`, which overlaps input. Check `barrier_append_p999_ms` and its sample count separately from ordinary appends. Older reports included new-window setup in ordinary append time.

When several streams rotate together, inspect `timing.disk_wait_p999_ms` on shared writers. It includes time waiting for a slot and for the blocking thread to start. For a single completed rotation, compare `storage.last_seal_sync_ms` with `storage.last_seal_ms` on that stream. The former measures the file and directory sync calls inside the latter. Their separate maxima may refer to different rotations.

Use `timing.disk_rotations.worst` for the slowest measured rotation on a shared writer. Its permit wait, dispatch delay, work and sync durations come from the same operation. Sync is part of work. Compare it with `latest` and check `timing.disk_rotations.borrowed` to see how often rotations used idle written-reader slots. See [rotation diagnostics](performance.md#diagnose-simultaneous-window-rotations) for the controlled replay procedure.

The two scripts also report `disk_permit_p999_ms` for slot contention, `disk_dispatch_p999_ms` for scheduling and `disk_work_p999_ms` for work after dispatch. All three use `disk_wait_samples`. Inspect `disk_encode_p999_ms`, `disk_write_p999_ms` and `disk_sync_p999_ms` with their respective sample counts. These measurements cover different subsets of work. Adding percentiles would misrepresent the overall delay.

### Measure the local consumer

The capacity test runs four Binance readers on the recorder host. It timestamps each complete NDJSON line before JSON decoding and subtracts the record's `received_ms`. This includes queueing, server processing, loopback transfer and reader scheduling. Exchange transit before server receipt and application work after reading the line are outside this measurement. Run once with the default `--delivery written` and again with `--delivery admitted` to measure provisional delivery. Use a different report filename for every run.

```sh
python3 deploy/capacity.py target/release/apex-tickache "$RUN/admitted.json" \
  --streams 32 --seconds 130 --writers 2 --codec gzip --delivery admitted \
  --strict --insufficient warn --client-p999-ms 25
```

`--client-p999-ms` optionally applies a separate exclusive bound to every measured reader. The example uses 25 ms. Choose a deadline for the consumer. The same sample policy applies and at least one reader must qualify. In strict mode a failed client check also exits 1. Inspect `client_passed` when a limit is set and `readers[].client_check` for each result.

Test base replay limits with `--live-buffer-events` (16 to 4,096) and `--live-buffer-bytes` (262,144 to 1,048,576) per stream and delivery mode. The test clears inherited recorder settings before launching its private process. Omitted options use the recorder defaults. With the default burst budget of zero, each base limit is also a hard limit.

To test borrowing during traffic bursts, repeat the same workload with a fresh report path and add `--live-burst-bytes 1048576`. This sets `TICKACHE_LIVE_BURST_BYTES` for the temporary recorder. The shared pool accepts 0 to 67,108,864 bytes in 262,144-byte steps. The script checks that the recorder applied any requested base limits and pool size. Both delivery modes draw from the same pool.

Use `--live-target-ms 1000` to request one second of replay. The test checks the configured target on the recorder. Values range from 0 to 60,000 ms. Zero disables expansion and short-span warnings. The default target is 250 ms with no burst budget and 1,000 ms with a positive budget. Memory and event limits still apply. Check measured spans and reader resets before relying on any reconnect interval.

In the capacity report, `live_burst`, `history_ready` and `storage_forecast` describe the final status after archive downloads. Compare `service.live_burst_reserved_bytes.max` with `service.live_burst_limit_bytes.last` to see how much of the pool was reserved at the busiest scheduled poll. A grant reserves capacity even before a buffer fills it. Actual memory consumption also includes base buffers and allocation overhead.

For each reader, compare `short_span_polls` with `span_polls`. These count short spans and total observations while the reader was connected and the recorder reported the flag. A short span means a buffer that has hit capacity holds less than its target duration. Inspect `streams[ID].live_delivery` or `streams[ID].admitted_delivery` for `target_ms`, the final `short_span` flag, base and effective limits, denied grants (`burst_denials`) and surplus events removed as the buffer shrank (`trimmed_events`). A short span or a denied grant alone does not indicate data loss.

`readers[].min_sampled_span_after_eviction_ms` is the smallest buffered publication span sampled while the reader was connected after the first capacity eviction. It stays null when no such sample exists. Bursts between two-second polls can shorten the actual span further. For a small span, compare `evicted_by_bytes` to `evicted_events` before increasing either limit. Capacity evictions are normal. Check `lag_resets` to see whether an active reader fell behind.

Client times use the host wall clock with 1 ms resolution. Negative deltas are excluded, counted and invalidate an enabled client check. Forward clock steps can inflate the figures. The bounded histogram caps observations at 60,000 ms. Read `clipped_samples` and `receive_to_client_max_ms` alongside `receive_to_client_p99_ms` and `receive_to_client_p999_ms`. The recorder's internal latency measurements use a monotonic clock.

Each capacity poll records the unready streams and their reasons in `timeline[].unready` alongside `storage_suspended`. A book sequence gap, checksum error or interrupted live reader fails the capacity run even if the stream recovers between polls. Inspect `streams[ID].book_sync` and `readers[].interruptions` for details. One disconnect can trigger multiple counters.

Use `timeline[].stream_errors` to inspect recent recorder errors during a retry. The test replaces endpoint URLs and keeps at most 384 characters per error. Status and readiness are sampled separately, so a fast reconnect can fall between observations. A later successful run cannot establish continuity during an earlier outage.

The report lists incomplete sealed windows in `partial_windows_after_ready` by stream and UTC start time. A partial window that started at or after the observation start fails the capacity check even if no poll saw the interruption. The first, already open window can be partial because the recorder started inside it. A quiet interval with no file does not appear in this list. Use the continuity endpoint to check time coverage for trades.

The capacity report also lists `stale_book_windows_after_ready`. In strict mode, any measured book, L2 or best quote window starting at or after the observation start with nonzero `book_freshness.stale_ms` or `idle_ms` fails the check. Inspect the [recorded intervals](../README.md#snapshot-contract-for-consumers) even when the window is complete. A warning can start at the window boundary if the last update in the preceding file was already stale or idle. Each file counts only its portion. Earlier recorders can omit this metadata.

## Evaluate the result

Read the JSON during the run or when it finishes. Numeric measurements show `first`, `last`, `min` and `max`. Missing measurements remain absent. Times use milliseconds unless a field explicitly says seconds.

### Coverage and freshness

| Check | Interpretation |
| --- | --- |
| Completeness | Require `complete`, `successful_polls == expected_polls`, zero `untracked_stream_samples` and the intended active streams. Check for progress using `quality.last_poll_ms` for Kline and `received` for other active feeds. A quiet or empty workload cannot establish capacity. |
| Readiness | Check `not_ready`, per-stream `quality_counts` and `watchdog_reconnects`. HTTP 503 counts as a valid unready observation. HTTP 404 from older recorders increments `readiness_unsupported`. Either fails a strict run. |
| Restarts | Check `instance_changes` and `uptime_drops`. A restart can affect both counters. Do not add them. Once a recorder supplies `instance_id`, a missing value increments `missing_instance_polls`. A nonzero value in any of the three counters fails strict mode. Legacy servers without an instance ID rely on falling uptime, which can miss a short restart. |
| History availability | Both scripts count `history_ready_polls` and `history_not_ready_polls` independently of live readiness when `history_ready` is available. Each counter appears at its first observation. Older recorders may report neither. |
| Storage headroom | Compare `service.cache_limit_eta_ms.min` and `service.disk_reserve_eta_ms.min` to your planned run duration. Both tools summarize available forecasts. An absent estimate gives no assurance that storage will suffice. |
| Data freshness | Use `source_window_p95_ms` for age at receipt. Compare `source_age_ms` and `receive_age_ms` for the latest event. Clock skew, quiet markets, sparse liquidation events and missing exchange timestamps can affect interpretation. |
| Continuity | Review `gaps`, `recovered`, late rows, quarantines, reconnects and L2 sequence gaps, resyncs and checksum errors. Compare maxima with the first and last values. Repair, expiry and restarts can reduce counters. Check affected archives independently when continuity matters. |

Readiness and clock quality answer different questions. A current stream can be ready and still report `quality.assessment=clock_skew`. Readiness rejects a latest receipt or source timestamp more than one second ahead of the server. The quality check also catches negative differences between source, publication and receipt, including backward receipt times. See [live delay](../README.md#interpreting-live-delay) for the recorder fields.

The soak report records `new_clock_skew_rows` per stream from increases in the cumulative counter after the first sample. Both scripts also report this under `latency.freshness[ID]` for streams selected by `--stream-freshness-ms`, `--freshness-only` or `--availability-only`. One row can affect several `clock_skew_polls`. A counter drop increments `clock_skew_counter_resets` and starts a new baseline. Inspect `last_clock_skew_ms` and the signed timing minima to understand the discrepancy.

### Latency and capacity

Use `service` for process totals and `streams[ID]` for each subscription. A busy feed can hide a slow stream in the overall percentile.

| Check | What to inspect |
| --- | --- |
| Local admission | Compare each stream's `latency.streams[ID].peak_p999_ms` against its limit. Consult `service.measured_receive_p999_ms` in total mode and `local_window_p999_ms` for recent activity. Check `window_samples` for each rolling percentile. Below 1,000 samples, p99.9 equals the largest observation. |
| Writer backlog | Compare `peak_queue_depth.max` with `queue_capacity` on the same stream. Check `queue_depth` for a backlog that persists after rotation. |
| Replay capacity | Inspect `live_retained_ms` or `admitted_retained_ms` alongside buffered bytes, evictions and expired cursor attempts. A larger buffer costs memory on each active stream and delivery mode. |
| Shared burst budget | Compare `service.live_burst_reserved_bytes.max` with `service.live_burst_limit_bytes.last`. Under each stream, check `live_short_span_polls` against `live_span_polls`, `live_target_ms`, `live_burst_denials` and `live_trimmed_events`. Compare `live_base_events` and `live_base_bytes` with `live_limit_events.max` and `live_limit_bytes.max`. Use the `admitted_` prefix for provisional delivery. Short bursts between polls can go unseen. |
| Writer budget | Compare `service.writer_queue_used_bytes.max` with `service.writer_queue_limit_bytes.last`. Growth in `service.writer_queue_waits` means admissions waited for the byte budget. |
| Processing stages | Use `prepare_p999_ms`, `admission_p999_ms`, `queue_p999_ms` and `append_p999_ms` to locate slow stages. Read `receive_to_append_p999_ms` directly. Adding stage percentiles does not give the combined percentile. |
| Rolling windows | `receive_windows` includes `samples`, `p99_ms` and `p999_ms` summaries for 1, 5 and 15 minutes. Use `latency.streams` to apply the minimum sample count at the same poll. |
| Live delivery | Inspect `live_readers`, `max_pending_events`, `lag_resets` and `receive_to_live_p999_ms` for normal delivery. For provisional events inspect `admitted_readers`, `admitted_max_pending_events`, `admitted_lag_resets` and `receive_to_admitted_p999_ms`. Both end at the server buffer. Check `live_samples` and `admitted_samples` before interpreting percentiles. |
| Disk scheduling | Check `disk_wait_p999_ms` and `disk_wait_samples` on shared writers. Use `last_seal_sync_ms` and `peak_seal_sync_ms` to identify slow file and directory sync calls during publication. |
| Durability | Compare `oldest_to_sync_p999_ms` with the configured sync target and `sync_samples`. Each sample represents the oldest pending timed receipt at one completed sync. |
| Book quality | Review `consecutive_book_anomalies.max` and `persistent_book_anomaly_polls`. The latter counts polls where the book failed readiness for this reason. A Kline assessment of `receipt_only` reflects local poll freshness. |
| Batch size | `batch_bytes.min` and `batch_bytes.max` show sampled targets. Adaptive writers choose 8–64 KiB based on recent input. A constant target is possible on quiet streams. Compare with `write_bytes_per_second` and queue depth. |
| Publication | Compare `peak_publication_lag_ms.max` with your downstream deadline. It includes scheduling, backlog and final sync. Check `seal_samples`, `seal_p999_ms` and `peak_seal_ms.max` to distinguish archive sealing from appending records. Peaks can occur in different windows. Missing values can mean no eligible window has closed. |
| Memory and CPU | Compare `memory_bytes` and `cpu_percent` with host load and the recorder's resource limits. Sampling can miss short spikes. |
| Retention forecast | Compare `service.forecast_sampled_streams.last` with `service.forecast_enabled_streams.last` before using `service.projected_cache_bytes.last`. Per-stream `forecast_windows` and `projected_archive_bytes` explain the estimate. The top-level counters `forecast_cache_limit_exceeded` and `forecast_disk_reserve_at_risk` appear on the first warning and count affected polls. See [cache sizing](../README.md#estimate-cache-size). |
| Cache accounting | Both scripts record `service.forecast_estimated_streams` and `service.forecast_incomplete_streams` when available. Their maxima include streams with estimated or incomplete cache accounting, even when paused. Investigate incomplete accounting before relying on the projected total. |
| Disk space | Check `service.disk_free_bytes.min` against `min_free_bytes` and `service.cache_bytes.max` against `max_cache_bytes`. Review each stream's `allocated_bytes`. The top-level `pressure_suspensions` and `pressure_reasons` count polls while suspended. |

The maximum of sampled percentiles shows the highest value observed at a poll. The report cannot reconstruct a single percentile across the whole run. Compare [writer settings](../README.md#interpreting-write-metrics) against matching workloads over several rotations before changing the pool size.

## Exit status

The soak monitor returns 0 when every scheduled poll succeeded and any enabled strict checks passed. Without `--strict`, valid unready and legacy observations count as successful polls. Exit 1 indicates missed or failed polls or a failed strict check. Exit 2 indicates an argument, credential or file error. Interrupting with Ctrl+C exits 130. If interrupted, the most recent published sample remains marked incomplete. Polls run on a monotonic schedule and skip missed slots to avoid bursts. Short incidents between polls can go unseen.
