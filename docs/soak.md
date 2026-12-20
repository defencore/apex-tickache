# Observing a recorder for 24–72 hours

Use [soak.py](../deploy/soak.py) on the target VPS while real subscriptions and downstream readers are running. It calls only `GET /api/v1/status` and `GET /api/v1/readiness`. It leaves the workload and recorder settings unchanged. Run it under the user that can read the [reader token](../README.md#read-only-access). Linux and macOS require only Python 3.9+ and the standard library.

## Choose the workload

Use the [short capacity test](performance.md#test-a-release-build) to try settings in an isolated process. For the longer run, keep the recorder on its intended exchange mix, book depths, retention and UTC window sizes. Include normal live readers and concurrent downloads. Schedule enough time to observe several simultaneous window closures and at least one retention cycle.

Record the build and writer thread count alongside the report. Check `subscriptions[].storage` in `GET /api/v1/status` for `journal_codec`, `journal_format`, `journal_sync_ms`, `compact_snapshots` and `adaptive_batching`. The monitor records the batch target in bytes. It omits these configuration fields. The supplied Linux unit selects indexed gzip (ATJ3), compact snapshots and a pool of two writer threads. A resumed window can still use an older journal format until rotation.

### Include History in a mixed workload

Measure a live-only interval first. Then [queue a sequential archive export](../README.md#queue-historical-exports) while the same streams run, followed by a second export that extends the first interval by one complete period. Keep the first result ready. Compare the two jobs' network input, reused periods and completion times. Check the [local measurements](performance.md#history-exports-during-live-recording) for an example.

Record the job times and `GET /api/v1/history/jobs` limits separately. The soak monitor does not poll this endpoint. Watch `pressure`, `effective_cpu_percent`, `effective_download_bps`, `output_bps` and `used_bytes` alongside live admission delay, publication and disk space. With a separate worker, also sample the [worker cgroup](history-limits.md) on Linux. Recorder process memory alone excludes that worker.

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

The token must be a private regular file (mode 0400 or 0600). The script rereads it at each poll. Keep credentials out of arguments and shell history. The output contains subscription IDs and numeric summaries. It excludes the token, API bodies, error text and market records. A mode 0600 JSON file is atomically replaced after each poll. Memory and report size stay bounded with a 2 MiB limit per response and summaries for the first 128 distinct stream IDs.

## Evaluate the result

Read the JSON during the run or when it finishes. Numeric measurements show `first`, `last`, `min` and `max`. Missing measurements remain absent. Times use milliseconds unless a field explicitly says seconds.

### Coverage and freshness

| Check | Interpretation |
| --- | --- |
| Completeness | Require `complete`, `successful_polls == expected_polls`, zero `untracked_stream_samples` and the intended active streams. Verify that `received` increases for active feeds. A quiet or empty workload cannot establish capacity. |
| Readiness | Check `not_ready`, per-stream `quality_counts`, `watchdog_reconnects` and `uptime_drops`. HTTP 503 counts as a valid unready observation. HTTP 404 from older recorders increments `readiness_unsupported`. Readiness remains unverified for those polls. |
| Data freshness | Use `source_window_p95_ms` for age at receipt. Compare `source_age_ms` and `receive_age_ms` for the latest event. Clock skew, quiet markets, sparse liquidation events and missing exchange timestamps can affect interpretation. |
| Continuity | Review `gaps`, `recovered`, late rows, quarantines, reconnects and L2 sequence gaps, resyncs and checksum errors. Compare maxima with the first and last values. Repair, expiry and restarts can reduce counters. Check affected archives independently when continuity matters. |

### Latency and capacity

Use `service` for process totals and `streams[ID]` for each subscription. A busy feed can hide a slow stream in the overall percentile.

| Check | What to inspect |
| --- | --- |
| Local admission | Compare `service.receive_p999_ms.max` and each stream's `receive_p999_ms.max` and `local_window_p999_ms.max` with the strict target of less than 2 ms. Check `window_samples` for each rolling percentile. Below 1,000 samples, p99.9 equals the largest observation. |
| Writer backlog | Compare `peak_queue_depth.max` with `queue_capacity` on the same stream. Check `queue_depth` for a backlog that persists after rotation. |
| Batch size | `batch_bytes.min` and `batch_bytes.max` show sampled targets. Adaptive writers choose 8–64 KiB based on recent input. A constant target is possible on quiet streams. Compare with `write_bytes_per_second` and queue depth. |
| Publication | Compare `peak_publication_lag_ms.max` with your downstream deadline. It includes scheduling, backlog and final sync. `peak_seal_ms.max` measures time inside the writer. Peaks can occur in different windows. Missing values can mean no eligible window has closed. |
| Memory and CPU | Compare `memory_bytes` and `cpu_percent` with host load and the recorder's resource limits. Sampling can miss short spikes. |
| Retention forecast | Compare `service.forecast_sampled_streams.last` with `service.forecast_enabled_streams.last` before using `service.projected_cache_bytes.last`. Per-stream `forecast_windows` and `projected_archive_bytes` explain the estimate. The top-level counters `forecast_cache_limit_exceeded` and `forecast_disk_reserve_at_risk` appear on the first warning and count affected polls. See [cache sizing](../README.md#estimate-cache-size). |
| Disk space | Check `service.disk_free_bytes.min` against `min_free_bytes` and `service.cache_bytes.max` against `max_cache_bytes`. Review each stream's `allocated_bytes`. The top-level `pressure_suspensions` and `pressure_reasons` count polls while suspended. |

The maximum of sampled percentiles shows the highest value observed at a poll. The report cannot reconstruct a single percentile across the whole run. Compare [writer settings](../README.md#interpreting-write-metrics) against matching workloads over several rotations before changing the pool size.

## Exit status

Exit 0 means every scheduled poll succeeded, including any valid unready or legacy observations. Exit 1 indicates missed or failed polls. Exit 2 indicates an argument, credential or file error. Interrupting with Ctrl+C exits 130. If interrupted, the most recent published sample remains marked incomplete. Polls run on a monotonic schedule and skip missed slots to avoid bursts. Short incidents between polls can go unseen.
