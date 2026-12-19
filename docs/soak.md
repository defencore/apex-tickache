# Observing a recorder for 24–72 hours

Use [soak.py](../deploy/soak.py) on the target VPS while real subscriptions and downstream readers are running. It calls only `GET /api/v1/status` and `GET /api/v1/readiness`. It leaves the workload and recorder settings unchanged. Run it under the user that can read the [reader token](../README.md#read-only-access). Linux and macOS require only Python 3.9+ and the standard library.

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

Read the JSON during the run or when it finishes. Numeric measurements show the first, last, minimum and maximum observed values. Missing measurements remain absent. Times use milliseconds unless a field explicitly says seconds.

| Check | Interpretation |
| --- | --- |
| Completeness | Require `complete`, `successful_polls == expected_polls`, zero `untracked_stream_samples` and the intended active streams. Verify that `received` increases for active feeds. A quiet or empty workload cannot establish capacity. |
| Readiness | Check `not_ready`, per-stream `quality_counts`, `watchdog_reconnects` and `uptime_drops`. HTTP 503 counts as a valid unready observation. HTTP 404 from older recorders increments `readiness_unsupported`. Readiness remains unverified for those polls. |
| Local processing | Compare `service.receive_p999_ms.max` and each stream's `local_window_p999_ms.max` with the strict 2 ms target. Check `window_samples` and `samples` for sufficient activity. Each maximum is the highest observed recorder percentile. A single percentile over the entire run cannot be reconstructed from these summaries. |
| Data freshness | Use `source_window_p95_ms` for age at receipt. Compare `source_age_ms` and `receive_age_ms` for the latest event. Clock skew, quiet markets, sparse liquidation events and missing exchange timestamps can affect interpretation. |
| Capacity | Check process and host CPU and memory, minimum disk free space, cache and allocation size, write rate, and peak queue depth against queue capacity. Review `pressure_suspensions` and `pressure_reasons` for storage limits. These count polls while suspended. |
| Publication | Compare each stream's `peak_publication_lag_ms.max` with your downstream deadline. This delay includes rotation scheduling, writer backlog and final disk sync. Check `peak_seal_ms.max` for time inside the writer. Peaks can occur in different windows. A missing value can mean no eligible window has closed yet. |
| Continuity | Review `gaps`, `recovered`, late rows, quarantines, reconnects and L2 sequence gaps, resyncs and checksum errors. Compare maxima with the first and last values. Repair, expiry and restarts can reduce counters. Check affected archives independently when continuity matters. |

Exit 0 means every scheduled poll succeeded, including any valid unready or legacy observations. Exit 1 indicates missed or failed polls. Exit 2 indicates an argument, credential or file error. Interrupting with Ctrl+C exits 130. If interrupted, the most recent published sample remains marked incomplete. Polls run on a monotonic schedule and skip missed slots to avoid bursts. Short incidents between polls can go unseen.
