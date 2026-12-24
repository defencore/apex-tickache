# Measuring recorder performance

Start with a short capacity test on the target machine. Measure local admission, live delivery and publication separately. A fast aggregate p99.9 can hide a slow individual stream. Check sample counts, freshness, gaps and reconnects before comparing resource use.

Use the same release build, subscription mix, delivery mode and storage settings when comparing runs. Vary one setting at a time. Exchange traffic changes between runs. Repeat measurements across multiple UTC window boundaries, then use the [soak procedure](soak.md) to test sustained operation.

## Test a release build

[capacity.py](../deploy/capacity.py) starts a temporary loopback recorder, waits for every subscription to become ready, then opens four Binance live readers. The default measurement period is 78 seconds. Four workers download the sealed windows while recording continues. Each download is checked for length, SHA-256, gzip decoding and row count. The script reconstructs every L2 window from its opening checkpoint, applies all deltas and resets with exact decimal prices, and compares the visible best prices and quantities after each event. It also checks consecutive Binance trade IDs across files. It exits with an error for failed readiness polls or detected coverage issues. Check the report separately for reconnects, sequence gaps, publication delays and individual latency targets.

The run pins the active subscription IDs and fails if they change. See `expected_stream_ids`, `workload_changed_polls` and `first_workload_change` for details. With `--strict`, inspect [integrity_issues](soak.md#stream-integrity) for coverage and verification failures. For book streams, strict mode also checks [sealed freshness intervals](soak.md#measure-the-local-consumer). A delayed update or a long silence can fail this check even when a subsequent poll shows a healthy stream.

Use `--mixed-reads` to overlap capture with repeated checked downloads, small warm-start replay requests and conversion of a real Binance open-interest archive at most once per minute. The report records completed operations under `mixed_reads`. This adds client CPU and network use. Compare equivalent runs. The default per-stream check uses rolling one-minute readings at each poll. `--receive-window total` checks the cumulative history at each poll. A stream below the minimum sample count remains unqualified. Use `--strict` without an insufficient-sample override for an acceptance run.

Subscription setup stops on the first catalog failure by default. For a connectivity check, `--discovery-retries 3` retries only subscriptions that received HTTP 502 during startup. It waits 5, 10 and 20 seconds between attempts. Successful subscriptions stay on the same recorder. The report counts extra subscription attempts by exchange and market under `discovery_retries`. Catalog caching can combine several attempts into one upstream request. No retries are added during the measured interval. All readiness and latency requirements still apply.

The process uses public exchange connections and shares any IP rate limits with other applications. Its working directory, credentials and captures are temporary. Each run requires a new report filename. Reports contain measurements and snapshot metadata. Keep them private. The test leaves other running recorders untouched.

Pass `--queue-bytes` to exercise a specific shared writer budget. Check `writer_queue.waits` for admissions that had to wait for bytes. Each timeline sample includes queue usage. The per-stream `timing` object separates preparation, admission, time in the FIFO and storage append. It also reports receipt through append, publication to the live buffer and the age of the oldest timed receipt at sync. A reader lag reset fails the run. The script warns when all sealed windows are partial or any stream has local receive p99.9 at or above 2 ms. By default a latency warning alone leaves the exit status unchanged. Use `--strict` to fail on eligible per-stream breaches. With `--insufficient warn`, streams below the sample threshold remain unverified.

For a short comparison, allow streams with too few samples to finish with a warning. Inspect their status before accepting the results. The second capacity test requests a strict run while recording and downloading simultaneously. Low-frequency streams can remain below the required sample count. For these streams, review the [freshness and availability checks](soak.md#low-frequency-streams).

```sh
cargo build --locked --release
python3 deploy/capacity.py target/release/apex-tickache target/gzip-burst-32.json \
  --streams 32 --writers 2 --codec gzip --seconds 155 --delivery admitted \
  --queue-bytes 33554432 --live-buffer-events 512 --live-buffer-bytes 262144 \
  --live-burst-bytes 2097152 --live-target-ms 1000 --strict --insufficient warn
python3 deploy/capacity.py target/release/apex-tickache target/gzip-mixed-32.json \
  --streams 32 --writers 2 --codec gzip --seconds 600 --delivery admitted \
  --queue-bytes 33554432 --live-burst-bytes 2097152 --live-target-ms 1000 \
  --mixed-reads --receive-window total --strict
```

Use `--streams 12` for six exchanges or `--streams 32` for all ten. Use `--writers 2` to try a shared pool. The default is dedicated writers. Set `--batch-bytes 8192` for a fixed 8 KiB target or `--batch-bytes 0` for adaptive batching. The script uses compact snapshots and a five-second sync target. Percentiles include startup. CPU and memory samples cover the recorder process only.

## Investigate a slow admission

Find the stream in `GET /api/v1/status` and inspect `timing.receive_outliers`. The recorder counts each live admission taking at least `threshold_ms` (2 ms) in `rows_total`. It keeps only `worst` and `latest` for the current stream instance. Both are null before the first qualifying admission. The two entries can refer to the same row. They contain timings and no market payload.

Use `received_ms` to correlate a sample with other activity on the host. The five stages below use a monotonic clock and sum to that row's `total_ms`. Each duration is in milliseconds.

| Stage | Where to look |
| --- | --- |
| `input_ms` | Frame decoding, shared routing and earlier rows from a batch. Bybit trade frames include the one-based `fill_position` and total `frame_fills`. |
| `normalize_ms` | Validation, normalization and local book projection. |
| `admission_ms` | Waiting for a queue slot or for free space in the shared byte budget. |
| `publish_ms` | Optional provisional delivery to admitted readers and accounting for the encoded buffer. |
| `enqueue_ms` | Tracking the backlog and handing the row to the writer queue. |

For instrumented frames, two optional fields break down `input_ms` on the same row. Read them as parts of `input_ms` and count that stage once in the total.

- On shared sockets, `shared_dispatch_ms` covers receipt through routing and handoff to the subscription. This includes queueing and scheduling.
- On compressed HTX and BingX frames, `inflate_ms` covers receipt through gzip expansion, checksum and UTF-8 validation. The socket reuses the output buffer up to 128 KiB and limits expanded frames to 1 MiB.
- In either case, `decode_ms` covers the remaining time until the row handler starts, including any earlier rows in that frame. A missing breakdown means the row had no matching frame measurement.

Writer processing, disk sync and exchange transport fall outside this interval. One slow row can coexist with a passing p99.9. A rolling percentile can also reflect a different period from the slowest recorded row. Use the [sample floor and integrity checks](soak.md#latency-checks) when deciding whether to accept a workload.

## Diagnose simultaneous window rotations

Read `timing.disk_rotations` on each subscription. Shared writers keep the most recent measured seal in `latest` and the operation with the largest `total_ms` in `worst`. Both objects describe one actual rotation. Dedicated writers skip the blocking pool and report zero samples.

- Match `end_ms` across streams to find seals at the same UTC boundary. `trigger` distinguishes a row that crossed the boundary from a maintenance timer.
- `total_ms` covers `permit_ms` spent waiting for a slot, `dispatch_ms` until a blocking thread picked up the request and `work_ms` on that thread. Timings exclude the stream FIFO before submission. Rounding may differ by a few microseconds.
- `seal_ms` is part of work. A row handoff may also open the next journal. A timer can retire older files. The measured encoding, writing and synchronization times are also included in work and can overlap the seal. A missing measurement is null.
- `publication_lag_ms` uses wall time from the window boundary through publication. It can include time before submission and excludes work completed after publication. Compare it independently against your download deadline.
- `borrowed` counts rotations using idle written-reader slots. The individual samples also report a Boolean for that operation. A connected written reader prevents new loans. The runtime retains its eight-thread blocking limit and all durability calls.

For an isolated local disk comparison, stop other benchmarks first. This command uses temporary stores and a small SOLUSDT sample. It does not start the server or connect to an exchange.

```sh
TICKACHE_JOURNAL_CODEC=gzip TICKACHE_COMPACT_SNAPSHOTS=1 \
  cargo test --locked --bin apex-tickache compare_simultaneous_rotations -- --ignored --nocapture --test-threads=1
```

Eight rounds alternate the order of the two policies to reduce warm-up bias. Each round releases 32 independent stores together on two writer threads. All run the same timer rotation at recording priority and check the compressed archive digest. `borrow=false` protects the written reserve. `borrow=true` permits lending. Compare the maxima of per-operation waits and total times across rounds. This replay isolates scheduling with identical input. More simultaneous writes can increase service time on a saturated disk. It cannot predict production throughput or the service's live receive percentile.

## History exports during live recording

1. Measure live recording with the intended readers and no exports. Record per-stream admission latency, writer backlog, publication lag and free disk space.
2. Queue a [low-priority sequential export](../README.md#queue-historical-exports) for two complete exchange archive periods. Measure submission to `ready` independently of client download time.
3. Keep that result available and extend the same request by one complete period. Compare `reused_periods`, `reused_bytes` and `downloaded_bytes`. The first two describe reused output. The last counts network input in the source format.
4. Verify coverage and compare overlapping records. A new download can have a different retrieval timestamp. Check source times and native trade IDs where available. A continuous sequence alone cannot prove complete time coverage.

A [separate conversion worker](history-limits.md) consumes CPU and memory outside the recorder process. Include its resources when [evaluating a mixed workload](soak.md#include-history-in-a-mixed-workload). Watch temporary disk usage even for short time ranges because an exchange can require a full archive download.

## Restart and replay checks

Run the optional integration checks with access to public exchange endpoints. These tests use temporary recorders. The crash checks interrupt their own processes after a journal sync, restart them and verify published records and digests.

```sh
cargo test --locked --test service live_kline_restart_at_close -- --ignored --nocapture
cargo test --locked --test service crash_recovery -- --ignored --nocapture --test-threads=1
cargo test --locked --bin apex-tickache live_public_page_matrix -- --ignored --nocapture --test-threads=1
cargo test --locked --bin apex-tickache live_kline_history_matrix -- --ignored --nocapture --test-threads=1
```

The [History source matrix](history-coverage.drawio.png) lists supported exchange and market combinations. Check availability for your symbols and dates. For the full set of integration tests, see [verification commands](../README.md#run-verification-checks).

When measuring [trade replay](../README.md#cold-and-warm-start), record page size and verification mode. On Unix, `verify=blocks` can reduce repeated I/O for sealed members and growing journals after a full check. Measure the first scan separately from later pages. Compare the decoded records across page sizes and validate the final cursor, coverage and manifest revision.
