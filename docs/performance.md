# Recorder performance on real market data

These checks used real public feeds on Apple silicon running macOS. Use a [24–72 hour soak](soak.md) on the deployment host to set capacity limits.

## History exports during live recording

On 2026-12-20 UTC an isolated release build recorded Binance USD-M SOLUSDT aggregate trades while preparing two low-priority [sequential exports](../README.md#queue-historical-exports) of Binance Spot BTCUSDT aggregate trades. The recorder used compact snapshots, indexed gzip and a separate archive worker process. The first result remained available when the second job started. Times run from submission until the job reached `ready` and exclude downloading the result to the client.

| UTC dates in May 2025 | Rows | Network input | Reused gzip output | Time to ready | Peak sampled RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| May 5–6 | 1,611,053 | 24,062,857 B | 0 B | 20.58 s | 29.98 MiB |
| May 5–7 | 2,483,264 | 13,044,544 B | 36,276,491 B | 12.31 s | 30.84 MiB |

The second job copied two complete gzip members and fetched only May 7. Both downloads had contiguous aggregate IDs and underlying fill ranges. The overlapping rows matched after excluding retrieval time. Verify a repeat run with `reused_periods`, `reused_bytes` and `downloaded_bytes` on the job. Input and output use different formats, so their byte counts are not interchangeable.

RSS sums the recorder and worker samples taken roughly every 200 ms. It can double-count shared pages or miss brief peaks. The live stream had 106 arrivals by the second completion, zero reported ID gaps and a local p99.9 of 0.113 ms. With this few arrivals that percentile is the maximum observation. The run tests reuse under light live load and cannot establish a sustained VPS latency bound.

In a separate [History matrix test](../src/api/tests/history_matrix.rs), all 85 public source options returned usable data for the sampled symbols and dates. The test checked 25,420 rows across ten exchanges, including L2 replay, time bounds and schema round trips. Counts can change as recent API pages move. The [source matrix](history-coverage.drawio.png) describes integrated feeds. Always check availability for the desired pair and interval.

## 32 streams across ten exchanges

This earlier live recording test ran on 2026-12-19 UTC without concurrent History conversion.

**Local p99.9 was 0.555 ms overall and at most 0.940 ms per stream** during the two-writer run. Both were below the 2 ms target for this workload. The timer starts when the recorder has a complete message or REST body and ends when a decoded row enters the writer queue. This measurement excludes exchange delivery, disk sync and publication.

The recorder ran for 130 seconds after readiness with two shared writer threads, adaptive batches, indexed gzip (ATJ3) and one-minute UTC windows. Four live readers stayed connected while four download workers verified the closed windows at the end.

| Check | Observed result |
| --- | --- |
| Intake | 85,913 records including startup, 84,058 after readiness |
| Highest stream p99.9 | 0.940 ms on OKX Futures BTCUSDT `order_book` across 1,143 samples |
| Busiest queue by occupancy | 1,116 of 2,048 slots on Binance Futures BTCUSDT `book_ticker` |
| Recorder resources | 43.56 MiB peak sampled RSS. CPU averaged 3.48% and peaked at 5.89% of one logical core |
| Readiness and live readers | 65 of 65 polls ready. Four readers received 57,979 records with zero interruptions |
| Publication | Up to 525 ms from the UTC boundary to durable publication |
| Download and verification | 64 archives containing 71,891 rows in 47.02 ms over loopback |
| Continuity | Zero reported gaps, late rows, reconnects, Binance trade ID breaks, L2 sequence gaps or checksum errors |

The first window of each stream was marked partial because recording began mid-minute. The next 32 windows covered a full minute each. The download total excludes rows in open windows. The live total covers only the four subscriptions with readers.

The 32 full windows from the same minute contained 1,644,228 compressed bytes. Extrapolating that one minute to 48 hours gives about 4.41 GiB of gzip data, above the default 4 GiB logical limit. This illustrates sensitivity to the workload. Different intervals, traffic and book depth change the result. New capacity reports include the final [storage forecast](../README.md#estimate-cache-size) at the test subscriptions’ actual retention settings.

### Observed 32-stream runs

All runs used compact snapshots and a five-second sync target. Build `7440dab` used adaptive batches. The market workload, number of UTC boundaries and other activity on the Mac varied between runs. These results cannot isolate the effect of the writer pool or codec.

| Metric | Baseline Zstd | Zstd | Indexed gzip | Indexed gzip with pool |
| --- | ---: | ---: | ---: | ---: |
| Build | `00e46a4` | `7440dab` | `7440dab` | `7440dab` |
| Writers | Dedicated | Dedicated | Dedicated | Pool of 2 |
| Time after readiness | 78 s | 78 s | 78 s | 130 s |
| Received records | 28,594 | 49,611 | 55,567 | 85,913 |
| Overall p99.9 | 0.554 ms | 0.386 ms | 0.476 ms | 0.555 ms |
| Highest stream p99.9 | 1.893 ms | **8.703 ms** | 1.026 ms | 0.940 ms |
| Peak sampled RSS | 51.97 MiB | 46.98 MiB | 47.44 MiB | 43.56 MiB |
| Max publication lag | 226 ms | 631 ms | 559 ms | 525 ms |
| Readiness polls passed | 39/39 | 39/39 | 39/39 | 65/65 |
| Verified archives | 64 | 64 | 32 | 64 |

**Check each stream even when readiness passes.** All four runs reported zero reconnects, late records, detected ID discontinuities and L2 sequence gaps. Four streams in the `7440dab` Zstd run exceeded 2 ms. Each had fewer than 1,000 samples, where nearest-rank p99.9 equals the largest sample. In the two-writer run, 15 of 32 streams also had fewer than 1,000 samples.

## Test a release build

[capacity.py](../deploy/capacity.py) starts a temporary loopback recorder, waits for every subscription to become ready, then opens four Binance live readers. The default measurement period is 78 seconds. Four workers download the sealed windows while recording continues. Each download is checked for length, SHA-256, gzip decoding and row count. The script checks initial L2 checkpoints and consecutive Binance trade IDs across files. It exits with an error for failed readiness polls or detected coverage issues. Check the report separately for reconnects, sequence gaps, publication delays and individual latency targets.

The process uses public exchange connections and shares any IP rate limits with other applications. Its working directory, credentials and captures are temporary. Each run requires a new report filename. Reports contain measurements and snapshot metadata. Keep them private. A recorder already running on port 8787 is left alone.

```sh
cargo build --locked --release
python3 deploy/capacity.py target/release/apex-tickache target/gzip-pool-32.json \
  --streams 32 --writers 2 --codec gzip --seconds 130
python3 deploy/capacity.py target/release/apex-tickache target/zstd-32.json --streams 32 --codec zstd
python3 deploy/capacity.py target/release/apex-tickache target/gzip-32.json --streams 32 --codec gzip
```

Use `--streams 12` for six exchanges or `--streams 32` for all ten. Use `--writers 2` to try a shared pool. The default is dedicated writers. Set `--batch-bytes 8192` for the previous fixed target or `--batch-bytes 0` for adaptive batching. The script uses compact snapshots and a five-second sync target. Percentiles include startup. CPU and memory samples cover the recorder process only.

## Processing and download comparisons against 00e46a4

### Binance frame decoding

A set of 16,959 public BTCUSDT messages was decoded using the previous implementation, the updated implementation and a separate simd-json 0.19 experiment. Times below are the median nanoseconds per message across 17 interleaved optimized runs. They include dropping each typed result, exclude network and writer work, and include copying to mutable input for simd-json. Fields matched the reference decoder.

| Input | Messages | Previous | Updated | simd-json |
| --- | ---: | ---: | ---: | ---: |
| USD-M best quotes | 14,157 | 337.88 | 154.52 | 332.25 |
| Spot best quotes | 1,363 | 245.97 | 138.52 | 244.77 |
| Spot trades | 577 | 244.46 | 228.28 | 279.05 |
| USD-M aggregate trades | 280 | 313.10 | 310.81 | 313.68 |
| USD-M L2 | 582 | 4,760.76 | 4,247.05 | 4,406.12 |

The recorder reuses validated UTF-8 from socket reads and borrows fields where ownership allows it. Only two exact compact quote layouts use the specialized decoder. Other layouts use Serde. The SIMD experiment remains outside the production dependency tree.

### Book prices

The sorted L2 book can index positive prices using integers with eight fractional digits and up to ten whole digits. Other precision and scale combinations fall back to exact decimal comparisons. The original price and quantity strings are preserved for checksums and public output. The two indexes and scratch buffers can add about 26 KiB for a 1,024-level book.

For the same 1,000-level seeds and 650 updates described below, 21 alternating optimized runs at 100 visible levels gave median BTCUSDT times of 6.775 and 5.051 ms. SOLUSDT took 1.530 and 0.875 ms. Both builds produced identical levels and best quotes.

### Concurrent downloads

A bulk response holds a 40-byte descriptor per selected window in place of a 216-byte snapshot with additional heap allocations. Reads run off the network runtime in bounded jobs of up to 64 KiB and 16 members. Eight simultaneous transfers are allowed. In 25 alternating runs reading 48 SOLUSDT archives (110,284 bytes), median elapsed time fell from 2.630 to 0.913 ms for one reader and from 7.208 to 3.102 ms for eight readers. The cached-file check excluded HTTP transport. All public bytes matched.

## Earlier comparison against f696ea4

### Live admission and publication

A release recorder with dedicated writers ran 12 subscriptions for 78 seconds after all streams became ready. It used one-minute windows, compact snapshots, Zstd, a 5,000 ms journal sync target and the default storage limits. Binance USD-M supplied BTCUSDT, ETHUSDT and SOLUSDT aggregate trades and 100-level L2, plus BTCUSDT best quotes. Five other BTCUSDT books covered Bybit Futures (200), Gate.io Spot (100), HTX Futures (150), KuCoin Spot (500) and MEXC Futures (500).

The process accepted 69,038 records including startup. Local admission p99.9 was 0.176 ms overall and at most 1.005 ms per stream. All 39 readiness polls passed. Peak sampled process memory was 31.91 MiB and peak sampled CPU was 4.38% of one logical core. All 22 closed windows passed digest and row-count checks. The largest publication lag was 294 ms. No reconnects, late rows or sequence gaps were recorded.

Best quotes made up 62,120 rows. A combined socket reader had overflowed during an earlier burst test. Using a dedicated quote socket removed that intermediate queue. Check individual streams as well as totals. With fewer than 1,000 samples, nearest-rank p99.9 is the largest observation. These figures describe one short run and do not establish an exchange delivery or VPS latency guarantee.

### L2 projection

Each Binance USD-M capture started with a 1,000-level REST seed joined to the WebSocket sequence, followed by 650 consecutive depth updates at the 100 ms setting. Both implementations processed the same decoded frames. Every emitted bid, ask and best quote matched, including decimal text and quantities. A separate comparison forced a checkpoint every 79 frames.

Median elapsed time across 11 alternating optimized runs includes the seed and all updates. It excludes transport, JSON decoding, input cloning and storage.

| Instrument | Visible levels per side | Previous, ms | Updated, ms |
| --- | ---: | ---: | ---: |
| BTCUSDT | 5 | 22.270 | 6.728 |
| BTCUSDT | 100 | 23.675 | 7.319 |
| BTCUSDT | 500 | 25.322 | 8.026 |
| SOLUSDT | 5 | 22.457 | 1.587 |
| SOLUSDT | 100 | 22.061 | 1.601 |
| SOLUSDT | 500 | 22.162 | 1.623 |

Small updates now modify the sorted book in place. The writer receives quantity changes and prices crossing the visible boundary. Dense updates retain a linear merge. SOLUSDT saw fewer insertions and removals during this capture, so its improvement was larger.

### Simultaneous window publication

Twelve independent writers closed one-minute windows together. Each writer replayed the same [667 BTCUSDT aggregate trades](storage-comparison.md) into a Zstd journal and compact snapshot. Each timing covers one writer from the rotation tick to publication, excluding preparation and validation. There were 144 timings per build and scenario. All 576 decompressed downloads matched the original JSON Lines.

| State before rotation | Previous median, ms | Updated median, ms | Previous p95, ms | Updated p95, ms |
| --- | ---: | ---: | ---: | ---: |
| Last trade still buffered | 96.928 | 63.230 | 125.171 | 86.930 |
| Journal already synced | 80.685 | 43.260 | 106.848 | 62.925 |

Repeat the test with a single UTC minute of consecutive Binance Futures aggregate trades. Place the decompressed export in `agg_trades.jsonl` in a private directory. Omit the environment variable for a smaller check with the repository's recorded trades.

```sh
TICKACHE_BENCH_DIR=/path/to/captures cargo test --release --locked \
  --bin apex-tickache simultaneous_window_seals -- --ignored --nocapture
```

### Monitoring overhead

Replaying the same 27,793 BTCUSDT best quotes gave identical quality reports and percentiles. The full 2,048-sample ring and two histograms occupied 84,976–85,488 bytes per active stream, down from 161,104. Histogram pages are allocated as new latency ranges occur. This figure excludes the rest of the process and temporary response buffers. Median report time including both histogram reads fell from 0.03619 to 0.03112 ms. Updating the metrics cost about 22 ns per row, up from 21.2 ns.
