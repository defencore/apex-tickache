# Recorder performance on real market data

These checks used macOS on Apple silicon on 2026-12-19 UTC. Fixed-input runs isolate a processing step. Live runs include changes in market activity. Use a [24–72 hour soak](soak.md) on the deployment host to set capacity limits.

## Test a release build

[capacity.py](../deploy/capacity.py) starts a temporary loopback recorder, waits for every subscription to become ready, then opens four Binance live readers. The default measurement period is 78 seconds. Four workers download the sealed windows while recording continues. Each download is checked for length, SHA-256, gzip decoding and row count. The script checks initial L2 checkpoints and consecutive Binance trade IDs across files. It exits with an error for failed readiness polls or detected coverage issues. Check the report separately for reconnects, sequence gaps, publication delays and individual latency targets.

The process uses public exchange connections and shares any IP rate limits with other applications. Its working directory, credentials and captures are temporary. Each run requires a new report filename. Reports contain measurements and snapshot metadata. Keep them private. A recorder already running on port 8787 is left alone.

```sh
cargo build --locked --release
python3 deploy/capacity.py target/release/apex-tickache target/zstd-32.json --streams 32 --codec zstd
python3 deploy/capacity.py target/release/apex-tickache target/gzip-32.json --streams 32 --codec gzip
```

Use `--streams 12` for six exchanges or `--streams 32` for all ten. Use `--writers 2` to try a shared pool. The default is dedicated writers. Set `--batch-bytes 8192` for the previous fixed target or `--batch-bytes 0` for adaptive batching. The script uses compact snapshots and a five-second sync target. Percentiles include startup. CPU and memory samples cover the recorder process only.

### Observed 32-stream runs

Each 78-second run used dedicated writers. The updated build used adaptive batches. Some updated tests overlapped other integration checks on the same Mac. Market activity and the number of UTC boundaries also differed, so these measurements describe each workload independently.

| Build and journal | Records | Local p99.9, ms | Highest stream p99.9, ms | Peak sampled RSS, MiB | Largest publication lag, ms | Verified archives |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 00e46a4, Zstd | 28,594 | 0.554 | 1.893 | 51.97 | 226 | 64 |
| Updated, Zstd | 49,611 | 0.386 | 8.703 | 46.98 | 631 | 64 |
| Updated, indexed gzip | 55,567 | 0.476 | 1.026 | 47.44 | 559 | 32 |

All three runs passed 39 of 39 readiness polls with zero reconnects, late records, detected ID discontinuities or L2 sequence gaps. The updated Zstd run had four individual streams above 2 ms. Each had fewer than 1,000 samples, so its nearest-rank p99.9 equals the largest sample. Readiness alone cannot establish tail latency. Publication lag is measured separately from receipt to writer queue admission.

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
