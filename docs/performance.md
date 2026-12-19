# Recorder performance on real market data

These checks used macOS on Apple silicon on 2026-12-19 UTC. The comparison build was `f696ea4`. Fixed-input runs isolate a processing step. Live runs include changes in market activity. Use a [24–72 hour soak](soak.md) on the deployment host to set capacity limits.

## Live admission and publication

A release recorder with dedicated writers ran 12 subscriptions for 78 seconds after all streams became ready. It used one-minute windows, compact snapshots, Zstd, a 5,000 ms journal sync target and the default storage limits. Binance USD-M supplied BTCUSDT, ETHUSDT and SOLUSDT aggregate trades and 100-level L2, plus BTCUSDT best quotes. Five other BTCUSDT books covered Bybit Futures (200), Gate.io Spot (100), HTX Futures (150), KuCoin Spot (500) and MEXC Futures (500).

The process accepted 69,038 records including startup. Local admission p99.9 was 0.176 ms overall and at most 1.005 ms per stream. All 39 readiness polls passed. Peak sampled process memory was 31.91 MiB and peak sampled CPU was 4.38% of one logical core. All 22 closed windows passed digest and row-count checks. The largest publication lag was 294 ms. No reconnects, late rows or sequence gaps were recorded.

Best quotes made up 62,120 rows. A combined socket reader had overflowed during an earlier burst test. Using a dedicated quote socket removed that intermediate queue. Check individual streams as well as totals. With fewer than 1,000 samples, nearest-rank p99.9 is the largest observation. These figures describe one short run and do not establish an exchange delivery or VPS latency guarantee.

## L2 projection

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

## Simultaneous window publication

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

## Monitoring overhead

Replaying the same 27,793 BTCUSDT best quotes gave identical quality reports and percentiles. The full 2,048-sample ring and two histograms occupied 84,976–85,488 bytes per active stream, down from 161,104. Histogram pages are allocated as new latency ranges occur. This figure excludes the rest of the process and temporary response buffers. Median report time including both histogram reads fell from 0.03619 to 0.03112 ms. Updating the metrics cost about 22 ns per row, up from 21.2 ns.
