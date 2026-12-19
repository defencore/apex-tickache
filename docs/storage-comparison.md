# Journal compression on real market data

For a recorder limited by disk writes, start with `TICKACHE_JOURNAL_CODEC=zstd` and check queue depth and flush time under load. LZ4 used less encoding time in every measured stream. Both codecs already work with the same recovery reader and public gzip downloads.

## Results

A private release recorder captured one UTC minute of Binance USDⓈ-M BTCUSDT on 2026-12-19 from 21:34 to 21:35. It used a dedicated subscription for each stream. Both book feeds requested a 100 ms cadence. The four files contained 29,614 rows and 7,736,408 uncompressed bytes. No subscription reconnected during capture.

| Input | Rows | JSON + LZ4 | JSON + Zstd 1 | Packed + LZ4 | Packed + Zstd 1 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Aggregate trades | 667 | 30,035 | 17,832 | 21,487 | 13,891 |
| Best quotes | 27,793 | 712,889 | 381,397 | 507,438 | 297,552 |
| 20-level snapshots | 566 | 95,876 | 57,482 | 80,105 | 53,887 |
| 100-level L2 | 588 | 172,939 | 101,959 | 145,872 | 89,677 |
| **Total journal bytes** | **29,614** | **1,011,739** | **558,670** | **754,902** | **455,007** |
| **Encoding time, ms** | | **2.678** | **6.269** | **10.593** | **15.030** |

Zstd reduced journal bytes by 44.8% for 3.59 ms of extra work across the minute. Including the unchanged 584,226 bytes of gzip archives, the estimated reduction in logical output was 28.4%. Journal data is temporary and expires at publication. Changing its compression leaves the size of retained downloads unchanged.

The experimental binary transform reduced the Zstd journal by a further 18.6%, adding 8.76 ms and requiring a new format for crash recovery. Keep this experiment in the benchmark. The existing Zstd option delivered most of the savings without a migration.

## Method and limitations

The [offline test](../tests/storage_benchmark.rs) groups whole JSON Lines by stream, 8 KiB batch limit and UTC receipt second. The recorder's timer and actual queue delays can change the split. Each of the 1,105 modeled blocks includes the 20-byte header and CRC32 checks. A block stays uncompressed if compression would expand it. The packed variant replaces common JSON field names with one-byte codes and stores two decimal characters per byte, preserving padding and punctuation.

Each run verifies exact bytes after decoding every block, including decimal strings, timestamps and native IDs. Times are sums of per-stream medians of 11 single-threaded passes after a verification pass on macOS arm64 with Rust 1.93.1 and release optimization. Zstd reported about 70–122 kB per compressor context. This is an in-memory encoding comparison. It excludes initial JSON serialization, gzip generation, disk I/O and synchronization. It does not measure process RSS, admission latency or VPS throughput. The best quote stream dominates this capture. Test other instruments, activity levels and machines before sizing a deployment.

## Reproduce

Use the checked-in public reference messages for a round-trip check. Each reference is a separate short input, so its compression ratio does not represent a continuous feed.

```sh
cargo test --release --locked --test storage_benchmark -- --ignored
```

For a workload comparison, download closed gzip snapshots, decompress each stream into a separate `.jsonl` file in a private directory, then run the same test with that directory. The benchmark reads each file into memory, so use short samples. The original minute of live data is excluded from the repository. New captures will give different counts and timings.

```sh
TICKACHE_BENCH_DIR=target/codec-samples \
  cargo test --release --locked --test storage_benchmark -- --ignored --nocapture
```
