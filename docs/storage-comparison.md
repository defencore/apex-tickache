# Compare journal codecs

Use a small, representative set of closed windows from the target exchange. Start with the same rows and window boundaries for each codec. Keep local exports out of version control and the dashboard directory. All three journal options serve gzip JSON Lines downloads.

| Journal | What to measure |
| --- | --- |
| `lz4` | Standalone blocks. Use this as the baseline for CPU, temporary storage and recovery time. |
| `zstd` | Standalone blocks with level 1 compression. Compare temporary bytes and encoding time with LZ4. |
| `gzip` | The archive doubles as the recovery payload. Measure both the reduction in temporary writes and the cost of synchronizing archive data before committing the ATJ3 index. |

Review [recovery and downgrade considerations](../README.md#indexed-gzip) before switching a running recorder. Existing open windows may continue using the old format until rotation. Check the active `storage.journal_format` on each subscription.

## Compare encoding in memory

The [offline codec benchmark](../tests/storage_benchmark.rs) verifies exact bytes after decoding every block, including decimal strings, timestamps and native IDs. Without a sample directory it uses individual public schema examples for a round-trip check. A single message cannot establish a compression ratio for a continuous feed.

```sh
cargo test --release --locked --test storage_benchmark -- --ignored
```

For a workload comparison, [download closed snapshots](../README.md#snapshot-contract-for-consumers) and decompress each stream into a separate `.jsonl` file under a private directory such as `target/codec-samples/`. The benchmark reads each file into memory, so keep the sample short.

```sh
TICKACHE_BENCH_DIR=target/codec-samples \
  cargo test --release --locked --test storage_benchmark -- --ignored --nocapture
```

The benchmark groups whole records by stream, 8 KiB batch limit and UTC receipt second. It compares LZ4 and Zstd on JSON and on an experimental packed representation. The packed representation is only a benchmark variant. These timings exclude serialization of the original rows, gzip publication, disk I/O and synchronization.

## Compare the window writers

Use four nonempty JSON Lines files from the same UTC receipt minute of Binance Futures BTCUSDT. Name them `agg_trades.jsonl`, `book_ticker.jsonl`, `order_book.jsonl` and `order_book_l2.jsonl`. Keep the original row order and final newline.

```sh
TICKACHE_BENCH_DIR=target/codec-samples cargo test --release --locked \
  --bin apex-tickache compare_window_writers -- --ignored --nocapture
```

This test compares fixed 8 KiB Zstd batches, adaptive Zstd and adaptive indexed gzip. It verifies the published rows after a restart and after normal recording. Compare `logical_bytes` for combined journal and archive output with `ingest_median_ms` for ingestion through the final sync. The replay omits intermediate periodic syncs. Logical bytes exclude filesystem allocation and the compact metadata trailer.

Finish with a [live capacity test](performance.md#test-a-release-build) on the deployment volume. Compare publication lag, queue depth, flush time, disk usage and CPU across multiple window boundaries. Filesystem block size, stream activity and window length affect the benefit of [compact snapshots](../README.md#writes-and-recovery).
