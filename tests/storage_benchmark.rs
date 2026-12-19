//! Offline journal experiment. The benchmark-only packing format is never written
//! by the recorder. See docs/storage-comparison.md for inputs and scope.
use lz4_flex::block::{compress_into, decompress};
use serde_json::Value;
use std::{env, fs, hint::black_box, time::Instant};

const KEYS: &[&str] = &[
    "id",
    "received_ms",
    "source_ms",
    "event_ms",
    "feed",
    "quantity_unit",
    "best_bid",
    "best_ask",
    "best_bid_qty",
    "best_ask_qty",
    "bids",
    "asks",
    "kind",
    "reason",
    "depth",
    "trade_ms",
    "price",
    "quantity",
    "buyer_maker",
    "first_id",
    "last_id",
    "trade_count",
    "quote_quantity",
    "is_rpi_trade",
    "recovered",
];
const DIGITS: &[u8] = b"0123456789.";

// Keep ordinary ASCII. Reserve tags 128..191 for field names, 192..254 for
// runs of 4..66 decimal characters, and 255 to escape a literal high byte.
fn pack(mut src: &[u8], dst: &mut Vec<u8>) {
    dst.clear();
    while let Some((&byte, rest)) = src.split_first() {
        if byte == b'"'
            && let Some(n) = rest.iter().take(20).position(|&b| b == b'"')
            && rest.get(n + 1) == Some(&b':')
            && let Some(i) = KEYS.iter().position(|key| key.as_bytes() == &rest[..n])
        {
            dst.push(128 + i as u8);
            src = &rest[n + 2..];
            continue;
        }
        if byte.is_ascii_digit() {
            let n = src
                .iter()
                .take(66)
                .take_while(|c| c.is_ascii_digit() || **c == b'.')
                .count();
            if n >= 4 {
                dst.push(192 + (n - 4) as u8);
                let digit = |c: u8| if c == b'.' { 10 } else { c - b'0' };
                for pair in src[..n].chunks(2) {
                    dst.push(digit(pair[0]) << 4 | pair.get(1).copied().map_or(0, digit));
                }
                src = &src[n..];
                continue;
            }
        }
        if !byte.is_ascii() {
            dst.push(255);
        }
        dst.push(byte);
        src = rest;
    }
}

fn unpack(mut src: &[u8]) -> Vec<u8> {
    let mut dst = Vec::new();
    while let Some((&tag, rest)) = src.split_first() {
        src = rest;
        match tag {
            0..128 => dst.push(tag),
            128..192 => {
                dst.push(b'"');
                dst.extend_from_slice(KEYS[usize::from(tag - 128)].as_bytes());
                dst.extend_from_slice(b"\":");
            }
            192..255 => {
                let n = usize::from(tag - 192) + 4;
                for i in 0..n {
                    let byte = src[i / 2];
                    let d = if i % 2 == 0 { byte >> 4 } else { byte & 15 };
                    dst.push(DIGITS[usize::from(d)]);
                }
                src = &src[n.div_ceil(2)..];
            }
            255 => {
                dst.push(src[0]);
                src = &src[1..];
            }
        }
    }
    dst
}

fn compare(name: &str, input: &[u8]) {
    let mut groups = Vec::new();
    let mut start = 0;
    let mut end = 0;
    let mut second = 0;
    let mut rows = 0;
    for line in input.split_inclusive(|b| *b == b'\n') {
        let row: Value = serde_json::from_slice(line).unwrap();
        let now = row["received_ms"].as_u64().unwrap() / 1000;
        if end > start && (now != second || end - start + line.len() > 8192) {
            groups.push(&input[start..end]);
            start = end;
        }
        end += line.len();
        second = now;
        rows += 1;
    }
    assert!(rows > 0);
    groups.push(&input[start..]);
    println!(
        "{name}: {rows} rows, {} blocks, {} input bytes",
        groups.len(),
        input.len()
    );

    let mut packed = Vec::new();
    let mut payload = vec![0; 1024 * 1024];
    let mut zstd = zstd::bulk::Compressor::new(1).unwrap();
    for (binary, use_zstd) in [(false, false), (false, true), (true, false), (true, true)] {
        let mut times = Vec::new();
        let mut bytes = 0;
        for trial in 0..12 {
            let begin = Instant::now();
            bytes = 0;
            for &block in &groups {
                let raw = if binary {
                    pack(block, &mut packed);
                    packed.as_slice()
                } else {
                    block
                };
                let len = if use_zstd {
                    zstd.compress_to_buffer(raw, &mut payload[..]).unwrap()
                } else {
                    compress_into(raw, &mut payload).unwrap()
                };
                let stored = if len < raw.len() {
                    &payload[..len]
                } else {
                    raw
                };
                let mut header = [0u8; 20];
                header[..4].copy_from_slice(if use_zstd { b"ATJ2" } else { b"ATJ1" });
                header[4..8].copy_from_slice(&(raw.len() as u32).to_le_bytes());
                header[8..12].copy_from_slice(&(stored.len() as u32).to_le_bytes());
                header[12..16].copy_from_slice(&crc32fast::hash(raw).to_le_bytes());
                let crc = crc32fast::hash(&header[..16]);
                header[16..].copy_from_slice(&crc.to_le_bytes());
                bytes += black_box(header).len() + black_box(stored).len();
                if trial == 0 {
                    let restored = if stored.len() == raw.len() {
                        stored.to_vec()
                    } else if use_zstd {
                        zstd::bulk::decompress(stored, raw.len()).unwrap()
                    } else {
                        decompress(stored, raw.len()).unwrap()
                    };
                    assert_eq!(
                        crc32fast::hash(&restored),
                        u32::from_le_bytes(header[12..16].try_into().unwrap())
                    );
                    let json = if binary { unpack(&restored) } else { restored };
                    assert_eq!(json, block);
                }
            }
            if trial != 0 {
                times.push(begin.elapsed().as_nanos());
            }
        }
        times.sort_unstable();
        println!(
            "  {} {} {bytes} bytes, {:.3} ms",
            if binary { "Packed" } else { "JSON" },
            if use_zstd { "Zstd" } else { "LZ4" },
            times[times.len() / 2] as f64 / 1e6
        );
    }
    println!("  Zstd context {} bytes", zstd.context_mut().sizeof());
}

#[test]
#[ignore = "Optional codec comparison on public captures or local JSONL exports"]
fn compare_journal_codecs() {
    if let Some(folder) = env::var_os("TICKACHE_BENCH_DIR") {
        let mut paths: Vec<_> = fs::read_dir(folder)
            .unwrap()
            .map(|f| f.unwrap().path())
            .filter(|p| p.extension().is_some_and(|e| e == "jsonl"))
            .collect();
        assert!(
            !paths.is_empty(),
            "Expected one decompressed stream per .jsonl file"
        );
        paths.sort();
        for path in paths {
            compare(
                path.file_name().unwrap().to_str().unwrap(),
                &fs::read(&path).unwrap(),
            );
        }
    } else {
        let data: Value = serde_json::from_str(include_str!("../web/schemas.json")).unwrap();
        for (venue, feeds) in data.as_object().unwrap() {
            for (feed, capture) in feeds.as_object().unwrap() {
                let sample = capture["example"]["row"].as_str().unwrap();
                let row: Value = serde_json::from_str(sample).unwrap();
                let mut json = serde_json::to_vec(&row).unwrap();
                json.push(b'\n');
                compare(&format!("{venue}.{feed}"), &json);
            }
        }
    }
}
