use super::*;
use crate::api::history::queue::{Permit, Queue};
use axum::body::Bytes;
use flate2::bufread::GzDecoder;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

fn output() -> Result<(Output, mpsc::Receiver<Bytes>, Permit)> {
    let queue = Queue::configured()?;
    let request: Request = serde_json::from_value(json!({
        "exchange":"binance", "market":"futures", "feed":"open_interest",
        "symbol":"SOLUSDT", "from_ms":1746403200000u64, "to_ms":1746576000000u64,
        "source":"archive"
    }))?;
    let permit = queue.submit(&request.plan(now_ms())?, false).unwrap();
    let (tx, rx) = mpsc::channel(8);
    let mut out = Output::new(Control {
        job: permit.job.clone(),
        queue,
        stop: CancellationToken::new(),
        revoked: CancellationToken::new(),
        cancel: CancellationToken::new(),
        tx,
    });
    (out.encoder, out.buffer) = begin_member();
    Ok((out, rx, permit))
}

fn records() -> Result<Vec<Record>> {
    let data: Value = serde_json::from_str(include_str!(
        "../../../../../tests/data/market-records.json"
    ))?;
    Ok(data
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|s| s["records"].as_array().unwrap())
        .map(|row| serde_json::from_value(row.clone()))
        .collect::<serde_json::Result<_>>()?)
}

#[test]
fn overlapping_okx_files_emit_the_recorded_trade_only_once() -> Result<()> {
    // Captured in exchange/archive_rows.rs from the 2022-04-23 OKX Spot file.
    let trade = b"SOL-USDT,46210514,SELL,99.692,8e-06,1650643208175\n";
    let request: Request = serde_json::from_value(json!({
        "exchange":"okx", "market":"spot", "feed":"trades", "symbol":"SOLUSDT",
        "source":"archive", "from_ms":1650643200000u64, "to_ms":1650643210000u64
    }))?;
    let mut plan = request.plan(now_ms())?;
    plan.guard_okx(now_ms(), false)?;
    assert_eq!(plan.archives.len(), 2);
    for replay in [false, true] {
        let (mut sink, _rx, _permit) = output()?;
        plan.archives[0].replay = replay;
        sink.rows(&trade[..], &plan, &plan.archives[0], now_ms())?;
        assert_eq!(sink.rows, u64::from(!replay));
        // A resumable join must reject a missing or changed ID checkpoint
        // even when the adjacent archive still has a valid ZIP checksum.
        let job = &sink.control.job;
        assert!(sink.verify_predecessor().is_err());
        *job.okx_tail.lock().unwrap() = Some(sink.boundary.digest());
        let journal = serde_json::to_vec(&job.progress(1))?;
        job.restore_progress(serde_json::from_slice(&journal)?);
        sink.verify_predecessor().unwrap();
        let (mut a, mut b) = UnixStream::pair()?;
        write_boundary(&mut a, &sink.boundary)?;
        sink.boundary = read_boundary(|buf| Ok(b.read_exact(buf)?))?;
        sink.rows(&trade[..], &plan, &plan.archives[1], now_ms())?;
        assert_eq!(sink.rows, u64::from(!replay));
        assert!(sink.verify_predecessor().is_err());
    }
    Ok(())
}

#[test]
fn independent_archives_form_one_checked_gzip_member() -> Result<()> {
    use sha2::{Digest, Sha256};
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    let _enter = runtime.enter();
    let (mut out, mut rx, _permit) = output()?;
    let rows = records()?;
    let mut expected = Vec::new();
    // A small file, a nonmatching slice, a replay spanning multiple buffers
    // and a final short file, all using captured production records.
    for (selected, repeat) in [
        (&rows[..1], 1),
        (&rows[..0], 1),
        (&rows[..], 100),
        (&rows[1..], 1),
    ] {
        let (mut parent, socket) = UnixStream::pair()?;
        socket.set_read_timeout(Some(Duration::from_secs(2)))?;
        std::thread::scope(|scope| -> Result<()> {
            let count = (rows.len() * repeat) as u64;
            let sender = scope.spawn(move || -> Result<()> {
                let mut sink = Sender::new(socket);
                for _ in 0..repeat {
                    for row in selected {
                        sink.write(row)?;
                    }
                }
                sink.finish(count)
            });
            assert_eq!(collect(&mut out, &mut parent)?, count);
            sender.join().unwrap()
        })?;
        for _ in 0..repeat {
            for row in selected {
                serde_json::to_writer(&mut expected, row)?;
                expected.push(b'\n');
            }
        }
    }
    out.flush(true)?;
    let mut compressed = Vec::new();
    while let Ok(chunk) = rx.try_recv() {
        compressed.extend_from_slice(&chunk);
    }
    let end = compressed.len() as u64;
    let job = &out.control.job;
    assert!(job.digest_blocks(0).is_empty());
    assert_eq!(
        job.take_period_digest(end)?,
        <[u8; 32]>::from(Sha256::digest(&compressed))
    );
    assert!(job.take_period_digest(end).is_err());
    let mut decoder = GzDecoder::new(&compressed[..]);
    let mut decoded = Vec::new();
    decoder.read_to_end(&mut decoded)?;
    assert!(decoder.into_inner().is_empty());
    assert_eq!(decoded.len(), expected.len());
    assert_eq!(decoded, expected);
    assert!(compressed.len() < decoded.len());
    Ok(())
}

#[test]
fn missing_footer_and_oversized_frames_fail_before_commit() -> Result<()> {
    let (mut out, _rx, _permit) = output()?;
    for frame in [header(DONE, 0), header(MAX_FRAME as u32 + 1, 0)] {
        let (mut parent, mut child) = UnixStream::pair()?;
        child.write_all(&frame)?;
        drop(child);
        assert!(collect(&mut out, &mut parent).is_err());
    }
    Ok(())
}

#[test]
fn recorded_book_obeys_backpressure_and_stops_when_parent_closes() -> Result<()> {
    let row = records()?.remove(0);
    let (mut parent, socket) = UnixStream::pair()?;
    let timeout = Some(Duration::from_secs(2));
    parent.set_read_timeout(timeout)?;
    socket.set_read_timeout(timeout)?;
    let sender = std::thread::spawn(move || -> Result<()> {
        let mut sink = Sender::new(socket);
        sink.write(&row)?;
        sink.last -= PULSE;
        sink.checkpoint()?;
        // A checkpoint without data must also wait for an acknowledgment.
        sink.last -= PULSE;
        assert!(sink.checkpoint().is_err());
        Ok(())
    });
    let mut frame = [0; 12];
    parent.read_exact(&mut frame)?;
    let size = u32::from_le_bytes(frame[..4].try_into()?);
    assert_eq!(frame, header(size, 1));
    let mut payload = vec![0; size as usize];
    parent.read_exact(&mut payload)?;
    parent.write_all(&[1])?;
    parent.read_exact(&mut frame)?;
    assert_eq!(frame, header(0, 0));
    drop(parent);
    sender.join().unwrap()
}
