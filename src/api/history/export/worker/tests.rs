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
    let permit = queue.submit(&request.plan(now_ms())?, true).unwrap();
    let (tx, rx) = mpsc::channel(8);
    let mut out = Output::new(Control {
        job: permit.job.clone(),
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
fn independent_archives_form_one_checked_gzip_member() -> Result<()> {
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
