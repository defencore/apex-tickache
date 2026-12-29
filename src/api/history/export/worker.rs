//! Each child reads a seekable archive on stdin, decodes and compresses it.
//! The private socket on stdout carries the request, raw DEFLATE blocks and
//! acknowledgments. No HTTP clients, data paths or tokens cross the socket.
use super::{
    CHUNK, Control, EXPANDED_LIMIT, Encoder, MAX_FILE, Output, Plan, Record, STALL, Sink, Staged,
    input,
};
use crate::{
    exchange::archives::{RangeLimits, Request},
    model::{Feed, now_ms},
};
use anyhow::{Context, Result, ensure};
use crc32fast::Hasher;
use flate2::{Compression, write::DeflateEncoder};
use std::{
    fs::File,
    io::{self, Read, Write},
    os::{
        fd::{AsFd, OwnedFd},
        unix::net::UnixStream,
    },
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

const MAX_REQUEST: usize = 4096;
const MAX_FRAME: usize = 1 << 20;
const DONE: u32 = u32::MAX;
const OVERSIZED: u32 = DONE - 1;
const SPILLED: u32 = DONE - 2;
const PULSE: Duration = Duration::from_millis(2);

pub(super) fn enabled() -> bool {
    !cfg!(test)
        && std::env::var_os("TICKACHE_HISTORY_WORKER").as_deref()
            == Some(std::ffi::OsStr::new("process"))
}

// Each child ends with a byte-aligned, non-final DEFLATE block. The parent
// joins these blocks into one gzip member, even for multi-part downloads.
// The CRC and ISIZE cover all uncompressed NDJSON in source order.
pub(super) fn begin_member() -> (Encoder, Vec<u8>) {
    let mut buffer = Vec::with_capacity(CHUNK);
    buffer.extend_from_slice(&[0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 4, 255]);
    (Encoder::Isolated(Hasher::new()), buffer)
}

pub(super) fn end_member(buffer: &mut Vec<u8>, crc: &Hasher) {
    buffer.extend_from_slice(&[3, 0]); // Empty final block after flush_finish.
    buffer.extend_from_slice(&crc.clone().finalize().to_le_bytes());
    buffer.extend_from_slice(&(crc.total_len() as u32).to_le_bytes());
}

// A length and row count precede each block. The DONE count is the number
// of parsed source rows, including rows outside the requested time range.
// Bitget uses that count to decide whether there is a subsequent part.
fn header(length: u32, rows: u64) -> [u8; 12] {
    let mut bytes = [0; 12];
    bytes[..4].copy_from_slice(&length.to_le_bytes());
    bytes[4..].copy_from_slice(&rows.to_le_bytes());
    bytes
}

// One outstanding frame at most. The child sleeps here while the recorder
// paces the CPU budget or waits for a slow consumer.
fn send(socket: &mut UnixStream, data: &[u8], rows: u64) -> Result<()> {
    ensure!(data.len() <= MAX_FRAME, "Oversized compressed block");
    socket.write_all(&header(data.len() as u32, rows))?;
    socket.write_all(data)?;
    let mut ack = [0];
    socket.read_exact(&mut ack)?;
    ensure!(ack == [1], "Unexpected history worker acknowledgment");
    Ok(())
}

struct Sender {
    socket: UnixStream,
    buffer: Vec<u8>,
    deflate: DeflateEncoder<Vec<u8>>,
    crc: Hasher,
    rows: u64,
    spilled: bool,
    boundary: super::boundary::Ids,
    joining: bool,
    last: Instant,
}

impl Sender {
    fn new(socket: UnixStream) -> Self {
        Self {
            socket,
            buffer: Vec::with_capacity(CHUNK),
            deflate: DeflateEncoder::new(Vec::with_capacity(CHUNK), Compression::fast()),
            crc: Hasher::new(),
            rows: 0,
            spilled: false,
            boundary: Default::default(),
            joining: false,
            last: Instant::now(),
        }
    }

    fn compress(&mut self) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        ensure!(
            self.buffer.len() <= MAX_FRAME,
            "Oversized normalized record"
        );
        self.crc.update(&self.buffer);
        self.deflate.write_all(&self.buffer)?;
        self.buffer.clear();
        Ok(())
    }

    fn finish(mut self, count: u64) -> Result<()> {
        self.compress()?;
        let len = self.crc.total_len();
        if len != 0 {
            // Leave the stream open for the next child, without resetting
            // the dictionary between frames from this archive.
            let tail = self.deflate.flush_finish()?;
            send(&mut self.socket, &tail, self.rows)?;
        }
        let status = if self.spilled { SPILLED } else { DONE };
        self.socket.write_all(&header(status, count))?;
        self.socket.write_all(&header(self.crc.finalize(), len))?;
        if self.joining {
            write_boundary(&mut self.socket, &self.boundary)?;
        }
        Ok(())
    }
}

impl Sink for Sender {
    fn boundary(&mut self) -> &mut super::boundary::Ids {
        &mut self.boundary
    }

    fn spill(&mut self) {
        self.spilled = true;
    }

    fn checkpoint(&mut self) -> Result<()> {
        // Narrow ranges can require scanning a whole archive. A zero-byte
        // frame is a heartbeat when the compressor has no output yet.
        if self.deflate.get_ref().len() >= CHUNK || self.last.elapsed() >= PULSE {
            self.compress()?;
            send(&mut self.socket, self.deflate.get_ref(), self.rows)?;
            self.deflate.get_mut().clear();
            self.rows = 0;
            self.last = Instant::now();
        }
        Ok(())
    }

    fn write(&mut self, row: &Record) -> Result<()> {
        serde_json::to_writer(&mut self.buffer, row)?;
        self.buffer.push(b'\n');
        self.rows += 1;
        if self.buffer.len() >= CHUNK {
            self.compress()?;
            self.checkpoint()?;
        }
        Ok(())
    }
}

fn checked(socket: &mut UnixStream, result: Result<u64>) -> Result<u64> {
    if let Err(error) = &result
        && error
            .downcast_ref::<io::Error>()
            .is_some_and(|e| e.kind() == io::ErrorKind::FileTooLarge)
    {
        socket.write_all(&header(OVERSIZED, 0))?;
    }
    result
}

// Transfer only the bounded trailing ID ranges between isolated decoders.
// Length-prefix these separately from the small request and gzip frames.
fn write_boundary(socket: &mut UnixStream, ids: &super::boundary::Ids) -> Result<()> {
    let data = serde_json::to_vec(ids)?;
    ensure!(data.len() <= MAX_FRAME, "Oversized OKX boundary");
    socket.write_all(&(data.len() as u32).to_le_bytes())?;
    socket.write_all(&data)?;
    Ok(())
}

fn read_boundary(mut read: impl FnMut(&mut [u8]) -> Result<()>) -> Result<super::boundary::Ids> {
    let mut header = [0; 4];
    read(&mut header)?;
    let size = u32::from_le_bytes(header) as usize;
    ensure!(size <= MAX_FRAME, "Oversized OKX boundary");
    let mut data = vec![0; size];
    read(&mut data)?;
    Ok(serde_json::from_slice(&data)?)
}

pub(crate) fn worker_main() -> Result<()> {
    let mut raw = File::from(io::stdin().as_fd().try_clone_to_owned()?);
    let metadata = raw.metadata()?;
    ensure!(
        metadata.is_file() && metadata.len() <= MAX_FILE,
        "Expected archive on stdin"
    );
    let mut socket = UnixStream::from(io::stdout().as_fd().try_clone_to_owned()?);
    let mut length = [0; 4];
    socket.read_exact(&mut length)?;
    let n = u32::from_le_bytes(length) as usize;
    ensure!(n <= MAX_REQUEST, "History worker request too large");
    if n == 0 {
        // Bitget part discovery for parallel and download-first mode also
        // inflates a whole ZIP. Keep it inside the same resource boundary.
        let mut last = Instant::now();
        let count = input::count_part(&mut raw, || {
            if last.elapsed() >= PULSE {
                send(&mut socket, &[], 0)?;
                last = Instant::now();
            }
            Ok(())
        });
        let count = checked(&mut socket, count)?;
        socket.write_all(&header(DONE, count))?;
        return Ok(());
    }
    let mut bytes = vec![0; n];
    socket.read_exact(&mut bytes)?;
    let (request, start, received_ms, replay): (Request, u64, u64, bool) =
        serde_json::from_slice(&bytes)?;
    // The parent admitted this range before launching the isolated worker.
    // Its empty environment must not silently reapply the default limits.
    let mut plan = request.plan_with_limits(now_ms(), RangeLimits::MAX)?;
    let mut sender = Sender::new(socket);
    if plan.request.exchange == "okx" && plan.request.feed == Feed::Trades {
        plan.guard_okx(now_ms(), false)?;
        sender.joining = true;
        sender.boundary = read_boundary(|buf| Ok(sender.socket.read_exact(buf)?))?;
    }
    let file = plan
        .archives
        .iter_mut()
        .find(|file| file.start_ms == start)
        .context("Unexpected archive period")?;
    file.replay = replay;
    let file = file.clone();
    let count = sender.decode(&mut raw, &plan, &file, received_ms);
    let count = checked(&mut sender.socket, count)?;
    sender.finish(count)
}

// Never leave a blocked decoder behind after an HTTP disconnect, shutdown
// or failed archive. Waiting here also reaps a worker that exited early.
struct Guard(Child);
impl Drop for Guard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn receive(socket: &mut UnixStream, control: &Control, mut bytes: &mut [u8]) -> Result<()> {
    let start = Instant::now();
    while !bytes.is_empty() {
        control.check()?;
        ensure!(start.elapsed() < STALL, "History worker stalled");
        match socket.read(bytes) {
            Ok(0) => anyhow::bail!("History worker exited before completing validation"),
            Ok(n) => bytes = &mut bytes[n..],
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::Interrupted
                        | io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                ) => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

fn spawn(raw: &File, request: &[u8]) -> Result<(Guard, UnixStream)> {
    ensure!(
        request.len() <= MAX_REQUEST,
        "History worker request too large"
    );
    let (mut socket, child) = UnixStream::pair()?;
    socket.set_read_timeout(Some(Duration::from_millis(100)))?;
    socket.set_write_timeout(Some(Duration::from_secs(2)))?;
    let exe = std::env::current_exe()?;
    let nice = Path::new("/usr/bin/nice");
    let mut command = if nice.is_file() {
        let mut cmd = Command::new(nice);
        cmd.args(["-n", "10"]).arg(exe);
        cmd
    } else {
        Command::new(exe)
    };
    let worker = Guard(
        command
            .arg("--history-worker")
            .env_clear()
            .current_dir("/")
            .stdin(raw.try_clone()?)
            .stdout(Stdio::from(OwnedFd::from(child)))
            .stderr(Stdio::null())
            .spawn()?,
    );
    // Command retains the child's socket until dropped. Close our copy so
    // an unexpected child exit results in EOF rather than a stalled read.
    drop(command);
    super::limits::attach(worker.0.id())?;
    socket.write_all(&(request.len() as u32).to_le_bytes())?;
    socket.write_all(request)?;
    Ok((worker, socket))
}

fn fields(socket: &mut UnixStream, control: &Control) -> Result<(u32, u64)> {
    let mut bytes = [0; 12];
    receive(socket, control, &mut bytes)?;
    Ok((
        u32::from_le_bytes(bytes[..4].try_into()?),
        u64::from_le_bytes(bytes[4..].try_into()?),
    ))
}

pub(super) fn part_size(control: &Control, raw: &File) -> Result<u64> {
    let mut cpu = control.job.cpu_budget_with_cancel(control.cancel.clone());
    control.check()?;
    cpu.pace();
    let (mut worker, mut socket) = spawn(raw, &[])?;
    loop {
        match fields(&mut socket, control)? {
            (DONE, count) => {
                ensure!(worker.0.wait()?.success(), "History scan failed");
                return Ok(count);
            }
            (OVERSIZED, _) => return Err(io::Error::from(io::ErrorKind::FileTooLarge).into()),
            (0, 0) => {
                cpu.pace();
                control.check()?;
                socket.write_all(&[1])?;
            }
            _ => anyhow::bail!("Invalid history scan frame"),
        }
    }
}

pub(super) fn convert(out: &mut Output, staged: &Staged, plan: &Plan) -> Result<u64> {
    out.checkpoint()?;
    let request = serde_json::to_vec(&(
        &plan.request,
        staged.file.start_ms,
        staged.received_ms,
        staged.file.replay,
    ))?;
    let (mut worker, mut socket) = spawn(&staged.raw, &request)?;
    let joining = plan.request.exchange == "okx" && plan.request.feed == Feed::Trades;
    if joining {
        write_boundary(&mut socket, &out.boundary)?;
    }
    let count = collect(out, &mut socket)?;
    if joining {
        out.boundary = read_boundary(|buf| receive(&mut socket, &out.control, buf))?;
    }
    ensure!(worker.0.wait()?.success(), "History worker failed");
    Ok(count)
}

fn collect(out: &mut Output, socket: &mut UnixStream) -> Result<u64> {
    let start = out.rows;
    let mut bytes = 0u64;
    loop {
        let (length, rows) = fields(socket, &out.control)?;
        match length {
            DONE | SPILLED => {
                let (crc, len) = fields(socket, &out.control)?;
                let emitted = out.rows - start;
                ensure!(
                    emitted <= rows
                        && rows <= EXPANDED_LIMIT
                        && emitted <= len
                        && len <= emitted * MAX_FRAME as u64
                        && (len != 0 || crc == 0)
                        && (bytes == 0) == (len == 0),
                    "Invalid history worker summary"
                );
                if length == SPILLED {
                    out.spill();
                }
                let Encoder::Isolated(total) = &mut out.encoder else {
                    anyhow::bail!("Unexpected compression mode");
                };
                total.combine(&Hasher::new_with_initial_len(crc, len));
                return Ok(rows);
            }
            OVERSIZED => return Err(io::Error::from(io::ErrorKind::FileTooLarge).into()),
            _ => (),
        }
        let n = length as usize;
        ensure!(
            n <= MAX_FRAME && rows <= EXPANDED_LIMIT - (out.rows - start),
            "Invalid history worker frame"
        );
        let pos = out.buffer.len();
        out.buffer.resize(pos + n, 0);
        receive(socket, &out.control, &mut out.buffer[pos..])?;
        bytes += n as u64;
        out.rows += rows;
        if out.buffer.len() >= CHUNK {
            out.flush(false)?;
        }
        out.checkpoint()?;
        socket.write_all(&[1])?;
    }
}

#[cfg(test)]
mod tests;
