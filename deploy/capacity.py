#!/usr/bin/env python3
"""Exercise an isolated release recorder with real public feeds, readers and downloads.

The report covers one fresh process, including startup in its latency histograms.
Live readers remain connected through the final concurrent archive checks.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import gzip
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import signal
import statistics
import subprocess
import tempfile
from threading import Event
import time


def workload(size):
    jobs = []

    def add(exchange, market, feed, depth=None, symbol="BTCUSDT", **options):
        job = dict(exchange=exchange, market=market, symbol=symbol, feed=feed,
                   interval_minutes=1, retention_hours=1, **options)
        if depth:
            job["depth"] = depth
        jobs.append(job)

    for symbol in ("BTCUSDT", "ETHUSDT", "SOLUSDT"):
        add("binance", "futures", "agg_trades", symbol=symbol)
        add("binance", "futures", "order_book_l2", 100, symbol)
    add("binance", "futures", "book_ticker")
    add("bybit", "futures", "order_book_l2", 200)
    add("gate", "spot", "order_book_l2", 100, update_ms=1000)
    add("kucoin", "spot", "order_book_l2", 500)
    add("mexc", "futures", "order_book_l2", 500)
    add("htx", "futures", "order_book_l2", 150)

    if size == 32:
        for symbol in ("BTCUSDT", "ETHUSDT"):
            add("okx", "spot", "order_book", symbol=symbol)
            for feed in ("order_book", "mark_price", "open_interest"):
                add("okx", "futures", feed, symbol=symbol)
        add("okx", "futures", "order_book_l2", 400)
        add("bybit", "spot", "order_book_l2", 200)
        add("bybit", "futures", "trades")
        add("bitget", "futures", "order_book_l2", 200)
        for exchange in ("bybit", "bitget"):
            for feed in ("mark_price", "open_interest"):
                add(exchange, "futures", feed)
        add("hyperliquid", "futures", "order_book_l2", 20, "BTCUSD")
        add("hyperliquid", "futures", "trades", symbol="BTCUSD")
        add("bingx", "spot", "order_book_l2", 50)
        add("binance", "spot", "trades")
    return jobs


class Client:
    def __init__(self, port, token):
        self.port = port
        self.headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json"}

    @contextmanager
    def request(self, endpoint, payload=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=70 if payload else 20)
        try:
            body = None if payload is None else json.dumps(payload)
            conn.request("GET" if body is None else "POST", "/api/v1/" + endpoint, body, self.headers)
            with conn.getresponse() as response:
                if response.status not in (200, 204) and (endpoint, response.status) != ("readiness", 503):
                    raise RuntimeError(f"{endpoint} returned HTTP {response.status} for {payload}")
                yield response
        finally:
            conn.close()

    def get(self, path):
        with self.request(path) as response:
            return json.load(response)

    def subscribe(self, job):
        with self.request("subscriptions", job):
            pass


@contextmanager
def recorder(args):
    # Bind to port zero and discover only this child's assigned loopback port.
    # The private root, temporary token and log disappear together on exit.
    env = {k: v for k, v in os.environ.items() if not k.startswith("TICKACHE_")}
    env.pop("NOTIFY_SOCKET", None)
    with tempfile.TemporaryDirectory(prefix="tickache-capacity-") as folder:
        root = Path(folder)
        env.update(TICKACHE_DATA_DIR=folder, TICKACHE_BIND="127.0.0.1:0",
                   TICKACHE_JOURNAL_CODEC=args.codec, TICKACHE_COMPACT_SNAPSHOTS="1",
                   TICKACHE_WRITER_THREADS=str(args.writers), TICKACHE_JOURNAL_SYNC_MS="5000")
        if args.batch_bytes is not None:
            env["TICKACHE_BATCH_BYTES"] = str(args.batch_bytes)
        log = root / "recorder.log"
        with log.open("wb") as output:
            child = subprocess.Popen([args.binary], cwd=root, env=env, stdin=subprocess.DEVNULL,
                                     stdout=output, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 15
            with log.open() as lines:
                while time.monotonic() < deadline and child.poll() is None:
                    match = re.search(r"APEX Tickache ready address=127\.0\.0\.1:(\d+)", lines.readline())
                    if match and int(match[1]) > 1024 and int(match[1]) != 8787:
                        yield Client(int(match[1]), (root / "token").read_text().strip())
                        if child.poll() is not None:
                            raise RuntimeError("Private recorder exited during capture")
                        return
                    time.sleep(0.05)
            raise RuntimeError("Private recorder failed to start")
        finally:
            if child.poll() is None:
                child.terminate()
            try:
                child.wait(timeout=30)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
                raise


def startup(client, count):
    jobs = workload(count)
    with ThreadPoolExecutor(6) as pool:
        list(pool.map(client.subscribe, jobs))
    deadline = time.monotonic() + 60
    while True:
        status = client.get("status")
        pending = {s["id"]: s["freshness"]["reason"] for s in status["subscriptions"]
                   if not s["freshness"]["ready"]}
        if len(status["subscriptions"]) == count and not pending:
            return status
        if time.monotonic() >= deadline or status["storage_pressure"]["suspended"]:
            raise RuntimeError(f"Streams unavailable {pending}")
        time.sleep(0.5)


def follow(client, stream, stop):
    label = stream["id"]
    count = interruptions = 0
    with client.request(f"subscriptions/{label}/live") as response:
        ready = json.loads(response.readline())
        if ready["type"] != "ready" or ready["id"] != label:
            raise RuntimeError(f"Unexpected live handshake on {label}")
        while not stop.is_set():
            event = json.loads(response.readline())
            if event["type"] == "record":
                if not count and stream["feed"] == "order_book_l2" and event["data"]["kind"] != "snapshot":
                    raise RuntimeError(f"Missing live checkpoint on {label}")
                count += 1
            elif event["type"] == "reset":
                raise RuntimeError(f"Live reader reset on {label}")
            elif event["type"] == "interrupted":
                interruptions += 1
    if not count:
        raise RuntimeError(f"No live records for {label}")
    return dict(id=label, records=count, interruptions=interruptions)


class DigestReader:
    """Hash compressed bytes as gzip consumes them, without staging another copy."""
    def __init__(self, response):
        self.response = response
        self.digest = hashlib.sha256()
        self.size = 0

    def read(self, size=-1):
        data = self.response.read(size)
        self.digest.update(data)
        self.size += len(data)
        return data


def verify(client, stream):
    label = stream["id"]
    path = f"subscriptions/{label}/snapshots"
    sequential = stream["exchange"] == "binance" and stream["feed"] in ("agg_trades", "trades")
    windows = client.get(path)["snapshots"]
    if not windows:
        raise RuntimeError(f"No closed snapshots for {label}")
    previous = None
    discontinuities = 0
    for window in windows:
        with client.request(f"{path}/{window['start_ms']}") as response:
            reader = DigestReader(response)
            count = 0
            with gzip.GzipFile(fileobj=reader, mode="rb") as archive:
                for line in archive:
                    if count == 0 and stream["feed"] == "order_book_l2":
                        row = json.loads(line)
                        if row["kind"] != "snapshot" or row["book_mode"] != stream["book_mode"]:
                            raise RuntimeError(f"Missing archive checkpoint on {label}")
                    if sequential:
                        current = json.loads(line)["id"]
                        if count == 0 and current != window["first_id"]:
                            raise RuntimeError(f"First archive ID mismatch on {label}")
                        if previous is not None and previous + 1 != current:
                            discontinuities += 1
                        previous = current
                    count += 1
            if (reader.digest.hexdigest() != window["sha256"] or reader.size != window["bytes"]
                    or count != window["rows"] or not count):
                raise RuntimeError(f"Invalid snapshot for {label} at {window['start_ms']}")
            if previous is not None and previous != window["last_id"]:
                raise RuntimeError(f"Last archive ID mismatch on {label}")
    return label, discontinuities, windows


def capture(client, args):
    initial = startup(client, args.streams)
    streams = initial["subscriptions"]
    live = [s for s in streams if s["exchange"] == "binance" and s["market"] == "futures"
            and (s["symbol"] == "BTCUSDT" or (s["symbol"] == "ETHUSDT" and s["feed"] == "agg_trades"))]
    print(f"Ready in {initial['uptime_ms']} ms. Recording {len(streams)} streams.", flush=True)
    samples = []
    stop = Event()
    with ThreadPoolExecutor(4) as pool, ThreadPoolExecutor(4) as downloads:
        tasks = [pool.submit(follow, client, stream, stop) for stream in live]
        try:
            start = time.monotonic()
            started_ms = time.time_ns() // 1_000_000
            for second in range(0, args.seconds, 2):
                time.sleep(max(0, start + second - time.monotonic()))
                for task in tasks:
                    if task.done():
                        task.result()
                before = time.monotonic()
                s = client.get("status")
                report_ms = (time.monotonic() - before) * 1000
                samples.append(dict(ready=client.get("readiness")["ready"], cpu=s["cpu_percent"],
                                    memory=s["memory_bytes"], report_ms=report_ms, uptime_ms=s["uptime_ms"],
                                    cache=sum(t["cache_bytes"] for t in s["subscriptions"])))
            # Transfer all sealed archives while the live readers and writers remain active.
            time.sleep(max(0, start + args.seconds - time.monotonic()))
            before = time.monotonic()
            archives = list(downloads.map(lambda stream: verify(client, stream), streams))
            download_ms = (time.monotonic() - before) * 1000
            status = client.get("status")
            elapsed = time.monotonic() - start
        finally:
            stop.set()
        readers = [task.result() for task in tasks]

    results = dict(started_ms=started_ms, binary=args.binary.name, codec=args.codec, batch_bytes=args.batch_bytes,
                   writers=args.writers, readers=readers, download_ms=download_ms, duration_s=elapsed,
                   uptime_s=status["uptime_ms"] / 1000, samples=status["samples"],
                   samples_after_ready=status["samples"] - initial["samples"], polls=len(samples),
                   ready=sum(s["ready"] for s in samples), p999_ms=status["receive_p999_ms"],
                   streams={}, timeline=samples, storage_pressure=status["storage_pressure"],
                   storage_forecast=status.get("storage_forecast"))
    for field in ("cpu", "memory", "report_ms", "cache"):
        values = [s[field] for s in samples if s[field] is not None]
        results[field + "_avg"] = statistics.mean(values) if values else None
        results[field + "_max"] = max(values, default=None)
    for stream in status["subscriptions"]:
        results["streams"][stream["id"]] = {key: stream.get(key) for key in (
            "received", "receive_p999_ms", "gaps", "reconnects", "late_rows", "recovered",
            "queue_capacity", "queue_depth", "cache_bytes", "book_mode", "book_sync", "storage", "freshness")}
    for label, breaks, windows in archives:
        results["streams"][label].update(archives=windows, id_discontinuities=breaks)
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="Path to the release executable")
    parser.add_argument("report", type=Path, help="A new JSON report file")
    parser.add_argument("--seconds", type=int, default=78, help="65–900 seconds after readiness (default 78)")
    parser.add_argument("--streams", type=int, choices=(12, 32), default=12,
                        help="12 across six venues or 32 across ten")
    parser.add_argument("--writers", type=int, default=0, help="Dedicated writers (0) or shared threads (1-32)")
    parser.add_argument("--codec", choices=("zstd", "lz4", "gzip"), default="zstd",
                        help="Journal codec (default zstd)")
    parser.add_argument("--batch-bytes", type=int, choices=(0, 8192, 16384, 32768, 65536),
                        help="Use the binary default when omitted, 0 for adaptive or a fixed byte count")
    args = parser.parse_args()
    args.binary = args.binary.resolve(strict=True)
    if not 65 <= args.seconds <= 900 or not 0 <= args.writers <= 32:
        parser.error("Use 65–900 seconds and 0–32 writer threads")
    if args.report.exists() or not args.report.parent.is_dir():
        parser.error("Choose a new file in an existing directory")
    digest = hashlib.sha256(args.binary.read_bytes()).hexdigest()
    with recorder(args) as client:
        result = capture(client, args)
    result["binary_sha256"] = digest
    with os.fdopen(os.open(args.report, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as f:
        json.dump(result, f, indent=2, sort_keys=True, allow_nan=False)
        f.write("\n")
    streams = result["streams"]
    verified = sum(len(s["archives"]) for s in streams.values())
    print(f"Samples {result['samples']}, local p99.9 {result['p999_ms']} ms, "
          f"readiness {result['ready']}/{result['polls']}, verified archives {verified}")
    print("Stream  Rows  p99.9(ms)  Peak publication lag(ms)  Gaps  Late rows  Reconnects")
    for label, s in streams.items():
        print(label, s["received"], s["receive_p999_ms"], s["storage"]["peak_publication_lag_ms"],
              s["gaps"], s["late_rows"], s["reconnects"])
    if any(s["id_discontinuities"] or s["gaps"] or s["late_rows"]
           or any(w["gaps"] or w.get("pending_checks") for w in s["archives"])
           for s in streams.values()):
        raise SystemExit("Coverage issues detected. Check the report.")
    if result["ready"] != result["polls"] or not all(s["freshness"]["ready"] for s in streams.values()):
        raise SystemExit("Readiness failed. Check the report.")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    main()
