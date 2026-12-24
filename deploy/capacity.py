#!/usr/bin/env python3
"""Exercise an isolated release recorder with real public feeds, readers and downloads.

The report covers one fresh process, including startup in its latency histograms.
Live readers remain connected through the final concurrent archive checks.
"""

import argparse
from bisect import bisect_left, insort
from decimal import Decimal
from collections import Counter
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

if __package__:
    from .soak import (LatencyChecks, latency_options, positive_ms, print_latency, sample_integrity,
                       sample_resources, sample_span, sample_workload)
else:
    from soak import (LatencyChecks, latency_options, positive_ms, print_latency, sample_integrity,
                      sample_resources, sample_span, sample_workload)

CLIENT_LIMIT_MS = 60_000


def binary_sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as binary:
        while chunk := binary.read(128 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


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


class DiscoveryFailed(RuntimeError):
    """A subscription could not load its venue's pair catalog."""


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
                if endpoint == "subscriptions" and payload and response.status == 502:
                    raise DiscoveryFailed(f"Market discovery returned HTTP 502 for {payload}")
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
        if args.queue_bytes is not None:
            env["TICKACHE_WRITER_QUEUE_BYTES"] = str(args.queue_bytes)
        if args.live_buffer_events is not None:
            env["TICKACHE_LIVE_BUFFER_EVENTS"] = str(args.live_buffer_events)
        if args.live_buffer_bytes is not None:
            env["TICKACHE_LIVE_BUFFER_BYTES"] = str(args.live_buffer_bytes)
        if args.live_target_ms is not None:
            env["TICKACHE_LIVE_TARGET_MS"] = str(args.live_target_ms)
        if args.live_burst_bytes is not None:
            env["TICKACHE_LIVE_BURST_BYTES"] = str(args.live_burst_bytes)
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


def startup(client, count, retries=0):
    jobs = workload(count)
    retried = Counter()
    with ThreadPoolExecutor(6) as pool:
        for attempt in range(retries + 1):
            pending_jobs = []
            requests = [(job, pool.submit(client.subscribe, job)) for job in jobs]
            for job, request in requests:
                try:
                    request.result()
                except DiscoveryFailed:
                    if attempt == retries:
                        raise
                    pending_jobs.append(job)
                    retried[job["exchange"] + "-" + job["market"]] += 1
            if not pending_jobs:
                break
            delay = 5 * 2 ** attempt
            print(f"Retrying discovery for {len(pending_jobs)} subscriptions in {delay}s.", flush=True)
            time.sleep(delay)
            jobs = pending_jobs
    deadline = time.monotonic() + 60
    while True:
        status = client.get("status")
        pending = {s["id"]: s["freshness"]["reason"] for s in status["subscriptions"]
                   if not s["freshness"]["ready"]}
        if len(status["subscriptions"]) == count and not pending:
            return status, dict(retried)
        if time.monotonic() >= deadline or status["storage_pressure"]["suspended"]:
            raise RuntimeError(f"Streams unavailable {pending}")
        time.sleep(0.5)


def percentile(buckets, samples, permille):
    rank = (samples * permille + 999) // 1000
    for delay, count in sorted(buckets.items()):
        rank -= count
        if rank <= 0:
            return delay
    return None


def follow(client, stream, stop, args):
    label = stream["id"]
    count = interruptions = 0
    delays = Counter()
    negative = clipped = peak = 0
    path = f"subscriptions/{label}/live"
    if args.delivery == "admitted":
        path += "?delivery=admitted"
    with client.request(path) as response:
        ready = json.loads(response.readline())
        if ready["type"] != "ready" or ready["id"] != label:
            raise RuntimeError(f"Unexpected live handshake on {label}")
        if ready.get("delivery", "written") != args.delivery:
            raise RuntimeError(f"Unexpected live delivery mode on {label}")
        while not stop.is_set():
            line = response.readline()
            # Stop the clock at the complete NDJSON line, before parsing it.
            read_ms = time.time_ns() // 1_000_000
            event = json.loads(line)
            if event["type"] == "record":
                if args.delivery == "admitted" and event.get("provisional") is not True:
                    raise RuntimeError(f"Unmarked provisional record on {label}")
                if not count and stream["feed"] == "order_book_l2" and event["data"]["kind"] != "snapshot":
                    raise RuntimeError(f"Missing live checkpoint on {label}")
                received = event["data"]["received_ms"]
                if type(received) is not int or received <= 0:
                    raise RuntimeError(f"Missing receipt time on {label}")
                delay = read_ms - received
                if delay < 0:
                    negative += 1
                else:
                    delays[min(delay, CLIENT_LIMIT_MS)] += 1
                    clipped += delay > CLIENT_LIMIT_MS
                    peak = max(peak, delay)
                count += 1
            elif event["type"] == "reset":
                raise RuntimeError(f"Live reader reset on {label}")
            elif event["type"] == "interrupted":
                interruptions += 1
            elif event["type"] == "snapshot" and event["change"] == "withdrawn":
                raise RuntimeError(f"Archive withdrawn on {label} at {event['start_ms']}")
    if not count:
        raise RuntimeError(f"No live records for {label}")
    samples = count - negative
    p999 = percentile(delays, samples, 999)
    status = "insufficient" if samples < args.min_samples else "measured"
    if args.client_p999_ms is not None:
        if negative:
            status = "invalid_clock"
        elif samples >= args.min_samples:
            status = "failed" if p999 >= args.client_p999_ms else "passed"
    return dict(id=label, records=count, interruptions=interruptions, delivery=args.delivery,
                client_samples=samples, negative_delay_samples=negative, clipped_samples=clipped,
                receive_to_client_p99_ms=percentile(delays, samples, 990),
                receive_to_client_p999_ms=p999, receive_to_client_max_ms=peak if samples else None,
                client_check=status)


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


class ReplayBook:
    """Reconstruct each closed window independently with exact decimal prices."""

    def __init__(self, stream):
        self.label = stream["id"]
        self.mode = stream["book_mode"]
        self.depth = stream["depth"]
        self.sides = {}

    def apply(self, row):
        snapshot = row["kind"] == "snapshot"
        if row["depth"] != self.depth or (snapshot and row.get("book_mode") != self.mode):
            raise RuntimeError(f"Wrong depth or checkpoint mode on {self.label}")
        if not snapshot and (not self.sides or row["kind"] != "delta"):
            raise RuntimeError(f"Missing checkpoint on {self.label}")
        for side, field, position in (("bids", "best_bid", -1), ("asks", "best_ask", 0)):
            if snapshot:
                self.sides[side] = ([], {})
            prices, sizes = self.sides[side]
            for price, quantity in row[side]:
                key, size = Decimal(price), Decimal(quantity)
                if key <= 0 or size < 0 or (snapshot and (not size or key in sizes)):
                    raise RuntimeError(f"Invalid {side} level on {self.label}")
                if size:
                    if key not in sizes:
                        insort(prices, key)
                    sizes[key] = size
                elif key in sizes:
                    prices.pop(bisect_left(prices, key))
                    del sizes[key]
            if not 0 < len(prices) <= self.depth:
                raise RuntimeError(f"Wrong reconstructed depth on {self.label}")
            best = prices[position]
            if best != Decimal(row[field]) or sizes[best] != Decimal(row[field + "_qty"]):
                raise RuntimeError(f"Replayed {side} quote differs on {self.label}")


def mixed_reads(client, stop):
    """Overlap capture with limited real archive conversion and warm-start reads."""
    checks = dict(exports=0, replays=0, downloads=0, archive_rows=0)
    path = "subscriptions/binance-futures-SOLUSDT-agg_trades"
    # Small, closed Binance open-interest file also used by the source matrix.
    source = ("history/download?exchange=binance&market=futures&symbol=SOLUSDT"
              "&feed=open_interest&source=archive&from_ms=1746403200000&to_ms=1746489600000")
    next_export = 0
    while not stop.is_set():
        if time.monotonic() >= next_export:
            with client.request(source) as response, gzip.GzipFile(fileobj=response) as archive:
                rows = 0
                for line in archive:
                    if json.loads(line)["feed"] != "open_interest":
                        raise RuntimeError("Incorrect History conversion")
                    rows += 1
                if not rows:
                    raise RuntimeError("Empty History conversion")
            checks["exports"] += 1
            checks["archive_rows"] += rows
            next_export = time.monotonic() + 60
        windows = client.get(path + "/snapshots")["snapshots"]
        if windows and not stop.is_set():
            window = windows[-1]
            with client.request(f"{path}/snapshots/{window['start_ms']}") as response:
                data = DigestReader(response)
                while data.read(65536):
                    pass
                if data.digest.hexdigest() != window["sha256"]:
                    raise RuntimeError("Mixed-load download changed revision")
            checks["downloads"] += 1
            first = window["first_id"]
            page = client.get(f"{path}/replay?after_id={first - 1}&limit=100")
            if not page["records"] or page["records"][0]["data"]["id"] != first:
                raise RuntimeError("Replay skipped the selected first ID")
            checks["replays"] += 1
        stop.wait(3)
    return checks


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
            book = ReplayBook(stream) if stream["feed"] == "order_book_l2" else None
            with gzip.GzipFile(fileobj=reader, mode="rb") as archive:
                for line in archive:
                    if book is not None:
                        book.apply(json.loads(line))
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


def stream_error(stream):
    # This test uses public feeds. Session URLs can still carry credentials.
    error = stream.get("last_error")
    if error:
        return re.sub(r"(?:wss?|https?)://\S+", "[endpoint]", " ".join(error.split()))[:384]
    return None


def partial_windows(result):
    """Exclude the window already in progress at the start of observation."""
    partial = {}
    for label, stream in result["streams"].items():
        starts = [w["start_ms"] for w in stream.get("archives", ())
                  if w["partial"] and w["start_ms"] >= result["started_ms"]]
        if starts:
            partial[label] = starts
    return partial


def stale_book_windows(result):
    """Surface freshness failures independently of the seal's partial flag."""
    stale = {}
    for label, stream in result["streams"].items():
        for window in stream.get("archives", ()):
            quality = window.get("book_freshness")
            if quality and window["start_ms"] >= result["started_ms"] and (
                    quality["stale_ms"] or quality["idle_ms"]):
                stale.setdefault(label, []).append(window["start_ms"])
    return stale


def sample_queue(summary, stream):
    """Bound memory to one summary per stream. Queue depth includes pending commands."""
    depth = stream.get("queue_depth")
    if depth is None:
        return
    row = summary.setdefault(stream["id"], dict(polls=0, nonempty=0, max_depth=0,
                                                 current_streak=0, longest_streak=0))
    activity = stream.get("queue_activity") or {}
    for key in ("recent_peak_rows", "recent_max_wait_ms", "high_total_ms", "timer_promotions"):
        if key in activity:
            row[key] = max(row.get(key, 0), activity[key])
    row["polls"] += 1
    row["nonempty"] += int(depth > 0)
    row["max_depth"] = max(row["max_depth"], depth)
    row["current_streak"] = row["current_streak"] + 1 if depth else 0
    row["longest_streak"] = max(row["longest_streak"], row["current_streak"])


def stage_summary(result):
    """Keep admission decisions separate from cumulative stage observations."""
    rows = result["latency"]["streams"]
    breaches = sorted((label for label, row in rows.items() if row["status"] == "failed"),
                      key=lambda label: (-rows[label]["peak_p999_ms"], label))
    sparse = sorted(label for label, row in rows.items()
                    if row["status"] != "failed" and row["observed_p999_ms"] is not None
                    and row["observed_p999_ms"] >= row["limit_ms"])
    eligible = sum(row["status"] in ("passed", "failed") for row in rows.values())
    delivery = "live" if result["delivery"] == "written" else "admitted"
    counts = {"receive_to_" + delivery: delivery + "_samples",
              "shared_dispatch": "shared_frames", "barrier_append": "barrier_append_samples",
              "append": "append_samples", "seal": "seal_samples", "oldest_to_sync": "sync_samples"}
    for stage in ("disk_wait", "disk_permit", "disk_dispatch", "disk_work"):
        counts[stage] = "disk_wait_samples"
    for stage in ("disk_write", "disk_sync", "disk_encode"):
        counts[stage] = stage + "_samples"
    peaks = {}
    for stage in ("input", "normalize", "prepare", "admission", "queue", "receive_to_append", *counts):
        values = []
        for label, stream in result["streams"].items():
            timing = stream.get("timing") or {}
            value = timing.get(stage + "_p999_ms")
            if value is not None:
                values.append((value, label))
        if values:
            value, label = max(values)
            count = result["streams"][label]["timing"].get(counts[stage]) if stage in counts else None
            peaks[stage] = dict(stream=label, p999_ms=value, samples=count, measured_streams=len(values),
                                tied_streams=sum(v == value for v, _ in values))
    return dict(total_streams=len(rows), eligible_streams=eligible, breaches=breaches,
                sparse_crossings=sparse, stage_peaks=peaks)


def print_stages(result):
    latency = result["latency"]
    data = latency["diagnostics"]
    print(f"Receive p99.9 ({latency['window']}): {len(data['breaches'])} breaches among "
          f"{data['eligible_streams']} eligible streams, {data['total_streams']} total, "
          f"{latency['insufficient_streams']} insufficient")
    if data["breaches"]:
        print("Stream  Eligible p99.9 / limit (ms)  Cumulative p99.9 (ms): "
              "prepare  admission  queue  append  receipt-to-append")
        for label in data["breaches"]:
            row = latency["streams"][label]
            timing = result["streams"][label].get("timing") or {}
            values = (timing.get(stage + "_p999_ms")
                      for stage in ("prepare", "admission", "queue", "append", "receive_to_append"))
            print(label, row["peak_p999_ms"], "/", row["limit_ms"],
                  *(value if value is not None else "-" for value in values))
            worst = (timing.get("receive_outliers") or {}).get("worst")
            if worst:
                stages = " ".join(f"{name}={worst[name + '_ms']:.3f}" for name in (
                    "total", "input", "shared_dispatch", "inflate", "decode", "normalize",
                    "admission", "publish", "enqueue") if worst.get(name + "_ms") is not None)
                fill = (f" fill={worst['fill_position']}/{worst['frame_fills']}"
                        if worst.get("frame_fills") else "")
                print(f"  Worst single receive since startup (ms): {stages}{fill}")
    if data["sparse_crossings"]:
        print("Above or at the limit only in undersampled readings: " + ", ".join(data["sparse_crossings"]))
    print("Independent cumulative stage percentiles. Peaks can involve different records and streams.")
    for stage, peak in data["stage_peaks"].items():
        count = "" if peak["samples"] is None else f", {peak['samples']} samples"
        tie = "" if peak["tied_streams"] == 1 else f" ({peak['tied_streams']} streams tied)"
        print(f"Highest {stage} p99.9 across {peak['measured_streams']} streams: "
              f"{peak['p999_ms']} ms on {peak['stream']}{count}{tie}")


def check_buffers(status, live, mode, args):
    burst = status.get("live_burst") or {}
    if args.live_burst_bytes is not None and burst.get("limit_bytes") != args.live_burst_bytes:
        raise RuntimeError("The recorder did not apply the requested live burst budget")
    for stream in live:
        limits = stream.get(mode) or {}
        if args.live_target_ms is not None and limits.get("target_ms") != args.live_target_ms:
            raise RuntimeError("The recorder did not apply the requested replay span")
        # Effective limits can change while a buffer borrows shared capacity.
        events = limits.get("base_events", limits.get("limit_events"))
        size = limits.get("base_bytes", limits.get("limit_bytes"))
        if ((args.live_buffer_events is not None and events != args.live_buffer_events) or
                (args.live_buffer_bytes is not None and size != args.live_buffer_bytes)):
            raise RuntimeError("The recorder did not apply the requested live buffer limits")


def capture(client, args, checks):
    initial, retries = startup(client, args.streams, args.discovery_retries)
    streams = initial["subscriptions"]
    live = [s for s in streams if s["exchange"] == "binance" and s["market"] == "futures"
            and (s["symbol"] == "BTCUSDT" or (s["symbol"] == "ETHUSDT" and s["feed"] == "agg_trades"))]
    print(f"Ready in {initial['uptime_ms']} ms. Recording {len(streams)} streams.", flush=True)
    samples = []
    queues = {}
    observations = {"service": {}, "workload_changed_polls": 0}
    sample_workload(observations, streams)
    integrity = {}
    for stream in streams:
        sample_integrity(integrity.setdefault(stream["id"], {}), stream, fresh_process=True)
    buffers = {s["id"]: {"min_sampled_span_after_eviction_ms": None} for s in live}
    mode = "live_delivery" if args.delivery == "written" else "admitted_delivery"
    check_buffers(initial, live, mode, args)
    stop = Event()
    with ThreadPoolExecutor(4) as pool, ThreadPoolExecutor(4) as downloads:
        mixed = downloads.submit(mixed_reads, client, stop) if args.mixed_reads else None
        tasks = [pool.submit(follow, client, stream, stop, args) for stream in live]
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
                sample_resources(observations, s)
                checks.observe_freshness(s["subscriptions"])
                for stream in s["subscriptions"]:
                    sample_queue(queues, stream)
                    sample_integrity(integrity.setdefault(stream["id"], {}), stream, fresh_process=True)
                    if stream["id"] in buffers:
                        summary = buffers[stream["id"]]
                        buffer = stream.get(mode) or {}
                        sample_span(summary, buffer)
                        # Ignore the initial fill before the first capacity eviction.
                        span = buffer.get("retained_ms")
                        if buffer.get("evicted_events") and buffer.get("readers") and span is not None:
                            previous = summary["min_sampled_span_after_eviction_ms"]
                            if previous is None or span < previous:
                                summary["min_sampled_span_after_eviction_ms"] = span
                    checks.observe(stream, fresh_process=True)
                health = client.get("readiness")
                sample_workload(observations, s["subscriptions"], health)
                unready = {t["id"]: t["reason"] for t in health["streams"] if not t["ready"]}
                errors = {t["id"]: error for t in s["subscriptions"] if (error := stream_error(t))}
                samples.append(dict(ready=health["ready"], unready=unready, cpu=s["cpu_percent"],
                                    stream_errors=errors,
                                    storage_suspended=s["storage_pressure"]["suspended"],
                                    memory=s["memory_bytes"], report_ms=report_ms, uptime_ms=s["uptime_ms"],
                                    writer_queue=s.get("writer_queue"),
                                    cache=sum(t["cache_bytes"] for t in s["subscriptions"])))
            # Transfer all sealed archives while the live readers and writers remain active.
            time.sleep(max(0, start + args.seconds - time.monotonic()))
            before = time.monotonic()
            archives = list(downloads.map(lambda stream: verify(client, stream), streams))
            download_ms = (time.monotonic() - before) * 1000
            status = client.get("status")
            sample_workload(observations, status["subscriptions"])
            elapsed = time.monotonic() - start
        finally:
            stop.set()
        readers = [task.result() for task in tasks]
        mixed_counts = mixed.result() if mixed else None
        if mixed_counts and not all(mixed_counts.values()):
            raise RuntimeError(f"Insufficient mixed-load coverage {mixed_counts}")

    for reader in readers:
        reader.update(buffers[reader["id"]])
    results = dict(started_ms=started_ms, live_target_ms=args.live_target_ms, binary=args.binary.name, codec=args.codec, batch_bytes=args.batch_bytes,
                   writers=args.writers, readers=readers, delivery=args.delivery, discovery_retries=retries,
                   client_p999_limit_ms=args.client_p999_ms, client_histogram_limit_ms=CLIENT_LIMIT_MS,
                   download_ms=download_ms, duration_s=elapsed, mixed_reads=mixed_counts,
                   uptime_s=status["uptime_ms"] / 1000, samples=status["samples"],
                   samples_after_ready=status["samples"] - initial["samples"], polls=len(samples),
                   ready=sum(s["ready"] for s in samples), p999_ms=status["receive_p999_ms"],
                   streams={}, timeline=samples, storage_pressure=status["storage_pressure"],
                   writer_queue=status.get("writer_queue"), history_ready=status.get("history_ready"),
                   live_burst=status.get("live_burst"), storage_forecast=status.get("storage_forecast"),
                   **observations)
    if args.queue_bytes is not None and (status.get("writer_queue") or {}).get("limit_bytes") != args.queue_bytes:
        raise RuntimeError("The recorder did not apply the requested queue byte budget")
    for field in ("cpu", "memory", "report_ms", "cache"):
        values = [s[field] for s in samples if s[field] is not None]
        results[field + "_avg"] = statistics.mean(values) if values else None
        results[field + "_max"] = max(values, default=None)
    checks.observe_freshness(status["subscriptions"])
    for stream in status["subscriptions"]:
        checks.observe(stream, fresh_process=True)
        sample_integrity(integrity.setdefault(stream["id"], {}), stream, fresh_process=True)
        results["streams"][stream["id"]] = {key: stream.get(key) for key in (
            "received", "receive_p999_ms", "gaps", "reconnects", "late_rows", "recovered",
            "queue_capacity", "queue_depth", "queue_activity", "timing", "live_delivery", "admitted_delivery",
            "cache_bytes", "book_mode", "book_sync", "storage", "freshness", "integrity")}
        results["streams"][stream["id"]]["queue_polls"] = queues.get(stream["id"])
        results["streams"][stream["id"]]["last_error"] = stream_error(stream)
    results["integrity_issues"] = {label: check["issues"] for label, check in integrity.items()
                                   if check.get("issues")}
    results["latency"] = checks.report()
    results["latency"]["diagnostics"] = stage_summary(results)
    if args.client_p999_ms is not None:
        states = [r["client_check"] for r in readers]
        results["client_passed"] = ("passed" in states and all(
            s == "passed" or (s == "insufficient" and args.insufficient == "warn") for s in states))
    for label, breaks, windows in archives:
        if label in results["streams"]:
            results["streams"][label].update(archives=windows, id_discontinuities=breaks)
    results["partial_windows_after_ready"] = partial_windows(results)
    results["stale_book_windows_after_ready"] = stale_book_windows(results)
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="Path to the release executable")
    parser.add_argument("report", type=Path, help="A new JSON report file")
    parser.add_argument("--seconds", type=int, default=78, help="65–900 seconds after readiness (default 78)")
    parser.add_argument("--streams", type=int, choices=(12, 32), default=12,
                        help="12 across six venues or 32 across ten")
    parser.add_argument("--writers", type=int, default=0, help="Dedicated writers (0) or shared threads (1-32)")
    parser.add_argument("--discovery-retries", type=int, choices=range(4), default=0,
                        help="Retry only startup subscriptions rejected with HTTP 502 (default 0)")
    parser.add_argument("--queue-bytes", type=int, help="Shared live writer budget in bytes (1 MiB to 1 GiB)")
    parser.add_argument("--live-buffer-events", type=int, help="Base events per stream and delivery mode (16–4096)")
    parser.add_argument("--live-buffer-bytes", type=int, help="Base bytes per stream and delivery mode (256 KiB to 1 MiB)")
    parser.add_argument("--live-target-ms", type=int,
                        help="Live replay span target in milliseconds (0–60000)")
    parser.add_argument("--live-burst-bytes", type=int,
                        help="Shared live burst budget in bytes (0–64 MiB in 256 KiB steps, default off)")
    parser.add_argument("--codec", choices=("zstd", "lz4", "gzip"), default="zstd",
                        help="Journal codec (default zstd)")
    parser.add_argument("--batch-bytes", type=int, choices=(0, 8192, 16384, 32768, 65536),
                        help="Use the binary default when omitted, 0 for adaptive or a fixed byte count")
    parser.add_argument("--delivery", choices=("written", "admitted"), default="written",
                        help="Follow the normal live stream or provisional admission events")
    parser.add_argument("--client-p999-ms", type=positive_ms,
                        help="Optional exclusive bound from recorder receipt to each local live reader")
    parser.add_argument("--mixed-reads", action="store_true",
                        help="Run real History conversions, sealed downloads and ID replay throughout capture")
    latency_options(parser, "1m")
    args = parser.parse_args()
    checks = LatencyChecks(parser, args)
    if args.client_p999_ms is not None and args.client_p999_ms > CLIENT_LIMIT_MS:
        parser.error(f"--client-p999-ms cannot exceed {CLIENT_LIMIT_MS}")
    args.binary = args.binary.resolve(strict=True)
    if not 65 <= args.seconds <= 900 or not 0 <= args.writers <= 32:
        parser.error("Use 65–900 seconds and 0–32 writer threads")
    if args.live_target_ms is not None and not 0 <= args.live_target_ms <= 60_000:
        parser.error("Use a live replay span from 0 to 60000 milliseconds")
    if args.queue_bytes is not None and not (1 << 20) <= args.queue_bytes <= (1 << 30):
        parser.error("Use a queue budget from 1048576 to 1073741824 bytes")
    if args.live_buffer_events is not None and not 16 <= args.live_buffer_events <= 4096:
        parser.error("Use a live buffer from 16 to 4096 events")
    if args.live_buffer_bytes is not None and not (256 << 10) <= args.live_buffer_bytes <= (1 << 20):
        parser.error("Use a live buffer from 262144 to 1048576 bytes")
    if args.live_burst_bytes is not None and (
            not 0 <= args.live_burst_bytes <= 64 << 20 or args.live_burst_bytes % (256 << 10)):
        parser.error("Use a live burst budget from 0 to 67108864 bytes in steps of 262144")
    if args.report.exists() or not args.report.parent.is_dir():
        parser.error("Choose a new file in an existing directory")
    digest = binary_sha256(args.binary)
    with recorder(args) as client:
        result = capture(client, args, checks)
    result["binary_sha256"] = digest
    with os.fdopen(os.open(args.report, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as f:
        json.dump(result, f, indent=2, sort_keys=True, allow_nan=False)
        f.write("\n")
    streams = result["streams"]
    if result["workload_changed_polls"]:
        raise SystemExit("Active workload changed. Check the report.")
    verified = sum(len(s["archives"]) for s in streams.values())
    print(f"Samples {result['samples']}, local p99.9 {result['p999_ms']} ms, "
          f"readiness {result['ready']}/{result['polls']}, verified archives {verified}")
    reserved = result["service"].get("live_burst_reserved_bytes")
    if reserved:
        print(f"Peak sampled live burst reservation {reserved['max']} bytes "
              f"of {(result.get('live_burst') or {}).get('limit_bytes', 'unknown')}")
    for warning in ("history_not_ready_polls", "forecast_cache_limit_exceeded", "forecast_disk_reserve_at_risk"):
        if result.get(warning):
            print(f"{warning} observed in {result[warning]} polls")
    for sample in result["timeline"]:
        if not sample["ready"]:
            print(f"Unready at {sample['uptime_ms']} ms: {sample['unready']}, "
                  f"storage suspended: {sample['storage_suspended']}")
            if sample["stream_errors"]:
                print("Latest stream errors:", sample["stream_errors"])
    print("Stream  Rows  p99.9(ms)  Peak publication lag(ms)  Gaps  Late rows  Reconnects")
    for label, s in streams.items():
        print(label, s["received"], s["receive_p999_ms"], s["storage"]["peak_publication_lag_ms"],
              s["gaps"], s["late_rows"], s["reconnects"])
    for label, s in streams.items():
        queue = s.get("queue_polls") or {}
        if queue.get("recent_peak_rows", 0) * 4 >= s["queue_capacity"] * 3:
            print(f"Queue burst on {label} reached {queue['recent_peak_rows']}/{s['queue_capacity']} rows, "
                  f"{queue['high_total_ms']} ms at or above 75%, peak wait {queue['recent_max_wait_ms']} ms")
    print_latency(result["latency"])
    print_stages(result)
    if result["latency"]["insufficient_streams"]:
        print("Insufficient samples on " + ", ".join(
            label for label, s in result["latency"]["streams"].items() if s["status"] == "insufficient"))
    delivery = "live" if args.delivery == "written" else "admitted"
    for reader in result["readers"]:
        print(f"{reader['id']} {args.delivery} receipt to client p99.9: "
              f"{reader['receive_to_client_p999_ms']} ms over {reader['client_samples']} samples "
              f"({reader['client_check']})")
        span = reader["min_sampled_span_after_eviction_ms"]
        buffer = streams[reader["id"]].get(delivery + "_delivery") or {}
        if "span_polls" in reader:
            print(f"  Short span in {reader['short_span_polls']}/{reader['span_polls']} connected polls, "
                  f"{buffer.get('burst_denials', 'unknown')} burst denials, "
                  f"{buffer.get('trimmed_events', 'unknown')} trimmed events")
        if span is not None:
            print(f"  Smallest sampled span after first eviction: {span} ms, "
                  f"{buffer['evicted_events']} evictions, "
                  f"{buffer.get('evicted_by_bytes', 'unknown')} due to byte limit")
    if not any(not w["partial"] for s in streams.values() for w in s["archives"]):
        print("Only partial windows were sealed. Use at least 130 seconds to cover a complete minute.")
    if result["partial_windows_after_ready"]:
        print("Partial windows starting after readiness (UTC ms):", result["partial_windows_after_ready"])
    refills = {key: stream["book_sync"]["reserve_refills"] for key, stream in streams.items()
               if (stream.get("book_sync") or {}).get("reserve_refills")}
    if refills:
        print("Verified depth reserve refills:", refills)
    if any((s.get(delivery + "_delivery") or {}).get("lag_resets") for s in streams.values()):
        raise SystemExit("Live reader lag caused cursor resets.")
    book_errors = {key: s["book_sync"] for key, s in streams.items()
                   if s.get("book_sync") and (s["book_sync"]["sequence_gaps"] or s["book_sync"]["checksum_errors"])}
    interruptions = {r["id"]: r["interruptions"] for r in result["readers"] if r["interruptions"]}
    if book_errors or interruptions:
        raise SystemExit(f"Coverage issues detected. Book errors: {book_errors}. Live interruptions: {interruptions}.")
    if result["partial_windows_after_ready"] or any(
            s["id_discontinuities"] or s["gaps"] or s["late_rows"]
            or any(w["gaps"] or w.get("pending_checks") for w in s["archives"])
            for s in streams.values()):
        raise SystemExit("Coverage issues detected. Check the report.")
    if result["ready"] != result["polls"] or not all(s["freshness"]["ready"] for s in streams.values()):
        raise SystemExit("Readiness failed. Check the report.")
    if args.strict and result["stale_book_windows_after_ready"]:
        raise SystemExit("Stale or idle book windows detected. Check the report.")
    if args.strict and result["integrity_issues"]:
        raise SystemExit("Stream integrity checks failed. Check integrity_issues in the report.")
    if args.strict and not (result["latency"]["passed"] and result["latency"]["freshness_passed"]
                            and result.get("client_passed", True)):
        raise SystemExit("Latency or freshness checks failed. Check the report for breaches and insufficient samples.")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    main()
