#!/usr/bin/env python3
"""Sample an existing Tickache workload without subscribing or changing settings."""

import argparse
from contextlib import closing
import http.client
import json
import math
import os
from pathlib import Path
import re
import stat
import sys
import tempfile
import time
from urllib.parse import urlsplit

MAX_STREAMS = 128
MAX_RESPONSE = 2 * 1024 * 1024


def token_from(path):
    # Check the opened file, including when the service rotates a credential.
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as file:
        mode = os.fstat(file.fileno()).st_mode
        if not stat.S_ISREG(mode) or mode & 0o077:
            raise PermissionError("Use a private regular token file with mode 0600 or 0400")
        token = file.read(66)
        if not re.fullmatch(rb"[0-9a-fA-F]{64}\n?", token):
            raise PermissionError("Invalid token file")
        return token.strip().decode("ascii")


def request(server, path, token, timeout):
    # http.client does not follow redirects or forward credentials to a proxy.
    connection = http.client.HTTPSConnection if server.scheme == "https" else http.client.HTTPConnection
    with closing(connection(server.hostname, server.port, timeout=timeout)) as client:
        client.request("GET", "/api/v1/" + path, headers={"Authorization": "Bearer " + token})
        response = client.getresponse()
        if response.status in (401, 403):
            raise PermissionError("Token rejected")
        if path == "readiness" and response.status == 404:
            return None
        if response.status != 200 and not (path == "readiness" and response.status == 503):
            raise ValueError("API request failed")
        raw = response.read(MAX_RESPONSE + 1)
        if len(raw) > MAX_RESPONSE:
            raise ValueError("Oversized API response")
        value = json.loads(raw)
        if not isinstance(value, dict):
            raise ValueError("Invalid API response")
        return value


def increment(target, key):
    target[key] = target.get(key, 0) + 1


def record(target, **metrics):
    for name, value in metrics.items():
        if type(value) not in (int, float) or not math.isfinite(value):
            continue
        numbers = target.setdefault(name, {"first": value, "max": value, "min": value})
        numbers.update(last=value, max=max(numbers["max"], value), min=min(numbers["min"], value))


def valid_stream(stream):
    return (isinstance(stream, dict) and isinstance(stream.get("id"), str)
            and re.fullmatch(r"[a-zA-Z0-9_-]{1,160}", stream["id"]))


def sample(report, status, readiness):
    streams = status["subscriptions"]
    if not isinstance(streams, list) or not all(map(valid_stream, streams)):
        raise ValueError("Invalid subscription list")
    if readiness is None:
        increment(report, "readiness_unsupported")
    elif readiness.get("ready") is True:
        increment(report, "ready")
    elif readiness.get("ready") is False:
        increment(report, "not_ready")
    else:
        raise ValueError("Invalid readiness")
    pressure = status.get("storage_pressure", {})
    if pressure.get("suspended"):
        increment(report, "pressure_suspensions")
        reason = pressure.get("reason")
        if reason not in ("cache_limit", "disk_reserve", "disk_unavailable"):
            reason = "unknown"
        increment(report["pressure_reasons"], reason)
    service = report["service"]
    if status["uptime_ms"] < service.get("uptime_ms", {}).get("last", 0):
        increment(report, "uptime_drops")
    record(service, **{k: status.get(k) for k in (
        "cpu_percent", "memory_bytes", "disk_free_bytes", "uptime_ms",
        "receive_p999_ms", "samples", "host_cpu_percent", "host_memory_bytes",
    )})
    record(service, subscriptions=len(streams), cache_bytes=sum(s.get("cache_bytes", 0) for s in streams))
    record(service, max_cache_bytes=pressure.get("max_cache_bytes"),
           min_free_bytes=pressure.get("min_free_bytes"))
    forecast = status.get("storage_forecast", {})
    record(service, projected_cache_bytes=forecast.get("projected_cache_bytes"),
           forecast_enabled_streams=forecast.get("enabled_streams"),
           forecast_sampled_streams=forecast.get("sampled_streams"))
    for flag in ("cache_limit_exceeded", "disk_reserve_at_risk"):
        if forecast.get(flag) is True:
            increment(report, "forecast_" + flag)
    for stream in streams:
        history = report["streams"]
        if stream["id"] not in history and len(history) >= MAX_STREAMS:
            increment(report, "untracked_stream_samples")
            continue
        summary = history.setdefault(stream["id"], {})
        increment(summary, "polls")
        quality = stream.get("quality", {})
        fresh = stream.get("freshness", {})
        sync = stream.get("book_sync", {})
        storage = stream.get("storage", {})
        integrity = stream.get("integrity", {})
        assessment = quality.get("assessment")
        if assessment not in ("healthy", "slow", "idle", "clock_skew", "paused", "connecting",
                              "retrying", "failed", "insufficient", "waiting", "no_timestamp", "suspended"):
            assessment = "unknown"
        increment(summary.setdefault("quality_counts", {}), assessment)
        if fresh.get("ready") is False:
            increment(summary, "not_ready")
        age = quality.get("trade_age_ms") or quality.get("source_age_ms") or {}
        record(summary, **{k: stream.get(k) for k in (
            "receive_p999_ms", "received", "reconnects", "late_rows", "gaps", "recovered",
            "queue_depth", "queue_capacity", "snapshot_count", "cache_bytes",
        )})
        record(summary,
               window_samples=quality.get("samples"),
               local_window_p999_ms=quality.get("local_queue_ms", {}).get("p999"),
               source_window_p95_ms=age.get("p95"),
               source_age_ms=fresh.get("source_age_ms", quality.get("since_trade_ms", quality.get("since_source_ms"))),
               receive_age_ms=fresh.get("receive_age_ms", quality.get("since_update_ms")),
               watchdog_reconnects=fresh.get("watchdog_reconnects"),
               sequence_gaps=sync.get("sequence_gaps"), resync_count=sync.get("resync_count"),
               checksum_errors=sync.get("checksum_errors"), allocated_bytes=storage.get("allocated_bytes"),
               peak_queue_depth=storage.get("peak_queue_depth"),
               projected_archive_bytes=storage.get("projected_archive_bytes"),
               forecast_windows=storage.get("forecast_windows"),
               batch_bytes=storage.get("batch_bytes"),
               peak_seal_ms=storage.get("peak_seal_ms"),
               last_publication_lag_ms=storage.get("last_publication_lag_ms"),
               peak_publication_lag_ms=storage.get("peak_publication_lag_ms"),
               write_bytes_per_second=storage.get("write_bytes_per_second"),
               quarantined_windows=integrity.get("quarantined_windows"),
               quarantined_journals=integrity.get("quarantined_journals"))


def publish(path, report):
    output = tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False)
    try:
        with output:
            json.dump(report, output, indent=2, sort_keys=True, allow_nan=False)
            output.write("\n")
        os.replace(output.name, path)
    finally:
        Path(output.name).unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", default="http://127.0.0.1:8787", help="HTTP loopback or HTTPS origin")
    parser.add_argument("--token-file", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True, help="A new private summary file")
    parser.add_argument("--duration-seconds", type=int, default=86400)
    parser.add_argument("--interval-seconds", type=int, default=30)
    args = parser.parse_args()
    if args.duration_seconds < 1 or args.interval_seconds < 1:
        parser.error("Duration and interval must be positive")
    server = urlsplit(args.api)
    if (not server.hostname or server.username is not None or server.path not in ("", "/")
            or server.query or server.fragment or server.port == 0 or not (
                server.scheme == "https" or
                (server.scheme == "http" and server.hostname in ("127.0.0.1", "::1", "localhost")))):
        parser.error("Use an HTTPS origin or HTTP on loopback without a path or credentials")
    token_from(args.token_file)
    os.close(os.open(args.output, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
    start = time.monotonic()
    deadline = start + args.duration_seconds
    report = {
        "started_ms": time.time_ns() // 1_000_000, "interval_seconds": args.interval_seconds,
        "duration_seconds": args.duration_seconds, "complete": False, "successful_polls": 0,
        "expected_polls": (args.duration_seconds + args.interval_seconds - 1) // args.interval_seconds,
        "failed_polls": 0, "ready": 0, "not_ready": 0, "readiness_unsupported": 0,
        "pressure_suspensions": 0, "pressure_reasons": {}, "uptime_drops": 0,
        "untracked_stream_samples": 0, "service": {}, "streams": {},
    }
    while time.monotonic() < deadline:
        token = token_from(args.token_file)
        try:
            timeout = min(10, args.interval_seconds)
            status = request(server, "status", token, timeout)
            readiness = request(server, "readiness", token, timeout)
            sample(report, status, readiness)
            increment(report, "successful_polls")
        except PermissionError:
            raise
        except (OSError, http.client.HTTPException, ValueError, KeyError, TypeError, AttributeError):
            increment(report, "failed_polls")
        report["updated_ms"] = time.time_ns() // 1_000_000
        publish(args.output, report)
        # Skip missed slots instead of sending catch-up bursts to a busy server.
        now = time.monotonic()
        next_slot = start + (1 + (now - start) // args.interval_seconds) * args.interval_seconds
        time.sleep(max(0, min(next_slot, deadline) - now))
    report["complete"] = True
    report["elapsed_seconds"] = round(time.monotonic() - start, 3)
    report["missed_polls"] = report["expected_polls"] - report["successful_polls"] - report["failed_polls"]
    publish(args.output, report)
    print("Successful polls", report["successful_polls"], "failed polls", report["failed_polls"])
    return int(report["successful_polls"] != report["expected_polls"])


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(130)
    except (OSError, ValueError) as error:
        print("Monitor stopped.", type(error).__name__, "Check API origin, token and output file.", file=sys.stderr)
        sys.exit(2)
