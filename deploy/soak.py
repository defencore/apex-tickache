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
HISTOGRAM_PATH = "status?receive_histogram=true"
# The recorder can return 32 streams and a process histogram. Each has
# 2,048 linear bins and 16 bins per doubling for 53 more powers of two.
MAX_BINS = 2048 + 16 * 53
MAX_HISTOGRAM_RESPONSE = 8 * 1024 * 1024
WINDOWS = ("1m", "5m", "15m")


def positive_ms(value):
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise argparse.ArgumentTypeError("Use a positive, finite duration in ms")
    return number


def override(value):
    label, _, limit = value.partition("=")
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,160}", label) or not limit:
        raise argparse.ArgumentTypeError("Use NAME=MS")
    return label, positive_ms(limit)


def latency_options(parser, default_window):
    group = parser.add_argument_group("Local receive latency")
    group.add_argument("--strict", action="store_true",
                       help="Require a stable active workload, integrity, latency and freshness checks, uninterrupted readiness and no restarts")
    group.add_argument("--receive-window", choices=("total", *WINDOWS), default=default_window,
                       help=f"Check latency since monitoring began or a rolling window (default {default_window})")
    group.add_argument("--p999-ms", type=positive_ms, default=2.0,
                       help="Exclusive upper bound for each stream's p99.9 (default 2)")
    group.add_argument("--exchange-p999-ms", metavar="EXCHANGE=MS", type=override, action="append",
                       default=[], help="Override the bound for all streams on a venue, repeatable")
    group.add_argument("--stream-p999-ms", metavar="ID=MS", type=override, action="append",
                       default=[], help="Override the stream's venue or default bound, repeatable")
    group.add_argument("--min-samples", type=int, default=1000,
                       help="Minimum samples in the same reading as the percentile (default 1000)")
    group.add_argument("--insufficient", choices=("fail", "warn"), default="fail",
                       help="Strict policy for streams without enough samples (default fail)")
    group.add_argument("--stream-freshness-ms", metavar="ID=MS", type=override, action="append",
                       default=[], help="Require progress and fresh data at every poll for this stream, repeatable")
    group.add_argument("--freshness-only", metavar="ID=MS", type=override, action="append", default=[],
                       help="Require progress and freshness instead of p99.9 on this sparse stream, repeatable")
    group.add_argument("--availability-only", metavar="ID", action="append", default=[],
                       help="Only for liquidations. Require a live, ready feed even without events, repeatable")


class HistogramError(ValueError):
    """Missing or malformed inputs cannot certify a measurement interval."""


class IntervalHistogram:
    """Retain the first and previous counters, independent of the run length."""

    def __init__(self):
        self.epoch = None
        self.resets = 0
        self.previous = {}

    def measure(self, histogram, samples):
        if not isinstance(histogram, dict):
            raise HistogramError("Missing receive_histogram. Use a newer recorder or a rolling window.")
        epoch = histogram.get("epoch")
        pairs = histogram.get("bins")
        if (not isinstance(epoch, str) or not re.fullmatch(r"[a-f0-9]{32}", epoch)
                or not isinstance(pairs, list) or len(pairs) > MAX_BINS
                or type(samples) is not int or not 0 <= samples < 2**64):
            raise HistogramError("Invalid receive histogram header")
        current = {}
        previous_bound = -1
        for pair in pairs:
            if not isinstance(pair, list) or len(pair) != 2:
                raise HistogramError("Invalid receive histogram entry")
            bound, count = pair
            if (type(bound) not in (int, float) or not 0 <= bound <= (2**64 / 1000)
                    or bound <= previous_bound or type(count) is not int or count <= 0):
                raise HistogramError("Invalid receive histogram bound or count")
            current[bound] = count
            previous_bound = bound
        if sum(current.values()) != samples:
            raise HistogramError("Receive histogram disagrees with the sample count")
        if epoch != self.epoch or any(current.get(k, 0) < n for k, n in self.previous.items()):
            # A new worker may already have more samples than the old one.
            # Never mix populations, even if the subscription ID is unchanged.
            self.resets += int(self.epoch is not None)
            self.epoch = epoch
            self.baseline = current
            self.start = samples
        self.previous = current
        measured = samples - self.start
        if not measured:
            return 0, None
        # Match the recorder's nearest rank. Discard exactly floor(n / 1000)
        # observations from the slowest end of the measured population.
        skip = measured // 1000
        for bound in reversed(current):
            skip -= current[bound] - self.baseline.get(bound, 0)
            if skip < 0:
                return measured, bound
        raise HistogramError("Missing receive histogram rank")


class LatencyChecks:
    """Keep the worst eligible reading for each active stream, never pool percentiles."""

    def __init__(self, parser, args):
        if args.min_samples < 1:
            parser.error("--min-samples must be positive")
        self.args = args
        self.venues = dict(args.exchange_p999_ms)
        self.limits = dict(args.stream_p999_ms)
        ages = dict(args.stream_freshness_ms)
        self.sparse = dict(args.freshness_only)
        self.quiet = set(args.availability_only)
        if any(not re.fullmatch(r"[a-zA-Z0-9_-]{1,160}", name) for name in self.quiet):
            parser.error("Invalid --availability-only stream ID")
        exempt = self.sparse.keys() | self.quiet
        if (len(exempt) != len(args.freshness_only) + len(args.availability_only)
                or exempt.intersection(ages) or exempt.intersection(self.limits)):
            parser.error("Specify only one sparse policy per stream, without another per-stream limit")
        if (len(self.venues) != len(args.exchange_p999_ms) or len(self.limits) != len(args.stream_p999_ms)
                or len(ages) != len(args.stream_freshness_ms)):
            parser.error("Specify each exchange or stream limit only once")
        ages.update(self.sparse)
        ages.update(dict.fromkeys(self.quiet))
        self.streams = {}
        self.histograms = {}
        self.service_histogram = IntervalHistogram()
        self.freshness = {label: dict(limit_ms=limit, polls=0, missing_polls=0, failed_polls=0,
                                      clock_skew_polls=0, unready_polls=0, stale_polls=0, invalid_polls=0,
                                      progress_polls=0, resets=0, max_receive_age_ms=None, max_source_age_ms=None)
                          for label, limit in ages.items()}

    def observe_freshness(self, streams):
        """Include quiet polls. Keep aging and stalled counters independent of percentile eligibility."""
        if not self.freshness:
            return
        current = {s["id"]: s for s in streams}
        for label, row in self.freshness.items():
            row["polls"] += 1
            stream = current.get(label)
            if stream is None or stream.get("state") == "paused":
                row["missing_polls"] += 1
                continue
            fresh = stream.get("freshness") or {}
            quality = stream.get("quality") or {}
            sample_skew(row, quality)
            # An unchanged current candle is a successful poll without an admission.
            quiet = label in self.quiet
            candle = stream.get("feed") == "kline"
            counter = quality.get("last_poll_ms") if candle else stream.get("received")
            row["basis"] = "current_candle_poll" if candle else "receipt_and_source"
            skew = quality.get("clock_skew") is True or quality.get("assessment") == "clock_skew"
            unready = fresh.get("ready") is not True
            stale = invalid = False
            if type(counter) is int and counter >= 0:
                previous = row.get("last_counter", counter)
                row["last_counter"] = counter
                row["progress_polls"] += int(counter > previous)
                row["resets"] += int(counter < previous)
            else:
                invalid = True
            keys = ("receive_age_ms",) if candle else ("receive_age_ms", "source_age_ms")
            if quiet:
                row["basis"] = "liquidation_availability"
                invalid |= stream.get("feed") != "liquidations" or stream.get("state") != "live"
                keys = ()
            for key in keys:
                age = fresh.get(key)
                if type(age) is not int or age < 0:
                    invalid = True
                    continue
                row["max_" + key] = max(age, row["max_" + key] or 0)
                stale |= age >= row["limit_ms"]
            # Reasons can overlap. Count each failed poll once.
            row["clock_skew_polls"] += int(skew)
            row["unready_polls"] += int(unready)
            row["invalid_polls"] += int(invalid)
            row["stale_polls"] += int(stale)
            row["failed_polls"] += int(skew or unready or stale or invalid)

    def observe(self, stream, *, fresh_process=False):
        if stream.get("state") == "paused":
            return
        label = stream["id"]
        venue = label.split("-", 1)[0]
        received = stream.get("received", 0)
        if type(received) is not int or received < 0:
            raise ValueError("Invalid received count")
        row = self.streams.setdefault(label, dict(
            exchange=venue, max_samples=0, eligible_readings=0, observed_p999_ms=None, peak_p999_ms=None,
            limit_ms=self.limits.get(label, self.venues.get(venue, self.args.p999_ms)),
            status="insufficient", new_samples=0, baseline=0 if fresh_process else received,
            last_received=0 if fresh_process else received))
        if label in self.sparse or label in self.quiet:
            row["status"] = "freshness_only" if label in self.sparse else "availability_only"
            row["limit_ms"] = None
        # A pre-existing stream may expose hours of old measurements on an idle connection.
        previous, row["last_received"] = row["last_received"], received
        if received < previous:
            row["baseline"] = received
        row["new_samples"] = received - row["baseline"]
        if row["limit_ms"] is None:
            return
        if self.args.receive_window == "total" and not fresh_process:
            histogram = self.histograms.setdefault(label, IntervalHistogram())
            count, value = histogram.measure(stream.get("receive_histogram"), received)
            row["baseline"] = received - count
            row["new_samples"] = count
            if histogram.resets:
                row["histogram_resets"] = histogram.resets
            if not count:
                row.pop("last_p999_ms", None)
                return
        elif self.args.receive_window == "total":
            count, value = received, stream.get("receive_p999_ms")
        else:
            windows = (stream.get("timing") or {}).get("receive_windows") or {}
            sample = windows.get(self.args.receive_window) or {}
            count, value = sample.get("samples"), sample.get("p999_ms")
        if (received <= previous or type(count) is not int or type(value) not in (int, float)
                or not math.isfinite(value) or value < 0):
            return
        # The entire rolling histogram must be accounted for by new rows.
        if not fresh_process and count > row["new_samples"]:
            return
        row["last_p999_ms"] = value
        row["max_samples"] = max(row["max_samples"], count)
        row["observed_p999_ms"] = max(row["observed_p999_ms"] or 0, value)
        if min(count, row["new_samples"]) >= self.args.min_samples:
            row["eligible_readings"] += 1
            row["peak_p999_ms"] = max(row["peak_p999_ms"] or 0, value)
            row["status"] = "failed" if row["peak_p999_ms"] >= row["limit_ms"] else "passed"

    def report(self, untracked=0):
        venues = {}
        for label, row in self.streams.items():
            venue = venues.setdefault(row["exchange"], dict(passed=0, failed=0, insufficient=0,
                                                             freshness_only=0, availability_only=0,
                                                             worst_stream=None, worst_p999_ms=None))
            venue[row["status"]] += 1
            peak = row["peak_p999_ms"]
            if peak is not None and (venue["worst_p999_ms"] is None or peak > venue["worst_p999_ms"]):
                venue.update(worst_stream=label, worst_p999_ms=peak)
        missing = sorted((self.venues.keys() - venues.keys())
                         | ((self.limits.keys() | self.freshness.keys()) - self.streams.keys()))
        insufficient = sum(v["insufficient"] for v in venues.values())
        failed = sum(v["failed"] for v in venues.values())
        eligible = sum(v["passed"] + v["failed"] for v in venues.values())
        under_sampled = insufficient and (not eligible or self.args.insufficient == "fail")
        reset_streams = sorted(label for label, hist in self.histograms.items() if hist.resets)
        passed = bool(self.streams) and not (missing or failed or untracked or under_sampled
                                             or reset_streams or self.service_histogram.resets)
        freshness = {}
        for label, row in self.freshness.items():
            sufficient = row["polls"] >= 2 if label in self.quiet else row["progress_polls"] > 0
            status = "passed" if sufficient else "insufficient"
            if row["missing_polls"] or row["failed_polls"] or row["resets"]:
                status = "failed"
            freshness[label] = dict(row, status=status)
        sparse_passed = all(freshness[label]["status"] == "passed" for label in self.sparse.keys() | self.quiet)
        return dict(strict=self.args.strict, passed=passed and sparse_passed, admission_passed=passed,
                    window=self.args.receive_window, histogram_reset_streams=reset_streams,
                    service_histogram_resets=self.service_histogram.resets,
                    freshness_only_streams=len(self.sparse), availability_only_streams=len(self.quiet),
                    freshness=freshness, freshness_passed=all(r["status"] == "passed" for r in freshness.values()),
                    min_samples=self.args.min_samples, insufficient_policy=self.args.insufficient,
                    insufficient_streams=insufficient, failed_streams=failed, unmatched_limits=missing,
                    exchanges=venues, streams=self.streams)


def print_latency(report):
    for venue, row in sorted(report["exchanges"].items()):
        peak = row["worst_p999_ms"]
        worst = f"{peak} ms on {row['worst_stream']}" if peak is not None else "no eligible readings"
        print(f"{venue} receive p99.9 ({report['window']}): {worst}, "
              f"{row['failed']} failed, {row['insufficient']} insufficient, "
              f"{row['freshness_only']} freshness only, {row['availability_only']} availability only")
    if report["histogram_reset_streams"] or report["service_histogram_resets"]:
        print("Receive histograms reset. Review the process and stream epochs.")
    for key in report["unmatched_limits"]:
        print("No active stream matched limit", key)
    for label, row in report["freshness"].items():
        check = "availability" if row["limit_ms"] is None else f"freshness (<{row['limit_ms']} ms)"
        print(f"{label} {check} {row['status']}, "
              f"{row['progress_polls']} polls with progress, {row['missing_polls']} missing, "
              f"{row['failed_polls']} failed, {row['resets']} counter resets")
        if row["failed_polls"]:
            print(f"  Clock skew {row['clock_skew_polls']}, unready {row['unready_polls']}, "
                  f"stale {row['stale_polls']}, invalid samples {row['invalid_polls']}")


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
        limit = MAX_HISTOGRAM_RESPONSE if path == HISTOGRAM_PATH else MAX_RESPONSE
        raw = response.read(limit + 1)
        if len(raw) > limit:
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


def sample_resources(report, status):
    """Aggregate advisory signals independently of recorder readiness."""
    service = report["service"]
    if type(status.get("history_ready")) is bool:
        increment(report, "history_ready_polls" if status["history_ready"] else "history_not_ready_polls")
    burst = status.get("live_burst") or {}
    forecast = status.get("storage_forecast") or {}
    record(service, live_burst_limit_bytes=burst.get("limit_bytes"),
           live_burst_reserved_bytes=burst.get("reserved_bytes"),
           projected_cache_bytes=forecast.get("projected_cache_bytes"),
           cache_limit_eta_ms=forecast.get("cache_limit_eta_ms"),
           disk_reserve_eta_ms=forecast.get("disk_reserve_eta_ms"),
           forecast_enabled_streams=forecast.get("enabled_streams"),
           forecast_sampled_streams=forecast.get("sampled_streams"),
           forecast_estimated_streams=forecast.get("estimated_streams"),
           forecast_incomplete_streams=forecast.get("incomplete_streams"))
    for flag in ("cache_limit_exceeded", "disk_reserve_at_risk"):
        if forecast.get(flag) is True:
            increment(report, "forecast_" + flag)


def sample_span(summary, buffer, prefix=""):
    # A disconnected ring can retain a short span during its grace period.
    if buffer.get("readers") and type(buffer.get("short_span")) is bool:
        increment(summary, prefix + "span_polls")
        key = prefix + "short_span_polls"
        summary[key] = summary.get(key, 0) + int(buffer["short_span"])


def valid_stream(stream):
    return (isinstance(stream, dict) and isinstance(stream.get("id"), str)
            and re.fullmatch(r"[a-zA-Z0-9_-]{1,160}", stream["id"]))


def sample_skew(summary, quality):
    # Poll counts measure exposure. The independent input counter only
    # advances once per affected record, regardless of how often we poll.
    total = quality.get("clock_skew_rows_total")
    if type(total) is int and total >= 0:
        previous = summary.get("last_clock_skew_rows_total", total)
        summary["last_clock_skew_rows_total"] = total
        if total < previous:
            increment(summary, "clock_skew_counter_resets")
        else:
            summary["new_clock_skew_rows"] = summary.get("new_clock_skew_rows", 0) + total - previous
    details = quality.get("clock_skew_details") or {}
    if details:
        record(summary, **{key: details.get(key) for key in (
            "min_receipt_interval_ms", "min_source_age_ms", "min_exchange_processing_ms",
            "min_delivery_ms", "poll_ahead_ms", "affected_rows")})
        if type(details.get("last_ms")) is int:
            summary["last_clock_skew_ms"] = details["last_ms"]


def sample_integrity(summary, stream, *, fresh_process=False):
    """Track active gauges and positive counter deltas, including after a reset."""
    if stream.get("state") == "paused":
        return
    counts = summary.setdefault("last_counters", {})
    issues = summary.setdefault("issues", {})
    sync = stream.get("book_sync") or {}
    integrity = stream.get("integrity") or {}
    counters = {
        "late_rows": stream.get("late_rows"),
        "sequence_gaps": sync.get("sequence_gaps"),
        "checksum_errors": sync.get("checksum_errors"),
        "quarantined_windows": integrity.get("quarantined_windows"),
        "quarantined_journals": integrity.get("quarantined_journals"),
        "check_errors": integrity.get("check_errors"),
        "lag_resets": (stream.get("live_delivery") or {}).get("lag_resets"),
        "admitted_lag_resets": (stream.get("admitted_delivery") or {}).get("lag_resets"),
    }
    for key, value in counters.items():
        if value is None:
            continue  # Older versions and streams without a book or reader.
        if type(value) is not int or value < 0:
            raise ValueError("Invalid integrity counter")
        previous = counts.get(key, 0 if fresh_process else value)
        counts[key] = value
        if value > previous:
            issues[key] = issues.get(key, 0) + value - previous
    # A hole can disappear during retention or after a repair. Preserve the
    # peak seen. Pending verification is allowed to complete before the end.
    coverage = stream.get("kline_coverage") or {}
    missing = coverage.get("missing_intervals", 0)
    pending = coverage.get("pending_intervals", 0)
    overdue = coverage.get("overdue_intervals", missing)
    if (any(type(v) is not int or v < 0 for v in (pending, overdue, missing))
            or pending > 1 or pending + overdue != missing):
        raise ValueError("Invalid candle coverage")
    if pending:
        increment(summary, "pending_candle_polls")
    # Older recorders do not separate unsettled closes from overdue gaps.
    for key, value in (("gaps", stream.get("gaps", 0)),
                       ("missing_intervals", overdue),
                       ("pending_checks", stream.get("pending_checks", 0))):
        if type(value) is not int or value < 0:
            raise ValueError("Invalid coverage count")
        if key == "pending_checks":
            issues.pop(key, None)
        if value:
            issues[key] = max(issues.get(key, 0), value)
    # Completing a check clears pending_checks even if some fills could
    # not be recovered. Preserve that outcome when the window expires.
    outcome = stream.get("reconciliation")
    if outcome in ("partial", "unrecoverable"):
        increment(issues, "reconciliation_" + outcome + "_polls")
    elif outcome not in (None, "verified", "recovered"):
        raise ValueError("Invalid trade reconciliation result")
    if stream.get("state") == "suspended":
        increment(issues, "suspended_polls")


def sample_outliers(summary, timing):
    outliers = timing.get("receive_outliers") or {}
    count = outliers.get("rows_total")
    if type(count) is not int or count < 0:
        return
    record(summary, receive_outlier_rows_total=count)
    # Preserve complete stage vectors. Never combine independent stage maxima
    # into a synthetic sample or copy upstream messages into the report.
    for key in ("latest", "worst"):
        row = outliers.get(key)
        fields = ("received_ms", "total_ms", "input_ms", "shared_dispatch_ms", "inflate_ms",
                  "decode_ms", "normalize_ms", "admission_ms",
                  "publish_ms", "enqueue_ms", "fill_position", "frame_fills")
        if not isinstance(row, dict):
            continue
        values = {name: row[name] for name in fields
                  if type(row.get(name)) in (int, float) and math.isfinite(row[name])}
        target = key + "_receive_outlier"
        if "total_ms" in values and (key == "latest" or
                values["total_ms"] > summary.get(target, {}).get("total_ms", -1)):
            summary[target] = values


def sample_workload(report, streams, readiness=None):
    """Pin the first active set. A healthy idle recorder cannot pass a workload test."""
    ids = {s["id"] for s in streams if s.get("state") != "paused"}
    required = set(report.setdefault("expected_stream_ids", sorted(ids)[:MAX_STREAMS]))
    versions = report.setdefault("expected_config_versions", {})
    counters = report.setdefault("last_received_counts", {})
    changed, resets = set(), set()
    for stream in streams:
        label = stream["id"]
        if label not in required or stream.get("state") == "paused":
            continue
        version = stream.get("config_version")
        if version is not None and (not isinstance(version, str) or not re.fullmatch(r"[0-9a-f]{64}", version)):
            raise ValueError("Invalid stream configuration version")
        if version != versions.setdefault(label, version):
            changed.add(label)
        count = stream.get("received")
        if type(count) is int and count >= 0:
            if count < counters.get(label, 0):
                resets.add(label)
            counters[label] = count
        elif label in counters:
            resets.add(label)
    missing, extra = required - ids, ids - required
    # /status and /readiness can straddle a pause or a reconfiguration.
    if readiness is not None and "streams" in readiness:
        observed = readiness["streams"]
        if not isinstance(observed, list) or not all(map(valid_stream, observed)):
            raise ValueError("Invalid readiness streams")
        ready_ids = {s["id"] for s in observed}
        missing.update(required - ready_ids)
        extra.update(ready_ids - required)
    if missing or extra or changed or resets:
        increment(report, "workload_changed_polls")
        # Keep one bounded diagnostic, even when IDs change on every poll.
        report.setdefault("first_workload_change", dict(
            missing=sorted(missing)[:MAX_STREAMS], unexpected=sorted(extra)[:MAX_STREAMS],
            reconfigured=sorted(changed), counter_resets=sorted(resets)))


def sample(report, status, readiness, checks=None):
    streams = status["subscriptions"]
    if not isinstance(streams, list) or not all(map(valid_stream, streams)):
        raise ValueError("Invalid subscription list")
    sample_workload(report, streams, readiness)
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
    uptime = status["uptime_ms"]
    if type(uptime) is not int or uptime < 0:
        raise ValueError("Invalid recorder uptime")
    if uptime < service.get("uptime_ms", {}).get("last", 0):
        increment(report, "uptime_drops")
    # A young recorder can restart between polls and already exceed its
    # previous uptime. Older recorders only expose the uptime counter.
    instance = status.get("instance_id")
    if instance is not None:
        if not isinstance(instance, str) or not re.fullmatch(r"[a-f0-9]{32}", instance):
            raise ValueError("Invalid recorder instance")
        if report.get("last_instance_id", instance) != instance:
            increment(report, "instance_changes")
        report["last_instance_id"] = instance
    elif "last_instance_id" in report:
        increment(report, "missing_instance_polls")
    record(service, **{k: status.get(k) for k in (
        "cpu_percent", "memory_bytes", "disk_free_bytes", "uptime_ms",
        "receive_p999_ms", "samples", "host_cpu_percent", "host_memory_bytes",
    )})
    record(service, subscriptions=len(streams), cache_bytes=sum(s.get("cache_bytes", 0) for s in streams))
    record(service, max_cache_bytes=pressure.get("max_cache_bytes"),
           min_free_bytes=pressure.get("min_free_bytes"))
    queue = status.get("writer_queue") or {}
    record(service, writer_queue_limit_bytes=queue.get("limit_bytes"),
           writer_queue_used_bytes=queue.get("used_bytes"), writer_queue_waits=queue.get("waits"))
    sample_resources(report, status)
    if checks is not None:
        if checks.args.receive_window == "total":
            count, p999 = checks.service_histogram.measure(status.get("receive_histogram"), status.get("samples"))
            record(service, measured_samples=count, measured_receive_p999_ms=p999)
        checks.observe_freshness(streams)
    for stream in streams:
        history = report["streams"]
        if stream["id"] not in history and len(history) >= MAX_STREAMS:
            increment(report, "untracked_stream_samples")
            continue
        summary = history.setdefault(stream["id"], {})
        increment(summary, "polls")
        sample_integrity(summary.setdefault("integrity", {}), stream)
        quality = stream.get("quality") or {}
        sample_skew(summary, quality)
        fresh = stream.get("freshness") or {}
        sync = stream.get("book_sync") or {}
        storage = stream.get("storage") or {}
        integrity = stream.get("integrity") or {}
        assessment = quality.get("assessment")
        if assessment not in ("healthy", "slow", "idle", "clock_skew", "paused", "connecting",
                              "receipt_only", "book_anomaly",
                              "retrying", "failed", "insufficient", "waiting", "no_timestamp", "suspended"):
            assessment = "unknown"
        increment(summary.setdefault("quality_counts", {}), assessment)
        if fresh.get("ready") is False:
            increment(summary, "not_ready")
        if fresh.get("reason") == "book_anomaly":
            increment(summary, "persistent_book_anomaly_polls")
        delivery = stream.get("live_delivery") or {}
        admitted = stream.get("admitted_delivery") or {}
        timing = stream.get("timing") or {}
        sample_outliers(summary, timing)
        if checks is not None:
            checks.observe(stream)
        for window in WINDOWS:
            values = (timing.get("receive_windows") or {}).get(window)
            if values:
                windows = summary.setdefault("receive_windows", {})
                record(windows.setdefault(window, {}), samples=values.get("samples"),
                       p99_ms=values.get("p99_ms"), p999_ms=values.get("p999_ms"))
        activity = stream.get("queue_activity") or {}
        record(summary, **{"queue_" + key: activity.get(key) for key in (
            "pending_rows", "oldest_ms", "recent_peak_rows", "recent_max_wait_ms", "high_total_ms",
            "timer_promotions",
        )})
        for mode, buffer in (("live", delivery), ("admitted", admitted)):
            sample_span(summary, buffer, mode + "_")
            record(summary, **{mode + "_" + key: buffer.get(key) for key in (
                "retained_events", "retained_bytes", "retained_ms", "limit_events", "limit_bytes",
                "base_events", "base_bytes", "target_ms", "burst_denials", "trimmed_events",
                "evicted_events", "evicted_by_bytes", "expired_cursors",
            )})
        record(summary, live_readers=delivery.get("readers"),
               max_pending_events=delivery.get("max_pending_events"),
               lag_resets=delivery.get("lag_resets"),
               admitted_readers=admitted.get("readers"),
               admitted_max_pending_events=admitted.get("max_pending_events"),
               admitted_lag_resets=admitted.get("lag_resets"),
               consecutive_book_anomalies=(quality.get("order_book") or {}).get("consecutive_anomalies"))
        record(summary, **{k: timing.get(k) for k in (
            "input_p999_ms", "normalize_p999_ms", "shared_dispatch_p999_ms", "shared_frames",
            "disk_wait_p999_ms", "disk_wait_samples",
            "disk_permit_p999_ms", "disk_dispatch_p999_ms", "disk_work_p999_ms",
            "disk_write_p999_ms", "disk_write_samples", "disk_sync_p999_ms", "disk_sync_samples",
            "disk_encode_p999_ms", "disk_encode_samples",
            "barrier_append_p999_ms", "barrier_append_samples", "append_samples",
            "prepare_p999_ms", "admission_p999_ms", "queue_p999_ms", "append_p999_ms",
            "receive_to_append_p999_ms", "receive_to_live_p999_ms", "oldest_to_sync_p999_ms",
            "live_samples", "sync_samples", "seal_samples", "seal_p999_ms",
            "admitted_samples", "receive_to_admitted_p999_ms",
        )})
        age = quality.get("trade_age_ms") or quality.get("source_age_ms") or {}
        record(summary, **{k: stream.get(k) for k in (
            "receive_p999_ms", "received", "reconnects", "late_rows", "gaps", "recovered",
            "queue_depth", "queue_capacity", "snapshot_count", "cache_bytes",
        )})
        record(summary,
               window_samples=quality.get("samples"),
               local_window_p999_ms=(quality.get("local_queue_ms") or {}).get("p999"),
               source_window_p95_ms=age.get("p95"),
               source_age_ms=fresh.get("source_age_ms", quality.get("since_trade_ms", quality.get("since_source_ms"))),
               receive_age_ms=fresh.get("receive_age_ms", quality.get("since_update_ms")),
               watchdog_reconnects=fresh.get("watchdog_reconnects"),
               sequence_gaps=sync.get("sequence_gaps"), resync_count=sync.get("resync_count"),
               reserve_refills=sync.get("reserve_refills"),
               checksum_errors=sync.get("checksum_errors"), allocated_bytes=storage.get("allocated_bytes"),
               peak_queue_depth=storage.get("peak_queue_depth"),
               projected_archive_bytes=storage.get("projected_archive_bytes"),
               forecast_windows=storage.get("forecast_windows"),
               batch_bytes=storage.get("batch_bytes"),
               peak_seal_ms=storage.get("peak_seal_ms"),
               last_seal_ms=storage.get("last_seal_ms"),
               last_seal_sync_ms=storage.get("last_seal_sync_ms"),
               peak_seal_sync_ms=storage.get("peak_seal_sync_ms"),
               last_publication_lag_ms=storage.get("last_publication_lag_ms"),
               peak_publication_lag_ms=storage.get("peak_publication_lag_ms"),
               write_bytes_per_second=storage.get("write_bytes_per_second"),
               check_errors=integrity.get("check_errors"),
               verified_windows=integrity.get("verified_windows"),
               verified_bytes=integrity.get("verified_bytes"),
               last_verified_at_ms=integrity.get("last_verified_at_ms"),
               pending_revisions=integrity.get("pending_revisions"),
               deferred_revisions=integrity.get("deferred_revisions"),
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


def failures(report, strict):
    """Return each independent acceptance failure without double-counting restarts."""
    reasons = []
    if report["successful_polls"] != report["expected_polls"] or report["failed_polls"]:
        reasons.append("incomplete polling")
    if report.get("histogram_error"):
        reasons.append("receive histogram unavailable")
    if not strict:
        return reasons
    if not report.get("expected_stream_ids"):
        reasons.append("no active workload at startup")
    if report.get("workload_changed_polls"):
        reasons.append("active workload changed")
    if report["not_ready"] or report["readiness_unsupported"]:
        reasons.append("readiness failed or unavailable")
    if report["pressure_suspensions"]:
        reasons.append("storage suspended")
    if report["uptime_drops"] or report["instance_changes"]:
        reasons.append("recorder restarted")
    if report["missing_instance_polls"]:
        reasons.append("recorder identity disappeared")
    if any(stream.get("integrity", {}).get("issues") for stream in report["streams"].values()):
        reasons.append("stream integrity")
    if not report["latency"].get("admission_passed", report["latency"]["passed"]):
        reasons.append("receive latency")
    if not report["latency"]["freshness_passed"]:
        reasons.append("stream freshness")
    return reasons


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", default="http://127.0.0.1:8787", help="HTTP loopback or HTTPS origin")
    parser.add_argument("--token-file", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True, help="A new private summary file")
    parser.add_argument("--duration-seconds", type=int, default=86400)
    parser.add_argument("--interval-seconds", type=int, default=30)
    latency_options(parser, "1m")
    args = parser.parse_args()
    checks = LatencyChecks(parser, args)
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
        "instance_changes": 0, "missing_instance_polls": 0,
        "workload_changed_polls": 0, "untracked_stream_samples": 0, "service": {}, "streams": {},
    }
    status_path = HISTOGRAM_PATH if args.receive_window == "total" else "status"
    while time.monotonic() < deadline:
        token = token_from(args.token_file)
        try:
            timeout = min(10, args.interval_seconds)
            status = request(server, status_path, token, timeout)
            readiness = request(server, "readiness", token, timeout)
            sample(report, status, readiness, checks)
            increment(report, "successful_polls")
        except HistogramError as error:
            report["histogram_error"] = str(error)
            increment(report, "failed_polls")
            print(str(error), file=sys.stderr)
            break
        except PermissionError:
            raise
        except (OSError, http.client.HTTPException, ValueError, KeyError, TypeError, AttributeError):
            increment(report, "failed_polls")
        report["updated_ms"] = time.time_ns() // 1_000_000
        report["latency"] = checks.report(report["untracked_stream_samples"])
        publish(args.output, report)
        # Skip missed slots instead of sending catch-up bursts to a busy server.
        now = time.monotonic()
        next_slot = start + (1 + (now - start) // args.interval_seconds) * args.interval_seconds
        time.sleep(max(0, min(next_slot, deadline) - now))
    report["complete"] = "histogram_error" not in report
    report["latency"] = checks.report(report["untracked_stream_samples"])
    report["elapsed_seconds"] = round(time.monotonic() - start, 3)
    report["missed_polls"] = report["expected_polls"] - report["successful_polls"] - report["failed_polls"]
    report["failures"] = failures(report, args.strict)
    report["passed"] = not report["failures"]
    publish(args.output, report)
    print("Successful polls", report["successful_polls"], "failed polls", report["failed_polls"])
    print_latency(report["latency"])
    if report["failures"]:
        print("Failed checks:", ", ".join(report["failures"]))
    return int(not report["passed"])


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(130)
    except (OSError, ValueError) as error:
        print("Monitor stopped.", type(error).__name__, "Check API origin, token and output file.", file=sys.stderr)
        sys.exit(2)
