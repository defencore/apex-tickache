"""History management for the opt-in Tickache operator profile."""

import re
from datetime import date, datetime, timezone
from typing import Annotated, Literal

from pydantic import Field

from common import (
    DESTRUCTIVE, KEY, READ, WRITE, CandleInterval, Cursor, Exchange, Feed, Market, Offset,
    PageSize, SeriesKey, ToolError, bounded,
)

Symbol = Annotated[str, Field(strict=True, pattern=r"^[A-Za-z0-9_ /-]{2,80}$")]
Timestamp = Annotated[int, Field(strict=True, ge=1483228800000, le=2**53 - 1)]
UtcDate = Annotated[str, Field(strict=True, pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$",
                               description="Inclusive UTC date (YYYY-MM-DD). Supply both dates or use millisecond bounds.")]
JobID = Annotated[str, Field(strict=True, pattern=r"^[0-9a-fA-F]{16}-[0-9]{1,20}$")]
RunID = Annotated[str, Field(strict=True, pattern=r"^[0-9a-f]{32}$")]
AfterID = Cursor | Annotated[str, Field(strict=True, pattern=r"^[0-9]{1,20}$")]
Source = Literal["archive", "samples", "recent"]
Conversion = Literal["sequential", "after_download", "parallel"]
Priority = Literal["low", "normal", "high"]
DAY_MS = 86_400_000
INVENTORY_PAGES = 4


def _midnight(value: str) -> int:
    try:
        day = date.fromisoformat(value)
    except ValueError:
        raise ToolError("Use a valid UTC calendar date in YYYY-MM-DD format.") from None
    if day.isoformat() != value or day < date(2017, 1, 1):
        raise ToolError("Use YYYY-MM-DD on or after 2017-01-01.")
    return (day - date(1970, 1, 1)).days * DAY_MS


def _bounds(from_ms, to_ms, from_date, to_date, *, open_end=False) -> tuple[int, int | None]:
    if from_date is not None or to_date is not None:
        if from_date is None or to_date is None or from_ms is not None or to_ms is not None:
            raise ToolError("Provide both from_date and to_date without from_ms or to_ms.")
        # Both calendar days are included. The recorder validates the resulting
        # exclusive upper bound against its own clock, including the current day.
        from_ms, to_ms = _midnight(from_date), _midnight(to_date) + DAY_MS
        if from_ms >= to_ms:
            raise ToolError("Choose to_date on or after from_date.")
        return from_ms, to_ms
    if from_ms is None:
        raise ToolError("Provide from_date and to_date or a range starting with from_ms.")
    if to_ms is None and not open_end:
        raise ToolError("Only explicit recent trades allow an open end.")
    if to_ms is not None and from_ms >= to_ms:
        raise ToolError("Use an inclusive from_ms and a later exclusive to_ms in UTC milliseconds.")
    return from_ms, to_ms


def _request(exchange, market, symbol, feed, from_ms, to_ms, source, kline_interval=None,
             priority="normal", conversion="sequential", after_id=None, *, from_date=None, to_date=None):
    symbol = re.sub(r"[ _/-]", "", symbol).upper()
    if not 2 <= len(symbol) <= 40:
        raise ToolError("Provide a normalized symbol with 2 to 40 letters or digits.")
    from_ms, to_ms = _bounds(from_ms, to_ms, from_date, to_date, open_end=(source, feed) == ("recent", "trades"))
    if kline_interval is not None and feed != "kline":
        raise ToolError("kline_interval requires feed=kline.")
    if after_id is not None:
        if (exchange, source, feed) != ("binance", "recent", "agg_trades") or int(after_id) >= 2**64 - 1:
            raise ToolError("after_id must be an exclusive Binance recent agg_trades ID below 2^64 - 1.")
        after_id = int(after_id)
    body = dict(exchange=exchange, market=market, symbol=symbol, feed=feed, source=source,
                kline_interval=kline_interval, from_ms=from_ms, to_ms=to_ms, priority=priority,
                conversion=conversion, after_id=after_id)
    return {k: v for k, v in body.items() if v is not None}


def _options(catalog, exchange, market, feed, source):
    for venue in catalog["sources"]:
        if (exchange and venue["exchange"] != exchange) or (market and venue["market"] != market):
            continue
        for item in venue["options"]:
            if (feed and item["feed"] != feed) or (source and item["source"] != source):
                continue
            yield {"exchange": venue["exchange"], "market": venue["market"], **item}


def _page(name, entries, offset, limit):
    end = offset + limit
    return {name: entries[offset:end], "total": len(entries),
            "next_offset": end if end < len(entries) else None}


def _archive_end(option, start, end, limit):
    # Count partially touched exchange periods too. Local month lengths vary.
    size = min(option["max_files"], limit)
    offset = option["utc_offset_minutes"] * 60_000
    local = start + offset
    if option["period"] == "month":
        date = datetime.fromtimestamp(local // 1000, timezone.utc)
        years, month = divmod(date.month - 1 + size, 12)
        boundary = datetime(date.year + years, month + 1, 1, tzinfo=timezone.utc)
        next_ms = int(boundary.timestamp()) * 1000
    else:
        span = {"hour": 3_600_000, "day": DAY_MS}[option["period"]]
        next_ms = (local // span + size) * span
    if next_ms - offset <= start:
        raise ToolError("Invalid archive calendar or file limit.")
    return min(end, next_ms - offset)


def _merge_ranges(spans, start, end):
    """Union half-open file ranges and find their complement in the selection."""
    saved, uncovered = [], []
    cursor = start
    for left, right in sorted(spans):
        left, right = max(start, left), min(end, right)
        if left >= right:
            continue
        if cursor < left:
            uncovered.append({"from_ms": cursor, "to_ms": left})
        if saved and left <= cursor:
            saved[-1]["to_ms"] = max(cursor, right)
        else:
            saved.append({"from_ms": left, "to_ms": right})
        cursor = max(cursor, right)
    if cursor < end:
        uncovered.append({"from_ms": cursor, "to_ms": end})
    return saved, uncovered


def _file_coverage(recorder, selection, start, end, offset, limit):
    after = None
    skipped = invalid = matches = 0
    spans = []
    for _ in range(INVENTORY_PAGES):
        page = recorder.history("", after=after, limit=100)
        if not isinstance(page.get("series"), list) or len(page["series"]) > 100:
            raise ToolError("Invalid saved series page.")
        skipped += page["skipped_series"]
        for item in page["series"]:
            if (item["to_ms"] <= start or item["from_ms"] >= end
                    or any(item[k] != v for k, v in selection.items())):
                continue
            matches += 1
            invalid += item["invalid_parts"]
            spans.extend((r["from_ms"], r["to_ms"]) for r in item["ranges"])
        cursor = page["next_after"]
        if cursor is not None and (not isinstance(cursor, str) or not re.fullmatch(KEY, cursor)
                                   or (after and cursor <= after)):
            raise ToolError("Invalid saved series cursor.")
        after = cursor
        if after is None:
            break

    warnings = []
    if after:
        warnings.append("Scan limit reached. More exports may cover unverified ranges.")
    if skipped:
        warnings.append("The recorder skipped unrecognized export folders.")
    if invalid:
        warnings.append("The recorder excluded invalid parts in matching exports.")
    saved, uncovered = _merge_ranges(spans, start, end)
    duration = end - start
    saved_ms = sum(r["to_ms"] - r["from_ms"] for r in saved)
    window = slice(offset, offset + limit)
    # Incomplete inventories can prove coverage, never the absence of a file.
    return bounded({
        **selection, "from_ms": start, "to_ms": end, "file_coverage_only": True,
        "matching_series": matches, "inventory_complete": not warnings, "warnings": warnings,
        "skipped_series": skipped, "invalid_parts": invalid, "next_after": after,
        "saved_ms": saved_ms, "coverage_percent": saved_ms * 100 / duration,
        "saved_ranges": saved[window], "saved_range_count": len(saved),
        "missing_ms": None if warnings else duration - saved_ms,
        "missing_ranges": None if warnings else uncovered[window],
        "unverified_ranges": uncovered[window] if warnings else [],
        "uncovered_range_count": len(uncovered),
        "next_offset": offset + limit if offset + limit < max(len(saved), len(uncovered)) else None,
    })


def register(server, recorder):
    @server.tool(annotations=READ)
    def list_history_sources(exchange: Exchange | None = None, market: Market | None = None,
                             feed: Feed | None = None, source: Source | None = None,
                             offset: Offset = 0, limit: PageSize = 10) -> dict:
        """Find History formats, intervals, archive calendars and range limits. Page with next_offset."""
        catalog = recorder.get("history/sources")
        options = list(_options(catalog, exchange, market, feed, source))
        return bounded({**{k: v for k, v in catalog.items() if k != "sources"},
                        **_page("options", options, offset, limit)})

    @server.tool(annotations=READ)
    def get_saved_coverage(exchange: Exchange, market: Market, symbol: Symbol, feed: Feed,
                           from_ms: Timestamp | None = None, to_ms: Timestamp | None = None,
                           kline_interval: CandleInterval | None = None,
                           source: Literal["archive", "samples"] | None = None,
                           schema_version: Annotated[int, Field(strict=True, ge=1, le=2)] | None = None,
                           from_date: UtcDate | None = None, to_date: UtcDate | None = None,
                           offset: Offset = 0, limit: PageSize = 20) -> dict:
        """Merge saved file ranges for inclusive UTC dates or [from_ms,to_ms). Check sample quality separately.
        Defaults to the current schema and archive or Kline samples (1m). Scans up to 400 exports.
        Page both range lists with next_offset. Incomplete inventory leaves gaps unverified."""
        required = "samples" if feed == "kline" else "archive"
        if source is not None and source != required:
            raise ToolError("Only exchange archives and Kline samples can be saved on the recorder.")
        params = _request(exchange, market, symbol, feed, from_ms, to_ms, required, kline_interval,
                          from_date=from_date, to_date=to_date)
        catalog = recorder.get("history/sources")
        if params["to_ms"] > catalog["server_ms"]:
            raise ToolError("Select a range ending no later than the recorder's server_ms.")
        option = next(_options(catalog, exchange, market, feed, required), None)
        if option is None:
            raise ToolError("No persistent source for this selection. Check list_history_sources.")
        if feed == "kline":
            kline_interval = kline_interval or "1m"
            if kline_interval not in option["kline_intervals"]:
                raise ToolError("Unsupported candle interval. Check list_history_sources.")
        selection = dict(exchange=exchange, market=market, symbol=params["symbol"], feed=feed,
                         source=required, kline_interval=kline_interval,
                         schema_version=schema_version or option["schema_version"])
        return _file_coverage(recorder, selection, params["from_ms"], params["to_ms"], offset, limit)

    @server.tool(annotations=READ.model_copy(update={"open_world_hint": True}))
    def check_history_archives(exchange: Exchange, market: Market, symbol: Symbol, feed: Feed,
                               from_ms: Timestamp | None = None, to_ms: Timestamp | None = None,
                               limit: PageSize = 20, from_date: UtcDate | None = None,
                               to_date: UtcDate | None = None) -> dict:
        """Probe one page for inclusive UTC dates or [from_ms,to_ms). To continue, omit dates and
        use next_from_ms as from_ms and requested_to_ms as to_ms. Unknown is inconclusive."""
        params = _request(exchange, market, symbol, feed, from_ms, to_ms, "archive",
                          from_date=from_date, to_date=to_date)
        from_ms, to_ms = params["from_ms"], params["to_ms"]
        catalog = recorder.get("history/sources")
        option = next(_options(catalog, exchange, market, feed, "archive"), None)
        if not option:
            raise ToolError("No exchange archives for this selection. Check list_history_sources.")
        if to_ms > catalog["server_ms"]:
            raise ToolError("Select a range ending no later than the recorder's server_ms.")
        end = _archive_end(option, from_ms, to_ms, limit)
        params["to_ms"] = end
        data = recorder.get("history/archives", params, timeout=45)
        if data.get("from_ms") != from_ms or data.get("to_ms") != end or not data.get("archives"):
            raise ToolError("Unexpected archive page. Check the recorder version.")
        return bounded({**data, "max_archive_bytes": catalog["max_archive_bytes"],
                        "requested_to_ms": to_ms, "next_from_ms": end if end < to_ms else None})

    @server.tool(annotations=WRITE)
    def save_history(exchange: Exchange, market: Market, symbol: Symbol, feed: Feed,
                     from_ms: Timestamp | None = None, to_ms: Timestamp | None = None,
                     kline_interval: CandleInterval | None = None,
                     priority: Priority = "normal",
                     order: Literal["newest_first", "oldest_first"] = "newest_first",
                     from_date: UtcDate | None = None, to_date: UtcDate | None = None) -> dict:
        """Start or resume persistent archives or Kline on the recorder, including multi-year ranges.
        Use inclusive UTC dates or [from_ms,to_ms). Poll list_history_jobs.server_export."""
        source = "samples" if feed == "kline" else "archive"
        body = _request(exchange, market, symbol, feed, from_ms, to_ms, source, kline_interval, priority,
                        from_date=from_date, to_date=to_date)
        return bounded(recorder.send("POST", "history/series", body, params={"order": order}))

    @server.tool(annotations=DESTRUCTIVE)
    def cancel_history_export(run_id: RunID, confirm: str) -> dict:
        """Cancel the current server export, retaining published parts. Use server_export.id and confirm 'CANCEL <run_id>'."""
        recorder.confirm(confirm, f"CANCEL {run_id}")
        recorder.send("DELETE", f"history/series/{run_id}")
        return {"run_id": run_id, "cancellation_requested": True, "published_parts_retained": True}

    @server.tool(annotations=DESTRUCTIVE)
    def delete_saved_series(key: SeriesKey, parts: Cursor, bytes: Cursor, confirm: str) -> dict:
        """Permanently delete all parts of this export. Use exact key, parts and bytes from list_saved_series and confirm 'DELETE <key>'."""
        recorder.confirm(confirm, f"DELETE {key}")
        recorder.send("DELETE", f"history/series/{key}/parts", params={"parts": parts, "bytes": bytes})
        return {"deleted_key": key, "parts": parts, "logical_bytes": bytes}

    @server.tool(annotations=WRITE)
    def verify_saved_quality(key: SeriesKey) -> dict:
        """Check saved files and probe missing timestamps at the venue. Updates the report only. Continue with get_saved_quality."""
        report = recorder.send("POST", f"history/series/{key}/quality", timeout=840)
        if report.get("key") != key:
            raise ToolError("Unexpected saved quality report.")
        gaps = report.pop("gaps")
        return bounded({**report, "gaps": gaps[:10], "gap_ranges": len(gaps),
                        "next_offset": 10 if len(gaps) > 10 else None})

    def receipt(key, from_ms):
        value = recorder.get(f"history/series/{key}/parts/{from_ms}")
        if (value.get("from_ms") != from_ms or type(value.get("bytes")) is not int
                or value["bytes"] <= 0 or not isinstance(value.get("sha256"), str)
                or not re.fullmatch(r"[a-f0-9]{64}", value["sha256"])):
            raise ToolError("Unexpected part receipt. Check the selection before downloading.")
        return value

    @server.tool(annotations=READ)
    def get_saved_part(key: SeriesKey, from_ms: Timestamp) -> dict:
        """Get one saved part receipt. Use the exact from_ms from list_saved_parts."""
        return bounded(receipt(key, from_ms))

    @server.tool(annotations=WRITE)
    def download_saved_part(key: SeriesKey, from_ms: Timestamp) -> dict:
        """Copy one saved NDJSON.gz part to the MCP host and check size and SHA-256. Use list_saved_parts for from_ms."""
        part = receipt(key, from_ms)
        return recorder.download(f"history/series/{key}/parts/{from_ms}/download", kind="history-part",
                                 expected_sha256=part["sha256"], expected_bytes=part["bytes"])

    @server.tool(annotations=READ)
    def list_history_jobs(offset: Offset = 0, limit: PageSize = 5) -> dict:
        """Inspect queue progress, the latest server_export and resource limits. Page with next_offset."""
        data = recorder.get("history/jobs")
        return bounded({**data, **_page("jobs", data["jobs"], offset, limit)})

    @server.tool(annotations=READ)
    def get_history_job(job_id: JobID) -> dict:
        """Inspect a queue job by ID, including progress, reuse, coverage, errors and expiry."""
        return bounded(recorder.get(f"history/jobs/{job_id}"))

    @server.tool(annotations=WRITE)
    def queue_history(exchange: Exchange, market: Market, symbol: Symbol, feed: Feed,
                      from_ms: Timestamp | None = None, to_ms: Timestamp | None = None, source: Source | None = None,
                      kline_interval: CandleInterval | None = None, priority: Priority = "normal",
                      conversion: Conversion = "sequential", after_id: AfterID | None = None,
                      from_date: UtcDate | None = None, to_date: UtcDate | None = None) -> dict:
        """Queue a temporary export for inclusive UTC dates or [from_ms,to_ms). Only recent trades
        accept from_ms alone. Send Binance recent agg_trades after_id as a decimal string."""
        body = _request(exchange, market, symbol, feed, from_ms, to_ms, source, kline_interval,
                        priority, conversion, after_id, from_date=from_date, to_date=to_date)
        return bounded(recorder.send("POST", "history/jobs", body))

    @server.tool(annotations=WRITE)
    def control_history_job(job_id: JobID, action: Literal["pause", "resume", "retry", "priority"],
                            priority: Priority | None = None) -> dict:
        """Pause, resume or retry a job. For action=priority provide the new queue priority."""
        if (action == "priority") != (priority is not None):
            raise ToolError("Set priority only for action=priority.")
        body = {"priority": priority} if priority is not None else None
        return bounded(recorder.send("POST", f"history/jobs/{job_id}/{action}", body))

    @server.tool(annotations=DESTRUCTIVE)
    def delete_history_job(job_id: JobID, confirm: str) -> dict:
        """Cancel or remove one temporary job and its files. May interrupt transfers. Confirm 'DELETE <job_id>'."""
        recorder.confirm(confirm, f"DELETE {job_id}")
        recorder.send("DELETE", f"history/jobs/{job_id}")
        return {"job_id": job_id, "removal_requested": True}

    @server.tool(annotations=WRITE)
    def download_history_job(job_id: JobID) -> dict:
        """Copy the ready temporary result to the MCP host before expiry."""
        job = get_history_job(job_id)
        if job.get("id") != job_id or job.get("state") != "ready" or job.get("direct"):
            raise ToolError("Choose a ready background job from list_history_jobs.")
        return recorder.download(f"history/jobs/{job_id}/download", kind="history-job",
                                 expected_bytes=job["bytes"])

    @server.tool(annotations=WRITE)
    def download_history(exchange: Exchange, market: Market, symbol: Symbol, feed: Feed,
                         from_ms: Timestamp | None = None, to_ms: Timestamp | None = None, source: Source | None = None,
                         kline_interval: CandleInterval | None = None, priority: Priority = "normal",
                         conversion: Conversion = "sequential", after_id: AfterID | None = None,
                         from_date: UtcDate | None = None, to_date: UtcDate | None = None) -> dict:
        """Download to the MCP host for inclusive UTC dates or [from_ms,to_ms). Prefer save_history
        on the recorder. Use decimal string after_id for Binance recent aggregates."""
        params = _request(exchange, market, symbol, feed, from_ms, to_ms, source, kline_interval,
                          priority, conversion, after_id, from_date=from_date, to_date=to_date)
        return recorder.download("history/download", params, kind="history")

    @server.tool(annotations=WRITE)
    def set_history_limits(daily_files: Annotated[int, Field(strict=True, ge=1, le=367)],
                           hourly_files: Annotated[int, Field(strict=True, ge=1, le=744)],
                           monthly_files: Annotated[int, Field(strict=True, ge=1, le=13)],
                           kline_days: Annotated[int, Field(strict=True, ge=1, le=366)]) -> dict:
        """Replace all four per-request limits. Read range_limits in list_history_sources first. Server exports split longer ranges."""
        body = dict(daily_files=daily_files, hourly_files=hourly_files, monthly_files=monthly_files,
                    kline_days=kline_days)
        data = recorder.send("POST", "history/limits", body)
        return bounded({"range_limits": data["range_limits"]})

    @server.tool(annotations=WRITE)
    def set_history_resources(scratch_bytes: Cursor, raw_cache_limit: Cursor,
                              download_bytes_per_second: Cursor, output_bps: Cursor,
                              cpu_percent: Annotated[int, Field(strict=True, ge=1, le=100)]) -> dict:
        """Replace all five persistent budgets from list_history_jobs.resource_limits. Both rates use bytes per second. CPU is per core."""
        if not download_bytes_per_second or output_bps < 16_384:
            raise ToolError("Choose a positive input rate and an output rate of at least 16384 bytes/s.")
        if not scratch_bytes or raw_cache_limit > scratch_bytes // 4:
            raise ToolError("Use positive scratch_bytes and raw_cache_limit no larger than one quarter of it.")
        body = dict(scratch_bytes=scratch_bytes, raw_cache_limit=raw_cache_limit,
                    download_bytes_per_second=download_bytes_per_second,
                    output_bps=output_bps, cpu_percent=cpu_percent)
        data = recorder.send("POST", "history/resources", body)
        return bounded({"resource_limits": data["resource_limits"], "limits": data["limits"]})
