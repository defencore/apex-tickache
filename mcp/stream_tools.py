"""Recording, snapshot, continuity and replay tools for the local MCP server."""

import json
import re
import secrets
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

from common import (
    DESTRUCTIVE, MAX_RESULT, READ, WRITE, CandleInterval, Cursor, Exchange, Feed, Market, PageSize,
    ToolError, bounded,
)
from transfers import trim_book

StreamId = Annotated[str, Field(pattern=r"^[a-z0-9]+-(spot|futures)-[A-Z0-9]{2,40}-[a-z0-9_-]+$",
                                max_length=160)]
Version = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
Manifest = Annotated[str, Field(pattern=r"^[0-9a-f]{32}$")]
LiveCursor = Annotated[str, Field(pattern=r"^[0-9a-f]{32}:(0|[1-9][0-9]{0,19})$")]
TradeId = Cursor | Annotated[str, Field(pattern=r"^(0|[1-9][0-9]{0,19})$")]
TimeBasis = Literal["received_ms", "source_ms"]
Retention = Annotated[int, Field(strict=True, ge=1, le=720)]
Window = Annotated[int, Field(strict=True, ge=1, le=1440)]
Depth = Annotated[int, Field(strict=True, ge=1, le=500)]
PreviewLevels = Annotated[int, Field(strict=True, ge=1, le=100)]
Cadence = Annotated[int, Field(strict=True, ge=1, le=2**32 - 1)]
Symbol = Annotated[str, Field(strict=True, pattern=r"^[A-Za-z0-9_ /-]{2,80}$")]
CONFIG = ("exchange", "market", "symbol", "feed", "retention_hours", "interval_minutes",
          "kline_interval", "depth", "update_ms", "cache_policy")


class CachePolicy(BaseModel):
    """Set auto_trim only to allow early deletion of old files under a positive max_bytes."""

    model_config = ConfigDict(strict=True, extra="forbid")
    max_bytes: Cursor | None = None
    priority: Literal["low", "normal", "high"] | None = None
    auto_trim: bool | None = None


def _match(version: str) -> dict:
    return {"If-Match": f'"{version}"'}


def _range(from_ms, to_ms, **options) -> dict:
    if to_ms is not None and to_ms <= (from_ms or 0):
        raise ToolError("to_ms must be later than from_ms.")
    return {k: v for k, v in dict(from_ms=from_ms, to_ms=to_ms, **options).items() if v is not None}


def _id(value: TradeId) -> int:
    number = int(value)
    if number >= 2**64:
        raise ToolError("Trade IDs must fit in unsigned 64 bits.")
    return number


def _summary(row: dict) -> dict:
    keys = CONFIG + ("id", "state", "config_version", "mutation_version", "snapshot_count",
                     "cache_bytes", "current_rows", "last_received_ms", "gaps", "recovered")
    return {k: row[k] for k in keys if k in row}


def _snapshot_preview(data, limit, levels):
    name = "trades" if "trades" in data else "records"
    selected = data[name][:limit]
    rows = []
    truncated = False
    size = 0
    for row in selected:
        shortened = trim_book(row, levels)
        size += len(json.dumps(row)) + 2
        if size > MAX_RESULT - 256:
            break
        truncated |= shortened
        rows.append(row)
    return bounded({name: rows, "levels_truncated": truncated, "result_limit": len(rows) < len(selected)})


def register(server, recorder):
    @server.tool(annotations=READ)
    def list_streams() -> dict:
        """List active, paused and suspended streams, their settings, cache and version tags."""
        # The role check already retrieves the same live subscriptions.
        rows = recorder.get("status")["subscriptions"]
        return bounded({"subscriptions": [_summary(row) for row in rows]})

    @server.tool(annotations=READ)
    def get_stream(stream_id: StreamId) -> dict:
        """Read settings, metrics and both current version tags. Refresh just before pausing or clearing."""
        # /status includes the sealed cache generation and open state used by
        # DELETE preconditions. Read it together with the configuration.
        for row in recorder.status()["subscriptions"]:
            if row["id"] == stream_id:
                return bounded(row)
        raise ToolError("Unknown stream. Refresh list_streams.")

    @server.tool(annotations=WRITE)
    def start_recording(exchange: Exchange, market: Market, symbol: Symbol, feed: Feed,
                        retention_hours: Retention = 48, interval_minutes: Window | None = None,
                        kline_interval: CandleInterval | None = None, depth: Depth | None = None,
                        update_ms: Cadence | None = None, cache_policy: CachePolicy | None = None) -> dict:
        """Create a new recording only. Use resume_recording for saved streams. Omit interval_minutes
        for Kline (automatic windows), otherwise it defaults to 15. Choose depth and update_ms
        from the exchange catalog for order books. Check list_streams for live status and ID."""
        symbol = re.sub(r"[ _/-]", "", symbol).upper()
        if not 2 <= len(symbol) <= 40:
            raise ToolError("Provide a normalized symbol with 2 to 40 letters or digits.")
        config = {"exchange": exchange, "market": market, "symbol": symbol, "feed": feed,
                  "retention_hours": retention_hours}
        if feed == "kline":
            if interval_minutes is not None:
                raise ToolError("Omit interval_minutes for new Kline streams. Set kline_interval.")
            config["kline_interval"] = kline_interval or "1m"
        else:
            if kline_interval is not None:
                raise ToolError("kline_interval requires the kline feed.")
            config["interval_minutes"] = interval_minutes or 15
        if depth is not None:
            config["depth"] = depth
        if update_ms is not None:
            config["update_ms"] = update_ms
        if cache_policy is not None:
            config["cache_policy"] = cache_policy.model_dump(exclude_none=True)
        # The 204 response has no ID. Do not guess the venue's canonical ID
        # or turn a successful creation into a failure if discovery goes down.
        recorder.send("POST", "subscriptions", config, headers={"If-None-Match": "*"}, timeout=65)
        return {"accepted": True, "request": config, "next": "Check list_streams for the ID and state."}

    @server.tool(annotations=WRITE)
    def pause_recording(stream_id: StreamId, mutation_version: Version) -> dict:
        """Pause and retain the cache. Use a fresh mutation_version from get_stream. On 412 check for a new window or configuration before retrying."""
        recorder.send("DELETE", f"subscriptions/{stream_id}", headers=_match(mutation_version))
        return {"id": stream_id, "paused": True}

    @server.tool(annotations=DESTRUCTIVE)
    def resume_recording(stream_id: StreamId, config_version: Version,
                         retention_hours: Retention | None = None, interval_minutes: Window | None = None,
                         cache_policy: CachePolicy | None = None, confirm: str = "") -> dict:
        """Restart a paused recording with its saved settings, optionally patching retention,
        window or cache fields. Changing the window requires an empty cache. Shorter retention or
        cache policy changes can remove old files and require confirmation 'RESUME <stream_id>'."""
        row = recorder.get(f"subscriptions/{stream_id}")
        if row.get("id") != stream_id or row.get("config_version") != config_version:
            raise ToolError("Stream changed. Review get_stream before resuming.")
        if row.get("state") != "paused":
            raise ToolError("Only a paused stream can be resumed or edited.")
        config = {k: row[k] for k in CONFIG if k in row}
        if retention_hours is not None:
            config["retention_hours"] = retention_hours
        if interval_minutes is not None:
            config["interval_minutes"] = interval_minutes
        elif row["feed"] == "kline":
            # The server preserves the saved window, including legacy intervals.
            config.pop("interval_minutes", None)
        if cache_policy is not None:
            config["cache_policy"] = {**row["cache_policy"], **cache_policy.model_dump(exclude_none=True)}
        if config["retention_hours"] < row["retention_hours"] or config["cache_policy"] != row["cache_policy"]:
            recorder.confirm(confirm, "RESUME " + stream_id)
        recorder.send("POST", "subscriptions", config, headers=_match(config_version), timeout=65)
        return {"id": stream_id, "accepted": True, "next": "Check get_stream for the recording state."}

    @server.tool(annotations=DESTRUCTIVE)
    def forget_stream(stream_id: StreamId, mutation_version: Version, confirm: str) -> dict:
        """Permanently forget a paused, empty stream. Confirm with FORGET followed by a space and its ID."""
        recorder.confirm(confirm, "FORGET " + stream_id)
        recorder.send("DELETE", f"subscriptions/{stream_id}", params={"forget": "true"},
                      headers=_match(mutation_version))
        return {"id": stream_id, "forgotten": True}

    @server.tool(annotations=DESTRUCTIVE)
    def clear_cache(stream_id: StreamId | Literal["ALL"], version: Version, confirm: str) -> dict:
        """Delete open and sealed live data. Use the stream mutation_version or ALL and the status
        cache_version. Confirm with CLEAR followed by a space and the exact target. Active streams
        resume. History exports remain intact. Check cache_clears after a lost response."""
        recorder.confirm(confirm, "CLEAR " + stream_id)
        target = "cache" if stream_id == "ALL" else f"cache/{stream_id}"
        instance = recorder.get("status").get("instance_id")
        if not isinstance(instance, str) or not re.fullmatch(r"[0-9a-f]{32}", instance):
            raise ToolError("No valid recorder instance_id. Cannot safely clear this cache.")
        clear_id = instance + "-" + secrets.token_hex(16)
        try:
            recorder.send("DELETE", target, params={"clear_id": clear_id}, headers=_match(version))
        except ToolError as exc:
            raise ToolError(f"{exc} Check cache_clears for {clear_id} before retrying.") from None
        return {"cleared": stream_id, "clear_id": clear_id}

    @server.tool(annotations=READ)
    def sample_live(stream_id: StreamId, limit: PageSize = 3,
                    delivery: Literal["written", "admitted"] = "written",
                    after: LiveCursor | None = None,
                    timeout: Annotated[int, Field(strict=True, ge=1, le=30)] = 10,
                    levels: PreviewLevels = 10) -> dict:
        """Read a bounded live sample for up to timeout seconds. Cursors are delivery-specific.
        Admitted events are provisional. An L2 read may trigger a checkpoint on a real update.
        Book sides include the first levels entries. Never replay a levels_truncated event."""
        params = {"delivery": delivery, "limit": limit}
        if after is not None:
            params["after"] = after
        return recorder.preview(f"subscriptions/{stream_id}/live", params, limit=limit, timeout=timeout,
                                levels=levels)

    @server.tool(annotations=READ)
    def stream_coverage(stream_id: StreamId, from_ms: Cursor | None = None, to_ms: Cursor | None = None,
                        manifest_version: Manifest | None = None) -> dict:
        """Check readiness and sealed coverage for any stream, including Kline finals. Up to 30 days."""
        query = _range(from_ms, to_ms, id=stream_id, manifest_version=manifest_version)
        return bounded(recorder.get("coverage", query, timeout=65))

    @server.tool(annotations=READ)
    def trade_coverage(stream_id: StreamId, from_ms: Cursor | None = None, to_ms: Cursor | None = None) -> dict:
        """Find missing or suspect sealed trade windows by receipt time for up to 30 days."""
        return bounded(recorder.get(f"subscriptions/{stream_id}/coverage", _range(from_ms, to_ms)))

    @server.tool(annotations=READ)
    def trade_continuity(stream_id: StreamId, from_ms: Cursor | None = None, to_ms: Cursor | None = None) -> dict:
        """Check consecutive native trade IDs across sealed receipt windows for up to 30 days."""
        return bounded(recorder.get(f"subscriptions/{stream_id}/continuity", _range(from_ms, to_ms)))

    @server.tool(annotations=READ)
    def plan_bootstrap(stream_id: StreamId, from_ms: Cursor | None = None, to_ms: Cursor | None = None) -> dict:
        """Plan a trade history import and live handoff for up to 30 days without starting an export."""
        return bounded(recorder.get(f"subscriptions/{stream_id}/bootstrap", _range(from_ms, to_ms)))

    @server.tool(annotations=READ)
    def get_archive_check(stream_id: StreamId) -> dict:
        """Inspect the last comparison of local trades and exchange archives, or check support."""
        return bounded(recorder.get(f"subscriptions/{stream_id}/archive-check"))

    @server.tool(annotations=WRITE)
    def start_archive_check(stream_id: StreamId, from_ms: Cursor | None = None, to_ms: Cursor | None = None) -> dict:
        """Queue a comparison of sealed trades against the exchange. Supply both bounds up to 24h
        apart or neither for the previous UTC day. Poll get_archive_check for results."""
        if (from_ms is None) != (to_ms is None):
            raise ToolError("Provide both time bounds or neither.")
        return bounded(recorder.send("POST", f"subscriptions/{stream_id}/archive-check", _range(from_ms, to_ms)))

    @server.tool(annotations=READ)
    def list_snapshots(stream_id: StreamId, from_ms: Cursor | None = None, to_ms: Cursor | None = None,
                       time_basis: TimeBasis = "received_ms", order: Literal["asc", "desc"] = "desc",
                       after_start_ms: Cursor | None = None, manifest_version: Manifest | None = None,
                       limit: PageSize = 10) -> dict:
        """List overlapping sealed windows. Continue with next_after_start_ms and manifest_version.
        Keep the same filters and order. Totals cover the entire selection."""
        params = _range(from_ms, to_ms, time_basis=time_basis, order=order, summary="true",
                        after_start_ms=after_start_ms, manifest_version=manifest_version, limit=limit)
        return bounded(recorder.get(f"subscriptions/{stream_id}/snapshots", params))

    @server.tool(annotations=READ)
    def preview_snapshot(stream_id: StreamId, start_ms: Cursor, revision: Version | None = None,
                         limit: Annotated[int, Field(strict=True, ge=1, le=10)] = 3,
                         levels: PreviewLevels = 10) -> dict:
        """Preview the first rows. Pin the metadata revision from list_snapshots. Book sides are
        limited to the first levels entries. If result_limit is true, request fewer levels for
        more rows. Never reconstruct a book from a truncated preview."""
        data = recorder.get(f"subscriptions/{stream_id}/snapshots/{start_ms}/preview",
                            headers=_match(revision) if revision else None)
        return _snapshot_preview(data, limit, levels)

    @server.tool(annotations=WRITE)
    def download_snapshot(stream_id: StreamId, start_ms: Cursor, sha256: Version | None = None) -> dict:
        """Save one compressed window locally. Supply its sha256 from list_snapshots to pin and verify it."""
        return recorder.download(f"subscriptions/{stream_id}/snapshots/{start_ms}", kind="snapshot",
                                 format="gzip", headers=_match(sha256) if sha256 else None,
                                 expected_sha256=sha256)

    @server.tool(annotations=WRITE)
    def download_snapshots(stream_id: StreamId, from_ms: Cursor | None = None, to_ms: Cursor | None = None,
                           time_basis: TimeBasis = "received_ms", manifest_version: Manifest | None = None) -> dict:
        """Save whole overlapping sealed windows locally as multi-member gzip. Omit bounds for all
        retained windows. Pin the list_snapshots manifest_version to reject a changed selection."""
        params = _range(from_ms, to_ms, time_basis=time_basis, manifest_version=manifest_version)
        return recorder.download(f"subscriptions/{stream_id}/download", params, kind="snapshots", format="gzip")

    @server.tool(annotations=WRITE)
    def download_open_window(stream_id: StreamId) -> dict:
        """Save the current provisional trade or Kline prefix as NDJSON locally. Reconcile after sealing."""
        return recorder.download(f"subscriptions/{stream_id}/open", kind="open", format="ndjson")

    @server.tool(annotations=READ)
    def replay_trades(stream_id: StreamId, after_id: TradeId, limit: PageSize = 10,
                      verify: Literal["full", "blocks"] = "full") -> dict:
        """Page consecutive Binance trades after an exclusive ID. Send large IDs as decimal strings.
        Rows from the open window are provisional. Continue with next_after_id."""
        params = {"after_id": _id(after_id), "limit": limit, "verify": verify}
        return bounded(recorder.get(f"subscriptions/{stream_id}/replay", params, timeout=65))

    @server.tool(annotations=WRITE)
    def download_replay(stream_id: StreamId, after_id: TradeId, through_id: TradeId | None = None,
                        manifest_version: Manifest | None = None) -> dict:
        """Save sealed Binance trades as NDJSON replay events over (after_id, through_id].
        Send large IDs as decimal strings. Omit through_id for the sealed edge."""
        params = {"after_id": _id(after_id)}
        if through_id is not None:
            params["through_id"] = _id(through_id)
        if manifest_version is not None:
            params["manifest_version"] = manifest_version
        return recorder.download(f"subscriptions/{stream_id}/replay/stream", params,
                                 kind="replay", format="replay")
