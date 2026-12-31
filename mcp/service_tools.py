"""Service diagnostics, supported streams and explicitly confirmed operator controls."""
import json
from pathlib import Path
from typing import Annotated, Literal

from pydantic import Field

from common import DESTRUCTIVE, READ, Exchange, Market, Feed, Offset, ToolError, bounded

Limit = Annotated[int, Field(strict=True, ge=1, le=100)]
Instance = Annotated[str, Field(strict=True, pattern=r"^[0-9a-f]{32}$")]
Filter = Annotated[str, Field(strict=True, max_length=80)]


def page(rows, offset, limit):
    end = offset + limit
    return {"items": rows[offset:end], "total": len(rows), "next_offset": end if end < len(rows) else None}


def busy(status, history):
    return (any(s["state"] != "paused" for s in status["subscriptions"])
            or any(c["state"] == "running" for c in status.get("cache_clears", ()))
            or status["writer_queue"]["used_bytes"] != 0
            or any(j["state"] not in ("ready", "failed", "cancelled") for j in history["jobs"])
            or (history.get("server_export") or {}).get("state") in ("running", "cancelling")
            or bool(history["limits"]["pending_removals"]))


def register(server, recorder):
    @server.tool(annotations=READ)
    def get_status() -> dict:
        """Read recorder load, storage, latency, cache_version, cache clears and instance_id. See list_streams for subscriptions."""
        data = recorder.status()
        data["stream_count"] = len(data.pop("subscriptions"))
        data["mcp"] = {"file_transfers": recorder.download_dir is not None,
                       "token_management": recorder.manage_tokens}
        return bounded(data)

    @server.tool(annotations=READ)
    def get_readiness() -> dict:
        """Check recorder health and active stream readiness, including unhealthy responses."""
        return bounded({"health": recorder.get("healthz"), **recorder.get("readiness")})

    @server.tool(annotations=READ)
    def get_metrics(contains: Filter = "", offset: Offset = 0, limit: Limit = 50) -> dict:
        """Read a page of Prometheus samples. Filter lines by a literal substring."""
        token = recorder.authorize()
        with recorder.response("GET", "metrics", token) as res:
            if res.headers.get_content_type() != "text/plain":
                raise ToolError("Expected Prometheus text metrics.")
            lines = []
            total = 0
            for line in res:
                if len(line) > 8192:
                    raise ToolError("Unexpected metric length.")
                text = line.decode("utf-8").strip()
                if text and not text.startswith("#") and contains in text:
                    if offset <= total < offset + limit:
                        if token in text:
                            raise ToolError("Unexpected metric.")
                        lines.append(text)
                    total += 1
            return bounded({"samples": lines, "total": total,
                            "next_offset": offset + limit if offset + limit < total else None})

    @server.tool(annotations=READ)
    def list_exchanges(exchange: Exchange | None = None) -> dict:
        """List venues and market feeds. Specify one exchange for supported candle intervals, book depths and update cadences."""
        data = recorder.get("exchanges")
        if exchange is None:
            return bounded({"exchanges": data["exchanges"], "market_feeds": data["market_feeds"]})
        if exchange not in data["exchanges"]:
            raise ToolError("Unknown exchange. Use list_exchanges without filters.")
        return bounded({"exchange": exchange, **{k: data[k][exchange]
                        for k in ("market_feeds", "books", "kline_intervals")}})

    @server.tool(annotations=READ.model_copy(update={"open_world_hint": True}))
    def list_pairs(exchange: Exchange, market: Market, contains: Filter = "",
                   offset: Offset = 0, limit: Limit = 50) -> dict:
        """Find tradable normalized symbols by exchange and market. Match an optional substring."""
        pairs = recorder.get("pairs", {"exchange": exchange, "market": market}, timeout=65)["symbols"]
        match = contains.upper().replace("-", "").replace("/", "").replace("_", "")
        return bounded(page([symbol for symbol in pairs if match in symbol], offset, limit))

    @server.tool(annotations=READ)
    def get_data_schema(exchange: Exchange, market: Market, feed: Feed,
                        source: Literal["recorded", "archive", "recent", "samples"] = "recorded",
                        include_example: bool = False) -> dict:
        """Read this build's native-to-unified field mapping. Optional examples are reference captures, not fresh observations."""
        base = Path(__file__).resolve().parents[1] / "web"
        if source == "recorded":
            schemas = json.loads((base / "schemas.json").read_bytes())
            entry = schemas.get(exchange, {}).get(f"{market}.{feed}")
        else:
            schemas = json.loads((base / "history-schemas.json").read_bytes())
            entry = schemas.get(f"{exchange}.{market}.{feed}.{source}")
        if entry is None:
            raise ToolError("Mapping unavailable. Check list_exchanges or list_history_sources.")
        if not include_example:
            entry.pop("example", None)
        elif len(json.dumps(entry)) > 31 << 10:
            entry.pop("example", None)
            entry["example_note"] = "Large reference capture. Open Data schemas in the dashboard."
        return bounded({"exchange": exchange, "market": market, "feed": feed, "source": source, **entry})

    @server.tool(annotations=DESTRUCTIVE)
    def control_service(action: Literal["restart", "stop"], instance_id: Instance, confirm: str) -> dict:
        """Drain and restart or stop. Stop requires external startup. May interrupt transfers. Use get_status and confirm 'RESTART <instance_id>' or 'STOP <instance_id>'. Add BUSY before the ID to interrupt recording or exports."""
        status = recorder.status()
        if status["instance_id"] != instance_id:
            raise ToolError("Recorder changed. Refresh get_status and review current work.")
        active = busy(status, recorder.get("history/jobs"))
        recorder.confirm(confirm, action.upper() + (" BUSY " if active else " ") + instance_id)
        recorder.send("POST", "service/" + action)
        return {"action": action, "accepted": True, "external_start_required": action == "stop"}

    if recorder.manage_tokens:
        @server.tool(annotations=DESTRUCTIVE)
        def manage_credentials(action: Literal["rotate_admin", "issue_reader", "revoke_reader"],
                               instance_id: Instance, confirm: str) -> dict:
            """Invalidate a role's existing key. Confirm 'ROTATE_ADMIN <instance_id>', 'ISSUE_READER <instance_id>' or 'REVOKE_READER <instance_id>'. Keys go to preconfigured private files only."""
            recorder.confirm(confirm, action.upper() + " " + instance_id)
            if recorder.status()["instance_id"] != instance_id:
                raise ToolError("Recorder changed. Refresh get_status first.")
            return recorder.change_token(action)
