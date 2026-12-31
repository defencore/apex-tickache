"""Shared MCP input constraints and result budgets for Tickache."""
import json
from typing import Annotated, Literal

from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import Field

MAX_RESPONSE = 1 << 20
MAX_RESULT = 32 << 10
KEY = r"^[A-Za-z0-9_-]{1,180}-v[12]$"
SeriesKey = Annotated[str, Field(strict=True, pattern=KEY)]
PageSize = Annotated[int, Field(strict=True, ge=1, le=20)]
Cursor = Annotated[int, Field(strict=True, ge=0, le=2**53 - 1)]
Offset = Annotated[int, Field(strict=True, ge=0, le=2**31 - 1)]
Exchange = Annotated[str, Field(strict=True, pattern=r"^[a-z][a-z0-9_]{0,31}$")]
Market = Literal["spot", "futures"]
Feed = Literal["trades", "agg_trades", "order_book", "order_book_l2", "book_ticker",
               "liquidations", "open_interest", "mark_price", "kline"]
CandleInterval = Literal["1m", "5m", "15m", "30m", "1h", "4h", "1d"]
READ = ToolAnnotations(read_only_hint=True, open_world_hint=False)
WRITE = ToolAnnotations(read_only_hint=False, destructive_hint=False, open_world_hint=True)
DESTRUCTIVE = ToolAnnotations(read_only_hint=False, destructive_hint=True, open_world_hint=True)


def _safe_numbers(value):
    # Some exchange IDs exceed the exact integer range of JavaScript MCP hosts.
    if isinstance(value, dict):
        return {key: _safe_numbers(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_safe_numbers(item) for item in value]
    return str(value) if isinstance(value, int) and abs(value) >= 2**53 else value


def bounded(result: dict) -> dict:
    result = _safe_numbers(result)
    if len(json.dumps(result, allow_nan=False)) > MAX_RESULT:
        raise ToolError("Result exceeds 32 KiB. Request a smaller page or use the REST API.")
    return result
