"""Offline MCP previews using the repository's captured exchange records."""
import json
import unittest
from pathlib import Path

from mcp.server import MCPServer

from common import MAX_RESULT
from stream_tools import _snapshot_preview, register
from transfers import _sample

WEB = Path(__file__).resolve().parents[1] / "web"


def books():
    captures = json.loads((WEB / "history-schemas.json").read_bytes())
    rows = [json.loads(item["example"]["row"]) for key, item in captures.items() if ".order_book" in key]
    return sorted(rows, key=lambda row: len(json.dumps(row)), reverse=True)[:10]


def events(rows):
    for row in rows:
        yield {"type": "record", "data": row}


class PreviewTests(unittest.IsolatedAsyncioTestCase):
    async def test_both_tools_offer_the_same_bounds(self):
        server = MCPServer("Preview checks")
        register(server, None)
        tools = {tool.name: tool.input_schema for tool in await server.list_tools()}
        for name in ("sample_live", "preview_snapshot"):
            levels = tools[name]["properties"]["levels"]
            self.assertEqual((levels["minimum"], levels["default"], levels["maximum"]), (1, 10, 100))

    def test_checkpoint_and_delta_keep_quotes_and_order(self):
        live = json.loads((WEB / "schemas.json").read_bytes())
        delta = json.loads(live["bingx"]["spot.order_book_l2"]["example"]["row"])
        seed = next(row for row in books() if row.get("kind") == "snapshot")
        self.assertEqual(delta["kind"], "delta")
        for row in (seed, delta):
            expected = {**row, "bids": row["bids"][:2], "asks": row["asks"][:2]}
            sample = _sample(events([row.copy()]), 1, 2)
            self.assertEqual((sample["records"], sample["stopped"]), (1, "limit"))
            self.assertTrue(sample["levels_truncated"])
            self.assertTrue(sample["events"][0]["levels_truncated"])
            self.assertEqual(sample["events"][0]["data"], expected)
            snapshot = _snapshot_preview({"records": [row.copy()]}, 1, 2)
            self.assertTrue(snapshot["levels_truncated"])
            self.assertEqual(snapshot["records"], [expected])

    def test_clip_before_accounting_and_stop_at_a_complete_row(self):
        rows = books()
        self.assertGreater(len(json.dumps(rows)), MAX_RESULT)
        for levels in (10, 100):
            sample = _sample(events(books()), len(rows), levels)
            snapshot = _snapshot_preview({"records": books()}, len(rows), levels)
            self.assertLessEqual(len(json.dumps(sample)), MAX_RESULT)
            self.assertLessEqual(len(json.dumps(snapshot)), MAX_RESULT)
            self.assertEqual(sample["stopped"], "limit" if levels == 10 else "result_limit")
            self.assertEqual(snapshot["result_limit"], levels == 100)
            for kept in ([event["data"] for event in sample["events"]], snapshot["records"]):
                self.assertGreater(len(kept), 0)
                self.assertEqual(len(kept) == len(rows), levels == 10)
                for actual, row in zip(kept, rows):
                    self.assertEqual(actual["bids"], row["bids"][:levels])
                    self.assertEqual(actual["asks"], row["asks"][:levels])

    def test_trades_and_small_books_remain_complete(self):
        live = json.loads((WEB / "schemas.json").read_bytes())
        for feed in ("spot.trades", "spot.order_book"):
            row = json.loads(live["binance"][feed]["example"]["row"])
            sample = _sample(events([row.copy()]), 2, 10)
            self.assertFalse(sample["levels_truncated"])
            self.assertEqual(sample["events"], list(events([row])))
            self.assertEqual(sample["stopped"], "closed")
