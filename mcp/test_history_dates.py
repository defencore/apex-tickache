"""History date selection, saved coverage and pagination without exchange access."""

import gzip
import hashlib
import json
import unittest
from datetime import datetime, timezone
from pathlib import Path

from mcp.server import MCPServer

from common import ToolError
from history_tools import DAY_MS, _archive_end, _bounds, _merge_ranges, _request, register
from recorder import Recorder
from test_operator import BINARY, isolated, operator


class HistoryDates(unittest.IsolatedAsyncioTestCase):
    def test_inclusive_utc_days(self):
        request = _request("binance", "futures", "SOLUSDT", "open_interest", None, None,
                           "archive", from_date="2025-08-29", to_date="2025-08-29")
        self.assertEqual((request["from_ms"], request["to_ms"]), (1756425600000, 1756512000000))
        self.assertNotIn("from_date", request)
        self.assertNotIn("to_date", request)
        for start, end, days in [("2017-01-01", "2017-01-01", 1),
                                 ("2024-02-28", "2024-03-01", 3),
                                 ("2024-01-01", "2025-12-31", 731)]:
            first, stop = _bounds(None, None, start, end)
            self.assertEqual(stop - first, days * DAY_MS)

    def test_existing_precision_and_recent_open_end(self):
        start, stop = 1756425600001, 1756511999999
        self.assertEqual(_bounds(start, stop, None, None), (start, stop))
        trades = _request("binance", "futures", "SOLUSDT", "trades", start, None, "recent")
        self.assertEqual(trades["from_ms"], start)
        self.assertNotIn("to_ms", trades)
        with self.assertRaises(ToolError):
            _bounds(None, None, "2025-08-29", None, open_end=True)

    async def test_date_contract(self):
        server = MCPServer("History date checks")
        register(server, Recorder("http://127.0.0.1:1", Path("/dev/null"), admin=True))
        tools = {t.name: t.input_schema for t in await server.list_tools()}
        base = dict(exchange="binance", market="futures", symbol="SOLUSDT", feed="trades")
        dates = dict(from_date="2025-08-29", to_date="2025-08-29")
        for name in ("save_history", "queue_history", "check_history_archives", "download_history",
                     "get_saved_coverage"):
            self.assertTrue({"from_ms", "to_ms", "from_date", "to_date"} <= tools[name]["properties"].keys())
            self.assertEqual(set(tools[name]["required"]), set(base))
            for options in ({}, {"from_date": "2025-08-29"}, {"to_date": "2025-08-29"},
                            {**dates, "from_ms": 1756425600000}, {**dates, "to_ms": 1756512000000},
                            {**dates, "from_date": "2025-02-29"}, {**dates, "to_date": "2025-08-28"},
                            {**dates, "from_date": "2016-12-31"}, {**dates, "from_date": "20250829"},
                            {**dates, "from_date": "2025-08-29T00:00:00Z"}):
                with self.subTest(name=name, options=options):
                    with self.assertRaises(ToolError) as error:
                        await server.call_tool(name, {**base, **options})
                    self.assertNotIn("token file", str(error.exception))

    @unittest.skipUnless(BINARY, "Set TICKACHE_MCP_TEST_BINARY")
    async def test_recorder_clock_and_archive_day_offsets(self):
        with isolated() as (root, url, _):
            async with operator(url, root / "token") as client:
                catalog = await client.call_tool("list_history_sources",
                                                 dict(exchange="htx", market="spot", feed="trades", source="archive"))
                self.assertFalse(catalog.is_error)
                data = json.loads(catalog.content[0].text)
                start, stop = _bounds(None, None, "2025-08-29", "2025-08-29")
                cursor = _archive_end(data["options"][0], start, stop, 1)
                self.assertEqual(cursor, start + 16 * 3_600_000)
                self.assertEqual(_archive_end(data["options"][0], cursor, stop, 1), stop)
                today = datetime.fromtimestamp(data["server_ms"] // 1000, timezone.utc).date().isoformat()
                params = dict(exchange="binance", market="futures", symbol="SOLUSDT", feed="trades",
                              from_date=today, to_date=today)
                for name in ("check_history_archives", "save_history", "queue_history", "get_saved_coverage"):
                    result = await client.call_tool(name, params)
                    self.assertTrue(result.is_error, name)
                    self.assertRegex(result.content[0].text, "server_ms|past UTC interval")

    def test_union_clips_and_merges_touching_or_nested_ranges(self):
        start, end = _bounds(None, None, "2025-08-28", "2025-08-30")
        day = DAY_MS
        spans = [(start + day, end), (start - day, start + day), (start, start + 1),
                 (end - day, end + day)]
        whole = [dict(from_ms=start, to_ms=end)]
        self.assertEqual(_merge_ranges(spans, start, end), (whole, []))
        self.assertEqual(_merge_ranges([(end, end + day)], start, end), ([], whole))

    @unittest.skipUnless(BINARY, "Set TICKACHE_MCP_TEST_BINARY")
    async def test_saved_coverage_is_scoped_paged_and_conservative(self):
        with isolated() as (root, url, _):
            examples = json.loads((Path(__file__).resolve().parents[1] / "web/history-schemas.json").read_bytes())
            example = examples["binance.futures.kline.samples"]["example"]
            bar = json.loads(example["row"])
            start, end = bar["open_ms"], bar["close_ms"] + 1
            raw = gzip.compress((json.dumps(bar) + "\n").encode())
            receipt = dict(from_ms=start, to_ms=end, rows=1, bytes=len(raw), missing_bars=0,
                           sha256=hashlib.sha256(raw).hexdigest(), schema_version=2)
            exports = root / "exports"
            # The same captured candle may be saved in two overlapping exports.
            for stop in (end, end + 60_000):
                key = f"binance-futures-{example['symbol']}-kline-{bar['interval']}-samples-{start}-{stop}-v2"
                part = exports / key / str(start)
                part.mkdir(parents=True)
                (part / "data.ndjson.gz").write_bytes(raw)
                (part / "part.json").write_text(json.dumps(receipt))
            async with operator(url, root / "token") as client:
                async def coverage(**extra):
                    params = dict(exchange="binance", market="futures", symbol="sol/usdt", feed="kline",
                                  from_ms=start - 60_000, to_ms=end + 60_000, limit=1)
                    result = await client.call_tool("get_saved_coverage", {**params, **extra})
                    self.assertFalse(result.is_error, result.content[0].text)
                    return json.loads(result.content[0].text)

                first = await coverage()
                self.assertTrue(first["inventory_complete"])
                self.assertEqual(first["matching_series"], 2)
                self.assertEqual(first["saved_ms"], end - start)
                self.assertEqual(first["saved_ranges"], [dict(from_ms=start, to_ms=end)])
                self.assertEqual(first["missing_ms"], 120_000)
                self.assertEqual(first["missing_ranges"], [dict(from_ms=start - 60_000, to_ms=start)])
                second = await coverage(offset=first["next_offset"])
                self.assertEqual(second["missing_ranges"], [dict(from_ms=end, to_ms=end + 60_000)])
                self.assertIsNone(second["next_offset"])
                for change in (dict(kline_interval="5m"), dict(schema_version=1), dict(market="spot"),
                               dict(symbol="BTCUSDT"), dict(feed="trades")):
                    self.assertEqual((await coverage(**change))["saved_ms"], 0)
                (part.parent / str(end)).mkdir()
                (exports / "unrecognized").mkdir()
                partial = await coverage()
                self.assertFalse(partial["inventory_complete"])
                self.assertEqual((partial["skipped_series"], partial["invalid_parts"]), (1, 1))
                self.assertIsNone(partial["missing_ms"])
                self.assertIsNone(partial["missing_ranges"])
                self.assertEqual(partial["unverified_ranges"], first["missing_ranges"])
