"""Offline checks. Set TICKACHE_MCP_TEST_BINARY to include the loopback integration test."""

import asyncio
import gzip
import hashlib
import http.client
import json
import os
import re
import secrets
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from mcp import Client, StdioServerParameters
from mcp.server.mcpserver.exceptions import ToolError

from common import bounded
from recorder import Recorder, origin, read_token

HERE = Path(__file__).resolve().parent


def adapter(url, token_file):
    return Client(StdioServerParameters(
        command=sys.executable, args=["-IB", str(HERE / "tickache_mcp.py")],
        env={"TICKACHE_MCP_ORIGIN": url, "TICKACHE_MCP_READER_FILE": str(token_file)},
    ), read_timeout_seconds=15)


class AdapterTests(unittest.TestCase):
    def test_origin_policy(self):
        self.assertEqual(origin("https://ticks.example.com/", False), ("https", "ticks.example.com", 443))
        self.assertEqual(origin("http://localhost:8787", False), ("http", "127.0.0.1", 8787))
        self.assertEqual(origin("http://[::1]:8787", False), ("http", "::1", 8787))
        self.assertEqual(origin("http://100.64.0.1:8787", True), ("http", "100.64.0.1", 8787))
        for url in ["http://ticks.example.com", "http://100.128.0.1", "http://192.168.0.1",
                    "http://127.0.0.1@invalid", "https://x.example/a", "https://x.example?key",
                    "https://x.example#part", "https://x.example:99999", "file:///tmp"]:
            with self.subTest(url=url), self.assertRaises(ValueError):
                origin(url, True)
        with self.assertRaises(ValueError):
            origin("http://100.64.0.1:8787", False)

    def test_private_file(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "reader-token"
            path.write_text(secrets.token_hex(32) + "\n")
            path.chmod(0o600)
            self.assertEqual(len(read_token(path)), 64)
            link = path.with_name("link")
            link.symlink_to(path)
            with self.assertRaises(ToolError):
                read_token(link)
            path.chmod(0o640)
            with self.assertRaises(ToolError):
                read_token(path)
            path.chmod(0o600)
            path.write_text("invalid")
            with self.assertRaises(ToolError):
                read_token(path)

    def test_output_limit(self):
        with self.assertRaises(ToolError):
            bounded({"oversize": " " * 32768})

    def test_stdio_contract(self):
        async def check():
            async with adapter("http://127.0.0.1:8787", "/dev/null") as client:
                tools = (await client.list_tools()).tools
                expected = {"list_saved_series": {"after", "limit"},
                            "list_saved_parts": {"key", "after_ms", "limit"},
                            "get_saved_quality": {"key", "offset", "limit"}}
                self.assertEqual({t.name: set(t.input_schema["properties"]) for t in tools}, expected)
                for tool in tools:
                    self.assertTrue(tool.annotations.read_only_hint)
                for name, args in [
                    ("list_saved_series", {"limit": 21}),
                    ("list_saved_series", {"after": "../file"}),
                    ("list_saved_parts", {"key": "x-v2", "after_ms": -1}),
                    ("get_saved_quality", {"key": "a-v1/../../token"}),
                    ("get_saved_quality", {"key": "x-v2", "offset": 4097}),
                ]:
                    result = await client.call_tool(name, args)
                    self.assertTrue(result.is_error)
                    self.assertNotIn("private reader token", result.content[0].text)
        asyncio.run(check())

    @unittest.skipUnless(os.getenv("TICKACHE_MCP_TEST_BINARY"), "Optional private recorder test")
    def test_private_recorder(self):
        binary = Path(os.environ["TICKACHE_MCP_TEST_BINARY"]).resolve()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            capture = json.loads((HERE.parent / "web/history-schemas.json").read_bytes())
            example = capture["binance.futures.kline.samples"]["example"]
            bar = json.loads(example["row"])
            start, end = bar["open_ms"], bar["close_ms"] + 1
            key = f"binance-futures-{example['symbol']}-kline-{bar['interval']}-samples-{start}-{end}-v2"
            part = root / "exports" / key / str(start)
            part.mkdir(parents=True)
            raw = gzip.compress((json.dumps(bar) + "\n").encode())
            (part / "data.ndjson.gz").write_bytes(raw)
            digest = hashlib.sha256(raw).hexdigest()
            (part / "part.json").write_text(json.dumps(dict(
                from_ms=start, to_ms=end, rows=1, bytes=len(raw), missing_bars=0,
                sha256=digest, schema_version=2)))
            env = {"TICKACHE_DATA_DIR": directory, "TICKACHE_BIND": "127.0.0.1:0"}
            log = root / "startup"
            with log.open("wb") as output, subprocess.Popen(
                [binary], cwd=root, env=env, stdout=output, stderr=subprocess.STDOUT
            ) as process:
                try:
                    for _ in range(150):
                        match = re.search(rb"ready address=127\.0\.0\.1:(\d+)", log.read_bytes())
                        if match or process.poll() is not None:
                            break
                        time.sleep(0.05)
                    self.assertIsNotNone(match, "Private recorder did not start")
                    port = int(match[1])
                    url = f"http://127.0.0.1:{port}"
                    with self.assertRaisesRegex(ToolError, "requires a Tickache reader"):
                        Recorder(url, root / "token").authorize()
                    # Only the test harness can set up the disposable recorder.
                    # The adapter gets the reader file and cannot start checks.
                    for route in ["reader-token", f"history/series/{key}/quality"]:
                        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
                        try:
                            conn.request("POST", "/api/v1/" + route, headers={
                                "Authorization": "Bearer " + (root / "token").read_text().strip()})
                            with conn.getresponse() as response:
                                self.assertTrue(200 <= response.status < 300, response.status)
                                response.read()
                        finally:
                            conn.close()

                    async def verify():
                        async with adapter(url, root / "reader-token") as client:
                            async def read(tool, **args):
                                result = await client.call_tool(tool, args)
                                self.assertFalse(result.is_error, tool)
                                return json.loads(result.content[0].text)

                            series = await read("list_saved_series")
                            self.assertEqual(series["series"][0]["key"], key)
                            report = await read("get_saved_quality", key=key)
                            self.assertEqual((report["status"], report["available"], report["gaps"]),
                                             ("complete", 1, []))
                            parts = await read("list_saved_parts", key=key)
                            self.assertEqual(parts["parts"][0]["sha256"], digest)
                            last = await read("list_saved_parts", key=key, after_ms=start)
                            self.assertEqual(last["parts"], [])

                    asyncio.run(verify())
                finally:
                    if process.poll() is None:
                        process.terminate()
                        try:
                            process.wait(5)
                        except subprocess.TimeoutExpired:
                            process.kill()
