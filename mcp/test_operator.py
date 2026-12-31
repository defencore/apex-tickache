"""Exercise the operator profile on disposable Rust recorders, without a production token."""
import asyncio
import gzip
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import contextmanager
from pathlib import Path

from mcp import Client, StdioServerParameters
from mcp.server.mcpserver.exceptions import ToolError

from common import bounded
from recorder import Recorder, origin, read_token, request_url
from transfers import GzipCheck

HERE = Path(__file__).resolve().parent
BINARY = os.getenv("TICKACHE_MCP_TEST_BINARY")


def operator(url, token, **extra):
    env = {"TICKACHE_MCP_MODE": "admin", "TICKACHE_MCP_ORIGIN": url,
           "TICKACHE_MCP_ADMIN_FILE": str(token), **extra}
    return Client(StdioServerParameters(
        command=sys.executable, args=["-IB", str(HERE / "tickache_mcp.py")], env=env,
    ), read_timeout_seconds=25)


@contextmanager
def isolated(suspended=False):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        env = {"TICKACHE_DATA_DIR": directory, "TICKACHE_BIND": "127.0.0.1:0"}
        # The disk guard rejects new subscriptions before exchange discovery.
        if suspended:
            env["TICKACHE_MIN_FREE_BYTES"] = str(2**64 - 1)
        log = root / "startup"
        with log.open("wb") as output, subprocess.Popen(
            [Path(BINARY).resolve()], cwd=root, env=env, stdout=output, stderr=subprocess.STDOUT,
        ) as process:
            try:
                for _ in range(180):
                    match = re.search(rb"ready address=127\.0\.0\.1:(\d+)", log.read_bytes())
                    if match:
                        break
                    time.sleep(.05)
                if not match:
                    raise RuntimeError("Private recorder did not start")
                yield root, "http://127.0.0.1:" + match[1].decode(), process
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(5)
                    except subprocess.TimeoutExpired:
                        process.kill()


class OperatorTests(unittest.IsolatedAsyncioTestCase):
    async def invoke(self, client, name, *, reject=False, **args):
        result = await client.call_tool(name, args)
        self.assertEqual(bool(result.is_error), reject, name + ": " +
                         (result.content[0].text[:220] if result.is_error else "unexpected success"))
        if not reject:
            return json.loads(result.content[0].text)

    async def test_default_operator_boundary(self):
        async with operator("http://127.0.0.1:1", "/dev/null") as client:
            tools = {t.name: t for t in (await client.list_tools()).tools}
            self.assertEqual(len(tools), 42)
            self.assertIn("get_saved_coverage", tools)
            self.assertTrue({"start_recording", "pause_recording", "resume_recording", "save_history",
                             "set_history_resources", "control_service"} <= tools.keys())
            self.assertFalse(any(t.startswith("download_") for t in tools))
            self.assertNotIn("manage_credentials", tools)
            self.assertTrue(tools["delete_saved_series"].annotations.destructive_hint)
            self.assertTrue(all(t.input_schema.get("additionalProperties") is False for t in tools.values()))
            for name, args in [
                ("get_status", {"url": "https://example.com"}),
                ("get_stream", {"stream_id": "../token"}),
                ("get_history_job", {"job_id": "../other"}),
                ("download_history", {}), ("manage_credentials", {}),
                ("clear_cache", {"stream_id": "ALL", "version": "0"*64, "confirm": "CLEAR"}),
            ]:
                await self.invoke(client, name, reject=True, **args)
            mapping = await self.invoke(client, "get_data_schema", exchange="binance", market="futures",
                                        feed="kline", source="samples")
            self.assertIn("fields", mapping)
            self.assertNotIn("example", mapping)

    async def test_operator_file_transfers_are_opt_in(self):
        with tempfile.TemporaryDirectory() as directory:
            async with operator("http://127.0.0.1:1", "/dev/null",
                                TICKACHE_MCP_DOWNLOAD_DIR=directory) as client:
                names = [t.name for t in (await client.list_tools()).tools]
                self.assertEqual(len([t for t in names if t.startswith("download_")]), 7)
        for value in ("../token", "/status", "service/stop?", "history/../token", "token#"):
            with self.assertRaises(ToolError):
                request_url(value, None)
        for address in ("100.64.0.1", None):
            with self.assertRaises(ValueError):
                origin("http://node.other.invalid:8787", True, address)
        with self.assertRaises(ValueError):
            origin("http://node.example.ts.net:8787", True, "127.0.0.1")
        with self.assertRaises(ValueError):
            origin("http://100.64.0.1:8787", True, "100.64.0.2")

    def test_id_precision(self):
        values = bounded({"ids": [2**53 - 1, 2**64 - 1]})
        self.assertEqual(values["ids"], [2**53 - 1, str(2**64 - 1)])

    def test_concatenated_gzip(self):
        example = json.loads((HERE.parent / "web/history-schemas.json").read_bytes())
        raw = example["binance.futures.kline.samples"]["example"]["row"].encode() + b"\n"
        compressed = gzip.compress(raw) + gzip.compress(raw)
        check = GzipCheck()
        for pos in range(0, len(compressed), 17):
            check.feed(compressed[pos:pos+17])
        check.finish()
        self.assertEqual(check.rows, 2 * raw.count(b"\n"))
        check = GzipCheck()
        check.feed(compressed[:-1])
        with self.assertRaises(ToolError):
            check.finish()

    @unittest.skipUnless(BINARY, "Set TICKACHE_MCP_TEST_BINARY")
    async def test_pressure_and_control(self):
        with isolated(suspended=True) as (root, url, process):
            async with operator(url, root / "token") as client:
                async def call(name, **args):
                    return await self.invoke(client, name, **args)

                status = await call("get_status")
                self.assertTrue(status["storage_pressure"]["suspended"])
                self.assertFalse((await call("get_readiness"))["ready"])
                self.assertTrue((await call("get_metrics"))["samples"])
                self.assertIn("binance", (await call("list_exchanges"))["exchanges"])
                self.assertIn("futures", (await call("list_exchanges", exchange="binance"))["books"])
                await call("start_recording", exchange="binance", market="futures", symbol="SOLUSDT",
                           feed="trades", reject=True)
                self.assertEqual((await call("list_streams"))["subscriptions"], [])
                instance = status["instance_id"]
                await call("control_service", action="stop", instance_id=instance, confirm="STOP", reject=True)
                self.assertIsNone(process.poll())
                await call("control_service", action="stop", instance_id=instance, confirm="STOP " + instance)
                self.assertEqual(await asyncio.to_thread(process.wait, 8), 0)

    @unittest.skipUnless(BINARY, "Set TICKACHE_MCP_TEST_BINARY")
    async def test_history_and_secrets(self):
        with isolated() as (root, url, process):
            data = json.loads((HERE.parent / "web/history-schemas.json").read_bytes())
            example = data["binance.futures.kline.samples"]["example"]
            bar = json.loads(example["row"])
            start, end = bar["open_ms"], bar["close_ms"] + 1
            key = f"binance-futures-{example['symbol']}-kline-{bar['interval']}-samples-{start}-{end}-v2"
            part = root / "exports" / key / str(start)
            part.mkdir(parents=True)
            raw = gzip.compress((json.dumps(bar) + "\n").encode())
            digest = hashlib.sha256(raw).hexdigest()
            (part / "data.ndjson.gz").write_bytes(raw)
            (part / "part.json").write_text(json.dumps(dict(
                from_ms=start, to_ms=end, rows=1, bytes=len(raw), missing_bars=0,
                sha256=digest, schema_version=2)))
            admin = root / "client-admin"
            admin.write_bytes((root / "token").read_bytes())
            admin.chmod(0o600)
            reader = root / "client-reader"
            async with operator(url, admin, TICKACHE_MCP_READER_FILE=str(reader),
                                TICKACHE_MCP_MANAGE_TOKENS="1") as client:
                async def call(name, **args):
                    return await self.invoke(client, name, **args)
                status = await call("get_status")
                instance = status["instance_id"]
                for action in ("issue_reader", "rotate_admin", "revoke_reader"):
                    report = await call("manage_credentials", action=action, instance_id=instance,
                                        confirm=action.upper() + " " + instance)
                    self.assertNotIn("token", report)
                    self.assertTrue(read_token(admin) == read_token(root / "token"))
                    if action == "issue_reader":
                        self.assertTrue(read_token(reader) == read_token(root / "reader-token"))
                        with self.assertRaises(ToolError):
                            Recorder(url, reader, admin=True).authorize()
                self.assertFalse((await call("get_status"))["reader_token_enabled"])
                options = await call("list_history_sources", exchange="binance", feed="kline")
                self.assertTrue(options["options"])
                jobs = await call("list_history_jobs")
                await call("set_history_resources", **jobs["resource_limits"])
                await call("set_history_limits", **jobs["range_limits"])
                receipt = await call("get_saved_part", key=key, from_ms=start)
                self.assertEqual(receipt["sha256"], digest)
                quality = await call("verify_saved_quality", key=key)
                self.assertEqual(quality["status"], "complete")
                run = await call("save_history", exchange="binance", market="futures", symbol=example["symbol"],
                                 feed="kline", kline_interval=bar["interval"], from_ms=start, to_ms=end)
                self.assertEqual(run["key"], key)
                for _ in range(60):
                    progress = (await call("list_history_jobs"))["server_export"]
                    if progress["state"] != "running":
                        break
                    await asyncio.sleep(.1)
                self.assertEqual(progress["state"], "ready")
                self.assertEqual(progress["reused_parts"], 1)
                self.assertEqual((part / "data.ndjson.gz").read_bytes(), raw)
                await call("delete_saved_series", key=key, parts=1, bytes=0,
                           confirm="DELETE " + key, reject=True)
                self.assertTrue(part.exists())
                await call("delete_saved_series", key=key, parts=1, bytes=len(raw), confirm="DELETE " + key)
                self.assertFalse(part.exists())
                self.assertIsNone(process.poll())
                await call("control_service", action="restart", instance_id=instance,
                           confirm="RESTART " + instance)
                for _ in range(100):
                    ports = re.findall(rb"ready address=127\.0\.0\.1:(\d+)", (root / "startup").read_bytes())
                    if len(ports) == 2:
                        break
                    await asyncio.sleep(.05)
                self.assertEqual(len(ports), 2)
                address = "http://127.0.0.1:" + ports[-1].decode()
                current = Recorder(address, admin, admin=True).status()
                self.assertNotEqual(current["instance_id"], instance)

    @unittest.skipUnless(BINARY and os.getenv("TICKACHE_MCP_LIVE") == "1", "Opt-in public market feeds")
    async def test_live_recordings(self):
        with isolated() as (root, url, process):
            async with operator(url, root / "token") as client:
                async def call(name, **args):
                    return await self.invoke(client, name, **args)
                status = await call("get_status")
                pairs = await call("list_pairs", exchange="binance", market="futures", contains="SOLUSDT")
                self.assertIn("SOLUSDT", pairs["items"])
                archives = await call("check_history_archives", exchange="binance", market="futures",
                                      symbol="SOLUSDT", feed="open_interest", from_ms=1756425600000,
                                      to_ms=1756598400000, limit=1)
                self.assertEqual(archives["next_from_ms"], 1756512000000)
                self.assertEqual(len(archives["archives"]), 1)
                for feed in ("trades", "kline"):
                    params = dict(exchange="binance", market="futures", symbol="SOLUSDT", feed=feed)
                    if feed == "kline":
                        params["kline_interval"] = "5m"
                    await call("start_recording", **params)
                    await call("start_recording", reject=True, **params)
                    stream, = (await call("list_streams"))["subscriptions"]
                    sid = stream["id"]
                    await call("control_service", action="stop", instance_id=status["instance_id"],
                               confirm="STOP " + status["instance_id"], reject=True)
                    if feed == "trades":
                        sample = await call("sample_live", stream_id=sid, limit=1, timeout=15)
                        self.assertEqual(sample["records"], 1)
                        self.assertEqual(sample["events"][0]["type"], "ready")
                    await call("list_snapshots", stream_id=sid)
                    stream = await call("get_stream", stream_id=sid)
                    await call("pause_recording", stream_id=sid, mutation_version=stream["mutation_version"])
                    row = await call("get_stream", stream_id=sid)
                    self.assertEqual(row["state"], "paused")
                    resume = dict(stream_id=sid, config_version=row["config_version"], retention_hours=24)
                    await call("resume_recording", reject=True, **resume)
                    await call("resume_recording", confirm="RESUME " + sid, **resume)
                    row = await call("get_stream", stream_id=sid)
                    self.assertEqual(row["retention_hours"], 24)
                    await call("pause_recording", stream_id=sid, mutation_version=stream["mutation_version"],
                               reject=True)
                    row = await call("get_stream", stream_id=sid)
                    await call("pause_recording", stream_id=sid, mutation_version=row["mutation_version"])
                    row = await call("get_stream", stream_id=sid)
                    await call("clear_cache", stream_id=sid, version=row["mutation_version"], confirm="CLEAR " + sid)
                    row = await call("get_stream", stream_id=sid)
                    await call("forget_stream", stream_id=sid, mutation_version=row["mutation_version"],
                               confirm="FORGET " + sid)
                    self.assertFalse((await call("list_streams"))["subscriptions"])
