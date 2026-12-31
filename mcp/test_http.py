"""Exercise the private Streamable HTTP endpoint on disposable loopback services."""
import asyncio
import json
import os
import secrets
import socket
import subprocess
import sys
import tempfile
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit

import httpx2
from mcp import Client
from mcp.client.streamable_http import streamable_http_client

from http_server import make_app
from recorder import read_token
from scoped_tokens import issue, resolve
from test_operator import BINARY, HERE, isolated

LOOPBACK = "127.0.0.1"
READER_TOOLS = {"list_saved_series", "list_saved_parts", "get_saved_quality"}


@asynccontextmanager
async def gateway(root, api_port, credentials=None):
    with socket.socket() as probe:
        probe.bind((LOOPBACK, 0))
        port = probe.getsockname()[1]
    env = {"CREDENTIALS_DIRECTORY": str(credentials)} if credentials else {}
    with (root / "mcp.log").open("ab") as output:
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-IB", str(HERE / "http_server.py"), "--host", LOOPBACK,
            "--port", str(port), "--api-port", str(api_port), cwd=root, env=env,
            stdout=output, stderr=output,
        )
        try:
            async with asyncio.timeout(15):
                while True:
                    if process.returncode is not None:
                        raise RuntimeError("Private MCP server failed to start")
                    try:
                        _, writer = await asyncio.open_connection(LOOPBACK, port)
                    except ConnectionRefusedError:
                        await asyncio.sleep(.05)
                    else:
                        writer.close()
                        await writer.wait_closed()
                        break
            yield f"http://{LOOPBACK}:{port}/mcp"
        finally:
            if process.returncode is None:
                process.terminate()
                try:
                    await asyncio.wait_for(process.wait(), 6)
                except TimeoutError:
                    process.kill()
                    await process.wait()


@asynccontextmanager
async def mcp_client(endpoint, key):
    async with httpx2.AsyncClient(headers={"Authorization": "Bearer " + key}, trust_env=False) as http:
        transport = streamable_http_client(endpoint, http_client=http, terminate_on_close=False)
        async with Client(transport, read_timeout_seconds=15, cache=None) as client:
            yield client


class HttpTransportTests(unittest.IsolatedAsyncioTestCase):
    async def list_status(self, client, endpoint, key=None, *, protected=(), duplicate=None, query="", **headers):
        values = {"Accept": "application/json, text/event-stream",
                  "MCP-Protocol-Version": "2025-11-25", **headers}
        request_headers = list(values.items())
        for token in (key, duplicate):
            if token:
                request_headers.append(("Authorization", "Bearer " + token))
        reply = await client.post(endpoint + query, headers=request_headers,
                                  json={"jsonrpc": "2.0", "method": "tools/list", "id": 1})
        self.assertIn("no-store", reply.headers.get("cache-control", ""))
        for token in (*protected, key, duplicate):
            if token:
                self.assertFalse(token.encode() in reply.content)
        return reply.status_code

    def test_private_provisioning(self):
        with tempfile.TemporaryDirectory() as root:
            dest = Path(root) / "operator"
            cmd = [sys.executable, "-IB", str(HERE / "scoped_tokens.py"), "operator", str(dest)]
            native = secrets.token_hex(32)
            credentials = (native + "\n").encode()
            created = subprocess.run(cmd, input=credentials, capture_output=True, env={}, timeout=10)
            self.assertEqual(created.returncode, 0)
            self.assertFalse(created.stdout or created.stderr)
            client, binding = dest / "client-token", dest / "binding.sealed"
            self.assertEqual(dest.stat().st_mode & 0o777, 0o700)
            for path in (client, binding):
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            bearer, sealed = client.read_text(), binding.read_bytes()
            self.assertFalse(native in bearer or native.encode() in sealed)
            again = subprocess.run(cmd, input=credentials, capture_output=True, env={}, timeout=10)
            self.assertNotEqual(again.returncode, 0)
            self.assertFalse(again.stdout or native.encode() in again.stderr or bearer.encode() in again.stderr)
            self.assertTrue(client.read_text() == bearer and binding.read_bytes() == sealed)
            binding.rename(dest / "tickache-operator")
            with patch.dict(os.environ, CREDENTIALS_DIRECTORY=str(dest)):
                self.assertTrue(resolve(bearer) == ("admin", native))

    def test_listener_restrictions(self):
        for host, port, node in (("0.0.0.0", 8788, None), ("192.168.1.1", 8788, None),
                                 ("100.64.0.1", 8788, "other.invalid"), (LOOPBACK, 8787, None)):
            with self.subTest(host=host, port=port, node=node), self.assertRaises(ValueError):
                make_app(host, port, 8787, node)

    @unittest.skipUnless(BINARY, "Set TICKACHE_MCP_TEST_BINARY")
    async def test_client_roles_and_revocation(self):
        with isolated() as (root, origin, _):
            admin = read_token(root / "token")
            async with httpx2.AsyncClient(trust_env=False) as direct:
                reader_url = origin + "/api/v1/reader-token"
                credentials = {"Authorization": "Bearer " + admin}
                issued = await direct.post(reader_url, headers=credentials)
                self.assertEqual(issued.status_code, 200)
                reader = read_token(root / "reader-token")
                async with gateway(root, urlsplit(origin).port) as endpoint:
                    async def listing(key=None, **options):
                        return await self.list_status(direct, endpoint, key, protected=(admin, reader), **options)

                    self.assertEqual(await listing(), 401)
                    self.assertEqual(await listing(secrets.token_hex(32)), 401)
                    self.assertEqual(await listing(reader, duplicate=admin), 401)
                    self.assertEqual(await listing(reader, query="?role=admin"), 400)
                    self.assertEqual(await listing(reader, Origin="https://other.invalid"), 403)
                    self.assertIn(await listing(reader, Host="other.invalid"), (403, 421))

                    async with mcp_client(endpoint, reader) as viewer, mcp_client(endpoint, admin) as operator:
                        small, large = await asyncio.gather(viewer.list_tools(), operator.list_tools())
                        self.assertEqual({t.name for t in small.tools}, READER_TOOLS)
                        names = {t.name for t in large.tools}
                        self.assertGreaterEqual(len(names), 41)
                        self.assertTrue({"start_recording", "pause_recording", "save_history"} <= names)
                        self.assertFalse(any(name.startswith("download_") for name in names))
                        self.assertNotIn("manage_credentials", names)
                        # The same transport must keep simultaneous calls in their own role.
                        catalog, report = await asyncio.gather(viewer.call_tool("list_saved_series", {}),
                                                               operator.call_tool("get_status", {}))
                        self.assertFalse(catalog.is_error)
                        self.assertEqual(json.loads(catalog.content[0].text)["series"], [])
                        self.assertFalse(report.is_error)
                        status = json.loads(report.content[0].text)
                        self.assertEqual(status["role"], "admin")
                        self.assertFalse(status["mcp"]["file_transfers"])
                        self.assertFalse(status["mcp"]["token_management"])
                        forbidden = await viewer.call_tool("get_status", {})
                        self.assertTrue(forbidden.is_error)

                    self.assertEqual(await listing(reader), 200)
                    revoked = await direct.delete(reader_url, headers=credentials)
                    self.assertEqual(revoked.status_code, 204)
                    self.assertEqual(await listing(reader), 401)
                    self.assertEqual(await listing(admin), 200)

                logs = (root / "mcp.log").read_bytes()
                for secret in (admin, reader):
                    self.assertFalse(secret.encode() in logs)

    @unittest.skipUnless(BINARY, "Set TICKACHE_MCP_TEST_BINARY")
    async def test_mcp_only_tokens(self):
        with isolated() as (root, origin, _):
            port = urlsplit(origin).port
            admin = read_token(root / "token")
            auth = {"Authorization": "Bearer " + admin}
            reader_url = origin + "/api/v1/reader-token"
            folder = root / "credentials"
            folder.mkdir(mode=0o700)

            def provision(role, native):
                key, sealed = issue(role, native)
                self.assertTrue(key.startswith(f"mcp_{role}_"))
                self.assertFalse(key.encode() in sealed or native.encode() in sealed)
                path = folder / ("tickache-" + role)
                path.write_bytes(sealed)
                path.chmod(0o600)
                return key

            async with httpx2.AsyncClient(trust_env=False) as direct:
                self.assertEqual((await direct.post(reader_url, headers=auth)).status_code, 200)
                reader = read_token(root / "reader-token")
                viewer = provision("reader", reader)
                operator = provision("operator", admin)

                async def listing(key):
                    return await self.list_status(direct, endpoint, key, protected=(admin, reader))

                for key in (viewer, operator):
                    response = await direct.get(origin + "/api/v1/status",
                                                headers={"Authorization": "Bearer " + key})
                    self.assertEqual(response.status_code, 401)

                async with gateway(root, port, folder) as endpoint:
                    async with mcp_client(endpoint, viewer) as read, mcp_client(endpoint, operator) as write:
                        small, large = await asyncio.gather(read.list_tools(), write.list_tools())
                        self.assertEqual({t.name for t in small.tools}, READER_TOOLS)
                        self.assertIn("save_history", {t.name for t in large.tools})
                        self.assertTrue((await read.call_tool("get_status", {})).is_error)
                        catalog, status = await asyncio.gather(read.call_tool("list_saved_series", {}),
                                                               write.call_tool("get_status", {}))
                        self.assertFalse(catalog.is_error or status.is_error)
                        self.assertEqual(json.loads(status.content[0].text)["role"], "admin")

                    self.assertEqual(await listing(viewer.replace("mcp_reader_", "mcp_operator_")), 401)
                    self.assertEqual(await listing(operator.replace("mcp_operator_", "mcp_reader_")), 401)
                    tampered = viewer[:-2] + ("A" if viewer[-2] != "A" else "B") + viewer[-1]
                    self.assertEqual(await listing(tampered), 401)
                    # Changing one unused padding bit must not create a second valid bearer.
                    alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
                    alias = viewer[:-1] + alphabet[alphabet.index(viewer[-1]) ^ 1]
                    self.assertEqual(await listing(alias), 401)
                    self.assertEqual(await listing(reader), 200)
                    self.assertEqual(await listing(admin), 200)

                # Replacing one binding and removing the other must invalidate both previous keys.
                rotated = provision("reader", reader)
                (folder / "tickache-operator").unlink()
                async with gateway(root, port, folder) as endpoint:
                    self.assertEqual(await listing(viewer), 401)
                    self.assertEqual(await listing(operator), 401)
                    self.assertEqual(await listing(rotated), 200)
                    self.assertEqual(await listing(admin), 200)
                    self.assertEqual((await direct.delete(reader_url, headers=auth)).status_code, 204)
                    self.assertEqual(await listing(rotated), 401)

                # A binding incorrectly provisioned with an admin key must never elevate a reader.
                mismatch = provision("reader", admin)
                async with gateway(root, port, folder) as endpoint:
                    self.assertEqual(await listing(mismatch), 401)

            logs = (root / "mcp.log").read_bytes()
            for secret in (admin, reader, viewer, operator, rotated, mismatch):
                self.assertFalse(secret.encode() in logs)
