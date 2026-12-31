"""Serve the same Tickache instance's MCP tools over stateless Streamable HTTP."""

import argparse
import asyncio
import ipaddress
import re
import sys
from contextlib import AsyncExitStack, asynccontextmanager
from contextvars import ContextVar
from pathlib import Path

import uvicorn
from mcp.server.transport_security import TransportSecuritySettings
from starlette.applications import Starlette
from starlette.datastructures import Headers
from starlette.responses import Response
from starlette.routing import Route

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parent))

from common import ToolError
from recorder import ApiError, Recorder
from scoped_tokens import resolve
from tickache_mcp import create_server

TAILNET = ipaddress.ip_network("100.64.0.0/10")
LABEL = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
identity = ContextVar("tickache_request", default=None)


class RequestRecorder(Recorder):
    """The HTTP profile has no ambient recorder key or filesystem transfer capability."""

    def credential(self):
        current = identity.get()
        if current is None or current[0] != self.role:
            raise ToolError("Missing or expired Tickache authorization.")
        return current[1]

    def authorize(self):
        # The gateway authenticated the current request. Every following
        # REST call also checks this exact credential in the Rust recorder.
        return self.credential()


def make_app(host, port, api_port, node=None):
    address = ipaddress.IPv4Address(host)
    if not (address.is_loopback or address in TAILNET):
        raise ValueError("Bind only to loopback or the recorder's Tailscale IPv4 address.")
    if not 1 <= api_port <= 65535 or not 1 <= port <= 65535 or port == api_port:
        raise ValueError("Select two distinct valid ports for HTTP and the recorder.")
    names = {host}
    if address.is_loopback:
        names.add("localhost")
    if node:
        if address.is_loopback or not re.fullmatch(fr"{LABEL}\.{LABEL}\.ts\.net", node):
            raise ValueError("Use the exact Tailscale node name without the trailing dot.")
        names.update((node, node.split(".")[0]))
    hosts = {f"{name}:{port}" for name in names}
    if port == 80:
        hosts.update(names)
    origins = {"http://" + name for name in hosts}
    security = TransportSecuritySettings(allowed_hosts=sorted(hosts), allowed_origins=sorted(origins))
    # The recorder is part of this deployment. Never derive the API origin,
    # API port, credential path or profile from a tool argument or Host header.
    api = f"http://{host}:{api_port}"
    verifier = RequestRecorder(api, None, allow_tailnet=True)
    apps = {}
    for role in ("reader", "admin"):
        recorder = verifier if role == "reader" else RequestRecorder(api, None, allow_tailnet=True, admin=True)
        apps[role] = create_server(recorder).streamable_http_app(
            stateless_http=True, json_response=True, max_request_body_size=64 << 10,
            transport_security=security,
        )
    slots = asyncio.Semaphore(8)

    @asynccontextmanager
    async def lifespan(_app):
        async with AsyncExitStack() as stack:
            for app in apps.values():
                await stack.enter_async_context(app.router.lifespan_context(app))
            yield

    def authenticate(bearer):
        resolved = resolve(bearer)
        if resolved is None:
            return None
        expected, secret = resolved
        data = verifier._json("GET", "status", secret, timeout=5)
        role = data.get("role") if isinstance(data, dict) else None
        if role not in apps or (expected is not None and role != expected):
            return None
        return role, secret

    async def gateway(scope, receive, send):
        headers = Headers(scope=scope)
        values = headers.getlist("host")
        sources = headers.getlist("origin")
        if len(values) != 1 or values[0].lower() not in hosts:
            return await Response(status_code=421)(scope, receive, send)
        if len(sources) > 1 or (sources and sources[0].lower() not in origins):
            return await Response(status_code=403)(scope, receive, send)
        if scope["query_string"]:
            return await Response(status_code=400)(scope, receive, send)
        auth = headers.getlist("authorization")
        match = re.fullmatch(r"(?i:bearer) ([A-Za-z0-9_-]{1,64})", auth[0]) if len(auth) == 1 else None
        denied = Response(status_code=401, headers={"WWW-Authenticate": 'Bearer realm="Tickache"'})
        if not match:
            return await denied(scope, receive, send)
        if slots.locked():
            return await Response(status_code=429, headers={"Retry-After": "2"})(scope, receive, send)
        async with slots:
            try:
                grant = await asyncio.to_thread(authenticate, match[1])
            except ToolError as error:
                if isinstance(error, ApiError) and error.status in (401, 403):
                    return await denied(scope, receive, send)
                return await Response(status_code=503)(scope, receive, send)
            if grant is None:
                return await denied(scope, receive, send)
            # Credentials never become SDK metadata or tool arguments. No
            # session, ambient token or cross-request role cache is used.
            clean = {**scope, "headers": [(k, v) for k, v in scope["headers"]
                                          if k.lower() not in (b"authorization", b"cookie")]}
            mark = identity.set(grant)
            try:
                await apps[grant[0]](clean, receive, send)
            finally:
                identity.reset(mark)

    # Starlette treats function endpoints as Request -> Response. Use an
    # ASGI class to leave the Streamable HTTP protocol entirely to the SDK.
    class Endpoint:
        async def __call__(self, scope, receive, send):
            async def respond(message):
                if message["type"] == "http.response.start":
                    message["headers"].append((b"cache-control", b"no-store"))
                await send(message)
            await gateway(scope, receive, respond)

    app = Starlette(routes=[Route("/mcp", Endpoint())], lifespan=lifespan)
    app.router.redirect_slashes = False
    return app


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1", help="Recorder and MCP listener IPv4")
    parser.add_argument("--port", type=int, default=8788)
    parser.add_argument("--api-port", type=int, default=8787)
    parser.add_argument("--node", help="Full MagicDNS name for the Tailscale listener")
    args = parser.parse_args()
    try:
        application = make_app(args.host, args.port, args.api_port, args.node)
    except ValueError as error:
        parser.error(str(error))
    uvicorn.run(application, host=args.host, port=args.port, proxy_headers=False, access_log=False,
                server_header=False, ws="none", log_level="warning", limit_concurrency=32,
                timeout_keep_alive=10, timeout_graceful_shutdown=25)
