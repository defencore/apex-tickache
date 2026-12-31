"""Local, fixed-origin Tickache API client. Never expose arbitrary HTTP to MCP tools."""
import http.client
import ipaddress
import json
import os
import re
import socket
import stat
import tempfile
import threading
from contextlib import closing, contextmanager
from pathlib import Path
from urllib.parse import urlencode

from common import MAX_RESPONSE, ToolError


def origin(value: str, allow_tailnet: bool, tailnet_ip=None) -> tuple[str, str, int]:
    match = re.fullmatch(r"(https?)://(\[[a-fA-F0-9:]+\]|[a-zA-Z0-9.-]+)(?::([1-9][0-9]{0,4}))?/?", value)
    if not match:
        raise ValueError("Set TICKACHE_MCP_ORIGIN to an HTTP(S) origin without a path or credentials.")
    scheme, host, port = match.groups()
    port = int(port or (443 if scheme == "https" else 80))
    if port > 65535:
        raise ValueError("Invalid port.")
    if host.startswith("["):
        host = str(ipaddress.IPv6Address(host[1:-1]))
    if scheme == "http":
        if host == "localhost":
            host = "127.0.0.1"
        try:
            address = ipaddress.ip_address(host)
        except ValueError:
            label = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
            if (not allow_tailnet or not tailnet_ip
                    or not re.fullmatch(fr"{label}\.{label}\.ts\.net", host)):
                raise ValueError("Private MagicDNS HTTP requires an explicit Tailscale IPv4 pin.") from None
            address = ipaddress.IPv4Address(tailnet_ip)
            if address not in ipaddress.ip_network("100.64.0.0/10"):
                raise ValueError("Invalid Tailscale IPv4 pin.")
            try:
                addresses = {a[4][0] for a in socket.getaddrinfo(host + ".", port, socket.AF_INET,
                                                                  socket.SOCK_STREAM)}
            except OSError:
                raise ValueError("Cannot resolve the configured MagicDNS node.") from None
            if addresses != {str(address)}:
                raise ValueError("MagicDNS address does not match the configured Tailscale IPv4 pin.")
        if tailnet_ip and str(address) != tailnet_ip:
            raise ValueError("Address does not match the configured Tailscale IPv4 pin.")
        if not address.is_loopback and not (allow_tailnet and address in ipaddress.ip_network("100.64.0.0/10")):
            raise ValueError("Remote HTTP requires explicit opt-in and a literal Tailscale IPv4 address.")
    return scheme, host, port


def read_token(path: Path) -> str:
    if not path.is_absolute() or os.name != "posix":
        raise ToolError("Use an absolute token file path on a POSIX system.")
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            info = os.fstat(fd)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                    or stat.S_IMODE(info.st_mode) not in (0o400, 0o600) or info.st_nlink != 1):
                raise ToolError("Use a private token file owned by this account with mode 0400 or 0600.")
            raw = os.read(fd, 67)
        finally:
            os.close(fd)
    except OSError:
        raise ToolError("Cannot open the configured token file.") from None
    if not re.fullmatch(rb"[0-9a-fA-F]{64}(?:\r?\n)?", raw):
        raise ToolError("Invalid Tickache token file.")
    return raw.strip().decode("ascii")


def private_dir(path: Path):
    try:
        info = path.lstat()
        if (not path.is_absolute() or not stat.S_ISDIR(info.st_mode)
                or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700):
            raise ToolError("Use an absolute private directory owned by this account with mode 0700.")
    except OSError:
        raise ToolError("Cannot access the configured private directory.") from None


def request_url(path, params):
    if not re.fullmatch(r"[a-zA-Z0-9_-]+(?:/[a-zA-Z0-9_-]+)*", path):
        raise ToolError("Invalid Tickache endpoint or resource ID.")
    query = urlencode({k: str(v).lower() if isinstance(v, bool) else v
                       for k, v in (params or {}).items() if v is not None}, doseq=True)
    base = "/healthz" if path == "healthz" else "/api/v1/" + path
    return base + ("?" + query if query else "")


class ApiError(ToolError):
    """Keep the HTTP status distinct from untrusted response text."""

    def __init__(self, status, message):
        self.status = status
        super().__init__(message)


def api_error(res, token):
    retry = res.getheader("Retry-After", "")
    message = f"Tickache returned HTTP {res.status}."
    if retry.isdigit():
        message += f" Retry after {retry[:8]} seconds."
    if res.headers.get_content_type() == "application/json":
        try:
            error = json.loads(res.read(4096))
            detail = error.get("error") if isinstance(error, dict) else None
            if isinstance(detail, str) and token not in detail:
                message += " " + re.sub(r"[0-9a-fA-F]{64}", "[redacted]", " ".join(detail.split()))[:320]
        except (ValueError, RecursionError):
            pass
    raise ApiError(res.status, message)


class Recorder:
    def __init__(self, url: str, token_file: Path | None, allow_tailnet: bool = False, *,
                 admin=False, reader_file=None, manage_tokens=False, download_dir=None, tailnet_ip=None,
                 max_download_bytes=512 << 20):
        scheme, self.host, self.port = origin(url, allow_tailnet, tailnet_ip)
        # Connect to the verified IP directly, with no second DNS lookup.
        self.pin = tailnet_ip if scheme == "http" and self.host.endswith(".ts.net") else None
        self.connection = http.client.HTTPSConnection if scheme == "https" else http.client.HTTPConnection
        self.token_file = token_file
        self.role = "admin" if admin else "reader"
        self.manage_tokens = admin and manage_tokens
        self.reader_file = reader_file
        self.download_dir = download_dir
        self.max_download_bytes = max_download_bytes
        self.transfer = threading.Lock()
        self.rotation = threading.Lock()
        if admin and reader_file and reader_file.resolve() == token_file.resolve():
            raise ValueError("Configure separate admin and reader files.")
        if download_dir:
            private_dir(download_dir)
            for secret in (token_file, reader_file):
                if secret and secret.resolve().is_relative_to(download_dir.resolve()):
                    raise ValueError("Do not store tokens inside the download directory.")
            if max_download_bytes < 1:
                raise ValueError("Set a positive TICKACHE_MCP_MAX_DOWNLOAD_BYTES.")

    @staticmethod
    def confirm(confirm: str, required: str):
        if confirm != required:
            raise ToolError("Confirm this exact action with the user first. Required confirmation: " + required)

    @contextmanager
    def response(self, method, path, token, params=None, *, body=None, headers=None, timeout=15,
                 live=False):
        if method not in ("GET", "POST", "DELETE") or (method != "GET" and self.role != "admin"):
            raise ToolError("Recorder access denied for this operation.")
        if set(headers or {}) - {"If-Match", "If-None-Match"}:
            raise ToolError("Invalid request headers.")
        data = None
        auth = {"Authorization": "Bearer " + token, **(headers or {})}
        if self.pin:
            auth["Host"] = self.host + (f":{self.port}" if self.port != 80 else "")
        if body is not None:
            data = json.dumps(body, allow_nan=False, separators=(",", ":")).encode()
            auth["Content-Type"] = "application/json"
        # Direct connection. Never follow redirects or proxy the credential.
        try:
            with closing(self.connection(self.pin or self.host, self.port, timeout=timeout)) as conn:
                conn.request(method, request_url(path, params), body=data, headers=auth)
                sock = conn.sock
                with conn.getresponse() as res:
                    if (not 200 <= res.status < 300
                            and not (path in ("readiness", "healthz") and res.status == 503)):
                        api_error(res, token)
                    yield (res, sock) if live else res
        except (OSError, http.client.HTTPException):
            hint = " Check state before retrying a change." if method != "GET" else ""
            raise ToolError("Tickache request failed or timed out." + hint) from None

    def _json(self, method, path, token, **kwargs):
        with self.response(method, path, token, **kwargs) as res:
            if res.status == 204:
                return {}
            length = res.length
            # Snapshot previews can contain ten full depth book records.
            limit = 3 * MAX_RESPONSE if path.endswith("/preview") else MAX_RESPONSE
            raw = res.read(limit + 1)
            if len(raw) > limit:
                raise ToolError("Response exceeds the endpoint budget. Request a smaller page.")
            if not raw and res.status == 202:
                return {"accepted": True}
            if (res.headers.get_content_type() != "application/json"
                    or (length is not None and len(raw) != length)):
                raise ToolError("Expected a complete Tickache JSON response.")
        try:
            data = json.loads(raw)
            if not isinstance(data, (dict, list)) or token in json.dumps(data, allow_nan=False):
                raise ToolError("Unexpected response from recorder.")
            return data
        except (ValueError, RecursionError):
            raise ToolError("Invalid JSON from recorder.") from None

    def credential(self):
        if not self.token_file:
            raise ToolError("Missing recorder credential.")
        return read_token(self.token_file)

    def status(self, token=None, *, histogram=False):
        token = token or self.credential()
        data = self._json("GET", "status", token, params={"receive_histogram": histogram})
        if not isinstance(data, dict) or data.get("role") != self.role:
            raise ToolError(f"This adapter requires a Tickache {self.role} token.")
        return data

    def authorize(self) -> str:
        token = self.credential()
        self.status(token)
        return token

    def get(self, path, params=None, *, headers=None, timeout=15):
        if path == "status":
            return self.status(histogram=(params or {}).get("receive_histogram", False))
        return self._json("GET", path, self.authorize(), params=params, headers=headers, timeout=timeout)

    def send(self, method, path, body=None, *, params=None, headers=None, timeout=30):
        if path in ("token", "reader-token"):
            raise ToolError("Use the dedicated credential controls.")
        return self._json(method, path, self.authorize(), body=body, params=params,
                          headers=headers, timeout=timeout)

    def history(self, suffix, **params):
        return self.get("history/series" + suffix, params)

    def download(self, path, params=None, **options):
        from transfers import download
        return download(self, path, params, **options)

    def preview(self, path, params, **options):
        from transfers import preview
        return preview(self, path, params, **options)

    def change_token(self, action):
        """Only operator-selected files are allowed. The fresh key never enters the MCP result."""
        if not self.manage_tokens:
            raise ToolError("Credential controls are disabled.")
        with self.rotation:
            token = self.authorize()
            if action == "revoke_reader":
                self._json("DELETE", "reader-token", token)
                return {"reader_token_enabled": False, "local_copy_valid": False}
            admin = action == "rotate_admin"
            target = self.token_file if admin else self.reader_file
            if target is None or not target.is_absolute():
                raise ToolError("Configure the destination token file before rotating credentials.")
            private_dir(target.parent)
            previous = read_token(target) if os.path.lexists(target) else None
            if (admin and previous != token) or (not admin and previous == token):
                raise ToolError("Unexpected token file. Check configuration before rotating.")
            try:
                stage = tempfile.NamedTemporaryFile(dir=target.parent, prefix=".rotate-", delete=False)
            except OSError:
                raise ToolError("Cannot stage a private file for the new credential.") from None
            try:
                with stage:
                    result = self._json("POST", "token" if admin else "reader-token", token)
                    secret = result.get("token") if isinstance(result, dict) else None
                    if not isinstance(secret, str) or not re.fullmatch(r"[a-f0-9]{64}", secret):
                        raise ValueError
                    stage.write((secret + "\n").encode("ascii"))
                    stage.flush()
                    os.fsync(stage.fileno())
                # When running on the recorder, it may already have replaced this file.
                current = read_token(target) if os.path.lexists(target) else None
                if current != secret:
                    if current != previous:
                        raise ValueError
                    os.replace(stage.name, target)
                return {"role": "admin" if admin else "reader", "saved": True}
            except (OSError, ValueError, ToolError):
                raise ToolError("Rotation may have committed. Recover the current token from the recorder "
                                "before retrying. No token is returned through MCP.") from None
            finally:
                Path(stage.name).unlink(missing_ok=True)
