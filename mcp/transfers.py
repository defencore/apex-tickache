"""Bounded live reads and opt-in file transfers to an operator-selected directory."""
import hashlib
import json
import os
import re
import secrets
import shutil
import tempfile
import time
import zlib
from pathlib import Path

from common import MAX_RESPONSE, MAX_RESULT, ToolError, bounded
from recorder import private_dir

CHUNK = 128 << 10
RESERVE = 2 << 30
META = ("x-window-start-ms", "x-window-rows", "x-history-coverage", "x-history-stop-reason",
        "x-history-next-after-id", "x-history-id-gap", "x-history-rows", "x-history-missing",
        "x-history-schema-version", "x-history-sha256", "x-history-first-ms", "x-history-last-ms")


def trim_book(row, levels):
    """Shorten the sides of a decoded preview, preserving depth, quotes and delta ordering."""
    shortened = False
    for side in ("bids", "asks"):
        if side in row:
            if not isinstance(row[side], list):
                raise ToolError("Unexpected order book side.")
            if len(row[side]) > levels:
                row[side] = row[side][:levels]
                shortened = True
    return shortened


def _live_events(res, sock, token, until):
    while True:
        left = until - time.monotonic()
        if left <= 0:
            raise TimeoutError
        sock.settimeout(left)
        line = res.readline(MAX_RESPONSE + 1)
        if not line:
            return
        if not line.endswith(b"\n") or len(line) > MAX_RESPONSE:
            raise ToolError("Incomplete or oversized live event.")
        try:
            event = json.loads(line)
        except (ValueError, RecursionError):
            raise ToolError("Invalid live event.") from None
        if not isinstance(event, dict) or token in json.dumps(event):
            raise ToolError("Unexpected live event.")
        yield event


def _sample(events_in, limit, levels):
    events = []
    truncated = False
    count = 0
    size = 0
    reason = "closed"
    try:
        for event in events_in:
            kind = event.get("type")
            if kind == "heartbeat":
                continue
            if kind == "record":
                if not isinstance(event.get("data"), dict):
                    raise ToolError("Unexpected live record.")
                # Clip before the result budget check so a deep initial checkpoint
                # cannot consume the entire page without returning a single row.
                if trim_book(event["data"], levels):
                    event["levels_truncated"] = True
            size += len(json.dumps(event)) + 2
            if size > MAX_RESULT - 256:
                reason = "result_limit"
                break
            events.append(event)
            truncated |= bool(event.get("levels_truncated"))
            count += int(kind == "record")
            if count == limit:
                reason = "limit"
                break
            if kind in ("reset", "interrupted"):
                reason = kind
                break
    except TimeoutError:
        reason = "timeout"
    return bounded({"events": events, "records": count, "stopped": reason, "levels_truncated": truncated})


def preview(recorder, path, params, *, limit, timeout, levels=10):
    token = recorder.authorize()
    until = time.monotonic() + timeout
    with recorder.response("GET", path, token, params, timeout=timeout, live=True) as (res, sock):
        if res.headers.get_content_type() != "application/x-ndjson":
            raise ToolError("Expected a live NDJSON stream.")
        return _sample(_live_events(res, sock, token, until), limit, levels)


class GzipCheck:
    """Verify each gzip trailer, including multi-member archives, with bounded memory."""
    def __init__(self):
        self.decoder = None
        self.rows = 0
        self.last = None

    def feed(self, data):
        while data:
            if self.decoder is None:
                self.decoder = zlib.decompressobj(zlib.MAX_WBITS | 16)
            output = self.decoder.decompress(data, CHUNK)
            if output:
                self.rows += output.count(b"\n")
                self.last = output[-1]
            if self.decoder.eof:
                data = self.decoder.unused_data
                self.decoder = None
            else:
                data = self.decoder.unconsumed_tail

    def finish(self):
        if self.decoder is not None or self.last not in (None, 10):
            raise ToolError("Incomplete gzip member or NDJSON row.")


def _copy(res, file, folder, params, kind, format, limit, expected_bytes, expected_sha256):
    meta = {k: res.getheader(k) for k in META if res.getheader(k) is not None}
    lengths = [n for n in (res.length, expected_bytes) if n is not None]
    if lengths and (max(lengths) > limit or min(lengths) != max(lengths)):
        raise ToolError("File exceeds the configured byte limit or disagrees with its receipt.")
    check = GzipCheck() if format == "gzip" else None
    digest = hashlib.sha256()
    size = rows = free = 0
    last = b""
    while chunk := res.read(CHUNK):
        size += len(chunk)
        if size > limit:
            raise ToolError("Transfer exceeded the configured byte limit.")
        if free < len(chunk):
            free = min(shutil.disk_usage(folder).free - RESERVE, 8 << 20)
            if free < len(chunk):
                raise ToolError("Transfer would breach the 2 GiB free space reserve.")
        free -= len(chunk)
        digest.update(chunk)
        if check:
            check.feed(chunk)
        else:
            rows += chunk.count(b"\n")
            last = (last + chunk)[-1024:]
        file.write(chunk)
    if not size or (lengths and size != lengths[0]):
        raise ToolError("Incomplete file size.")
    sha = digest.hexdigest()
    if kind == "snapshot":
        etag = res.getheader("ETag", "")
        if re.fullmatch(r'"[a-f0-9]{64}"', etag) and etag[1:-1] != sha:
            raise ToolError("Snapshot checksum changed in transit.")
    for expected in (expected_sha256, meta.get("x-history-sha256")):
        if expected is not None and expected != sha:
            raise ToolError("File SHA-256 differs from the receipt.")
    if check:
        check.finish()
        rows = check.rows
    elif not last.endswith(b"\n"):
        raise ToolError("Incomplete final NDJSON row.")
    if format == "replay":
        end = json.loads(last.splitlines()[-1])
        if (end.get("type") != "complete" or end.get("next_after_id") != params["after_id"] + end["rows"]
                or end["next_after_id"] != params.get("through_id", end["next_after_id"])):
            raise ToolError("Missing or inconsistent final replay checkpoint.")
        rows = end["rows"]
        meta["next_after_id"] = str(end["next_after_id"])
    for header in ("x-history-rows", "x-window-rows"):
        if header in meta and int(meta[header]) != rows:
            raise ToolError("File row count differs from the receipt.")
    return {"kind": kind, "bytes": size, "rows": rows, "sha256": sha, "metadata": meta}


def download(recorder, path, params=None, *, kind, format="gzip",
             expected_sha256=None, expected_bytes=None, headers=None):
    folder = recorder.download_dir
    if folder is None:
        raise ToolError("Local file transfers are disabled. Use save_history on the recorder.")
    if not re.fullmatch(r"[a-z-]{1,40}", kind) or format not in ("gzip", "ndjson", "replay"):
        raise ToolError("Invalid transfer type.")
    private_dir(folder)
    if not recorder.transfer.acquire(blocking=False):
        raise ToolError("Another file transfer is in progress.")
    try:
        if shutil.disk_usage(folder).free - RESERVE < (expected_bytes or 1):
            raise ToolError("Insufficient space above the 2 GiB reserve.")
        if expected_bytes and expected_bytes > recorder.max_download_bytes:
            raise ToolError("File exceeds the configured byte limit.")
        token = recorder.authorize()
        with recorder.response("GET", path, token, params, headers=headers, timeout=120) as res:
            if res.status == 204:
                return {"available": False}
            mime = "application/gzip" if format == "gzip" else "application/x-ndjson"
            if res.status != 200 or res.headers.get_content_type() != mime:
                raise ToolError("Unexpected transfer type.")
            suffix = ".ndjson.gz" if format == "gzip" else ".ndjson"
            target = folder / f"{kind}-{time.time_ns()}-{secrets.token_hex(5)}{suffix}"
            with tempfile.NamedTemporaryFile(dir=folder, prefix=".tickache-") as file:
                result = _copy(res, file, folder, params, kind, format, recorder.max_download_bytes,
                               expected_bytes, expected_sha256)
                file.flush()
                os.fsync(file.fileno())
                # Link only a fully verified file. Never replace an existing file.
                os.link(file.name, target)
            return bounded({**result, "path": str(target)})
    except (KeyError, TypeError, ValueError, OSError, zlib.error, AttributeError):
        raise ToolError("File transfer or verification failed. Check disk space and source integrity.") from None
    finally:
        recorder.transfer.release()
