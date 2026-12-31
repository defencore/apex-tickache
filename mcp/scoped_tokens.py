"""Issue a private client bearer and a separate server-only binding for HTTP MCP."""

import argparse
import base64
import os
import re
import sys
from pathlib import Path

from cryptography.fernet import Fernet, InvalidToken

ROLES = {"reader": "reader", "operator": "admin"}
NATIVE = re.compile(r"[0-9a-fA-F]{64}")
SCOPED = re.compile(r"mcp_(reader|operator)_([A-Za-z0-9_-]{43})")


def issue(role: str, native_token: str) -> tuple[str, bytes]:
    if role not in ROLES or not NATIVE.fullmatch(native_token):
        raise ValueError("Expected a supported profile and a Tickache recorder token.")
    key = Fernet.generate_key()
    payload = f"tickache-mcp/v1/{role}/{native_token}".encode("ascii")
    return f"mcp_{role}_" + key[:-1].decode("ascii"), Fernet(key).encrypt(payload)


def resolve(bearer: str) -> tuple[str | None, str] | None:
    """Return the required REST role and token. A native token has no role hint."""
    if NATIVE.fullmatch(bearer):
        return None, bearer
    match = SCOPED.fullmatch(bearer)
    directory = os.environ.get("CREDENTIALS_DIRECTORY")
    if not match or not directory or not Path(directory).is_absolute():
        return None
    profile, secret = match.groups()
    key = secret.encode("ascii") + b"="
    if base64.urlsafe_b64encode(base64.urlsafe_b64decode(key)) != key:
        return None
    try:
        # systemd provides only the sealed half. The other half arrives in
        # the client's Authorization header and is never sent to the REST API.
        with (Path(directory) / ("tickache-" + profile)).open("rb") as f:
            sealed = f.read(1024)
        payload = Fernet(key).decrypt(sealed).decode("ascii")
    except (OSError, InvalidToken, ValueError):
        return None
    prefix = f"tickache-mcp/v1/{profile}/"
    token = payload[len(prefix):]
    if not payload.startswith(prefix) or not NATIVE.fullmatch(token):
        return None
    return ROLES[profile], token


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile", choices=ROLES)
    parser.add_argument("destination", type=Path, help="New private directory for this profile")
    args = parser.parse_args()
    if sys.stdin.isatty():
        parser.error("Redirect the existing recorder token file to standard input.")
    try:
        native = sys.stdin.buffer.read(67)
        if not re.fullmatch(rb"[0-9a-fA-F]{64}(?:\r?\n)?", native):
            parser.error("Expected a single recorder token on standard input.")
        bearer, sealed = issue(args.profile, native[:64].decode("ascii"))
        os.umask(0o077)
        args.destination.mkdir(mode=0o700)
        for filename, value in (("client-token", bearer.encode("ascii")), ("binding.sealed", sealed)):
            with (args.destination / filename).open("xb") as f:
                f.write(value)
                f.flush()
                os.fsync(f.fileno())
    except FileExistsError:
        parser.error("Choose a new directory. Existing tokens will not be overwritten.")
    except OSError:
        parser.error("Could not provision the private credential directory.")


if __name__ == "__main__":
    main()
