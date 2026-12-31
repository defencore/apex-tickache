# Tickache MCP

Use **Streamable HTTP** to run MCP alongside Tickache on a private Tailscale node. The client only needs access to the node and a bearer token. For clients that launch a local process, [stdio](#install-on-the-client) connects directly to the recorder's REST API without a second listener. Both transports use the same tools and schema references.

## Choose a profile

| Profile | Credential | Access |
| --- | --- | --- |
| Reader (default) | MCP reader token over HTTP or native reader token | Three tools for saved series, part metadata and existing quality reports. No writes or raw files. |
| Operator | MCP operator token over HTTP or native admin token | 42 tools including the reader tools, recording controls, History exports, queue, verification, settings, diagnostics and service controls. Files stay on the recorder. |
| Optional stdio capabilities | Admin token | One tool for managing credentials and seven tools for explicit file transfers. Enable each capability separately. These are unavailable over HTTP. |

Use separate MCP entries for different roles. The operator can cause data loss and service interruptions. Give it only to a trusted client, keep interactive approval for writes enabled, and verify the exact stream, date range, action and instance before approving. A confirmation string is a safeguard against targeting mistakes. A model can also generate one, so use the client's permissions for human approval. Keep an independent way to start the service on the host.

## Connect to a running MCP service

1. Verify the [private Tailscale connection](../docs/operator-guide.md#check-service-and-data) from the machine running your MCP client. Use the full MagicDNS name or the node's Tailscale IPv4 address. A cloud client outside the tailnet cannot connect directly.
2. Choose **Streamable HTTP** and enter `http://recorder.example.ts.net:8788/mcp`, replacing the host. Use the exact path without a trailing slash. The dashboard and REST API use port 8787.
3. Paste the [MCP client token](#issue-mcp-client-tokens) into the client's secure bearer-token field without a prefix such as `Bearer `. For clients with custom headers, send `Authorization: Bearer <token>` on every request. Use a secret reference. Keep credentials out of URLs, prompts, logs and version control. This endpoint has no OAuth flow.
4. Refresh the tool list. Try `list_saved_series` as a reader or `get_status` as an operator. Check the instance and role before enabling writes. Refresh the client after changing roles.

MCP client tokens work only at `/mcp`. The REST API and dashboard reject them. For compatibility the gateway also accepts native Tickache tokens, which retain their full REST permissions. Use a dedicated MCP token for AI clients. The gateway checks the recorder role on every request and retains no client session. This HTTP endpoint depends on a private Tailscale route. It has no TLS of its own. Restrict tailnet access to trusted devices and keep the endpoint off public proxies.

## Install the private service

First configure the [recorder's Tailscale listener](../docs/operator-guide.md#start-a-private-linux-service) on port 8787. On a Linux host with systemd, Python 3.11+ and venv support, run the following from the same source revision as the recorder. Use a fresh installation directory. The two JSON files supply `get_data_schema`.

```sh
dest=/opt/apex-tickache-mcp/current
sudo install -d -m 0755 "$dest/mcp" "$dest/web"
for file in mcp/*.py mcp/requirements.txt web/schemas.json web/history-schemas.json
do
  case "$file" in
    mcp/test*) continue ;;
  esac
  sudo install -m 0644 "$file" "$dest/$file"
done
sudo python3 -m venv "$dest/venv"
sudo "$dest/venv/bin/python" -m pip install --only-binary :all: -r "$dest/mcp/requirements.txt"
sudo install -D -m 0755 deploy/wait-tailnet.sh /usr/local/libexec/apex-tickache-wait-tailnet
sudo install -m 0644 deploy/apex-tickache-mcp.service /etc/systemd/system/
```

Create `/etc/apex-tickache-mcp.env` with the recorder's actual IPv4 address and full node name without a trailing dot. This file needs only these two settings.

```ini
TICKACHE_MCP_HOST=100.64.0.1
TICKACHE_MCP_NODE=recorder.example.ts.net
```

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now apex-tickache-mcp
systemctl is-active apex-tickache apex-tickache-mcp
ss -ltn 'sport = :8788'
curl --noproxy '*' -s -o /dev/null -w '%{http_code}\n' http://recorder.example.ts.net:8788/mcp
```

Replace the example hostname in the check. Expect the private address only and HTTP 401 without credentials. The unit waits for the address on `tailscale0` and runs as a separate dynamic user. Restart only `apex-tickache-mcp` after updating its files. Check `journalctl -u apex-tickache-mcp -n 50` if startup fails.

| Response | What to check |
| --- | --- |
| 401 | Send one valid bearer header on every request, including initialization. |
| 403 or 421 | Check the configured Host and Origin. Cross-origin browser calls are blocked. |
| 429 | Wait for a free request slot. Honor Retry-After and check the job state before retrying a write. |
| 503 | Check that Tickache is running and reachable on the same private address at port 8787. |

## Issue MCP client tokens

Run the following from the project root on the recorder as root after installing the service. Use the existing Tickache admin and reader credentials. If the reader has never been enabled, create it in **Service → Access tokens** first. Adapt the recorder state path for custom installations.

```sh
set -eu
umask 077
dest=/opt/apex-tickache-mcp/current
keys=/etc/apex-tickache-mcp
state=/var/lib/apex-tickache
install -d -m 0700 "$keys"
"$dest/venv/bin/python" -IB "$dest/mcp/scoped_tokens.py" reader "$keys/reader" < "$state/reader-token"
"$dest/venv/bin/python" -IB "$dest/mcp/scoped_tokens.py" operator "$keys/operator" < "$state/token"
install -D -m 0644 deploy/mcp-tokens.conf /etc/systemd/system/apex-tickache-mcp.service.d/mcp-tokens.conf
systemctl daemon-reload
systemctl restart apex-tickache-mcp
```

Each profile has one bearer token shared by clients using that profile. The generator creates a new private directory and refuses to overwrite it. Each directory contains two files with mode 0600.

- **client-token** is the only file to give the client. Its content starts with `mcp_reader_` or `mcp_operator_`.
- **binding.sealed** stays on the server. It contains the native recorder token protected with Fernet using the client key. Anyone with both files can recover the native credential. Protect backups accordingly. systemd passes only the sealed file to the gateway via `LoadCredential`.

On a trusted Mac, substitute the host and run one of the following commands to copy the chosen token without displaying it. Paste it into the client's secret field and clear the clipboard afterward. Avoid clipboard history and synchronization on shared devices.

```sh
ssh root@recorder.example.ts.net 'cat /etc/apex-tickache-mcp/reader/client-token' | pbcopy
# For a trusted operator client only
ssh root@recorder.example.ts.net 'cat /etc/apex-tickache-mcp/operator/client-token' | pbcopy
```

**Rotate one profile.** Run the generator for that profile with a fresh destination. Replace the corresponding directory under `/etc/apex-tickache-mcp` with the new directory, then restart only `apex-tickache-mcp`. Verify the new token, retire the previous pair and update the affected clients. Changes to the files take effect at the MCP restart. Changing or revoking the underlying REST credential invalidates its MCP token on the next request. Reissue the affected MCP profile after rotating a native token.

**Disable one profile.** Remove its `LoadCredential` line from the drop-in, run `systemctl daemon-reload` and restart `apex-tickache-mcp`. Keep the other entry. Simply deleting a configured binding can prevent systemd from starting the service. Native recorder tokens remain valid until revoked separately.

## Install on the client

Skip this section and the local launchers if you use Streamable HTTP.

Use Python 3.11 or newer on macOS or Linux. Run from the repository root. Skip this step if the existing Tickache reader environment already has these packages.

```sh
env_dir="$HOME/.local/share/tickache-mcp/venv"
python3 -m venv "$env_dir"
"$env_dir/bin/python" -m pip install --only-binary :all: -r mcp/requirements.txt
```

Obtain an existing credential from the recorder through a trusted channel. The operator needs the current `token` file and the reader needs `reader-token`. Creating a new key invalidates the old one for that role. Keep secrets out of prompts, command arguments, client configuration and version control.

For the operator launcher place a private copy at `~/.config/apex-tickache/admin-token`. For a reader use `~/.config/apex-tickache/reader-token`. The files must be owned by the account running the adapter, with mode 0600 or 0400, no symlinks or hard links, and exactly 64 hexadecimal characters plus an optional newline. Use a private directory with mode 0700.

```sh
install -d -m 0700 "$HOME/.config/apex-tickache"
# Place the existing admin credential in the private directory before continuing.
chmod 0600 "$HOME/.config/apex-tickache/admin-token"
```

## Connect to a private Tailscale recorder

Verify the [Tailscale route and recorder](../docs/operator-guide.md) first. Substitute the real MagicDNS name and Tailscale IPv4 address below. The launcher checks DNS against the supplied address and connects to that IP with the configured Host header. The numeric address is also supported. Use HTTP only on a trusted private tailnet. HTTP itself provides no server certificate. If a short name automatically opens HTTPS in your browser, use the full MagicDNS name.

```sh
./mcp/run-operator http://recorder.example.ts.net:8787 100.64.0.1 --check
```

The check reads status and validates the admin role without starting work. Use the same command without `--check` as a stdio server. For clients using `mcpServers`, set the absolute path from `pwd` and replace both example connection values.

```json
{
  "mcpServers": {
    "tickache-operator": {
      "command": "/absolute/path/to/apex-tickache/mcp/run-operator",
      "args": ["http://recorder.example.ts.net:8787", "100.64.0.1"]
    }
  }
}
```

The launcher disables local file transfers even if a download directory is inherited from the parent environment. It uses the client account's home directory. Override `TICKACHE_MCP_ADMIN_FILE` only if your credential is stored elsewhere. Restart the MCP client after changing profiles. Check `get_status` for the recorder instance, role and enabled MCP capabilities.

## Reader and custom profiles

To keep a reader-only entry use the Python executable directly. This example also works with a loopback recorder. Set the credential path to an absolute path.

```json
{
  "mcpServers": {
    "tickache-reader": {
      "command": "/absolute/path/to/venv/bin/python",
      "args": ["-IB", "/absolute/path/to/apex-tickache/mcp/tickache_mcp.py"],
      "env": {
        "TICKACHE_MCP_ORIGIN": "http://127.0.0.1:8787",
        "TICKACHE_MCP_MODE": "reader",
        "TICKACHE_MCP_READER_FILE": "/absolute/private/path/reader-token"
      }
    }
  }
}
```

The same Python entry point accepts `--check`. For a custom operator set `TICKACHE_MCP_MODE=admin` and `TICKACHE_MCP_ADMIN_FILE`. The adapter checks the role on each recorder operation. Supplying an admin key to the reader entry or a reader key to the operator fails.

- **Origin** must be one HTTP(S) origin without user information, paths, query or fragment. HTTPS uses certificate verification. Local HTTP accepts localhost or a loopback address. The adapter ignores proxy settings and refuses redirects.
- **Private HTTP** requires `TICKACHE_MCP_ALLOW_TAILSCALE_HTTP=1`. Use a verified numeric address in 100.64.0.0/10 or a full `node.tailnet.ts.net` name with `TICKACHE_MCP_TAILSCALE_IP` set to the verified address. An IP range alone cannot prove that traffic uses Tailscale.
- **Token management** requires `TICKACHE_MCP_MANAGE_TOKENS=1` in the operator profile. Set a separate `TICKACHE_MCP_READER_FILE` to issue reader credentials. Keys go to the configured 0600 files and never to the model. A revoked local reader copy is invalid and remains on disk. If rotation is interrupted, recover the active key from the recorder before retrying.
- **Optional local transfers** require the Python entry point in operator mode with an explicit `TICKACHE_MCP_DOWNLOAD_DIR`. Use an existing absolute directory owned by the current account with mode 0700, separate from credentials. The default per-file cap is 512 MiB. Override with `TICKACHE_MCP_MAX_DOWNLOAD_BYTES`. One transfer per adapter process is allowed, with a 2 GiB free-space reserve. Filenames are generated by the adapter. Tools cannot supply a local path. Inspect coverage headers in the result, as a successful transfer can still represent a partial exchange response.

## Common workflows

**Start a recording.** Ask the client to call `list_exchanges`, then `list_pairs` for a live market. Use `start_recording` with the following arguments to collect SOLUSDT trades on Binance USD-M Futures. Confirm the resulting state with `list_streams` and `get_stream`. A successful subscription does not guarantee that the exchange has started publishing.

```json
{"exchange":"binance","market":"futures","symbol":"SOLUSDT","feed":"trades","interval_minutes":15,"retention_hours":48}
```

For candles use `feed=kline` and `kline_interval=5m` and omit `interval_minutes`. For a book choose the depth and cadence advertised for the market. Use `sample_live` to inspect a small set of actual events. A timeout on a quiet stream can yield zero records.

**Pause or resume.** Read `get_stream` immediately before a change. Pass its `id` as `stream_id` and its `mutation_version` to `pause_recording`. The cache is retained subject to expiry. To resume, reload the paused stream and pass its `config_version` to `resume_recording`. Optional retention, window and cache settings can be applied on resume. On HTTP 412 review the changed state before making another request. A new open window can change the mutation version.

**Check dates first.** Use `list_history_sources` and `get_saved_coverage`. The latter merges matching file intervals across exports, counting overlaps once. It scans up to 400 series. If the inventory is incomplete, review `warnings` and `unverified_ranges` before deciding which files are absent. Follow `next_offset` for more intervals. File coverage alone cannot establish sample continuity.

```json
{"exchange":"binance","market":"futures","symbol":"SOLUSDT","feed":"trades","from_date":"2025-01-01","to_date":"2026-12-25"}
```

Both UTC dates are included, just as in the dashboard. For exact instants use `from_ms` and exclusive `to_ms` instead. Never mix the two formats. The same convention applies to `check_history_archives`, `save_history`, `queue_history` and the optional stdio `download_history`. To continue an archive availability check, use the returned `next_from_ms` and `requested_to_ms` as the new millisecond bounds.

**Store historical data on the recorder.** Check `list_history_jobs` before requesting work. Use `save_history` for persistent [multi-year exports](../README.md#save-history-on-the-server). For example, these arguments select the full UTC day of August 29, 2025.

```json
{"exchange":"binance","market":"futures","symbol":"SOLUSDT","feed":"kline","kline_interval":"5m","from_date":"2025-08-29","to_date":"2025-08-29","order":"newest_first","priority":"low"}
```

- Follow `list_history_jobs.server_export` to completion. The initial reply acknowledges the run. The recorder splits long requests, reuses eligible saved parts and retains completed files after cancellation. Repeat the same selection to resume.
- Use `queue_history` for temporary results. Follow `get_history_job` and its expiry time. Temporary jobs support queue priorities, pausing, resuming and retries. Archive conversion choices are `sequential`, `parallel` and `after_download`.
- Check `verify_saved_quality` for a supported fixed interval, then use `get_saved_quality` for gap details. Verification can contact the exchange. It updates the report and leaves original data intact. A complete set of files can contain source gaps. Keep missing samples absent.
- All timestamps are UTC Unix milliseconds. Time intervals include the start and exclude the end. Use decimal strings for large exchange IDs. Responses are bounded to 32 KiB. Follow the returned cursor or narrow the selection. Use the REST API for bulk consumption.

## Tools by dashboard area

| Area | Tools |
| --- | --- |
| Saved History, both profiles | `list_saved_series`, `list_saved_parts`, `get_saved_quality` |
| Discovery and schemas | `list_exchanges`, `list_pairs`, `get_data_schema`, `list_history_sources`, `check_history_archives` |
| Streams | `list_streams`, `get_stream`, `start_recording`, `pause_recording`, `resume_recording`, `forget_stream`, `sample_live`, `clear_cache` |
| Snapshots and continuity | `list_snapshots`, `preview_snapshot`, `stream_coverage`, `trade_coverage`, `trade_continuity`, `plan_bootstrap`, `get_archive_check`, `start_archive_check`, `replay_trades` |
| Persistent History | `get_saved_coverage`, `save_history`, `cancel_history_export`, `get_saved_part`, `verify_saved_quality`, `delete_saved_series` |
| Temporary queue and settings | `queue_history`, `list_history_jobs`, `get_history_job`, `control_history_job`, `delete_history_job`, `set_history_limits`, `set_history_resources` |
| Service | `get_status`, `get_readiness`, `get_metrics`, `control_service` |
| Optional credentials | `manage_credentials` |
| Optional file transfers | `download_history`, `download_saved_part`, `download_history_job`, `download_snapshot`, `download_snapshots`, `download_open_window`, `download_replay` |

### Confirmation rules

Review the current state with the user. Supply the exact confirmation requested by the tool. Do not automate approvals or blindly retry a timed-out write.

| Operation | Required input |
| --- | --- |
| Clear live data | `CLEAR <stream_id>` and current mutation version, or `CLEAR ALL` and the aggregate cache version |
| Forget an empty paused stream | `FORGET <stream_id>` and current mutation version |
| Shorten retention or edit cache policy | `RESUME <stream_id>` and current configuration version |
| Cancel a persistent export | `CANCEL <run_id>` |
| Delete an export or temporary job | `DELETE <key>` and current part/byte counts, or `DELETE <job_id>` |
| Stop or restart the recorder | `STOP <instance_id>` or `RESTART <instance_id>`. A busy recorder requires `BUSY` before the ID. Check transfers separately. |
| Change credentials | `ROTATE_ADMIN <instance_id>`, `ISSUE_READER <instance_id>` or `REVOKE_READER <instance_id>` |

A stopped process cannot answer an API call to start itself. Use the [host service controls](../docs/operator-guide.md#start-a-private-linux-service). MCP never executes shell commands on the host.

## Test

From the project root, with the environment above, run the following checks against disposable loopback recorders. No configured recorder credentials are needed.

```sh
cargo build --locked
TICKACHE_MCP_TEST_BINARY="$PWD/target/debug/apex-tickache" \
  "$HOME/.local/share/tickache-mcp/venv/bin/python" -IB -m unittest discover -s mcp -v
```

Set `TICKACHE_MCP_LIVE=1` only to include the public Binance Futures test. It creates temporary subscriptions for trades and candles, reads an actual live trade and exercises pause, resume, cache clearing and removal. It does not use the configured recorder.
