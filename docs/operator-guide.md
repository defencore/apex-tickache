# Tickache operator guide

The recorder serves both the API and its dashboard. History exports are stored on the recorder. A client reads a saved part only when it requests a download.

## Connect

1. Open the built-in dashboard on the recorder's own origin. For a local recorder the default is `http://127.0.0.1:8787/`. On Tailscale use the configured full MagicDNS name, such as `http://recorder.example.ts.net:8787/`, or the node's Tailscale IPv4 address. A short name also works in clients that allow HTTP for that name. If your browser upgrades a short name to HTTPS and reports a TLS error, use the full name or the IP. Keep browser protections enabled.
2. Keep the prefilled address. Enter your token and select **Connect**. Use a reader token to inspect data. Administrators can change settings, start checks and manage exports.
3. Open **History → Saved on server**. Select a status in **Data quality** for the last verification report. **View files** lists downloadable parts. Opening a report does not fetch data from an exchange.

The embedded HTTP exception accepts only the current page origin and only when the recorder confirms a configured host on its private listener. Use it exclusively on a trusted tailnet. Check that the name resolves to the intended Tailscale node before entering a token. HTTP itself provides no TLS or server certificate. A browser may limit clipboard access and large file downloads on HTTP. Use the curl examples under **API** when necessary.

For [GitHub Pages](../README.md#github-pages), use a separate HTTPS API with a trusted certificate and allow the exact dashboard origin. The hosted dashboard cannot use the private HTTP exception. See [Tailscale HTTPS](https://tailscale.com/docs/how-to/set-up-https-certificates) for HTTPS options. Never publish a token or put one in a URL.

## Start a private Linux service

First install the [systemd unit and binary](../README.md#deploy-on-linux). Check the assigned address with `tailscale ip -4` and read `Self.DNSName` from `tailscale status --json`. Restrict TCP access to port 8787 to the intended clients in your tailnet policy. This setup uses the Linux `tailscale0` interface and MagicDNS.

In `/etc/apex-tickache.env`, preserve existing storage and History settings and configure these two values. Substitute the actual address and full node name without the trailing dot. A full name enables that name, its short label and the bound IP. A short label alone enables only that label and the IP.

```ini
TICKACHE_BIND=100.64.0.1:8787
TICKACHE_TAILNET_HOST=recorder.example.ts.net
```

The optional drop-in waits up to 60 seconds for the configured IPv4 address before each start. Run the following from the project root on the Linux host. Wait for recording, file transfers and export jobs to finish before restarting.

```sh
sudo install -D -m 0755 deploy/wait-tailnet.sh /usr/local/libexec/apex-tickache-wait-tailnet
sudo install -D -m 0644 deploy/tailnet.conf /etc/systemd/system/apex-tickache.service.d/tailnet.conf
sudo systemctl daemon-reload
sudo systemctl enable apex-tickache
sudo systemctl restart apex-tickache
systemctl is-active apex-tickache
systemctl is-enabled apex-tickache
```

Use `systemctl start apex-tickache` or `systemctl stop apex-tickache` for manual control. Inspect failures using `journalctl -u apex-tickache -n 50`. If the node is removed or its IP changes, update the bind address before restarting. To return to loopback, remove only the tailnet drop-in, unset `TICKACHE_TAILNET_HOST`, restore `TICKACHE_BIND=127.0.0.1:8787`, reload systemd and restart in an idle window.

## Check service and data

From the client, replace `recorder.example.ts.net` with the configured name. The unauthenticated health check should return HTTP 200 and the header `x-tickache-tailnet: same-origin`. Verify that the remote IP matches the server's `tailscale ip -4` output.

```sh
curl --noproxy '*' -siw '\nRemote IP %{remote_ip}\n' http://recorder.example.ts.net:8787/healthz
```

- **Download** reports the time intervals covered by published files. **Data quality** reports the latest check of the actual observations. A complete export may still have gaps.
- An administrator selects **Verify data** or **Recheck data** to verify saved checksums and fixed-interval observations. Keep the dialog open. Verification checks the exchange only for missing slots inside stored parts. It leaves the export unchanged.
- For **Source gaps**, preserve absent samples as null. For **Recoverable gaps**, the source returned matching timestamps. Download a fresh range separately and reconcile before replacing anything. For **Corrupted**, inspect the indicated part and its receipt. **Unchecked** covers unsupported streams, new or changed files and inconclusive source checks.
- Reports live under `exports/.quality/` in the recorder data directory. Recheck after restoring files, changing metadata or learning of a provider correction. Use [the API guide](../README.md#check-saved-data-quality) for request examples and limits.

## Connect an AI client

Run the [private MCP service](../mcp/README.md#install-the-private-service) alongside the recorder. Connect a client on the tailnet to `http://recorder.example.ts.net:8788/mcp` with Streamable HTTP. Replace the hostname with the same one you use for the dashboard on port 8787. Supply a [dedicated MCP client token](../mcp/README.md#issue-mcp-client-tokens) in the client's secure bearer-token setting. Keep it out of URLs and chat messages. No SSH tunnel is needed.

- **Reader** exposes saved series, part metadata and existing verification reports. Try “Compare my saved SOLUSDT five-minute candles and open interest. Show the UTC gaps that the exchange confirmed.”
- **Operator** requires an operator token bound to the admin role. It can start and pause recordings, schedule exports, verify saved data and change service settings. Keep human approval enabled for writes. Try “Check saved SOLUSDT Futures trade coverage for 2025. After confirmation, save the year on the recorder, newest first, at low priority.” Remote MCP leaves the files on the recorder. Use REST for bulk consumption.

The [local stdio launcher](../mcp/README.md#connect-to-a-private-tailscale-recorder) is also available for clients without Streamable HTTP. The recorder and HTTP MCP service have separate systemd units. If the recorder is stopped, start it on the host before reconnecting.
