"use strict";

// Every dynamic argument is a single POSIX shell word, including the server
// origin, query strings, paths with IDs, and any JSON supplied to curl.
const shellWord = value => "'" + value.replaceAll("'", "'\\''") + "'";

function curlCommand({path, method, body, filename, live, ifMatch, createOnly}, token) {
  const args = [(live ? "curl -N" : "curl") + " --globoff --silent --show-error " + (filename ? "--fail" : "--fail-with-body")];
  if (method !== "GET") args.push("--include --request " + method);
  if (path !== "/healthz") {
    args.push("--header " + (token
      ? shellWord("Authorization: Bearer " + token)
      : '"Authorization: Bearer $TICKACHE_TOKEN"'));
  }
  if (body) {
    args.push("--header 'Content-Type: application/json'");
    args.push("--data-raw " + shellWord(JSON.stringify(body, null, 2)));
  }
  if (ifMatch) args.push("--header " + shellWord('If-Match: "' + ifMatch + '"'));
  if (createOnly) args.push("--header 'If-None-Match: *'");
  // Streaming downloads can fail after the server has sent its headers.
  if (filename && (path.endsWith("/open") || path.includes("/replay/stream?") || path.startsWith("/history/"))) args.push("--dump-header -");
  if (filename) args.push("--remove-on-error");
  if (filename) args.push("--output " + shellWord(filename));
  args.push(shellWord(apiUrl(path)));
  return args.join(" \\\n  ");
}

// Bound memory even for a chunked or compressed response. Only a complete
// response can be copied as JSON. Curl downloads remain unrestricted.
async function apiPreviewText(response, limit = 256 * 1024) {
  if (!response.body) return {text: "", truncated: false};
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let text = "";
  try {
    for (;;) {
      const {value, done} = await reader.read();
      if (done) return {text: text + decoder.decode(), truncated: false};
      text += decoder.decode(value.subarray(0, limit), {stream: true});
      if (value.byteLength > limit) {
        await reader.cancel().catch(() => {});
        return {text, truncated: true};
      }
      limit -= value.byteLength;
    }
  } finally {
    reader.releaseLock();
  }
}

const apiGuide = (() => {
  const groups = [
    ["Explore", [
      ["status", "GET", "Service status", "/status", "Check your role, CPU, memory, disk allocation, stream health and snapshot integrity. All timestamps are Unix milliseconds in UTC. Latencies are in milliseconds, including fractional values for local delays."],
      ["metrics", "GET", "Prometheus metrics", "/metrics", "Authenticated Prometheus text format. Use a reader token for monitoring. Each stream reports freshness, queues, live reader lag and latency in milliseconds when measured."],
      ["readiness", "GET", "Stream readiness", "/readiness", "HTTP 503 means at least one stream is unready or storage suspended capture. Check each required ID, its ready flag and ages on both HTTP 200 and 503. Paused streams are excluded. An empty list can return 200. Check snapshot coverage separately."],
      ["venues", "GET", "Exchanges", "/exchanges", "Use market_feeds to find valid feeds for each exchange and market. Choose candle lengths from kline_intervals[exchange][market]. Look up books[exchange][market][feed] for delivery mode, depths per side and update_ms choices. Cadences listed in snapshot_diff_update_ms use sampled differences. The first entry in depths or update_ms is the default. Omit options with an empty list."],
      ["pairs", "GET", "Trading pairs", "/pairs", "List active symbols in a market. Use a symbol from the response when subscribing."],
      ["streams", "GET", "List streams", "/subscriptions", "Find saved streams, including paused ones. Use id to access snapshots. Check recovery_mode and recovery.state for automatic trade recovery. For L2, inspect book_sync for the current state, sequence gaps, resynchronizations and checksum errors."],
      ["streamDetails", "GET", "Stream details", "/subscriptions/{id}", "Check freshness.ready for the latest data and quality.assessment for recent timing. A ready stream can still have warnings. Inspect quality.clock_skew_details when timestamps are out of order. For Kline, quality.last_poll_ms tracks successful current candle polls and quality.last_received_ms tracks changed current candles."],
      ["live", "GET", "Live records", "/subscriptions/{id}/live", "Read one JSON event per line. Live rows are provisional and can arrive before disk sync. Save the cursor after processing each event. Reconcile sealed and revised windows against the snapshot list. Discard withdrawn windows and recheck coverage. A stalled connection can expire after 60 seconds. On reset or a cursor conflict (409), use recovery.live_path first and buffer new data. Reconcile with the supplied snapshots_path and open_path if available. For Binance trades, pass your last processed trade ID as after_id to replay_path. An L2 reset requires a fresh snapshot. Paths are relative to /api/v1."],
      ["health", "GET", "Health check", "/healthz", "Probe the service and its writers without a token. HTTP 503 signals a problem. Use Stream readiness to check exchange data."],
    ]],
    ["Cold / warm start", [
      ["archiveCheck", "GET", "Archive check status", "/subscriptions/{id}/archive-check", "Read the latest result for this stream since recorder startup. Check the exact period and counts. Verified and repaired apply only to that period. Stale means the selected files changed. Unverifiable means compatible IDs are unavailable or duplicated."],
      ["archiveCheckStart", "POST", "Compare with archive", "/subscriptions/{id}/archive-check", "Compare closed trades with a public exchange archive by native ID and execution time. HTTP 202 starts a comparison linked to a new or reused History export. Poll Archive check status. The comparison never changes recorded trades."],
      ["rangeCoverage", "GET", "Period coverage", "/coverage", "Select any saved stream. Compare live_ready with sealed_complete. The receipt ranges describe closed files. For Kline, candles counts final values by opening time, even when the final arrived in a later file. Missing or uncertain receipt ranges do not prove a data gap. Refresh the manifest on HTTP 409."],
      ["coverage", "GET", "Trade coverage", "/subscriptions/{id}/coverage", "Check closed windows by receipt time. Review warning_ranges for partial or uncertain coverage. An open, empty or expired window can appear in missing_ranges. Zero known gaps cannot prove that every trade was captured."],
      ["continuity", "GET", "Trade continuity", "/subscriptions/{id}/continuity", "Check the longest verified span of sealed receipt windows before replay. Missing ranges have no sealed window. Uncertain ranges include opaque IDs and partial windows. Check expired_ranges for known expired Binance Futures trade gaps. Use manifest_version when listing files."],
      ["bootstrap", "GET", "Bootstrap plan", "/subscriptions/{id}/bootstrap", "Buffer Live records first. This plan combines History, closed snapshots and the open window without starting downloads. Within one stream, follow merge_strategy for archive and recent. Match by native ID or trade_ms and ID as specified. If either side requires single_source, use one source for the overlap. Check deferred_archive_ranges for postponed coverage. Try recent_fallbacks within recent_limits and verify every join. Refresh the plan on HTTP 409."],
      ["open", "GET", "Open window", "/subscriptions/{id}/open", "Download trade or Kline updates from the current file through a fixed cutoff as plain NDJSON. HTTP 204 means there are no rows. Check X-Window-Start-Ms and X-Window-Rows, then reconcile provisional rows with the closed snapshot."],
      ["replayStream", "GET", "Stream sealed trades", "/subscriptions/{id}/replay/stream", "Download closed Binance trade windows as NDJSON. Stage each record until a checkpoint verifies its window. Save next_after_id with the verified rows. Require a complete event and a clean end of the response. After interruption, resume from the last saved checkpoint. On HTTP 409, refresh the plan and check for missing IDs."],
      ["replay", "GET", "Replay by ID", "/subscriptions/{id}/replay", "Resume after the last processed Binance trade or aggregate trade ID. Each consecutive record includes window_start_ms, provisional and data. While has_more is true, pass next_after_id as after_id. Pages of 100 rows or fewer can use an extra slot during long transfers. HTTP 409 means the page crosses a gap or falls outside retention. Check Trade coverage before resuming."],
    ]],
    ["Snapshots", [
      ["list", "GET", "List snapshots", "/subscriptions/{id}/snapshots", "List closed windows, oldest first by default. A partial flag warns that collection may be incomplete. Reuse the list ETag in If-None-Match to check for changes. HTTP 304 means the list has not changed. Compare each window’s revision and download changed files unless sha256 confirms identical bytes."],
      ["preview", "GET", "Preview records", "/subscriptions/{id}/snapshots/{start_ms}/preview", "Read up to ten rows from a closed window. Prices and quantities are decimal strings. Use the quoted revision from List snapshots as If-Match. Refresh on HTTP 412. Only a complete download can verify the full gzip digest."],
      ["file", "GET", "Download file", "/subscriptions/{id}/snapshots/{start_ms}", "Save one closed window as gzip-compressed JSON Lines. Daily Kline filenames start with the UTC receipt date (YYYY-MM-DD). Other filenames include the start in milliseconds."],
      ["range", "GET", "Download range", "/subscriptions/{id}/download", "Save matching windows as a single file with multiple gzip members. Use gzip -dc to read every member."],
    ]],
    ["History", [
      ["historySources", "GET", "History sources", "/history/sources", "Find a feed and source in options for the selected exchange and market. Check quotes, max_files, utc_offset_minutes, recent_limits and merge_strategy. For Kline, check kline_intervals and max_days. Match by open_ms only within one stream and candle interval. Open Data schemas → History to compare original rows and normalized exports."],
      ["historyLimits", "POST", "Set History limits", "/history/limits", "Replace all four request limits on this recorder. Start with the current values or use the one-year preset in History → Range limits. Accepted jobs retain their ranges. Exchange retention, rate limits and disk budgets still apply."],
      ["historyResources", "POST", "Set resource limits", "/history/resources", "Update the History disk, cache, transfer rates and CPU budget. These values apply to all exports on this server. The archive cache can use at most a quarter of temporary disk. Use History → Export queue → Resource limits for GiB and MiB units."],
      ["historyArchives", "GET", "List archives", "/history/archives", "Check the exchange calendar before downloading. For OKX trades, inspect required_neighbors near UTC+8 day boundaries. Missing can mean a period is still open. Unknown means the metadata check was inconclusive. If probe_timed_out is true, retry a shorter range. For Bitget the link and size cover the first part. Fetch originals without your Tickache token."],
      ["historyDownload", "GET", "Download history", "/history/download", "Keep the connection open and verify the file with gzip -t. Normalized NDJSON.gz includes the UTC start and excludes the end. Trades use trade_ms and observations use source_ms. Cached rows retain the original retrieval time in received_ms."],
      ["historyJobs", "GET", "Export queue", "/history/jobs", "When history_ready is false, jobs and downloads return HTTP 503. Wait for Retry-After before retrying. Follow activity for file dates during availability checks, downloads and conversion. The next waiting job has position 1. One export runs at a time. Up to 12 more can wait, including paused jobs. Check limits for pressure, pressure_age_ms, pending_removals, effective_download_bps, effective_cpu_percent and output_bps. When pressure is critical or the latest measurement is at least 3 seconds old, new input and conversion wait for recovery."],
      ["historyEnqueue", "POST", "Add to queue", "/history/jobs", "Save the id from HTTP 202 and poll Job status. If reused is true, updates and cancellation affect everyone sharing this export. Sequential archive jobs can reuse matching periods and resume from checkpoints after a restart."],
      ["historyList", "GET", "Saved on server", "/history/series", "Find permanent exports, including earlier runs and partial results. Check complete and ranges for file coverage, then quality.status for verified sample coverage. Use next_after for the next page and key to list saved parts or read a quality report."],
      ["historySeries", "POST", "Save on server", "/history/series", "Save an archive or Kline range spanning years as sequential NDJSON.gz parts in the recorder’s data directory. Parts stay on disk after the temporary queue expires. Repeat the same range to resume. Poll server_export in Export queue for progress and the directory."],
      ["historySeriesCancel", "DELETE", "Cancel server export", "/history/series/{id}", "Stop the active server export. Completed parts stay on disk. Use server_export.id from Export queue, separate from the job_id of the current part."],
      ["historyQuality", "GET", "Saved data quality", "/history/series/{key}/quality", "Read the last check without querying an exchange. Check supported, status and checked_ms before using coverage_percent. Each gap includes its first missing timestamp and excludes to_ms. A source_gap means the exchange also omitted the sample. Keep missing values null."],
      ["historyQualityCheck", "POST", "Verify saved data", "/history/series/{key}/quality", "Check saved Kline or Binance USD-M Futures open interest against its expected timeline. Missing timestamps may require exchange queries. Keep the request open for the report. Verification never fills gaps or rewrites saved records."],
      ["historyParts", "GET", "List saved parts", "/history/series/{key}/parts", "Use a key from Saved on server to see published files in time order. For the next page, enter next_after_ms. A null cursor ends the list. The recorder checks receipts and file sizes locally. Downloads verify the compressed bytes."],
      ["historySeriesDelete", "DELETE", "Delete saved export", "/history/series/{key}/parts", "Permanently delete all saved files for one key. Copy key, parts and bytes from the same Saved on server entry. A changed count or size returns 409. Wait for server exports to finish first. Live data and other exports are unaffected."],
      ["historyPart", "GET", "Saved part metadata", "/history/series/{key}/parts/{from_ms}", "Enter a key from Saved on server and a part’s from_ms from List saved parts. Check rows, bytes, sha256, schema_version and missing_bars."],
      ["historyPartDownload", "GET", "Download saved part", "/history/series/{key}/parts/{from_ms}/download", "Download a saved NDJSON.gz part without requesting exchange data again. Compare SHA-256 with Saved part metadata. Decode every gzip member. Use Data schemas → History for this feed and keep the exchange, pair, market and interval from the export."],
      ["historyJob", "GET", "Job status", "/history/jobs/{job_id}", "Inspect coverage for recent and sampled data. For Kline, compare effective_to_ms with the requested end and check missing_bars. downloaded_bytes tracks network input and cached_bytes tracks archive cache reads. reused_periods and reused_bytes track normalized output copied from ready exports. Both downloaded and converted include reused_files."],
      ["historyResult", "GET", "Download result", "/history/jobs/{job_id}/download", "Download a ready file promptly. The queue retains up to 16 finished jobs for 30 minutes, so a file can disappear before expires_ms. Use gzip -dc to read every member. Retry an interrupted transfer in full."],
      ["historyPriority", "POST", "Change priority", "/history/jobs/{job_id}/priority", "Change the priority of a waiting or paused export. Changing priority does not resume paused work."],
      ["historyPause", "POST", "Pause export", "/history/jobs/{job_id}/pause", "Pause a waiting or running background export. Check checkpoint_files for saved archive periods or checkpoint_next_ms for the next Kline open time."],
      ["historyResume", "POST", "Resume export", "/history/jobs/{job_id}/resume", "Sequential archive and Kline jobs continue from the last saved checkpoint. Other exports start over. If HTTP 409 follows a pause, let the worker finish stopping and refresh Job status."],
      ["historyRetry", "POST", "Retry export", "/history/jobs/{job_id}/retry", "Requeue a failed background export after checking its error and available disk space. Only jobs past retry_at_ms on the server are eligible. Refresh jobs when the wait ends."],
      ["historyDelete", "DELETE", "Cancel or remove", "/history/jobs/{job_id}", "Cancel an active export or remove a completed job and its temporary files. This affects all users, including anyone waiting for a direct download."],
    ]],
    ["Manage streams", [
      ["create", "POST", "Create or resume", "/subscriptions", "Start caching market data. Pause before editing retention or cache_policy. Clear the cache before changing the window. The server can limit each stream with max_bytes, priority and optional auto_trim. Enabling auto_trim allows early deletion of closed files."],
      ["pause", "DELETE", "Pause stream", "/subscriptions/{id}", "Stop collecting records for this stream. Existing snapshots remain subject to retention."],
      ["forget", "DELETE", "Forget stream", "/subscriptions/{id}?forget=true", "Remove the saved configuration. The stream must already be paused and its cache empty."],
      ["clear", "DELETE", "Clear stream cache", "/cache/{id}", "Permanently delete all open and closed data for the selected stream. An enabled stream starts collecting again. To track a lost reply, include clear_id with If-Match and check cache_clears in admin status."],
    ]],
    ["Administration", [
      ["clearAll", "DELETE", "Clear all caches", "/cache", "Permanently delete the open and closed data of every stream. Enabled streams start collecting again. To track a lost reply, include clear_id with If-Match and check cache_clears in admin status."],
      ["rotate", "POST", "Rotate admin token", "/token", "Replace the admin token. The response contains the new token. Reconnect the dashboard and update other admin clients."],
      ["reader", "POST", "Issue reader token", "/reader-token", "Create or replace the single read-only token in data/reader-token. The response contains the new token. Only GET and HEAD requests are allowed. Rotation disconnects live clients using the previous reader token."],
      ["revoke", "DELETE", "Revoke reader token", "/reader-token", "Remove the read-only token and close live streams using it. Admin access stays active."],
      ["restart", "POST", "Restart service", "/service/restart", "Reload the running service and reconnect all feeds. This can leave a gap in data collection."],
      ["stop", "POST", "Stop service", "/service/stop", "Stop collection and the API. You will need access to the server host to start it again."],
    ]],
  ];
  const operations = new Map();
  const menu = $("#api-menu");
  const picker = $("#api-operation");
  const inputs = $("#api-inputs");
  const include = $("#api-include");
  const send = $("#api-send");
  const copy = $("#api-copy");
  const status = $("#api-status");
  const output = $("#api-response");
  const copyResult = $("#api-copy-result");
  const hint = $("#api-hint");
  const command = $("#api-command");
  let operation = "status";
  let chosen = "";
  let current = null;
  let generation = 0;
  let pending;
  let raw = "";
  let selectionKey = "";
  let archiveSelection;
  const sendLabel = send.textContent;

  let menuRole;
  function buildMenu() {
    menuRole = session.role;
    operations.clear();
    menu.replaceChildren();
    picker.replaceChildren();
    for (const [label, entries] of groups) {
      const group = element("optgroup");
      group.label = label;
      for (const [key, method, title, path, description] of entries) {
        if (method !== "GET" && !canManage()) continue;
        if (path === "/reader-token" && menuRole !== "admin") continue;
        if (!group.children.length) {
          menu.append(element("h3", "", label));
          picker.append(group);
        }
        const item = button(title, () => select(key));
        item.prepend(element("span", "verb " + method.toLowerCase(), method));
        menu.append(item);
        group.append(new Option(method + " · " + title, key));
        operations.set(key, {method, title, path, description, item});
      }
    }
    if (!operations.has(operation)) operation = "status";
  }
  picker.onchange = () => select(picker.value);

  function stopPreview() {
    pending?.abort();
    pending = null;
    send.textContent = sendLabel;
    send.disabled = !current;
  }
  function cancel() {
    stopPreview();
    raw = status.textContent = output.textContent = "";
    copyResult.hidden = output.hidden = true;
  }
  window.addEventListener("pagehide", cancel);

  function renderCurl() {
    // Never write the real bearer to the rendered command, even briefly.
    command.textContent = current ? curlCommand(current, include.checked ? "••••••••" : null) : "";
    command.hidden = !current;
    copy.disabled = !current;
    $("#api-privacy").textContent = include.checked
      ? "The preview hides the token. Your clipboard and shell history may retain the copied token."
      : "On the server, run TICKACHE_TOKEN=$(cat data/" + (canManage() ? "token" : "reader-token") + ") from the project directory.";
  }
  include.onchange = renderCurl;

  function setRequest(request, note = "") {
    current = request;
    cancel();
    hint.textContent = note;
    hint.hidden = !note;
    renderCurl();
  }

  function setMutation(path, stream) {
    try {
      const conditions = mutationConditions(stream);
      setRequest({method: "DELETE", path, ...conditions}, conditions.ifMatch
        ? "If-Match checks the cache revision. On HTTP 412, refresh the dashboard and review the changes before retrying." : "");
    } catch (e) {
      setRequest(null, e.message);
    }
  }

  function select(key) {
    const revision = ++generation;
    operation = picker.value = key;
    const spec = operations.get(key);
    const {method, title, path, description} = spec;
    for (const item of menu.querySelectorAll("button")) item.removeAttribute("aria-current");
    spec.item.setAttribute("aria-current", "true");
    const download = ["file", "range", "open", "replayStream", "historyDownload", "historyResult", "historyPartDownload"].includes(key);
    const warning = $("#api-warning");
    warning.hidden = method === "GET" && !download;
    warning.textContent = download
      ? "Run curl in your terminal to save the file. An existing file with the same name will be overwritten."
      : "Copy only. Running this command in a terminal changes the service.";
    $(".api-test").hidden = !warning.hidden;
    $("#api-auth").hidden = $("#api-privacy").hidden = key === "health";
    $("#api-heading").textContent = title;
    $("#api-route").textContent = method + " " + (key === "health" ? "" : api) + path;
    $("#api-description").textContent = description;
    const guide = $("#api-storage-guide");
    guide.hidden = !["status", "streams", "streamDetails"].includes(key);
    if (guide.hidden) guide.open = false;
    inputs.replaceChildren();
    selectionKey = "";

    if (key === "status") {
      const bins = control(inputs, "Receive latency", "histogram");
      bins.add(new Option("Summary", "false"));
      bins.add(new Option("Include histogram bins", "true"));
      bins.onchange = () => setRequest({method, path: path + (bins.value === "true" ? "?receive_histogram=true" : "")},
        bins.value === "true" ? "Subtract bin counts from an earlier response with the same epoch to measure a period. The first number in each pair is the upper bound in milliseconds." : "");
      bins.onchange();
    } else if (key === "pairs" || key === "create") {
      marketFields(spec);
    } else if (key === "historyLimits" || key === "historyResources") {
      historyLimitFields(spec, revision);
    } else if (key === "historyArchives" || key === "historyDownload" || key === "historyEnqueue" || key === "historySeries") {
      historyFields(spec, revision);
    } else if (key === "historyList" || path.includes("{key}")) {
      savedFields(spec, revision);
    } else if (path.includes("{job_id}") || key === "historySeriesCancel") {
      jobFields(spec, revision);
    } else if (key === "archiveCheckStart") {
      archiveCheckStreams(spec, revision);
    } else if (path.includes("{id}") || key === "rangeCoverage") {
      streamFields(spec, revision);
    } else if (key === "clearAll") {
      setMutation(path);
    } else {
      setRequest({method, path});
    }
  }

  function control(parent, label, name, type = "select") {
    const node = document.createElement(type === "select" ? "select" : "input");
    if (type !== "select") node.type = type;
    node.id = "api-" + name;
    const caption = element("label", "", label);
    caption.htmlFor = node.id;
    parent.append(element("div", "", caption, node));
    return node;
  }
  function pair() {
    const row = element("div", "two");
    inputs.append(row);
    return row;
  }

  async function historyLimitFields({method, path}, revision) {
    setRequest(null, "Loading current limits…");
    try {
      const resources = path === "/history/resources";
      const data = resources ? await request("/history/jobs") : await historyGuide.getSources(true);
      if (revision !== generation) return;
      const prefix = resources ? "resource" : "range";
      const limits = data[prefix + "_limits"], maxima = data[prefix + "_maxima"];
      if (!limits || !maxima) return setRequest(null, "Update the server to configure History limits.");
      const titles = resources
        ? {scratch_bytes: "Temporary disk (bytes)", raw_cache_limit: "Archive cache (bytes)",
          download_bytes_per_second: "From exchanges (B/s)", output_bps: "To clients (B/s)", cpu_percent: "CPU (% of one core)"}
        : {daily_files: "Daily files", monthly_files: "Monthly files", hourly_files: "Hourly files", kline_days: "Kline days"};
      const fields = {};
      const update = () => {
        const body = {};
        for (const [key, input] of Object.entries(fields)) {
          if (!input.checkValidity()) return setRequest(null, titles[key] + " must be a whole number from " + input.min + " to " + input.max + ".");
          body[key] = input.valueAsNumber;
        }
        if (resources && body.raw_cache_limit > Math.floor(body.scratch_bytes / 4)) {
          return setRequest(null, "Archive cache must fit within a quarter of temporary disk.");
        }
        const page = resources ? "Export queue → Resource limits" : "Range limits";
        setRequest({method, path, body}, "Save these values in History → " + page + " or run the command below.");
      };
      let row;
      for (const [index, [key, title]] of Object.entries(titles).entries()) {
        if (index % 2 === 0) row = pair();
        const field = fields[key] = control(row, title, prefix + "-" + key, "number");
        Object.assign(field, {min: data.resource_minima?.[key] ?? 1, max: maxima[key], required: true, step: 1, value: limits[key], oninput: update});
      }
      update();
    } catch (error) {
      if (revision === generation) setRequest(null, error.message);
    }
  }

  async function savedFields({method, path}, revision) {
    const key = path.includes("{key}") && control(inputs, "Server export key", "series-key", "text");
    if (method === "DELETE") {
      const guard = pair();
      const parts = control(guard, "Saved parts", "series-parts", "text");
      const bytes = control(guard, "Total bytes", "series-bytes", "text");
      parts.inputMode = bytes.inputMode = "numeric";
      const positive = value => /^[1-9]\d*$/.test(value) && Number.isSafeInteger(Number(value));
      // Never preselect an export for a destructive command.
      key.oninput = parts.oninput = bytes.oninput = () => {
        const id = key.value.trim();
        if (!/^[A-Za-z0-9_-]{1,180}-v[12]$/.test(id) || !positive(parts.value) || !positive(bytes.value)) {
          return setRequest(null, "Enter the exact key, parts and bytes from Saved on server.");
        }
        const query = new URLSearchParams({parts: parts.value, bytes: bytes.value});
        setRequest({method, path: path.replace("{key}", id) + "?" + query},
          "Admin only. Running this command permanently deletes the entire saved export.");
      };
      return key.oninput();
    }
    const start = path.includes("{from_ms}") && control(inputs, "Part start (UTC ms)", "series-from", "text");
    const quality = path.endsWith("/quality");
    const page = !start && !quality && pair();
    const limit = page && control(page, "Page size", "series-limit", "number");
    const after = page && control(page, key ? "After start (UTC ms)" : "After key", "series-after", "text");
    const validKey = id => /^[A-Za-z0-9_-]{1,180}-v[12]$/.test(id);
    const validMs = value => /^\d+$/.test(value) && Number.isSafeInteger(Number(value));
    let edited = false;
    function build() {
      const id = key && key.value.trim();
      if (key && !validKey(id)) return setRequest(null, "Enter a key from Saved on server.");
      const route = key ? path.replace("{key}", id) : path;
      if (quality) return setRequest({method, path: route}, method === "POST"
        ? "Admin only. Use a key with quality.supported set to true. This command replaces the previous report."
        : "Use a saved export key. A null count means that the count is unknown.");
      if (start) {
        const ms = start.value.trim();
        if (!validMs(ms) || Number(ms) < 1483228800000) return setRequest(null, "Enter from_ms from List saved parts.");
        const filename = path.endsWith("/download") ? id + "-" + ms + ".ndjson.gz" : undefined;
        return setRequest({method, path: route.replace("{from_ms}", ms), filename});
      }
      if (!limit.checkValidity()) return setRequest(null, "Use a page size from 1 to 100.");
      const params = new URLSearchParams({limit: limit.valueAsNumber});
      const cursor = after.value.trim();
      if (cursor) {
        if (!(key ? validMs(cursor) : validKey(cursor))) {
          return setRequest(null, key ? "Enter next_after_ms from List saved parts." : "Enter next_after from Saved on server.");
        }
        params.set(key ? "after_ms" : "after", cursor);
      }
      setRequest({method, path: route + "?" + params});
    }
    if (start) {
      start.inputMode = "numeric";
      start.oninput = () => { edited = true; build(); };
    } else if (page) {
      Object.assign(limit, {min: 1, max: 100, step: 1, required: true, value: 50, oninput: build});
      if (key) after.inputMode = "numeric";
      after.oninput = build;
    }
    if (!key) return build();
    key.oninput = () => { edited = true; build(); };
    setRequest(null, "Looking up saved exports…");
    try {
      const {series} = await request("/history/series?limit=" + (quality ? 20 : 1));
      if (revision !== generation || edited) return;
      if (!series.length) return setRequest(null, "No saved exports found. Enter a key or save a range in History.");
      const entry = quality ? series.find(s => s.quality?.supported) : series[0];
      if (!entry && method === "POST") return setRequest(null, "Enter a saved key with quality.supported set to true.");
      key.value = (entry ?? series[0]).key;
      if (start) start.value = series[0].ranges[0]?.from_ms ?? "";
      build();
    } catch (e) {
      if (revision === generation && !edited) setRequest(null, e.message + " Enter a saved key manually.");
    }
  }

  async function jobFields({method, path}, revision) {
    setRequest(null, "Loading exports…");
    const refresh = button("Refresh jobs", () => select(operation), "link");
    inputs.append(refresh);
    try {
      const {jobs, server_export: series} = await request("/history/jobs");
      if (revision !== generation) return;
      if (path === "/history/series/{id}") {
        if (series?.state !== "running") return setRequest(null, "No server export is running. Refresh to check again.");
        return setRequest({method, path: historyGuide.seriesPath(series)},
          series.symbol + " · " + feedName(series.feed) + " · " + stamp(series.from_ms) + " – " + stamp(series.to_ms) + " UTC");
      }
      const download = path.endsWith("/download");
      const edit = path.endsWith("/priority");
      const action = path.split("/").at(-1);
      const available = jobs.filter(job => {
        if (method !== "GET" && job.id === series?.job_id) return false;
        if (download) return job.state === "ready";
        if (edit) return historyGuide.canPrioritize(job);
        if (action === "retry" && historyGuide.waitingToRetry(job)) return false;
        return method !== "POST" || historyGuide.nextAction(job) === action;
      });
      if (!available.length) {
        return setRequest(null, "No jobs match this action. Check the export queue in History, then refresh this list.");
      }
      const input = control(inputs, "Export", "job");
      for (const job of available) {
        const label = [capitalize(job.state), exchangeName(job.exchange), marketName(job.exchange, job.market),
          job.symbol, feedName(job.feed), job.kline_interval, stamp(job.from_ms) + " UTC", job.id].filter(Boolean).join(" · ");
        input.add(new Option(label, job.id));
      }
      const priority = edit && control(inputs, "New priority", "job-priority");
      function build() {
        const job = available[input.selectedIndex];
        const body = edit ? {priority: priority.value} : undefined;
        setRequest(download ? historyGuide.prepared(job) : {
          method, path: path.replace("/history/jobs/{job_id}", historyGuide.jobPath(job)), body,
        });
      }
      input.onchange = () => {
        if (edit) historyGuide.priorityOptions(priority, available[input.selectedIndex].priority);
        build();
      };
      if (edit) priority.onchange = build;
      inputs.append(refresh);
      input.onchange();
    } catch (e) {
      if (revision === generation) setRequest(null, e.message);
    }
  }

  async function historyFields({method, path}, revision) {
    setRequest(null, "Loading history sources…");
    try {
      const catalog = await historyGuide.getSources();
      if (revision !== generation) return;
      const list = path === "/history/archives";
      const series = path === "/history/series";
      if (series && !catalog.server_export) return setRequest(null, "This recorder does not support saving exports on the server.");
      const sources = catalog.sources.map(s => ({
        ...s, options: s.options.filter(o => series ? historyGuide.supportsSeries(o) : !list || o.source === "archive"),
      })).filter(s => s.options.length);
      if (!sources.length) return setRequest(null, "This server has no matching history sources.");
      const previous = archiveSelection;
      const market = control(inputs, "Exchange and market", "source");
      for (const {exchange, market: name} of sources) {
        market.add(new Option(exchangeName(exchange) + " · " + marketName(exchange, name), exchange + "-" + name));
      }
      market.value = previous?.market ?? "binance-futures";
      if (market.selectedIndex < 0) market.selectedIndex = 0;
      const instrument = pair();
      const symbol = control(instrument, "Trading pair", "symbol", "text");
      Object.assign(symbol, {value: previous?.symbol ?? "SOLUSDT", maxLength: 80, spellcheck: false, autocomplete: "off"});
      const feed = control(instrument, "Data type", "feed");
      const sourceRow = pair();
      sourceRow.classList.add("feed-options");
      const provider = control(sourceRow, "Source", "history-source");
      const candle = control(sourceRow, "Candle interval", "kline-interval");
      sourceRow.hidden = list;
      const period = pair();
      const from = control(period, "From (UTC)", "from", "datetime-local");
      const to = control(period, "To (UTC, exclusive)", "to", "datetime-local");
      from.step = to.step = "0.001";
      let priority, conversion, afterId, order;
      if (!list) {
        afterId = control(inputs, "After aggregate ID (optional)", "history-after-id", "text");
        Object.assign(afterId, {inputMode: "numeric", spellcheck: false, autocomplete: "off"});
        afterId.oninput = build;
        const scheduling = pair();
        priority = control(scheduling, "Priority", "history-priority");
        conversion = control(scheduling, "Archive conversion", "history-conversion");
        historyGuide.priorityOptions(priority, previous?.priority);
        historyGuide.conversionOptions(conversion, series ? "sequential" : previous?.conversion);
        priority.onchange = conversion.onchange = build;
        if (series) {
          order = control(scheduling, "Server export order", "history-order");
          historyGuide.orderOptions(order, previous?.order);
          order.onchange = build;
        }
      }
      let option;
      function build() {
        const s = sources[market.selectedIndex];
        archiveSelection = {market: market.value, symbol: symbol.value, feed: feed.value, candle: candle.value,
          order: order?.value ?? previous?.order, priority: priority?.value ?? previous?.priority, conversion: series ? previous?.conversion : conversion?.value ?? previous?.conversion,
          source: option.source, mode: historyGuide.dateMode(option), from: from.value, to: to.value};
        try {
          const query = historyGuide.buildQuery(s.exchange, s.market, option, symbol.value,
            from.valueAsNumber, to, candle.value, series);
          if (series) {
            const params = historyGuide.withOptions(query, priority.value, "sequential");
            return setRequest({method, path: historyGuide.seriesEndpoint(order.value), body: historyGuide.jobBody(params)},
              "Order applies to parts. Rows stay in time order. Range limits apply per part. Only temporary inputs use the scratch budget. Allow space for saved files plus at least 2 GiB free. Exchange limits still apply.");
          }
          let note = historyGuide.description(option);
          if (list) return setRequest({method, path: path + "?" + query}, note);
          if (historyGuide.supportsCursor(s.exchange, option)) {
            historyGuide.addCursor(query, afterId.value);
            note += method === "GET" ? " Check X-History-Stop-Reason and X-History-Id-Gap. Continue with X-History-Next-After-Id when present."
              : " On the completed job check stop_reason, id_gap and next_after_id before continuing.";
          }
          const params = historyGuide.withOptions(query, priority.value, conversion.value);
          if (option.source === "archive") {
            if (conversion.value === "after_download") note += " Allow space for all compressed inputs. Each Bitget part counts toward the 64-file limit.";
            else if (conversion.value === "parallel") note += " Allow space for two inputs while the next file downloads during conversion.";
            else note += " One source file at a time minimizes temporary disk use.";
          } else if (option.feed === "kline") {
            note += method === "GET" ? " Check X-History-Missing for gaps and X-History-Rows for the actual count."
              : " Check effective_to_ms and missing_bars on the ready job. A gap can mean no trades or unavailable data.";
          } else if (method === "GET") {
            note += " Use --dump-header - to inspect X-History-Coverage, row count and time bounds. Partial means a known limit or gap. Unverified means the venue cannot confirm full coverage. On HTTP 429 respect Retry-After when present.";
          }
          if (method === "GET" && priority.value === "high") note += " High priority requires an admin token.";
          if (method === "POST") return setRequest({method, path, body: historyGuide.jobBody(params)}, note);
          const filename = historyGuide.downloadName(params);
          setRequest({method, path: path + "?" + params, filename}, note);
        } catch (e) {
          setRequest(null, e.message);
        }
      }
      function chooseSource() {
        option = sources[market.selectedIndex].options.find(o => o.feed === feed.value && o.source === provider.value);
        configureCandles(candle, option.kline_intervals, candle.value || previous?.candle);
        if (!list) {
          conversion.parentElement.hidden = series || option.source !== "archive";
          afterId.parentElement.hidden = !historyGuide.supportsCursor(sources[market.selectedIndex].exchange, option);
          afterId.value = "";
        }
        const mode = historyGuide.dateMode(option);
        historyGuide.configureEnd(option, to);
        if (!archiveSelection || archiveSelection.mode !== mode) historyGuide.setDates(option, from, to, candle.value);
        else {
          from.value = archiveSelection.from;
          to.value = archiveSelection.to;
          if (option.feed === "kline" && archiveSelection.candle !== candle.value) {
            historyGuide.adjustCandleDates(option, from, to, candle.value);
          }
        }
        build();
      }
      function chooseFeed() {
        const options = sources[market.selectedIndex].options.filter(o => o.feed === feed.value);
        const preferred = provider.value || previous?.source;
        provider.replaceChildren(...options.map(o => new Option(historyGuide.sourceName(o), o.source)));
        if (options.some(o => o.source === preferred)) provider.value = preferred;
        provider.disabled = options.length === 1;
        chooseSource();
      }
      function changeMarket() {
        const feeds = new Set(sources[market.selectedIndex].options.map(o => o.feed));
        const preferred = feed.value || previous?.feed;
        feed.replaceChildren(...Array.from(feeds, name => new Option(feedName(name), name)));
        if (feeds.has(preferred)) feed.value = preferred;
        feed.disabled = feeds.size === 1;
        chooseFeed();
      }
      market.onchange = changeMarket;
      feed.onchange = chooseFeed;
      provider.onchange = chooseSource;
      candle.onchange = () => {
        historyGuide.adjustCandleDates(option, from, to, candle.value);
        build();
      };
      symbol.oninput = from.oninput = to.oninput = () => {
        if (afterId) afterId.value = "";
        build();
      };
      changeMarket();
    } catch (e) {
      if (revision === generation) setRequest(null, e.message);
    }
  }

  function marketFields({method, path}) {
    const row = pair();
    const exchange = control(row, "Exchange", "exchange");
    for (const name of session.feeds.keys()) exchange.add(new Option(exchangeName(name), name));
    const market = control(row, "Market", "market");
    market.add(new Option("Futures", "futures"));
    market.add(new Option("Spot", "spot"));
    const params = () => ({exchange: exchange.value, market: market.value});
    const pairsPath = () => "/pairs?" + new URLSearchParams(params());
    let update = () => setRequest({method, path: pairsPath()});
    if (operation === "create") {
      const instruments = pair();
      const symbol = control(instruments, "Trading pair", "symbol", "search");
      Object.assign(symbol, {autocomplete: "off", spellcheck: false, placeholder: "Search pairs"});
      const suggestions = element("datalist");
      suggestions.id = "api-symbols";
      symbol.setAttribute("list", suggestions.id);
      symbol.after(suggestions);
      let symbols = [];
      function suggest() {
        const query = normalize(symbol.value);
        const matches = [];
        for (const name of symbols) {
          if (name.includes(query)) matches.push(new Option(name, name));
          if (matches.length >= pairPageSize) break;
        }
        suggestions.replaceChildren(...matches);
      }
      const feed = control(instruments, "Feed", "feed");
      const description = element("p", "hint");
      description.id = "api-feed-info";
      feed.setAttribute("aria-describedby", description.id);
      inputs.append(description);
      const bookRow = pair();
      bookRow.classList.add("book-options");
      const depth = control(bookRow, "Depth per side", "depth");
      const speed = control(bookRow, "Update interval", "update-ms");
      const candle = control(inputs, "Candle interval", "kline-interval");
      const options = feedPickers(depth, speed, candle);
      const selectedFeed = () => ({...params(), feed: feed.value, ...options.values()});
      const settings = pair();
      const interval = control(settings, "Window (minutes)", "interval", "number");
      const retention = control(settings, "Retention (hours)", "retention", "number");
      Object.assign(interval, {min: 1, max: 1440, value: 15});
      Object.assign(retention, {min: 1, max: 720, value: 48});
      const estimate = element("p", "hint");
      estimate.setAttribute("aria-live", "polite");
      inputs.append(estimate);
      let saved;
      function build() {
        const selected = {...selectedFeed(), symbol: normalize(symbol.value)};
        const match = savedSubscription(selected);
        // Pin the same configuration version as the displayed settings, even
        // when an automatic status refresh replaces the stream list.
        if (match?.id !== saved?.id) {
          saved = match;
          interval.value = saved?.interval_minutes ?? 15;
          retention.value = saved?.retention_hours ?? 48;
        }
        const body = config({...selected, cache_policy: saved?.cache_policy,
          interval_minutes: interval.valueAsNumber, retention_hours: retention.valueAsNumber});
        description.textContent = feedInfo(body);
        const info = fileWindowInfo(body, interval, retention);
        estimate.textContent = candle.value ? info.estimate ?? "" : "";
        estimate.hidden = !estimate.textContent;
        if (symbol.disabled) return;
        if (!symbols.includes(body.symbol)) return setRequest(null, "Enter a trading pair available on this market.");
        if (!supportsFeed(exchange.value, market.value, feed.value)) {
          return setRequest(null, "Choose a supported feed for this market.");
        }
        if (info.error) return setRequest(null, info.error);
        if (info.migration) body.interval_minutes = info.migration;
        try {
          const conditions = subscriptionConditions(saved);
          const safety = conditions.ifMatch || conditions.createOnly
            ? " On HTTP 412, reload the settings before retrying." : "";
          setRequest({method, path, body, ...conditions}, "HTTP 204 confirms the subscription. Check List streams for its ID and connection state." + safety);
        } catch (e) {
          setRequest(null, e.message);
        }
      }
      symbol.oninput = () => { suggest(); build(); };
      for (const node of [depth, speed, candle, interval, retention]) node.oninput = build;
      feed.oninput = () => {
        options.configure(exchange.value, market.value, feed.value);
        build();
      };
      update = async () => {
        const revision = ++generation;
        configureFeedPicker(exchange.value, market.value, feed, feed.value || "trades");
        options.configure(exchange.value, market.value, feed.value);
        symbols = [];
        suggestions.replaceChildren();
        symbol.value = "";
        symbol.disabled = true;
        build();
        setRequest(null, "Loading available pairs…");
        try {
          const data = await request(pairsPath());
          if (revision !== generation) return;
          if (!Array.isArray(data.symbols) || !data.symbols.length) return setRequest(null, "No tradable pairs are available.");
          symbols = data.symbols;
          symbol.value = ["SOLUSDT", "BTCUSD", "HYPEUSDC"].find(s => symbols.includes(s)) || symbols[0];
          suggest();
          symbol.disabled = false;
          build();
        } catch (e) {
          if (revision === generation) setRequest(null, e.message);
        }
      };
    }
    function changeMarket() {
      configureMarket(exchange.value, market);
      update();
    }
    exchange.onchange = market.onchange = changeMarket;
    changeMarket();
  }

  function streamKey() {
    return JSON.stringify(streams.map(s => [s.id, s.interval_minutes]));
  }

  async function archiveCheckStreams(spec, revision) {
    selectionKey = streamKey();
    setRequest(null, "Checking available trade archives…");
    try {
      const {sources} = await historyGuide.getSources();
      if (revision !== generation) return;
      const available = streams.filter(s => isTradeFeed(s.feed) && sources.some(market =>
        market.exchange === s.exchange && market.market === s.market && market.options.some(option =>
          option.feed === s.feed && option.source === "archive" && option.merge_strategy === "native_id" &&
          historyGuide.accepts(option, s.symbol))));
      if (!available.length) return setRequest(null, "No saved trade stream has an archive with matching native IDs.");
      streamFields(spec, revision, available);
    } catch (error) {
      if (revision === generation) setRequest(null, error.message);
    }
  }

  function streamFields({method, path}, revision, candidates = streams) {
    selectionKey = streamKey();
    if (!streams.length) {
      return setRequest(null, canManage() ? "No saved streams. Use Streams → New stream to start collecting data."
        : "No saved streams. An administrator can add streams to this server.");
    }
    const plan = ["rangeCoverage", "coverage", "continuity", "bootstrap", "archiveCheckStart"].includes(operation);
    const streaming = operation === "replayStream";
    const replay = streaming || operation === "replay";
    const available = (plan && operation !== "rangeCoverage") || replay || operation === "open"
      ? candidates.filter(s => (isTradeFeed(s.feed) && (!replay || s.exchange === "binance")) ||
          (operation === "open" && s.feed === "kline"))
      : candidates;
    if (!available.length) {
      return setRequest(null, replay ? "Replay requires a saved Binance trade or aggregate trade stream."
        : operation === "open" ? "Choose a server with a saved trade or Kline stream."
        : "Choose a server with a saved trade or aggregate trade stream.");
    }
    const stream = control(inputs, "Stream", "stream");
    for (const s of available) stream.add(new Option(streamName(s), s.id));
    const selectedStream = available.find(s => s.id === chosen) || available.find(s => s.id === selected) || available[0];
    stream.value = selectedStream.id;
    stream.onchange = () => {
      chosen = stream.value;
      select(operation);
    };
    const id = stream.value;
    if (selectedStream.feed === "kline" && ["live", "file", "range", "preview", "list", "open"].includes(operation)) {
      $("#api-description").textContent += " A recorder window can include several updates to the same candle. Keep the latest row per stream and open_ms. The closed flag marks a completed candle.";
    }
    if (selectedStream.feed === "order_book_l2" && ["live", "file", "range", "preview"].includes(operation)) {
      $("#api-description").textContent += " Replace both sides on a snapshot. Apply each delta in order by price. Size is absolute and zero removes a level. After any gap, wait for a fresh snapshot.";
      if (operation === "live") $("#api-description").textContent += " Start with data.kind=snapshot or resume with after and the matching local book. If ready.awaiting_snapshot is true, wait for a baseline. On either path, process all events through ready.replay_through when present before using the book. Discard the book on interruption. An event with type=snapshot only announces a file change.";
    }
    if (operation === "preview") {
      const key = isTradeFeed(selectedStream.feed) ? "trades" : "records";
      const note = canRecover(selectedStream)
        ? "For rows with recovered set to true, received_ms records when the server fetched the historical trade."
        : feedInfo(selectedStream);
      $("#api-description").textContent += " The " + key + " array contains the preview. " + note;
    }
    if (operation === "list" && isBookFeed(selectedStream.feed)) {
      $("#api-description").textContent += " Inspect book_freshness for stale_ms, idle_ms and UTC warning intervals with exclusive ends. If truncated, the totals still include all intervals. Missing metadata means freshness was not evaluated.";
    }
    if (operation === "list" && canRecover(selectedStream)) {
      const note = hasSequence(selectedStream)
        ? "The gaps count tracks missing IDs."
        : "Use pending_checks and reconciliation to track reconnects. A zero gaps count cannot verify these trades.";
      $("#api-description").textContent += " " + note;
    }
    const route = path.replace("{id}", encodeURIComponent(id));
    const filename = "ticks-" + id.replace(/[^a-zA-Z0-9_-]/g, "_");
    if (operation === "open") {
      setRequest({method, path: route, filename: filename + "-open.ndjson"});
    } else if (replay) {
      const row = pair();
      const after = control(row, "After ID (exclusive)", "after-id", "text");
      Object.assign(after, {inputMode: "numeric", spellcheck: false, autocomplete: "off"});
      const end = streaming
        ? control(row, "Through ID (inclusive, optional)", "through-id", "text")
        : control(row, "Record limit (optional)", "limit", "number");
      let version, verification;
      if (streaming) {
        Object.assign(end, {inputMode: "numeric", spellcheck: false, autocomplete: "off"});
        version = control(inputs, "Manifest version (optional)", "manifest-version", "text");
        Object.assign(version, {placeholder: "manifest_version from Trade coverage", autocomplete: "off", spellcheck: false});
        version.oninput = build;
      } else {
        Object.assign(end, {min: 1, max: 4000, placeholder: "1000"});
        verification = control(inputs, "Replay verification", "verify");
        verification.add(new Option("Full file on every page", "full"));
        verification.add(new Option("Verified blocks after the first scan", "blocks"));
        verification.onchange = build;
      }
      function build() {
        const validId = value => /^(0|[1-9]\d{0,19})$/.test(value) && BigInt(value) <= 18446744073709551615n;
        const id = after.value.trim();
        if (!validId(id)) return setRequest(null, "Enter the last processed ID as an unsigned 64-bit integer.");
        const params = new URLSearchParams({after_id: id});
        if (streaming) {
          const through = end.value.trim();
          const pin = version.value.trim();
          if (through && (!validId(through) || BigInt(through) <= BigInt(id))) {
            return setRequest(null, "Through ID must be an unsigned 64-bit integer greater than After ID.");
          }
          if (pin && !/^[0-9a-f]{32}$/.test(pin)) return setRequest(null, "Paste the 32 lowercase hexadecimal digits of manifest_version.");
          if (through) params.set("through_id", through);
          if (pin) params.set("manifest_version", pin);
          return setRequest({method, path: route + "?" + params, filename: filename + "-after-" + id + ".ndjson"},
            "Omit Through ID to read up to the last closed window. Compare X-Manifest-Version with your snapshot list.");
        }
        if (!end.checkValidity()) return setRequest(null, "Choose a whole number from 1 to 4,000 or leave the limit blank.");
        if (end.value) params.set("limit", end.valueAsNumber);
        const indexed = verification.value === "blocks";
        if (indexed) params.set("verify", "blocks");
        setRequest({method, path: route + "?" + params}, indexed
          ? "Fast sequential pages. Changes outside the blocks read may go undetected until a full scan." : "");
      }
      after.oninput = end.oninput = build;
      build();
    } else if (operation === "live") {
      const delivery = control(inputs, "Delivery", "delivery");
      delivery.add(new Option("Written · after storage accepts the row", "written"));
      delivery.add(new Option("Admitted · before storage, provisional", "admitted"));
      const row = pair();
      const after = control(row, "Resume cursor (optional)", "after", "text");
      Object.assign(after, {placeholder: "Start now", spellcheck: false, autocomplete: "off"});
      const limit = control(row, "Record limit (optional)", "limit", "number");
      Object.assign(limit, {min: 1, max: 1000, placeholder: "Continuous"});
      function build() {
        const params = new URLSearchParams();
        const early = delivery.value === "admitted";
        if (early) params.set("delivery", "admitted");
        const cursor = after.value.trim();
        if (cursor) {
          if (!/^[0-9a-f]{32}:(0|[1-9]\d{0,19})$/.test(cursor) || BigInt(cursor.split(":")[1]) > 18446744073709551615n) {
            return setRequest(null, "Paste the full cursor from a live event.");
          }
          params.set("after", cursor);
        }
        if (!limit.checkValidity()) return setRequest(null, "Choose a whole number from 1 to 1,000 or leave the limit blank.");
        if (limit.value) params.set("limit", limit.valueAsNumber);
        setRequest({method, path: route + (params.size ? "?" + params : ""), live: true},
          (early ? "Admitted rows can include duplicates or late arrivals. Reconcile with sealed windows and resume in the same delivery mode. " : "") +
          "The preview stops after 10 events, 15 seconds or 256 KiB. In curl the limit counts only records. Leave it blank to stream until Ctrl+C.");
      }
      delivery.onchange = () => { after.value = ""; build(); };
      after.oninput = limit.oninput = build;
      build();
    } else if (path.includes("{start_ms}")) {
      windowField(route, filename, selectedStream, revision);
    } else if (plan || operation === "list" || operation === "range") {
      const basis = plan ? null : control(inputs, "Filter windows by", "time-basis");
      if (basis) {
        basis.add(new Option("Receipt time", "received_ms"));
        basis.add(new Option(selectedStream.feed === "kline" ? "Candle open time" : "Exchange source time", "source_ms"));
        basis.onchange = filterChanged;
      }
      const row = pair();
      const from = control(row, "From (UTC, optional)", "from", "datetime-local");
      const to = control(row, "To (UTC, optional)", "to", "datetime-local");
      from.step = to.step = "0.001";
      if (plan) from.min = to.min = "2017-01-01T00:00";
      let limit, after, version, order, summary;
      if (operation === "list") {
        const page = pair();
        limit = control(page, "Windows per page (optional)", "limit", "number");
        Object.assign(limit, {min: 1, max: 10000, value: "50", placeholder: "50"});
        after = control(page, "After start (ms, optional)", "after-start", "number");
        Object.assign(after, {min: 0, max: Number.MAX_SAFE_INTEGER, placeholder: "next_after_start_ms"});
        limit.oninput = after.oninput = build;
        if (session.cacheVersion) {
          const options = pair();
          order = control(options, "Window order", "order");
          order.add(new Option("Oldest first", "asc"));
          order.add(new Option("Newest first", "desc"));
          order.onchange = filterChanged;
          summary = control(options, "Window totals", "summary");
          summary.add(new Option("Skip", "false"));
          summary.add(new Option("All matching windows", "true"));
          summary.onchange = build;
        }
      }
      if (!plan || operation === "rangeCoverage") {
        version = control(inputs, "Manifest version (optional)", "manifest-version", "text");
        Object.assign(version, {placeholder: "manifest_version from the first page", autocomplete: "off", spellcheck: false});
        version.oninput = build;
      }
      function build() {
        const params = new URLSearchParams();
        if (operation === "rangeCoverage") params.set("id", id);
        const bySource = basis?.value === "source_ms";
        if (bySource) params.set("time_basis", basis.value);
        for (const [input, name] of [[from, "from_ms"], [to, "to_ms"]]) {
          if (input.validity.rangeUnderflow) return setRequest(null, "Choose a UTC date from 2017 onward.");
          if (!input.validity.valid) return setRequest(null, "Enter a complete UTC date and time.");
          if (!input.value) continue;
          const ms = input.valueAsNumber;
          if (!Number.isSafeInteger(ms) || ms < 0) return setRequest(null, "Use a UTC date from 1970 onward.");
          params.set(name, ms);
        }
        if (from.valueAsNumber >= to.valueAsNumber) return setRequest(null, "From must be earlier than To.");
        if (operation === "archiveCheckStart") {
          if (!params.size) return setRequest({method, path: route, body: {}}, "Leave both dates blank for the previous UTC day.");
          if (params.size !== 2) return setRequest(null, "Enter both UTC bounds or leave both blank.");
          const body = {from_ms: from.valueAsNumber, to_ms: to.valueAsNumber};
          if (body.to_ms - body.from_ms > 86400000) return setRequest(null, "Choose at most 24 hours.");
          const interval = selectedStream.interval_minutes * 60000;
          if (body.to_ms > Math.floor(serverNow() / interval) * interval) {
            return setRequest(null, "Select a period ending at or before the last closed window.");
          }
          return setRequest({method, path: route, body}, "From is inclusive and To is exclusive. The server needs matching closed windows and a published exchange archive.");
        }
        if (limit) {
          if (!limit.validity.valid) return setRequest(null, "Choose a whole number from 1 to 10,000 or leave blank for 50.");
          if (!after.validity.valid) return setRequest(null, "Use the previous page’s next_after_start_ms value or leave the cursor blank.");
          if (order?.value === "desc") params.set("order", "desc");
          if (summary?.value === "true") params.set("summary", "true");
          params.set("limit", limit.value ? limit.valueAsNumber : 50);
          if (after.value) params.set("after_start_ms", after.valueAsNumber);
        }
        if (version) {
          const pin = version.value.trim();
          if (pin && !/^[0-9a-f]{32}$/.test(pin)) return setRequest(null, "Paste the 32 lowercase hexadecimal digits of manifest_version.");
          if (pin) params.set("manifest_version", pin);
        }
        const path = route + (params.size ? "?" + params : "");
        if (plan) {
          if (to.valueAsNumber - from.valueAsNumber > 30 * 86400000) {
            return setRequest(null, "Choose a period of at most 30 days.");
          }
          return setRequest({method, path}, "Choose up to 30 days ending no later than server time. The end is exclusive. Leave both dates blank for the last 30 days.");
        }
        const file = operation === "range" ? filename + (bySource ? "-source-" : "-") + (params.get("from_ms") || "first") +
          "-" + (params.get("to_ms") || "latest") + ".ndjson.gz" : undefined;
        const note = bySource
          ? "Returns whole windows whose source times overlap the range, plus windows with incomplete or unknown coverage. Filter rows locally by " +
            (isTradeFeed(selectedStream.feed) ? "trade_ms." : selectedStream.feed === "kline" ? "open_ms." : "source_ms and handle missing timestamps separately.")
          : "Leave both dates blank for all retained windows. Overlapping windows are returned whole.";
        setRequest({method, path, filename: file}, note + " The end is exclusive." +
          (limit ? " Reuse manifest_version and the same filters. Copy next_after_start_ms into After start. If the list changes, HTTP 409 means restart from page one." : " Pin the version from the snapshot list. On HTTP 409, refresh the list before downloading."));
      }
      function filterChanged() {
        if (after) after.value = "";
        build();
      }
      from.oninput = to.oninput = filterChanged;
      build();
    } else if (method === "DELETE") {
      setMutation(route, selectedStream);
    } else {
      setRequest({method, path: route});
    }
  }

  function windowField(route, filename, stream, revision) {
    const field = control(inputs, "Closed window (UTC)", "window");
    const cursors = [];
    let page = 0, version;
    const newer = button("Newer", () => load(page - 1), "link");
    const older = button("Older", () => load(page + 1), "link");
    newer.hidden = older.hidden = true;
    inputs.append(element("div", "row", newer, older, button("Refresh windows", () => select(operation), "link")));
    async function load(index) {
      setRequest(null, "Looking up closed snapshots…");
      field.disabled = newer.disabled = older.disabled = true;
      try {
        const data = await request(snapshotPath(stream, {cursor: cursors[index], version}));
        if (generation !== revision) return;
        if (!data.snapshots.length) {
          return setRequest(null, "No closed windows yet. Refresh windows after a window with records closes.");
        }
        if (session.cacheVersion) {
          version = data.manifest_version;
          page = index;
          cursors[index + 1] = data.next_after_start_ms;
          newer.hidden = older.hidden = !index && data.next_after_start_ms == null;
          newer.disabled = !index;
          older.disabled = data.next_after_start_ms == null;
        } else {
          data.snapshots.reverse();
        }
        field.replaceChildren(...data.snapshots.map(f => new Option(
          (dailyKline(stream) ? stamp(f.start_ms).slice(0, 10) : stamp(f.start_ms) + " to " + stamp(f.end_ms)) + (f.partial ? " · Partial" : "") +
          (f.recovered ? " · " + number(f.recovered) + " recovered" : ""), f.start_ms)));
        field.disabled = false;
        field.onchange = () => {
          const {start_ms: start, end_ms: end, sha256, revision} = data.snapshots[field.selectedIndex];
          const file = operation === "file" ? dailyKlineFilename(stream, start, end) ?? filename + "-" + start + ".ndjson.gz" : undefined;
          const digest = file ? sha256 : revision;
          const ifMatch = /^[0-9a-f]{64}$/.test(digest) ? digest : undefined;
          setRequest({method: "GET", path: route.replace("{start_ms}", start), filename: file, ifMatch},
            ifMatch ? "If-Match pins the " + (file ? "gzip SHA-256" : "preview revision") + ". Refresh windows on HTTP 412." : "");
        };
        field.onchange();
      } catch (e) {
        if (revision === generation) setRequest(null, e.status === 409 ? "Snapshots changed. Refresh windows to start over." : e.message);
      }
    }
    load(0);
  }

  async function copyText(value, success) {
    const owner = session;
    try {
      await navigator.clipboard.writeText(value);
      if (session === owner) showNotice(success);
    } catch {
      if (session === owner) showNotice("Copy failed. Allow clipboard access or select the text manually. The displayed token is masked.");
    }
  }
  copy.onclick = () => {
    if (!current || !session) return;
    const token = include.checked && current.path !== "/healthz" ? session.token : null;
    copyText(curlCommand(current, token), token ? "curl copied with your access token." : "curl copied.");
  };
  $("#api-copy-url").onclick = () => copyText(apiUrl(""), "Base URL copied.");
  copyResult.onclick = () => copyText(raw, "Response copied.");

  async function previewLive(response, controller) {
    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let remaining = 256 * 1024;
    let fragment = "";
    let count = 0;
    status.className = "sub live";
    status.textContent = "Connected · Waiting for events…";
    try {
      while (remaining && count < 10) {
        const {value, done} = await reader.read();
        if (controller.signal.aborted) return;
        if (done) break;
        const chunk = value.subarray(0, remaining);
        remaining -= chunk.length;
        // Network chunks can split a UTF-8 code point or a line. Preserve the
        // original text of complete events so large IDs remain exact on copy.
        const lines = (fragment + decoder.decode(chunk, {stream: true})).split("\n");
        fragment = lines.pop();
        for (const line of lines) {
          if (!line.trim()) continue;
          raw += line + "\n";
          if (++count === 10) break;
        }
        if (count) {
          output.textContent = raw;
          copyResult.hidden = output.hidden = false;
          status.textContent = "HTTP " + response.status + " · " + counted(count, "event");
        }
      }
      status.textContent = counted(count, "event") + (remaining ? " · Preview complete" : " · Preview size limit reached");
    } finally {
      await reader.cancel().catch(() => {});
    }
  }

  // Only the registered reads are executable here. Neither the user nor
  // an exchange response can supply a different destination for the bearer.
  send.onclick = async () => {
    if (pending && current?.live) {
      stopPreview();
      status.textContent = "Preview stopped.";
      return;
    }
    if (!current || current.method !== "GET" || current.filename || pending) return;
    cancel();
    const controller = new AbortController();
    pending = controller;
    const live = current.live;
    send.disabled = !live;
    if (live) send.textContent = "Stop preview";
    const timer = live && setTimeout(() => {
      if (pending !== controller) return;
      stopPreview();
      status.textContent = "Preview stopped after 15 seconds.";
    }, 15000);
    status.className = "sub";
    status.textContent = "Sending…";
    const start = performance.now();
    try {
      const response = await apiResponse(current.path, "GET", undefined, false, controller.signal, {ifMatch: current.ifMatch});
      if (controller.signal.aborted) return;
      if (live && response.ok) {
        await previewLive(response, controller);
        return;
      }
      const {text: body, truncated} = await apiPreviewText(response);
      if (controller.signal.aborted) return;
      const elapsed = Math.round(performance.now() - start);
      status.className = response.ok ? "sub live" : "sub failed";
      status.textContent = "HTTP " + response.status + " · " + elapsed + " ms";
      raw = truncated ? "" : body;
      if (truncated) status.textContent += " · Preview limited to 256 KiB. Use curl for the complete response.";
      // Copy the exact wire text. Avoid rounding large integers in the preview.
      let formatted = body;
      if (!truncated && body.length < 250000) {
        try {
          const parsed = JSON.parse(body, (_, value) => {
            if (Number.isInteger(value) && !Number.isSafeInteger(value)) throw new RangeError();
            return value;
          });
          const pretty = JSON.stringify(parsed, null, 2);
          if (pretty.length <= 256 * 1024) formatted = pretty;
        } catch { /* Keep the original text for large integer IDs and plain text errors. */ }
      }
      output.textContent = formatted || "Empty response";
      output.hidden = false;
      output.scrollTop = 0;
      copyResult.hidden = !raw;
    } catch (e) {
      if (controller.signal.aborted) return;
      status.className = "sub failed";
      status.textContent = e.message;
    } finally {
      if (timer) clearTimeout(timer);
      if (pending === controller) {
        pending = null;
        send.disabled = false;
        send.textContent = sendLabel;
      }
    }
  };

  function reset() {
    ++generation;
    archiveSelection = undefined;
    chosen = selectionKey = "";
    $("#api-storage-guide").open = false;
    operation = "status";
    include.checked = true;
    $("#api-base").textContent = "";
    inputs.replaceChildren();
    setRequest(null);
  }
  function open() {
    if (menuRole !== session.role) buildMenu();
    $("#api-base").textContent = apiUrl("");
    select(operation);
  }
  function sync() {
    if (menuRole !== session.role) return open();
    if ((selectionKey && selectionKey !== streamKey()) || ["pause", "forget", "clear", "clearAll"].includes(operation)) select(operation);
  }
  return {open, sync, reset, cancel, copyText};
})();
