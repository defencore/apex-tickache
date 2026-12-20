"use strict";

// Every dynamic argument is a single POSIX shell word, including the server
// origin, query strings, paths with IDs, and any JSON supplied to curl.
const shellWord = value => "'" + value.replaceAll("'", "'\\''") + "'";

function curlCommand({path, method, body, filename, live, sha256}, token) {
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
  if (sha256) args.push("--header " + shellWord('If-Match: "' + sha256 + '"'));
  // Streaming downloads can fail after the server has sent its headers.
  if (filename && path.endsWith("/open")) args.push("--dump-header -");
  if (filename && (path.includes("/download?") || path.endsWith("/download") || path.endsWith("/open"))) args.push("--remove-on-error");
  if (filename) args.push("--output " + shellWord(filename));
  args.push(shellWord(apiUrl(path)));
  return args.join(" \\\n  ");
}

const apiGuide = (() => {
  const groups = [
    ["Explore", [
      ["status", "GET", "Service status", "/status", "Check your role, CPU, memory, disk allocation, stream health and snapshot integrity. All timestamps are Unix milliseconds in UTC. Latencies are in milliseconds, including fractional values for local delays."],
      ["readiness", "GET", "Stream readiness", "/readiness", "HTTP 503 means at least one stream is unready or storage suspended capture. Check each required ID, its ready flag and ages on both HTTP 200 and 503. Paused streams are excluded. An empty list can return 200. Check snapshot coverage separately."],
      ["venues", "GET", "Exchanges", "/exchanges", "Use market_feeds to find valid feeds for each exchange and market. Look up books[exchange][market][feed] for delivery mode, depths per side and update_ms choices. Cadences listed in snapshot_diff_update_ms use sampled differences. The first entry in depths or update_ms is the default. Omit options with an empty list."],
      ["pairs", "GET", "Trading pairs", "/pairs", "List active symbols in a market. Use a symbol from the response when subscribing."],
      ["streams", "GET", "List streams", "/subscriptions", "Find saved streams, including paused ones. Use id to access snapshots. Check recovery_mode and recovery.state for automatic trade recovery. For L2, inspect book_sync for the current state, sequence gaps, resynchronizations and checksum errors."],
      ["live", "GET", "Live records", "/subscriptions/{id}/live", "Read one JSON event per line. Live rows are provisional and can arrive before disk sync. Save the cursor after processing each event. Reconcile sealed and revised windows against the snapshot list. On reset or an expired cursor, reconnect without a cursor and check retained snapshots for missed data."],
      ["health", "GET", "Health check", "/healthz", "Probe the service and its writers without a token. HTTP 503 signals a problem. Use Stream readiness to check exchange data."],
    ]],
    ["Cold / warm start", [
      ["coverage", "GET", "Trade coverage", "/subscriptions/{id}/coverage", "Check closed windows by receipt time. Review warning_ranges for partial or uncertain coverage. An open, empty or expired window can appear in missing_ranges. Zero known gaps cannot prove that every trade was captured."],
      ["bootstrap", "GET", "Bootstrap plan", "/subscriptions/{id}/bootstrap", "Buffer Live records first. This plan combines History, closed snapshots and the open window without starting downloads. Within a stream, match overlaps by trade_ms and native ID. Missing IDs make exact matching uncertain."],
      ["open", "GET", "Open window", "/subscriptions/{id}/open", "Download plain NDJSON from the start of the current trade window through a fixed cutoff. HTTP 204 means there are no rows. Check X-Window-Start-Ms and X-Window-Rows, then reconcile provisional rows with the closed snapshot."],
      ["replay", "GET", "Replay by ID", "/subscriptions/{id}/replay", "Resume after the last processed Binance trade or aggregate trade ID. Each consecutive record includes window_start_ms, provisional and data. While has_more is true, pass next_after_id as after_id. HTTP 409 means the page crosses a gap or falls outside retention. Check Trade coverage before resuming."],
    ]],
    ["Snapshots", [
      ["list", "GET", "List snapshots", "/subscriptions/{id}/snapshots", "List closed windows in chronological order. A partial flag warns that collection may be incomplete. Compare the opaque revision for each start_ms to detect changes to metadata or file contents. On revision changes, download again unless sha256 confirms identical bytes."],
      ["preview", "GET", "Preview records", "/subscriptions/{id}/snapshots/{start_ms}/preview", "Read up to ten rows from a closed window. Prices and quantities are decimal strings."],
      ["file", "GET", "Download file", "/subscriptions/{id}/snapshots/{start_ms}", "Save one closed window as gzip-compressed JSON Lines. The filename includes its UTC start in milliseconds."],
      ["range", "GET", "Download range", "/subscriptions/{id}/download", "Save matching windows as a single file with multiple gzip members. Use gzip -dc to read every member."],
    ]],
    ["History", [
      ["historySources", "GET", "History sources", "/history/sources", "Find a feed and source in options for the selected exchange and market. Check quotes, max_files and utc_offset_minutes. Open Data schemas → History to compare original rows and normalized exports. Use List snapshots for recorder data."],
      ["historyArchives", "GET", "List archives", "/history/archives", "Check the exchange calendar before downloading. Missing can mean a period is still open. Unknown means the metadata check was inconclusive. For Bitget the link and size cover the first part. Fetch originals without your Tickache token."],
      ["historyDownload", "GET", "Download history", "/history/download", "Keep the connection open and verify the file with gzip -t. Normalized NDJSON.gz includes the UTC start and excludes the end. Trades use trade_ms and observations use source_ms. Cached rows retain the original retrieval time in received_ms."],
      ["historyJobs", "GET", "Export queue", "/history/jobs", "One export runs at a time. Up to 12 more can wait, including paused jobs. Inspect limits.pressure, effective_download_bps, effective_cpu_percent and output_bps. At critical pressure, input and conversion wait for load to fall."],
      ["historyEnqueue", "POST", "Add to queue", "/history/jobs", "Save the id from HTTP 202 and poll Job status. If reused is true, updates and cancellation affect everyone sharing this export. Sequential archive jobs can reuse matching periods and resume from checkpoints after a restart."],
      ["historyJob", "GET", "Job status", "/history/jobs/{job_id}", "Check position, file counts, rows and errors. downloaded_bytes and cached_bytes track network and cached archive input. reused_periods and reused_bytes track normalized output copied from ready exports. Both downloaded and converted include reused_files."],
      ["historyResult", "GET", "Download result", "/history/jobs/{job_id}/download", "Download a ready file promptly. The queue retains up to 16 finished jobs for 30 minutes, so a file can disappear before expires_ms. Use gzip -dc to read every member. Retry an interrupted transfer in full."],
      ["historyPriority", "POST", "Change priority", "/history/jobs/{job_id}/priority", "Change the priority of a waiting or paused export. Changing priority does not resume paused work."],
      ["historyPause", "POST", "Pause export", "/history/jobs/{job_id}/pause", "Pause a waiting or running background export. Sequential exports can keep completed periods. Use Job status to check checkpoint_files."],
      ["historyResume", "POST", "Resume export", "/history/jobs/{job_id}/resume", "Sequential archive jobs continue at the first unfinished period. Other exports start over. If HTTP 409 follows a pause, let the worker finish stopping and refresh Job status."],
      ["historyRetry", "POST", "Retry export", "/history/jobs/{job_id}/retry", "Requeue a failed background export after checking its error and available disk space."],
      ["historyDelete", "DELETE", "Cancel or remove", "/history/jobs/{job_id}", "Cancel an active export or remove a completed job and its temporary files. This affects all users, including anyone waiting for a direct download."],
    ]],
    ["Manage streams", [
      ["create", "POST", "Create or resume", "/subscriptions", "Start caching market data. An identical active subscription is unchanged. Pause a stream before changing retention and clear its cache before changing the window."],
      ["pause", "DELETE", "Pause stream", "/subscriptions/{id}", "Stop collecting records for this stream. Existing snapshots remain subject to retention."],
      ["forget", "DELETE", "Forget stream", "/subscriptions/{id}?forget=true", "Remove the saved configuration. The stream must already be paused and its cache empty."],
      ["clear", "DELETE", "Clear stream cache", "/cache/{id}", "Permanently delete all open and closed data for the selected stream. An enabled stream starts collecting again."],
    ]],
    ["Administration", [
      ["clearAll", "DELETE", "Clear all caches", "/cache", "Permanently delete the open and closed data of every stream. Enabled streams start collecting again."],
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

  function select(key) {
    const revision = ++generation;
    operation = picker.value = key;
    const spec = operations.get(key);
    const {method, title, path, description} = spec;
    for (const item of menu.querySelectorAll("button")) item.removeAttribute("aria-current");
    spec.item.setAttribute("aria-current", "true");
    const download = ["file", "range", "open", "historyDownload", "historyResult"].includes(key);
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
    guide.hidden = key !== "status" && key !== "streams";
    if (guide.hidden) guide.open = false;
    inputs.replaceChildren();
    selectionKey = "";

    if (key === "pairs" || key === "create") {
      marketFields(spec);
    } else if (key === "historyArchives" || key === "historyDownload" || key === "historyEnqueue") {
      historyFields(spec, revision);
    } else if (path.includes("{job_id}")) {
      jobFields(spec, revision);
    } else if (path.includes("{id}")) {
      streamFields(spec, revision);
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

  async function jobFields({method, path}, revision) {
    setRequest(null, "Loading exports…");
    const refresh = button("Refresh jobs", () => select(operation), "link");
    inputs.append(refresh);
    try {
      const {jobs} = await request("/history/jobs");
      if (revision !== generation) return;
      const download = path.endsWith("/download");
      const edit = path.endsWith("/priority");
      const action = path.split("/").at(-1);
      const available = jobs.filter(job => {
        if (download) return job.state === "ready";
        if (edit) return historyGuide.canPrioritize(job);
        return method !== "POST" || historyGuide.nextAction(job) === action;
      });
      if (!available.length) {
        return setRequest(null, "No jobs match this action. Check the export queue in History, then refresh this list.");
      }
      const input = control(inputs, "Export", "job");
      for (const job of available) {
        const label = [capitalize(job.state), exchangeName(job.exchange), marketName(job.exchange, job.market),
          job.symbol, feedName(job.feed), stamp(job.from_ms) + " UTC", job.id].join(" · ");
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
      const sources = catalog.sources.map(s => ({
        ...s, options: s.options.filter(o => !list || o.source === "archive"),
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
      const provider = control(inputs, "Source", "history-source");
      provider.parentElement.hidden = list;
      const period = pair();
      const from = control(period, "From (UTC)", "from", "datetime-local");
      const to = control(period, "To (UTC, exclusive)", "to", "datetime-local");
      from.step = to.step = "0.001";
      let priority, conversion;
      if (!list) {
        const scheduling = pair();
        priority = control(scheduling, "Priority", "history-priority");
        conversion = control(scheduling, "Archive conversion", "history-conversion");
        historyGuide.priorityOptions(priority, previous?.priority);
        historyGuide.conversionOptions(conversion, previous?.conversion);
        priority.onchange = conversion.onchange = build;
      }
      let option;
      function build() {
        const s = sources[market.selectedIndex];
        archiveSelection = {market: market.value, symbol: symbol.value, feed: feed.value,
          priority: priority?.value ?? previous?.priority, conversion: conversion?.value ?? previous?.conversion,
          source: option.source, mode: historyGuide.dateMode(option), from: from.value, to: to.value};
        try {
          const query = historyGuide.buildQuery(s.exchange, s.market, option, symbol.value,
            from.valueAsNumber, to);
          let note = historyGuide.description(option);
          if (list) return setRequest({method, path: path + "?" + query}, note);
          const params = historyGuide.withOptions(query, priority.value, conversion.value);
          if (option.source === "archive") {
            if (conversion.value === "after_download") note += " Allow space for all compressed inputs. Each Bitget part counts toward the 64-file limit.";
            else if (conversion.value === "parallel") note += " Allow space for two inputs while the next file downloads during conversion.";
            else note += " One source file at a time minimizes temporary disk use.";
          } else if (method === "GET") {
            note += " Add --dump-header - to curl to see the row count and exchange time bounds in the X-History-* headers. Gaps are possible.";
          }
          if (method === "GET" && priority.value === "high") note += " High priority requires an admin token.";
          if (method === "POST") return setRequest({method, path, body: historyGuide.jobBody(params)}, note);
          const filename = ["history", market.value, params.get("symbol"), feed.value, option.source, from.valueAsNumber, params.get("to_ms") ?? "latest"]
            .join("-").replace(/[^a-zA-Z0-9_-]/g, "_") + ".ndjson.gz";
          setRequest({method, path: path + "?" + params, filename}, note);
        } catch (e) {
          setRequest(null, e.message);
        }
      }
      function chooseSource() {
        option = sources[market.selectedIndex].options.find(o => o.feed === feed.value && o.source === provider.value);
        if (!list) conversion.parentElement.hidden = option.source !== "archive";
        const mode = historyGuide.dateMode(option);
        historyGuide.configureEnd(option, to);
        if (!archiveSelection || archiveSelection.mode !== mode) historyGuide.setDates(option, from, to);
        else {
          from.value = archiveSelection.from;
          to.value = archiveSelection.to;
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
      symbol.oninput = from.oninput = to.oninput = build;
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
      const symbol = control(instruments, "Trading pair", "symbol");
      const feed = control(instruments, "Feed", "feed");
      const description = element("p", "hint");
      description.id = "api-feed-info";
      feed.setAttribute("aria-describedby", description.id);
      inputs.append(description);
      const bookRow = pair();
      bookRow.classList.add("book-options");
      const depth = control(bookRow, "Depth per side", "depth");
      const speed = control(bookRow, "Update interval", "update-ms");
      const book = bookPickers(depth, speed);
      const selectedFeed = () => ({...params(), feed: feed.value, ...book.values()});
      const settings = pair();
      const interval = control(settings, "Window (minutes)", "interval", "number");
      const retention = control(settings, "Retention (hours)", "retention", "number");
      Object.assign(interval, {min: 1, max: 1440, value: 15});
      Object.assign(retention, {min: 1, max: 720, value: 48});
      function build() {
        description.textContent = feedInfo(selectedFeed());
        if (!symbol.value) return;
        if (!supportsFeed(exchange.value, market.value, feed.value)) {
          return setRequest(null, "Choose a supported feed for this market.");
        }
        const minutes = interval.valueAsNumber;
        const hours = retention.valueAsNumber;
        if (!interval.checkValidity() || !Number.isInteger(minutes) || 1440 % minutes !== 0)
          return setRequest(null, "The window must be a positive whole number of minutes that divides 1,440 evenly.");
        if (!retention.checkValidity() || !Number.isInteger(hours) || hours * 60 < minutes || hours * 60 > 10000 * minutes)
          return setRequest(null, "Use 1 to 720 whole hours covering at least one window and at most 10,000 windows.");
        const body = {...selectedFeed(), symbol: symbol.value, interval_minutes: minutes, retention_hours: hours};
        setRequest({method, path, body}, "HTTP 204 confirms the subscription. Check List streams for its ID and connection state.");
      }
      for (const node of [symbol, depth, speed, interval, retention]) node.oninput = build;
      feed.oninput = () => {
        book.configure(exchange.value, market.value, feed.value);
        build();
      };
      update = async () => {
        const revision = ++generation;
        configureFeedPicker(exchange.value, market.value, feed, feed.value || "trades");
        book.configure(exchange.value, market.value, feed.value);
        description.textContent = feedInfo(selectedFeed());
        symbol.replaceChildren();
        symbol.disabled = true;
        setRequest(null, "Loading available pairs…");
        try {
          const data = await request(pairsPath());
          if (revision !== generation) return;
          if (!data.symbols?.length) return setRequest(null, "No tradable pairs are available.");
          symbol.replaceChildren(...data.symbols.map(s => new Option(s, s)));
          symbol.value = ["SOLUSDT", "BTCUSD", "HYPEUSDC"].find(s => data.symbols.includes(s)) || data.symbols[0];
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

  function streamFields({method, path}, revision) {
    selectionKey = streamKey();
    if (!streams.length) {
      return setRequest(null, canManage() ? "No saved streams. Use Streams → New stream to start collecting data."
        : "No saved streams. An administrator can add streams to this server.");
    }
    const plan = operation === "coverage" || operation === "bootstrap";
    const replay = operation === "replay";
    const available = plan || replay || operation === "open"
      ? streams.filter(s => isTradeFeed(s.feed) && (!replay || s.exchange === "binance"))
      : streams;
    if (!available.length) {
      return setRequest(null, replay ? "Replay requires a saved Binance trade or aggregate trade stream."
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
    if (selectedStream.feed === "order_book_l2" && ["live", "file", "range", "preview"].includes(operation)) {
      $("#api-description").textContent += " Replace both sides on a snapshot. Apply each delta in order by price. Size is absolute and zero removes a level. After any gap, wait for a fresh snapshot.";
      if (operation === "live") $("#api-description").textContent += " Connecting without a cursor requests a checkpoint. Start with data.kind=snapshot. An event with type=snapshot only announces a closed file.";
    }
    if (operation === "preview") {
      const key = isTradeFeed(selectedStream.feed) ? "trades" : "records";
      const note = canRecover(selectedStream)
        ? "For rows with recovered set to true, received_ms records when the server fetched the historical trade."
        : feedInfo(selectedStream);
      $("#api-description").textContent += " The " + key + " array contains the preview. " + note;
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
      const limit = control(row, "Record limit (optional)", "limit", "number");
      Object.assign(limit, {min: 1, max: 4000, placeholder: "1000"});
      function build() {
        const id = after.value.trim();
        if (!/^(0|[1-9]\d{0,19})$/.test(id) || BigInt(id) > 18446744073709551615n) {
          return setRequest(null, "Enter the last processed ID as an unsigned 64-bit integer.");
        }
        if (!limit.checkValidity()) return setRequest(null, "Choose a whole number from 1 to 4,000 or leave the limit blank.");
        const params = new URLSearchParams({after_id: id});
        if (limit.value) params.set("limit", limit.valueAsNumber);
        setRequest({method, path: route + "?" + params});
      }
      after.oninput = limit.oninput = build;
      build();
    } else if (operation === "live") {
      const row = pair();
      const after = control(row, "Resume cursor (optional)", "after", "text");
      Object.assign(after, {placeholder: "Start now", spellcheck: false, autocomplete: "off"});
      const limit = control(row, "Record limit (optional)", "limit", "number");
      Object.assign(limit, {min: 1, max: 1000, placeholder: "Continuous"});
      function build() {
        const params = new URLSearchParams();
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
          "The preview stops after 10 events, 15 seconds or 256 KiB. In curl the limit counts only records. Leave it blank to stream until Ctrl+C.");
      }
      after.oninput = limit.oninput = build;
      build();
    } else if (path.includes("{start_ms}")) {
      windowField(route, filename, id, revision);
    } else if (plan || operation === "list" || operation === "range") {
      const basis = plan ? null : control(inputs, "Filter windows by", "time-basis");
      if (basis) {
        basis.add(new Option("Receipt time", "received_ms"));
        basis.add(new Option("Exchange source time", "source_ms"));
        basis.onchange = build;
      }
      const row = pair();
      const from = control(row, "From (UTC, optional)", "from", "datetime-local");
      const to = control(row, "To (UTC, optional)", "to", "datetime-local");
      from.step = to.step = "0.001";
      if (plan) from.min = to.min = "2017-01-01T00:00";
      function build() {
        const params = new URLSearchParams();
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
            (isTradeFeed(selectedStream.feed) ? "trade_ms." : "source_ms and handle missing timestamps separately.")
          : "Leave both dates blank for all retained windows. Overlapping windows are returned whole.";
        setRequest({method, path, filename: file}, note + " The end is exclusive.");
      }
      from.oninput = to.oninput = build;
      build();
    } else {
      setRequest({method, path: route});
    }
  }

  async function windowField(route, filename, id, revision) {
    setRequest(null, "Looking up closed snapshots…");
    const field = control(inputs, "Closed window (UTC)", "window");
    field.disabled = true;
    inputs.append(button("Refresh windows", () => select(operation), "link"));
    try {
      const data = await request("/subscriptions/" + encodeURIComponent(id) + "/snapshots");
      if (generation !== revision) return;
      if (!data.snapshots.length) {
        return setRequest(null, "No closed windows yet. Refresh windows after a window with records closes.");
      }
      field.replaceChildren(...data.snapshots.reverse().map(f => new Option(
        stamp(f.start_ms) + " to " + stamp(f.end_ms) + (f.partial ? " · Partial" : "") +
        (f.recovered ? " · " + number(f.recovered) + " recovered" : ""), f.start_ms)));
      field.disabled = false;
      field.onchange = () => {
        const start = field.value;
        const file = operation === "file" ? filename + "-" + start + ".ndjson.gz" : undefined;
        const digest = data.snapshots[field.selectedIndex].sha256;
        const sha256 = file && /^[0-9a-f]{64}$/.test(digest) ? digest : undefined;
        setRequest({method: "GET", path: route.replace("{start_ms}", start), filename: file, sha256},
          sha256 ? "If-Match pins this download to the listed SHA-256. Refresh windows if the server returns HTTP 412." : "");
      };
      field.onchange();
    } catch (e) {
      if (revision === generation) setRequest(null, e.message);
    }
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
      const response = await apiResponse(current.path, "GET", undefined, false, controller.signal);
      if (controller.signal.aborted) return;
      if (live && response.ok) {
        await previewLive(response, controller);
        return;
      }
      const body = await response.text();
      if (controller.signal.aborted) return;
      const elapsed = Math.round(performance.now() - start);
      status.className = response.ok ? "sub live" : "sub failed";
      status.textContent = "HTTP " + response.status + " · " + elapsed + " ms";
      raw = body;
      // Copy the exact wire text. Avoid rounding large integers in the preview.
      let formatted = body;
      if (body.length < 250000) {
        try {
          const parsed = JSON.parse(body, (_, value) => {
            if (Number.isInteger(value) && !Number.isSafeInteger(value)) throw new RangeError();
            return value;
          });
          formatted = JSON.stringify(parsed, null, 2);
        } catch { /* Keep the original text for large integer IDs and plain text errors. */ }
      }
      output.textContent = formatted || "Empty response";
      output.hidden = false;
      output.scrollTop = 0;
      copyResult.hidden = !body;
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
    if (selectionKey && selectionKey !== streamKey()) select(operation);
  }
  return {open, sync, reset, cancel, copyText};
})();
