"use strict";

const historyGuide = (() => {
  const hour = 3600000, day = 24 * hour, fallbackLimit = 128 * 1024 * 1024;
  const search = $("#history-search");
  const exchange = $("#history-exchange");
  const market = $("#history-market");
  const feed = $("#history-feed");
  const symbol = $("#history-symbol");
  const pairs = $("#history-pairs");
  const provider = $("#history-source");
  const from = $("#history-from");
  const to = $("#history-to");
  const submit = $("#history-submit");
  const priority = $("#history-priority");
  const conversion = $("#history-conversion");
  const enqueue = $("#history-enqueue");
  const jobs = $("#history-jobs");
  const refresh = $("#history-refresh");
  const queueError = $("#history-queue-error");
  const results = $("#history-results");
  const status = $("#history-status");
  const cancel = $("#history-cancel");
  const save = $("#history-download");
  const copy = $("#history-copy");
  const directCopy = $("#history-direct-copy");
  const include = $("#api-include");
  let catalog, loading, active, selection, current, choices = [], streamKey;
  let suggestions, symbols = [];
  let queueTimer, polling, submitting, role, directPending;
  const modes = {
    sequential: ["One file at a time", "Use less disk. Queued exports can reuse matching periods from ready files."],
    after_download: ["After all downloads", "Store all source files first. Allow extra disk space."],
    parallel: ["While downloading", "Fetch the next file while converting the current file."],
  };

  function priorityOptions(input, value = "normal") {
    const names = canManage() ? ["low", "normal", "high"] : ["low", "normal"];
    input.replaceChildren(...names.map(name => new Option(capitalize(name), name)));
    input.value = names.includes(value) ? value : "normal";
  }
  function conversionOptions(input, value = "sequential") {
    input.replaceChildren(...Object.keys(modes).map(name => new Option(modes[name][0], name)));
    input.value = value;
  }
  function withOptions(params, priority, conversion) {
    const options = new URLSearchParams(params);
    options.set("priority", priority);
    if (params.get("source") === "archive") options.set("conversion", conversion);
    return options;
  }
  function jobBody(params) {
    const body = Object.fromEntries(params);
    body.from_ms = Number(body.from_ms);
    if (body.to_ms != null) body.to_ms = Number(body.to_ms);
    return body;
  }
  function configureOptions() {
    $("#history-options").hidden = current.source === "recorded";
    conversion.parentElement.hidden = current.source !== "archive";
    enqueue.hidden = !canManage();
    $("#history-mode").textContent = current.source === "archive" ? modes[conversion.value][1]
      : "Priority applies to waiting exports. Running jobs continue.";
  }
  conversion.onchange = configureOptions;

  // History and the API guide share the server's exact capability matrix.
  async function getSources() {
    if (catalog) return catalog;
    if (loading) return loading;
    const owner = session;
    loading = request("/history/sources").then(data => {
      if (session !== owner) throw new Error("Disconnected.");
      if (!Array.isArray(data.sources) || !data.sources.every(s => Array.isArray(s.options))) {
        throw new Error("Update the server to load history sources.");
      }
      catalog = data;
      return catalog;
    }).finally(() => {
      if (owner === session) loading = null;
    });
    return loading;
  }
  const find = (venue, type) => catalog.sources.find(s => s.exchange === venue && s.market === type);
  function sourceName(option) {
    if (option.source === "archive") return "Exchange archive";
    if (option.source === "recent") return "Recent trades";
    if (option.source === "samples") return "Exchange samples";
    const s = option.recording;
    return s ? ["Recorder", bookLabel(s), s.interval_minutes + " min"].filter(Boolean).join(" · ") : "Recorder";
  }
  const allowsLatest = o => o.source === "recent" && o.feed === "trades";
  function configureEnd(option, input) {
    input.required = !allowsLatest(option);
    input.labels[0].textContent = input.required ? "To (UTC, exclusive)" : "To (UTC, optional)";
  }
  function description(option) {
    if (option.source === "recorded") {
      const s = option.recording;
      if (!s) return "No matching recording. Choose a recorded pair or start a stream to collect this data.";
      return [counted(s.snapshot_count, "closed window"), s.retention_hours + " h retention",
        "Recorded " + feedName(s.feed).toLowerCase() + " · " + (bookLabel(s) || s.symbol)].join(" · ") +
        ". Select by exchange time. Downloads include whole windows and any L2 checkpoints.";
    }
    const limit = option.source === "archive"
      ? "Up to " + counted(option.max_files, option.period) + " per request."
      : "Up to 24 hours per request. The exchange may return only part of this range.";
    const latest = allowsLatest(option) ? "Leave To empty for the latest trades." : "";
    return ["Schema v" + option.schema_version + ".", latest, limit, option.note].filter(Boolean).join(" ");
  }
  function dateMode(option) {
    if (allowsLatest(option)) return "latest";
    if (option.source === "archive") return option.period + ":" + option.utc_offset_minutes;
    if (option.source === "recorded") return "recorded:" + (option.recording?.retention_hours || 24);
    return option.source;
  }
  function setDates(option, start, end) {
    const now = Math.floor(Date.now() / 1000) * 1000;
    if (option.source === "archive") {
      const offset = option.utc_offset_minutes * 60000;
      if (option.period === "month") {
        const local = new Date(now + offset);
        const y = local.getUTCFullYear(), m = local.getUTCMonth();
        start.valueAsNumber = Date.UTC(y, m - 1, 1) - offset;
        end.valueAsNumber = Date.UTC(y, m, 1) - offset;
      } else {
        start.valueAsNumber = (Math.floor((now + offset) / day) - 4) * day - offset;
        end.valueAsNumber = start.valueAsNumber + (option.period === "hour" ? hour : day);
      }
    } else {
      if (allowsLatest(option)) end.value = "";
      else end.valueAsNumber = now;
      start.valueAsNumber = now - (option.source === "recent" ? 5 * 60000 : (option.recording?.retention_hours || 24) * hour);
    }
  }
  function accepts(option, pair) {
    return !option.quotes?.length || option.quotes.some(q => pair.length > q.length && pair.endsWith(q));
  }
  function buildQuery(exchange, market, option, pair, from_ms, end) {
    const latest = allowsLatest(option) && !end.value && !end.validity.badInput;
    const to_ms = latest ? Date.now() : end.valueAsNumber;
    const symbol = normalize(pair);
    if (!/^[a-zA-Z0-9/_ -]+$/.test(pair.trim()) || symbol.length < 2 || symbol.length > 40) {
      throw new Error("Enter a trading pair such as SOLUSDT.");
    }
    if (!accepts(option, symbol)) throw new Error("Choose a pair quoted in " + option.quotes.join(" or ") + " for this source.");
    if (!Number.isSafeInteger(from_ms) || !Number.isSafeInteger(to_ms) || from_ms >= to_ms) {
      throw new Error("Enter a UTC start before the end of the range.");
    }
    if (from_ms < Date.UTC(2017, 0, 1) || to_ms > Date.now()) throw new Error("Choose a past range starting on or after January 1, 2017 UTC.");
    if (option.source === "recorded") return new URLSearchParams({from_ms, to_ms, time_basis: "source_ms"});
    if (option.source === "archive") {
      const bucket = ms => {
        const t = ms + option.utc_offset_minutes * 60000;
        if (option.period !== "month") return Math.floor(t / (option.period === "hour" ? hour : day));
        const date = new Date(t);
        return date.getUTCFullYear() * 12 + date.getUTCMonth();
      };
      if (bucket(to_ms - 1) - bucket(from_ms) >= option.max_files) {
        throw new Error("Select at most " + counted(option.max_files, "archive file") + ". Check the exchange cutoff.");
      }
    } else if (to_ms - from_ms > day) throw new Error("Select a period of 24 hours or less.");
    const params = new URLSearchParams({exchange, market, feed: option.feed, symbol, source: option.source, from_ms});
    if (!latest) params.set("to_ms", to_ms);
    return params;
  }

  function message(text, failed = false) {
    status.className = failed ? "failed" : "";
    status.textContent = text;
  }
  function clearResults() {
    selection = null;
    results.hidden = true;
    $("#history-files").replaceChildren();
    if (!active) message("");
  }
  function setBusy(controller, checking = false) {
    active = controller;
    $("#history-fields").disabled = checking;
    submit.disabled = !!active || (current?.source === "recorded" && !current.recording);
    enqueue.disabled = checking || !!submitting;
    save.disabled = !!active || !selection || (!window.showSaveFilePicker && selection.bytes > fallbackLimit);
    directCopy.disabled = checking;
    cancel.hidden = !active;
    for (const node of all("#history-files button, #history-jobs .download")) node.disabled = !!active;
  }
  cancel.onclick = () => active?.abort();
  $("#history-fields").oninput = clearResults;
  $("#history-cache").onclick = () => switchView("snapshots");
  $("#history-schema").onclick = () => switchView("schemas");
  function schemaSelection() {
    return {mode: "history", exchange: exchange.value, market: market.value,
      feed: feed.value, source: current?.source};
  }

  // Discovery is optional. A delisted pair can still have public archives.
  function matchingStreams() {
    const venue = exchange.value, type = market.value, stream = feed.value;
    return streams.filter(s => s.exchange === venue && s.market === type && s.feed === stream);
  }
  function showPairs() {
    const match = normalize(symbol.value);
    const matches = new Set();
    for (const {symbol: pair} of matchingStreams()) {
      if (pair.includes(match) && (current.source === "recorded" || accepts(current, pair))) matches.add(pair);
      if (matches.size >= 60) break;
    }
    if (current.source !== "recorded") {
      for (const s of symbols) {
        if (matches.size >= 60) break;
        if (s.includes(match) && accepts(current, s)) matches.add(s);
      }
    }
    pairs.replaceChildren(...Array.from(matches, s => new Option(s, s)));
  }
  symbol.onfocus = async () => {
    if (suggestions || current.source === "recorded") return;
    const query = new URLSearchParams({exchange: exchange.value, market: market.value});
    const controller = suggestions = new AbortController();
    try {
      const data = await request("/pairs?" + query, "GET", undefined, false, controller.signal);
      if (suggestions !== controller || !Array.isArray(data.symbols)) return;
      symbols = data.symbols;
      showPairs();
    } catch {
      if (suggestions === controller) suggestions = null;
    }
  };
  function clearPairs() {
    suggestions?.abort();
    suggestions = null;
    symbols = [];
    pairs.replaceChildren();
  }
  // Only the selected pair's counters are visible. Other recordings supply suggestions.
  function recordingsKey() {
    const pair = normalize(symbol.value);
    return matchingStreams().map(s => s.symbol === pair
      ? [s.id, s.interval_minutes, s.retention_hours, s.snapshot_count].join(":") : s.id).join("|");
  }
  function configureSource(resetDates = false) {
    const option = choices[provider.selectedIndex];
    configureEnd(option, to);
    if (resetDates || !current || dateMode(current) !== dateMode(option)) setDates(option, from, to);
    current = option;
    const recorded = option.source === "recorded";
    const direct = ["samples", "recent"].includes(option.source);
    submit.textContent = direct ? "Download NDJSON.gz" : recorded ? "Find recordings" : "Check availability";
    submit.disabled = !!active || (recorded && !option.recording);
    configureOptions();
    $("#history-direct").hidden = !direct;
    $("#history-note").textContent = description(option);
    showPairs();
  }
  function configureChoices(preferred) {
    const venue = find(exchange.value, market.value);
    const options = (venue?.options || []).filter(o => o.feed === feed.value);
    const pair = normalize(symbol.value);
    const recorded = matchingStreams().filter(s => s.symbol === pair);
    choices = [...options];
    if (supportsFeed(exchange.value, market.value, feed.value)) {
      for (const recording of recorded.length ? recorded : [null]) choices.push({source: "recorded", recording});
    }
    provider.replaceChildren(...choices.map(o => new Option(sourceName(o), o.recording?.id ?? o.source)));
    const match = choices.findIndex(o => (o.recording?.id ?? o.source) === preferred);
    if (match >= 0) provider.selectedIndex = match;
    else if (preferred && (current?.source === "recorded") && choices.some(o => o.source === "recorded")) {
      provider.selectedIndex = choices.findIndex(o => o.source === "recorded");
    }
    provider.disabled = choices.length === 1;
    streamKey = recordingsKey();
    configureSource();
  }
  function configureFeeds(preferred) {
    clearPairs();
    const available = find(exchange.value, market.value)?.feeds || [];
    const feeds = new Set([...available, ...marketFeeds(exchange.value, market.value)]);
    feed.replaceChildren(...Array.from(feeds, f => new Option(feedName(f) + (available.includes(f) ? "" : " · Recorder only"), f)));
    if (feeds.has(preferred)) feed.value = preferred;
    feed.disabled = feeds.size === 1;
    configureChoices();
  }
  function configureMarkets(type, preferred) {
    const markets = new Set([...catalog.sources.filter(s => s.exchange === exchange.value).map(s => s.market),
      ...(session.feeds.get(exchange.value)?.keys() || [])]);
    market.replaceChildren(...Array.from(markets, m => new Option(marketName(exchange.value, m), m)));
    if (markets.has(type)) market.value = type;
    configureFeeds(preferred);
  }
  function sync() {
    if (role !== session.role) {
      priorityOptions(priority, role ? priority.value : "normal");
      role = session.role;
      if (current) configureOptions();
      jobs.replaceChildren();
    }
    if (!queueTimer) refreshJobs();
    if (!search.hidden && !active && recordingsKey() !== streamKey) {
      const id = provider.value;
      configureChoices(id);
      if (provider.value !== id) clearResults();
    }
  }
  exchange.onchange = () => configureMarkets(market.value, feed.value);
  market.onchange = () => configureFeeds(feed.value);
  feed.onchange = () => configureChoices();
  provider.onchange = () => configureSource(true);
  symbol.oninput = () => {
    if (recordingsKey() !== streamKey) configureChoices(provider.value);
    else showPairs();
  };

  function privacy() {
    const text = include.checked
      ? "Copy curl includes your token. Your clipboard and shell history may retain it. Change this in the API tab."
      : "Copy curl uses $TICKACHE_TOKEN. Change this in the API tab.";
    $("#history-privacy").textContent = copy.disabled ? "" : text;
    $("#history-direct-privacy").textContent = text;
    $("#history-queue-privacy").textContent = text;
  }
  async function open() {
    privacy();
    sync();
    if (!search.hidden) return;
    conversionOptions(conversion);
    const owner = session;
    message("Loading history sources…");
    try {
      const {sources} = await getSources();
      if (session !== owner || !search.hidden) return;
      const initial = source();
      const venues = new Set([...sources.map(s => s.exchange), ...session.feeds.keys()]);
      exchange.replaceChildren(...Array.from(venues, v => new Option(exchangeName(v), v)));
      if (initial) exchange.value = initial.exchange;
      symbol.value = initial?.symbol ?? "";
      configureMarkets(initial?.market, initial?.feed);
      search.hidden = false;
      message("");
    } catch (e) {
      if (session !== owner) return;
      message("History requires an API with historical data. " + e.message + " ", true);
      status.append(button("Retry", open, "link"));
    }
  }

  // Only ordinary HTTPS navigations can leave the recorder's origin.
  const archiveHosts = new Set(["data.binance.vision", "public.bybit.com", "static.okx.com",
    "download.gatedata.org", "historical-data.kucoin.com", "img.bitgetimg.com", "quote-saver.bycsi.com", "futures.htx.com"]);
  function external(href, label) {
    const url = new URL(href);
    if (url.protocol !== "https:" || !archiveHosts.has(url.host) || url.username || url.password) {
      throw new Error("Unexpected archive host.");
    }
    return Object.assign(element("a", "schema-link", label), {
      href: url.href, target: "_blank", rel: "noopener noreferrer", referrerPolicy: "no-referrer",
    });
  }
  function query() {
    return buildQuery(exchange.value, market.value, current, symbol.value, from.valueAsNumber, to);
  }
  function downloadRequest(params, recording, bytes) {
    const name = recording ? [recording.id, "source"]
      : ["history", ...["exchange", "market", "symbol", "feed", "source"].map(k => params.get(k))];
    const filename = [...name, params.get("from_ms"), params.get("to_ms") ?? "latest"].join("-").replace(/[^a-zA-Z0-9_-]/g, "_") + ".ndjson.gz";
    // Scheduling can change after an availability check.
    return {method: "GET", filename, bytes, get path() {
      return recording ? streamPath(recording) + "/download?" + params
        : "/history/download?" + withOptions(params, priority.value, conversion.value);
    }};
  }
  function render(summary, note, warn, content, request) {
    $("#history-title").textContent = normalize(symbol.value) + " · " + feedName(feed.value);
    $("#history-summary").textContent = summary;
    $("#history-info").textContent = note +
      (window.showSaveFilePicker ? "" : " Use curl for exports over " + bytes(fallbackLimit) + " in this browser.");
    $("#history-info").classList.toggle("caution", warn);
    $("#history-files").replaceChildren(...(content ? [content] : []));
    $("#history-files").hidden = !content;
    selection = request;
    copy.disabled = !selection;
    privacy();
    results.hidden = false;
  }
  function renderArchives(data, params) {
    const files = data.archives;
    if (!files?.length) throw new Error("No archives in this period.");
    const missing = files.some(f => f.status === "missing");
    const large = files.some(f => f.bytes > catalog.max_archive_bytes);
    const unknown = files.some(f => f.status === "unknown");
    const rows = files.map(file => {
      const links = element("div", "row");
      if (file.status !== "missing") {
        if (files.length > 1 && !(file.bytes > catalog.max_archive_bytes)) {
          const piece = new URLSearchParams(params);
          piece.set("from_ms", Math.max(file.start_ms, Number(params.get("from_ms"))));
          piece.set("to_ms", Math.min(file.end_ms, Number(params.get("to_ms"))));
          links.append(button("NDJSON.gz", () => downloadFile(downloadRequest(piece))));
        }
        if (file.url) links.append(external(file.url, "Original ↗"));
        if (file.checksum_url) links.append(external(file.checksum_url, "Checksum ↗"));
      } else links.append("—");
      return [file.date, stamp(file.start_ms) + " – " + stamp(file.end_ms),
        element("span", file.status === "available" ? "live" : "caution", capitalize(file.status)),
        bytes(file.bytes), links];
    });
    const available = files.filter(f => f.status === "available");
    const size = available.length && available.every(f => f.bytes != null)
      ? " · " + bytes(available.reduce((sum, f) => sum + f.bytes, 0)) + " in available files" : "";
    const note = missing ? "Some files are missing. Download the available files individually or shorten the period."
      : large ? "An archive exceeds the " + bytes(catalog.max_archive_bytes) + " conversion limit. Use its original file."
      : "NDJSON.gz uses the selected UTC range." +
        (unknown ? " Some files could not be verified. The download may fail." : "");
    render(available.length + " of " + files.length + " archives available" + size,
      note + " Originals cover the full file period.", missing || large || unknown,
      table(["File date", "Coverage (UTC)", "Status", "Source size", "Downloads"], rows),
      missing || large ? null : downloadRequest(params));
  }
  function renderRecording(data, params, s) {
    const files = data.snapshots;
    if (!files?.length) throw new Error("No closed recording overlaps this period. Check the date and retention.");
    const sum = key => files.reduce((total, row) => total + (row[key] || 0), 0);
    const notes = [];
    if (files.some(f => f.partial)) notes.push("Includes partial windows.");
    if (files.some(f => f.source_rows !== f.rows)) notes.push("Includes windows with unknown exchange times.");
    if (sum("gaps")) notes.push(counted(sum("gaps"), "skipped ID") + ".");
    if (sum("pending_checks")) notes.push(counted(sum("pending_checks"), "pending check") + ".");
    const size = sum("bytes");
    const summary = [counted(files.length, "closed window"), counted(sum("rows"), "row"), bytes(size),
      stamp(files[0].start_ms) + " – " + stamp(files.at(-1).end_ms) + " UTC"].join(" · ");
    render(summary, "Downloads include full recorder windows. Filter individual rows after decoding. " + notes.join(" "),
      !!notes.length, null, downloadRequest(params, s, size));
  }

  search.onsubmit = async event => {
    event.preventDefault();
    if (active) return;
    clearResults();
    let params;
    try {
      params = query();
      symbol.value = normalize(symbol.value);
    } catch (e) { return message(e.message, true); }
    if (current.source === "recent" || current.source === "samples") return downloadFile(downloadRequest(params));
    const s = current.recording;
    if (!s && current.source === "recorded") return message("Choose a recorded pair.", true);
    const controller = new AbortController();
    setBusy(controller, true);
    try {
      message(s ? "Checking closed recordings…" : "Checking exchange archives…");
      const path = s ? streamPath(s) + "/snapshots" : "/history/archives";
      const data = await request(path + "?" + params, "GET", undefined, false, controller.signal);
      controller.signal.throwIfAborted();
      if (s) renderRecording(data, params, s);
      else renderArchives(data, params);
      message("");
    } catch (e) {
      if (active === controller) message(controller.signal.aborted ? "Check cancelled." : e.message, !controller.signal.aborted);
    } finally {
      if (active === controller) setBusy(null);
    }
  };
  function copyRequest(req) {
    if (!req || !session) return;
    const token = include.checked ? session.token : null;
    apiGuide.copyText(curlCommand(req, token), token ? "curl copied with your access token." : "curl copied.");
  }
  copy.onclick = () => copyRequest(selection);
  directCopy.onclick = () => {
    try { copyRequest(downloadRequest(query())); }
    catch (e) { message(e.message, true); }
  };
  save.onclick = () => downloadFile(selection);
  function returnedRange(response) {
    const values = ["rows", "first-ms", "last-ms"].map(name => response.headers.get("x-history-" + name));
    if (values.some(v => !v || !Number.isSafeInteger(Number(v)))) return "";
    const [rows, first, last] = values.map(Number);
    return " · " + counted(rows, "row") + " · " + preciseStamp(first) + " – " + preciseStamp(last) + " UTC";
  }
  function transferRate(rate, remaining) {
    if (!(rate > 0)) return "";
    let text = " · " + bytes(rate) + "/s";
    if (remaining > 0) {
      const seconds = Math.ceil(remaining / rate);
      text += " · ETA " + (seconds < 60 ? seconds + "s" : seconds < 3600
        ? Math.ceil(seconds / 60) + "m" : uptime(seconds));
    }
    return text;
  }
  async function downloadFile(req) {
    if (!req || active) return;
    const {path, filename} = req;
    const controller = new AbortController();
    setBusy(controller);
    try {
      const target = window.showSaveFilePicker && await window.showSaveFilePicker({suggestedName: filename});
      controller.signal.throwIfAborted();
      directPending = path.startsWith("/history/download?");
      message(directPending ? "Waiting for this export. See the queue for progress…" : "Starting download…");
      const transfer = apiResponse(path, "GET", undefined, true, controller.signal);
      if (directPending) refreshJobs(true);
      const response = await transfer;
      if (!response.ok) {
        const body = await response.json().catch(() => null);
        throw new Error(body?.error || "API request failed (HTTP " + response.status + ").");
      }
      const returned = returnedRange(response);
      const total = Number(response.headers.get("content-length"));
      // Reject known oversize files before allocating the fallback blob.
      // Keep the streaming guard for responses without a length.
      const sizeError = "This export is too large for browser memory. Use Copy curl.";
      if (!target && total > fallbackLimit) throw new Error(sizeError);
      const start = performance.now();
      let size = 0, next = 0;
      const progress = response.body.pipeThrough(new TransformStream({
        transform(chunk, output) {
          size += chunk.byteLength;
          if (!target && size > fallbackLimit) throw new Error(sizeError);
          if (active === controller && performance.now() >= next) {
            const elapsed = performance.now() - start;
            const amount = bytes(size) + (total > 0 ? " of " + bytes(total) : "");
            message("Downloading… " + amount + (elapsed >= 1000 ? transferRate(size * 1000 / elapsed, total - size) : ""));
            next = performance.now() + 250;
          }
          output.enqueue(chunk);
        },
      }));
      await saveBody(progress, target, filename, controller.signal);
      if (active === controller) message("Download ready · " + bytes(size) + (returned || " · " + filename));
    } catch (e) {
      const cancelled = controller.signal.aborted || e.name === "AbortError";
      controller.abort();
      if (active === controller) message(cancelled ? "Download cancelled." : "Download failed. " + e.message, !cancelled);
    } finally {
      if (active === controller) {
        setBusy(null);
        if (directPending) {
          directPending = false;
          refreshJobs(true);
        }
      }
    }
  }

  function jobPath(job) {
    if (typeof job.id !== "string" || !/^[a-zA-Z0-9_-]+$/.test(job.id)) throw new Error("Unexpected history job ID.");
    return "/history/jobs/" + job.id;
  }
  function prepared(job) {
    const filename = /^[a-zA-Z0-9][a-zA-Z0-9_.-]*\.ndjson\.gz$/.test(job.filename)
      ? job.filename : "history-" + job.id + ".ndjson.gz";
    return {method: "GET", path: jobPath(job) + "/download", filename};
  }
  enqueue.onclick = async () => {
    if (submitting || !canManage() || current.source === "recorded" || !search.reportValidity()) return;
    const owner = session;
    submitting = enqueue.disabled = true;
    try {
      const body = jobBody(withOptions(query(), priority.value, conversion.value));
      const job = await request("/history/jobs", "POST", body);
      if (session === owner) showNotice(job.reused
        ? body.symbol + " export already exists · " + capitalize(job.state)
        : body.symbol + " added to the export queue.");
    } catch (e) {
      if (session === owner) showNotice(e.message);
    } finally {
      if (session === owner) {
        submitting = false;
        enqueue.disabled = $("#history-fields").disabled;
        refreshJobs(true);
      }
    }
  };
  const inProgress = job => job.state === "queued" || job.state === "running";
  const canPrioritize = job => job.state === "queued" || job.state === "paused";
  function nextAction(job) {
    // Older servers support cancellation only.
    if (job.direct || job.checkpoint_files == null) return;
    if (inProgress(job)) return "pause";
    if (job.state === "paused") return "resume";
    if (job.state === "failed") return "retry";
  }
  function jobPriority(job) {
    if (!canPrioritize(job) || !canManage()) return capitalize(job.priority);
    const input = element("select");
    input.setAttribute("aria-label", "Priority for " + job.symbol + " job " + job.id);
    priorityOptions(input, job.priority);
    input.onchange = async () => {
      const owner = session;
      input.disabled = true;
      try {
        await request(jobPath(job) + "/priority", "POST", {priority: input.value});
      } catch (e) {
        if (owner === session) showNotice(e.message);
        input.value = job.priority;
      } finally {
        input.disabled = false;
        if (owner === session) refreshJobs(true);
      }
    };
    return input;
  }
  async function updateJob(job, action, control) {
    const owner = session;
    control.disabled = true;
    try {
      await request(jobPath(job) + "/" + action, "POST");
    } catch (e) {
      if (session === owner) showNotice(e.message);
    } finally {
      if (owner === session) {
        await refreshJobs(true);
        control.disabled = false;
      }
    }
  }
  function jobActions(job) {
    const actions = element("div", "row");
    if (job.state === "ready") {
      const req = prepared(job);
      const tooBig = !window.showSaveFilePicker && job.bytes > fallbackLimit;
      if (!tooBig) {
        const download = button("Download", () => downloadFile(req), "download");
        download.disabled = !!active;
        actions.append(download);
      } else actions.append(element("span", "sub", "Use curl for large files"));
      actions.append(button("Copy curl", () => copyRequest(req), "link"));
    }
    if (canManage()) {
      const action = nextAction(job);
      if (action) {
        const control = button(capitalize(action), () => updateJob(job, action, control));
        if (action === "pause" && job.conversion !== "sequential") {
          control.title = "This mode starts from the beginning on resume.";
        }
        actions.append(control);
      }
      const label = inProgress(job) ? "Cancel" : "Remove";
      const detail = job.direct ? "This interrupts a direct download."
        : "The job and its temporary files will be deleted for all users.";
      actions.append(button(label, () => change(label + " " + job.symbol + " export?",
        detail, label + " export", jobPath(job), "DELETE"), "link danger"));
    }
    return actions.childElementCount ? actions : "—";
  }
  // One active job at a time. Measure only consecutive, visible polls.
  // Input ETA excludes conversion and is available only with a known size.
  let sample;
  function rates(job) {
    const previous = sample;
    sample = {id: job.id, at: performance.now(), bytes: job.downloaded_bytes, rows: job.rows};
    if (previous?.id !== job.id) return {};
    const elapsed = (sample.at - previous.at) / 1000;
    if (elapsed < 0.5 || elapsed > 6) return {};
    return {input: (sample.bytes - previous.bytes) / elapsed, rows: (sample.rows - previous.rows) / elapsed};
  }
  function progress(job, critical) {
    const info = [];
    const receiving = job.state === "running" && !critical;
    if (job.state === "running") {
      const speed = receiving ? rates(job) : {};
      if (job.source === "archive") {
        if (job.reused_files) {
          info.push(job.converted + "/" + job.files_total + " files processed");
        } else {
          const received = job.cached_bytes ? " loaded" : " downloaded";
          info.push(job.downloaded + "/" + job.files_total + received + " · " + job.converted + "/" + job.files_total + " converted");
        }
        const input = job.downloaded_bytes + (job.cached_bytes || 0);
        // Reused output bytes cannot be subtracted from a raw input size.
        const total = job.reused_files ? null : job.input_bytes_total;
        const amount = bytes(input) + (total >= input && total > 0 ? " of " + bytes(total) : "");
        if (input || !job.reused_files) info.push("Input " + amount + transferRate(speed.input, total - input));
      }
      info.push(counted(job.rows, "row") + (speed.rows > 0 ? " · " + counted(Math.round(speed.rows), "row") + "/s" : ""));
    }
    if (job.state === "ready") info.push(counted(job.rows, "row") + " · " + bytes(job.bytes));
    if (job.cached_bytes) info.push(bytes(job.cached_bytes) + " from archive cache");
    if (job.reused_periods) info.push(counted(job.reused_periods, "period") + " reused · " + bytes(job.reused_bytes) + " normalized");
    if (job.checkpoint_files && ["paused", "queued", "failed"].includes(job.state)) {
      info.push(counted(job.checkpoint_files, "period") + " saved");
    }
    if (job.state === "paused" && !job.checkpoint_files) info.push("Starts over on resume");
    if (job.expires_ms) info.push("Expires " + clock(job.expires_ms));
    return info;
  }
  function jobCells(job) {
    const range = element("span", "sub", stamp(job.from_ms) + " – " + (job.to_ms == null ? "latest" : stamp(job.to_ms)) + " UTC");
    range.title = preciseStamp(job.from_ms) + " – " + (job.to_ms == null ? "latest" : preciseStamp(job.to_ms)) + " UTC";
    const name = element("div", "", element("strong", "", job.symbol + " · " + feedName(job.feed)),
      element("span", "sub", exchangeName(job.exchange) + " · " + marketName(job.exchange, job.market)),
      range);
    const mode = job.source === "archive" ? modes[job.conversion]?.[0] : sourceName(job);
    const schedule = element("div", "", jobPriority(job), element("span", "sub", mode + " · Schema v" + job.schema_version));
    return [name, schedule, element("div"), jobActions(job)];
  }
  const columns = ["Export", "Priority & conversion", "Progress", "Actions"];
  function renderQueue({jobs: list, limits}) {
    const running = list.filter(job => job.state === "running").length;
    const waiting = list.filter(job => job.state === "queued").length;
    const paused = list.filter(job => job.state === "paused").length;
    const load = limits.pressure ?? (limits.throttled ? "high" : "normal");
    const critical = load === "critical";
    const rate = limits.effective_download_bps ?? (limits.throttled ? Math.max(1, Math.floor(limits.download_bytes_per_second / 4)) : limits.download_bytes_per_second);
    const cpu = limits.effective_cpu_percent ?? (limits.throttled ? Math.min(10, limits.cpu_percent) : limits.cpu_percent);
    if (!running || critical) sample = null;
    const summary = [
      running + " running",
      waiting + "/" + limits.max_waiting + " waiting",
      paused ? paused + " paused" : "",
      bytes(limits.used_bytes) + " of " + bytes(limits.scratch_bytes) + " disk",
      bytes(rate) + "/s input limit",
      limits.output_bps == null ? "" : bytes(limits.output_bps) + "/s output limit",
      cpu + "% CPU target (one core)",
    ].filter(Boolean).join(" · ");
    const setText = (id, text) => {
      const node = $(id);
      if (node.textContent !== text) node.textContent = text;
    };
    setText("#history-limits", summary);
    $("#history-pressure").hidden = load === "normal";
    setText("#history-pressure", critical
      ? "Critical recorder load. New archive input and conversion will resume automatically when load drops."
      : load === "normal" ? "" : capitalize(load) + " recorder load. History is running at reduced speed.");
    $("#history-archive-cache").hidden = limits.raw_cache_limit == null;
    if (limits.raw_cache_limit != null) {
      setText("#history-archive-cache", "Archive cache · " + bytes(limits.raw_cache_bytes) + " of " +
        bytes(limits.raw_cache_limit) + " · " + counted(limits.raw_cache_hits, "hit"));
    }
    setText("#history-retention", "Sources and results share the disk limit. Results last up to " +
      number(limits.ttl_ms / 60000) + " min. Direct downloads leave the queue when finished.");
    $("#history-queue-privacy").hidden = !list.some(job => job.state === "ready");
    if (!list.length) return jobs.replaceChildren();
    if (!jobs.firstChild) jobs.append(table(columns, []));
    const body = jobs.querySelector("tbody");
    list.forEach((job, index) => {
      // Preserve focus on action buttons while the counters change.
      const key = [job.id, job.state, job.priority].join("/");
      let row = body.rows[index];
      if (row?.jobKey !== key) {
        const next = tableRow(columns, jobCells(job));
        next.jobKey = key;
        if (row) row.replaceWith(next);
        else body.append(next);
        row = next;
      }
      const state = critical && job.state === "running" ? "Waiting for recorder" : capitalize(job.state);
      const title = state + (job.position ? " #" + job.position : "") + (job.direct ? " · Direct" : "");
      const lines = progress(job, critical);
      const signature = JSON.stringify([title, lines, job.error]);
      if (row.progressKey === signature) return;
      row.progressKey = signature;
      const label = element("strong", job.state === "ready" ? "live" : "", title);
      const status = row.cells[2].firstElementChild;
      status.replaceChildren(label, ...lines.map(line => element("span", "sub", line)));
      if (job.error) status.append(element("p", "failed", job.error));
    });
    while (body.rows.length > list.length) body.lastChild.remove();
  }
  function leave() {
    sample = null;
    clearTimeout(queueTimer);
    polling?.abort();
    polling = queueTimer = null;
    refresh.disabled = false;
  }
  async function refreshJobs(force = false) {
    if (!session || view !== "history" || document.hidden) return;
    if (force) leave();
    if (polling) return;
    clearTimeout(queueTimer);
    queueTimer = null;
    const controller = polling = new AbortController();
    refresh.disabled = true;
    try {
      const data = await request("/history/jobs", "GET", undefined, false, controller.signal);
      if (polling !== controller) return;
      renderQueue(data);
      queueError.textContent = "";
      // Idle queues refresh with the dashboard's regular status check.
      if (directPending || data.jobs.some(inProgress)) queueTimer = setTimeout(refreshJobs, 2000);
    } catch (e) {
      if (polling === controller) queueError.textContent = "Queue refresh failed. " + e.message;
    } finally {
      if (polling === controller) {
        polling = null;
        refresh.disabled = false;
      }
    }
  }
  refresh.onclick = () => refreshJobs(true);
  document.addEventListener("visibilitychange", () => document.hidden ? leave() : refreshJobs());

  function reset() {
    leave();
    role = null;
    submitting = directPending = false;
    queueError.textContent = $("#history-limits").textContent = $("#history-retention").textContent = "";
    $("#history-queue-privacy").hidden = $("#history-pressure").hidden = $("#history-archive-cache").hidden = true;
    $("#history-queue details").open = false;
    jobs.replaceChildren();
    active?.abort();
    setBusy(null);
    clearPairs();
    clearResults();
    choices = [];
    current = catalog = loading = null;
    search.reset();
    search.hidden = true;
  }
  return {open, reset, sync, leave, getSources, schemaSelection, buildQuery, sourceName, description, setDates, dateMode, configureEnd,
    priorityOptions, conversionOptions, withOptions, jobBody, jobPath, prepared, nextAction, canPrioritize};
})();
