"use strict";

// Only the jobs endpoint is polled on History. Another client or the
// automatic checker can start work while this tab is idle.
function historyPollDelay(jobs, direct, now) {
  let delay = direct ? 2000 : 20000;
  for (const job of jobs) {
    if (job.state === "running" || job.state === "queued" || job.pausing || job.finalizing) {
      delay = Math.min(delay, 2000);
    }
    for (const deadline of [job.expires_ms, job.state === "failed" ? job.retry_at_ms : null]) {
      if (deadline > now) delay = Math.min(delay, Math.max(250, deadline - now));
    }
  }
  return delay;
}

const historyGuide = (() => {
  const hour = 3600000, day = 24 * hour;
  const search = $("#history-search");
  const exchange = $("#history-exchange");
  const market = $("#history-market");
  const feed = $("#history-feed");
  const candle = $("#history-kline-interval");
  const symbol = $("#history-symbol");
  const pairs = $("#history-pairs");
  const provider = $("#history-source");
  const from = $("#history-from");
  const to = $("#history-to");
  const afterId = $("#history-after-id");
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
  let selectionRevision = 0;
  let queueTimer, polling, submitting, role, directPending;
  let pollFailures = 0;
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
  function supportsCursor(exchange, option) {
    return exchange === "binance" && option.source === "recent" && option.feed === "agg_trades"
      && option.recent_limits?.supports_after_id === true;
  }
  function addCursor(params, text) {
    const id = text.trim().replace(/^0+(?=[0-9])/, "");
    if (!id) params.delete("after_id");
    else {
      if (!/^[0-9]{1,20}$/.test(id) || BigInt(id) >= 18446744073709551615n) {
        throw new Error("Enter an aggregate ID from 0 to 18446744073709551614, or leave it blank.");
      }
      params.set("after_id", id);
    }
    return params;
  }
  function jobBody(params) {
    const body = Object.fromEntries(params);
    body.from_ms = Number(body.from_ms);
    if (body.to_ms != null) body.to_ms = Number(body.to_ms);
    if (body.after_id != null) {
      const id = Number(body.after_id);
      if (Number.isSafeInteger(id)) body.after_id = id;
      else if (JSON.rawJSON) body.after_id = JSON.rawJSON(body.after_id);
      else throw new Error("This browser cannot queue such a large ID exactly. Use a direct download.");
    }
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
    if (option.source === "samples") return option.feed === "kline" ? "Exchange candles" : "Exchange samples";
    const s = option.recording;
    return s ? ["Recorder", feedSettingsLabel(s), dailyKline(s) ? "Daily UTC" : s.interval_minutes + " min windows"].filter(Boolean).join(" · ") : "Recorder";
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
        "Recorded " + feedName(s.feed).toLowerCase() + " · " + (feedSettingsLabel(s) || s.symbol)].join(" · ") +
        (s.feed === "kline" ? ". Select by candle open time. Whole windows can include multiple updates per candle."
          : ". Select by exchange time. Downloads include whole windows and any L2 checkpoints.");
    }
    const merge = {
      native_id: "Match overlapping trades by native ID within the same stream.",
      trade_ms_and_id: "Match overlapping trades by trade_ms and native ID within the same stream.",
      candle_open_ms: "Match candles by open_ms within the same stream and candle interval.",
      single_source: "Choose one source per overlapping period. Rows cannot be reliably matched to live data.",
    }[option.merge_strategy];
    if (option.feed === "kline") {
      return ["Schema v" + option.schema_version + ". Up to " + counted(option.max_days, "day") +
        " per request. Exchange limits can shorten the available range.", option.note, merge].filter(Boolean).join(" ");
    }
    const hours = (option.recent_limits?.max_request_ms ?? day) / hour;
    const limit = option.source === "archive"
      ? "Up to " + counted(option.max_files, option.period) + " per request."
      : "Request up to " + counted(hours, "hour") + " at a time. The exchange may return only part of this range.";
    const latest = allowsLatest(option) ? "Leave To empty for the latest trades." : "";
    return ["Schema v" + option.schema_version + ".", latest, limit, option.note, merge].filter(Boolean).join(" ");
  }
  function dateMode(option) {
    if (allowsLatest(option)) return "latest";
    if (option.source === "archive") return option.period + ":" + option.utc_offset_minutes;
    if (option.source === "recorded") {
      const s = option.recording;
      return s?.kline_interval ? ["recorded", s.retention_hours, s.interval_minutes, s.kline_interval].join(":")
        : "recorded:" + (s?.retention_hours || 24);
    }
    if (option.feed === "kline") return "kline";
    return option.source + ":" + (option.recent_limits?.max_request_ms ?? day);
  }
  function setDates(option, start, end, interval) {
    const now = Math.floor(serverNow() / 1000) * 1000;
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
    } else if (option.recording?.kline_interval) {
      // Retention keeps the whole receipt file overlapping the cutoff. Select
      // by candle open time, including updates to a still-forming candle.
      const s = option.recording;
      const cutoff = now - s.retention_hours * hour;
      const firstWindow = cutoff - cutoff % (s.interval_minutes * 60000);
      start.valueAsNumber = firstWindow - firstWindow % (candleMinutes(s.kline_interval) * 60000);
      end.valueAsNumber = now;
    } else if (option.feed === "kline") {
      // Align the suggestion to the last completed candle. A rolling 24-hour
      // range would usually contain no closed daily candles.
      const ms = candleMinutes(interval) * 60000;
      end.valueAsNumber = now - now % ms;
      start.valueAsNumber = end.valueAsNumber - day;
    } else {
      if (allowsLatest(option)) end.value = "";
      else end.valueAsNumber = now;
      start.valueAsNumber = now - (option.source === "recent" ? 5 * 60000 : (option.recording?.retention_hours || 24) * hour);
    }
    if (option.feed === "kline" || option.source === "recorded") {
      start.dataset.suggested = start.value;
      end.dataset.suggested = end.value;
    }
  }
  function adjustCandleDates(option, start, end, interval) {
    if (start.value === start.dataset.suggested && end.value === end.dataset.suggested) setDates(option, start, end, interval);
  }
  function accepts(option, pair) {
    return !option.quotes?.length || option.quotes.some(q => pair.length > q.length && pair.endsWith(q));
  }
  function buildQuery(exchange, market, option, pair, from_ms, end, interval) {
    const latest = allowsLatest(option) && !end.value && !end.validity.badInput;
    const now = serverNow();
    const to_ms = latest ? now : end.valueAsNumber;
    const symbol = normalize(pair);
    if (!/^[a-zA-Z0-9/_ -]+$/.test(pair.trim()) || symbol.length < 2 || symbol.length > 40) {
      throw new Error("Enter a trading pair such as SOLUSDT.");
    }
    if (!accepts(option, symbol)) throw new Error("Choose a pair quoted in " + option.quotes.join(" or ") + " for this source.");
    if (!Number.isSafeInteger(from_ms) || !Number.isSafeInteger(to_ms) || from_ms >= to_ms) {
      throw new Error("Enter a UTC start before the end of the range.");
    }
    if (from_ms < Date.UTC(2017, 0, 1) || to_ms > now) throw new Error("Choose a past range starting on or after January 1, 2017 UTC.");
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
    } else if (option.feed === "kline") {
      if (!option.kline_intervals.includes(interval)) throw new Error("Select a supported candle interval.");
      if (to_ms - from_ms > option.max_days * day) throw new Error("Select at most " + counted(option.max_days, "day") + " per Kline request.");
    } else {
      const limit = option.recent_limits?.max_request_ms ?? day;
      if (to_ms - from_ms > limit) throw new Error("Select a period of " + counted(limit / hour, "hour") + " or less.");
    }
    const params = new URLSearchParams({exchange, market, feed: option.feed, symbol, source: option.source, from_ms});
    if (option.feed === "kline") params.set("kline_interval", interval);
    if (!latest) params.set("to_ms", to_ms);
    return params;
  }

  function message(text, failed = false) {
    status.className = failed ? "failed" : "";
    status.textContent = text;
  }
  function updateEnqueue() {
    const unavailable = current?.source === "archive" && !results.hidden && !selection;
    enqueue.disabled = $("#history-fields").disabled || !!submitting || unavailable;
  }
  function clearResults() {
    selectionRevision++;
    selection = null;
    results.hidden = true;
    updateEnqueue();
    $("#history-files").replaceChildren();
    if (!active) message("");
  }
  function setBusy(controller, checking = false) {
    active = controller;
    $("#history-fields").disabled = checking;
    afterId.disabled = checking;
    submit.disabled = !!active || (current?.source === "recorded" && !current.recording);
    updateEnqueue();
    save.disabled = !!active || !selection || (!window.showSaveFilePicker && selection.bytes > fallbackLimit);
    directCopy.disabled = checking;
    cancel.hidden = !active;
    for (const node of all("#history-files button, #history-jobs .download")) node.disabled = !!active;
  }
  cancel.onclick = () => active?.abort();
  $("#history-fields").oninput = $("#history-fields").onchange = () => {
    afterId.value = "";
    clearResults();
  };
  afterId.oninput = clearResults;
  $("#history-cache").onclick = () => {
    const pair = normalize(symbol.value);
    if (search.hidden || !pair) return switchView("snapshots");
    const matches = matchingStreams().filter(s => s.symbol === pair &&
      (current?.recording ? s.id === current.recording.id : !candle.value || s.kline_interval === candle.value));
    if (matches.length === 1) return openSnapshots(matches[0]);
    message(matches.length ? "Choose a specific recording under Source." : "No matching recording for this selection.", true);
  };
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
    const preferred = current ? candle.value || current.recording?.kline_interval : source()?.kline_interval;
    configureCandles(candle, option.kline_intervals, preferred);
    const recorded = option.source === "recorded";
    if (recorded && current?.source === "recorded" && feed.value === "kline") {
      if (option.recording && dateMode(current) !== dateMode(option)) adjustCandleDates(option, from, to, candle.value);
    } else if (resetDates || !current || dateMode(current) !== dateMode(option)) setDates(option, from, to, candle.value);
    else if (option.feed === "kline" && preferred !== candle.value) adjustCandleDates(option, from, to, candle.value);
    current = option;
    const direct = ["samples", "recent"].includes(option.source);
    submit.textContent = direct ? "Download NDJSON.gz" : recorded ? "Find recordings" : "Check availability";
    submit.disabled = !!active || (recorded && !option.recording);
    configureOptions();
    $("#history-resume").hidden = !supportsCursor(exchange.value, option);
    if ($("#history-resume").hidden) afterId.value = "";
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
    refreshJobs();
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
  candle.onchange = () => adjustCandleDates(current, from, to, candle.value);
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
    const params = buildQuery(exchange.value, market.value, current, symbol.value, from.valueAsNumber, to, candle.value);
    return supportsCursor(exchange.value, current) ? addCursor(params, afterId.value) : params;
  }
  function downloadName(params, recording) {
    if (!recording && params.get("feed") === "kline") {
      const id = ["exchange", "market", "symbol", "feed", "kline_interval", "source"].map(k => params.get(k)).join("-");
      const daily = dailyKlineFilename({feed: "kline", id}, Number(params.get("from_ms")), Number(params.get("to_ms")));
      if (daily) return daily;
    }
    const name = recording ? [recording.id, "source"]
      : ["history", ...["exchange", "market", "symbol", "feed", "kline_interval", "source"].map(k => params.get(k)).filter(Boolean)];
    name.push(params.get("from_ms"), params.get("to_ms") ?? "latest");
    if (params.has("after_id")) name.push("after", params.get("after_id"));
    return name.join("-").replace(/[^a-zA-Z0-9_-]/g, "_") + ".ndjson.gz";
  }
  function downloadRequest(params, recording, bytes) {
    const filename = downloadName(params, recording);
    // Scheduling can change after an availability check.
    return {method: "GET", filename, bytes, get path() {
      return recording ? streamPath(recording) + "/download?" + params
        : "/history/download?" + withOptions(params, priority.value, conversion.value);
    }};
  }
  function render(summary, note, warn, content, request) {
    $("#history-title").textContent = normalize(symbol.value) + " · " + feedName(feed.value) +
      (current.recording?.kline_interval ? " · " + current.recording.kline_interval : "");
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
    const multipart = params.get("exchange") === "bitget";
    const okxTrades = params.get("exchange") === "okx" && params.get("feed") === "trades";
    const neighbors = data.required_neighbors ?? [];
    const allFiles = neighbors.length
      ? [...files, ...neighbors].sort((a, b) => a.start_ms - b.start_ms) : files;
    const tooLarge = file => file.bytes > catalog.max_archive_bytes;
    const blocked = file => file.status === "missing" || tooLarge(file);
    const start = Number(params.get("from_ms")), end = Number(params.get("to_ms"));
    const unchecked = okxTrades && !data.required_neighbors &&
      (start < files[0].start_ms + hour || end > files.at(-1).end_ms - hour);
    const missing = allFiles.some(f => f.status === "missing");
    const large = allFiles.some(tooLarge);
    const unknown = unchecked || data.probe_timed_out || allFiles.some(f => f.status === "unknown");
    const rows = allFiles.map((file, i) => {
      const neighbor = neighbors.includes(file);
      const links = element("div", "row");
      if (file.status !== "missing") {
        if (!neighbor && files.length > 1 && !tooLarge(file)) {
          // Splitting the request can turn another nominal day into a
          // required neighbor. Apply the same UTC+8 cutoff as the exporter.
          const first = Math.max(file.start_ms, start), last = Math.min(file.end_ms, end);
          const needsMissingDay = okxTrades && (
            (first < file.start_ms + hour && allFiles[i - 1] && blocked(allFiles[i - 1])) ||
            (last > file.end_ms - hour && allFiles[i + 1] && blocked(allFiles[i + 1])));
          if (needsMissingDay) {
            links.append(element("span", "sub caution", "Needs adjacent file"));
          } else {
            const piece = new URLSearchParams(params);
            piece.set("from_ms", first);
            piece.set("to_ms", last);
            links.append(button("NDJSON.gz", () => downloadFile(downloadRequest(piece))));
          }
        }
        if (file.url) links.append(external(file.url, multipart ? "First part ↗" : "Original ↗"));
        if (file.checksum_url) links.append(external(file.checksum_url, "Checksum ↗"));
      } else links.append("—");
      const date = neighbor ? element("div", "", file.date, element("span", "sub", "Required neighbor")) : file.date;
      return [date, stamp(file.start_ms) + " – " + stamp(file.end_ms),
        element("span", file.status === "available" && !tooLarge(file) ? "live" : "caution",
          tooLarge(file) ? "Over size limit" : capitalize(file.status)),
        bytes(file.bytes), links];
    });
    const available = files.filter(f => f.status === "available");
    const size = available.length && available.every(f => f.bytes != null)
      ? " · " + bytes(available.reduce((sum, f) => sum + f.bytes, 0)) +
        (multipart ? " in first parts only" : " in available files") : "";
    const extra = neighbors.length
      ? " · " + neighbors.filter(f => f.status === "available").length + " of " + neighbors.length + " required neighbors available" : "";
    const note = okxTrades && allFiles.some(blocked)
      ? "Conversion requires every file touching the range and its one-hour boundary checks. Retry later or shorten the range to avoid unavailable files."
      : missing ? "Some files are missing. Download the available files individually or shorten the period."
      : large ? "An archive exceeds the " + bytes(catalog.max_archive_bytes) + " conversion limit. Use its original file."
      : "NDJSON.gz uses the selected UTC range." +
        (unchecked ? " This server does not report required OKX neighbors. The download may fail."
          : unknown && !data.probe_timed_out ? " Some files could not be verified. The download may fail." : "");
    const timeout = data.probe_timed_out
      ? " Archive checks timed out. Files marked Unknown may still be available. Retry a shorter range." : "";
    render(available.length + " of " + files.length + " archives available" + size + extra,
      note + timeout + (multipart ? " Bitget links and sizes cover the first part only. Conversion includes the remaining parts."
        : " Originals cover the full file period."), missing || large || unknown,
      table(["File date", "Coverage (UTC)", "Status", multipart ? "First part size" : "Source size", "Downloads"], rows),
      missing || large ? null : downloadRequest(params));
  }
  function renderRecording(data, params, s) {
    const totals = session.cacheVersion ? windowSummary(data) : localSummary(data.snapshots.reverse());
    if (data.manifest_version) params.set("manifest_version", data.manifest_version);
    if (!totals.total_count) throw new Error("No closed recording overlaps this period. Check the date and retention.");
    const notes = [];
    if (totals.partial_windows) notes.push("Includes partial windows.");
    const bookNote = isBookFeed(s.feed) ? bookRangeNote(totals) : "";
    if (bookNote) notes.push(bookNote);
    if (totals.unknown_source_windows) notes.push("Includes windows with unknown exchange times.");
    if (totals.gaps) notes.push(counted(totals.gaps, "skipped ID") + ".");
    if (totals.pending_checks) notes.push(counted(totals.pending_checks, "pending check") + ".");
    const size = totals.bytes;
    const summary = [counted(totals.total_count, "closed window"), counted(totals.rows, "row"), bytes(size),
      stamp(totals.first_start_ms) + " – " + stamp(totals.last_end_ms) + " UTC"].join(" · ");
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
      const totals = s && session.cacheVersion ? "&limit=1&summary=true" : "";
      const data = await request(path + "?" + params + totals, "GET", undefined, false, controller.signal);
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
  function coverageHint(coverage) {
    if (coverage === "partial") return "Partial coverage. Check the time range and gaps before merging.";
    if (coverage === "unverified") return "Coverage unverified. Check the source before merging.";
    return "";
  }
  function paginationHint(reason, nextId, gap) {
    const reasonText = {
      range_end: "End of requested period",
      row_limit: "Row limit reached",
      page_limit: "Page limit reached",
      source_exhausted: "No more rows available from the source",
    }[reason];
    return [reasonText, nextId != null ? "Continue with After aggregate ID " + nextId : "",
      gap ? "Aggregate ID gap detected" : ""].filter(Boolean).join(" · ");
  }
  function returnedRange(response) {
    if (response.headers.get("x-history-rows") === "0") return " · 0 rows";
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
    const revision = selectionRevision;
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
        throw apiFailure(response, body);
      }
      const returned = returnedRange(response);
      const total = Number(response.headers.get("content-length"));
      // Reject known oversize files before allocating the fallback blob.
      // Keep the streaming guard for responses without a length.
      const sizeError = "This export is too large for browser memory. Use Copy curl.";
      if (!target && total > fallbackLimit) {
        await response.body.cancel();
        throw new Error(sizeError);
      }
      const start = performance.now();
      let size = 0, next = 0;
      const progress = response.body.pipeThrough(new TransformStream({
        transform(chunk, output) {
          size += chunk.byteLength;
          if (active === controller && performance.now() >= next) {
            const elapsed = performance.now() - start;
            const amount = bytes(size) + (total > 0 ? " of " + bytes(total) : "");
            message("Downloading… " + amount + (elapsed >= 1000 ? transferRate(size * 1000 / elapsed, total - size) : ""));
            next = performance.now() + 250;
          }
          output.enqueue(chunk);
        },
      }));
      await saveBody(progress, target, filename, controller.signal, sizeError);
      if (active === controller) {
        const missing = response.headers.get("x-history-missing");
        const coverage = coverageHint(response.headers.get("x-history-coverage"));
        // The form stays editable during downloads. A cursor belongs only to
        // its original request. Queued exports keep their cursor on the job.
        const sameQuery = directPending && revision === selectionRevision;
        const gap = response.headers.get("x-history-id-gap") === "true";
        const pagination = paginationHint(response.headers.get("x-history-stop-reason"),
          sameQuery ? response.headers.get("x-history-next-after-id") : null, gap);
        message("Download ready · " + bytes(size) + (sameQuery && returned ? "" : " · " + filename) + returned +
          (missing == null ? "" : " · " + counted(Number(missing), "missing candle")) +
          (pagination ? " · " + pagination : "") + (coverage ? " · " + coverage : ""));
        if (Number(missing) > 0 || coverage || gap) status.className = "caution";
      }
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
        updateEnqueue();
        refreshJobs(true);
      }
    }
  };
  const inProgress = job => job.state === "queued" || job.state === "running";
  const canPrioritize = job => !job.pausing && !job.finalizing && (job.state === "queued" || job.state === "paused");
  const waitingToRetry = job => job.state === "failed" && job.retry_at_ms > serverNow();
  function nextAction(job) {
    // Older servers support cancellation only.
    if (job.direct || job.pausing || job.finalizing || job.checkpoint_files == null) return;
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
        if (action === "retry" && waitingToRetry(job)) {
          control.disabled = true;
          control.title = "Retry after " + preciseStamp(job.retry_at_ms) + " UTC";
        }
        if (action === "pause" && job.feed !== "kline" && job.conversion !== "sequential") {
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
      } else if (job.downloaded_bytes) {
        info.push("Input " + bytes(job.downloaded_bytes) + transferRate(speed.input));
      }
      info.push(counted(job.rows, "row") + (speed.rows > 0 ? " · " + counted(Math.round(speed.rows), "row") + "/s" : ""));
    }
    if (job.waiting_for_reader) info.push("Waiting for the client to read more data. Other jobs can run.");
    if (job.state === "ready") info.push(counted(job.rows, "row") + " · " + bytes(job.bytes));
    const pagination = paginationHint(job.stop_reason, job.next_after_id, job.id_gap);
    if (pagination) info.push(pagination);
    if (job.effective_to_ms != null && job.effective_to_ms !== job.to_ms) {
      info.push("Candle opens before " + stamp(job.effective_to_ms) + " UTC");
    }
    if (job.cached_bytes) info.push(bytes(job.cached_bytes) + " from archive cache");
    if (job.reused_periods) info.push(counted(job.reused_periods, "period") + " reused · " + bytes(job.reused_bytes) + " normalized");
    if (job.checkpoint_files && ["paused", "queued", "failed"].includes(job.state)) {
      info.push(counted(job.checkpoint_files, "period") + " saved");
    }
    if (job.checkpoint_next_ms != null) {
      info.push("Saved up to " + stamp(job.checkpoint_next_ms) + " UTC (exclusive)");
    } else if (job.state === "paused" && !job.pausing && !job.checkpoint_files) info.push("Starts over on resume");
    if (job.error_status != null) info.push("HTTP " + job.error_status);
    if (waitingToRetry(job)) info.push("Retry after " + preciseStamp(job.retry_at_ms) + " UTC");
    if (job.expires_ms) info.push("Expires " + clock(job.expires_ms));
    return info;
  }
  function jobCells(job) {
    const range = element("span", "sub", stamp(job.from_ms) + " – " + (job.to_ms == null ? "latest" : stamp(job.to_ms)) + " UTC");
    range.title = preciseStamp(job.from_ms) + " – " + (job.to_ms == null ? "latest" : preciseStamp(job.to_ms)) + " UTC";
    const name = element("div", "", element("strong", "", [job.symbol, feedName(job.feed), job.kline_interval].filter(Boolean).join(" · ")),
      element("span", "sub", exchangeName(job.exchange) + " · " + marketName(job.exchange, job.market)),
      range);
    if (job.after_id != null) {
      // The filename preserves the original digits when response.json() rounds a large ID.
      const id = Number.isSafeInteger(job.after_id) ? job.after_id : /-after-([0-9]{1,20})\.ndjson\.gz$/.exec(job.filename)?.[1];
      name.append(element("span", "sub", id == null ? "Resumed export" : "After aggregate ID " + id));
    }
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
      limits.pending_removals ? counted(limits.pending_removals, "output") + " awaiting cleanup" : "",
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
    setText("#history-pressure", critical && limits.pressure_age_ms >= 3000
      ? "Recorder load measurements are stale. History will resume automatically when fresh measurements confirm recovery."
      : critical ? "Critical recorder load. New archive input and conversion will resume automatically when load drops."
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
      const key = [job.id, job.state, job.priority, job.pausing, job.finalizing, job.retry_at_ms, waitingToRetry(job)].join("/");
      let row = body.rows[index];
      if (row?.jobKey !== key) {
        const next = tableRow(columns, jobCells(job));
        next.jobKey = key;
        if (row) row.replaceWith(next);
        else body.append(next);
        row = next;
      }
      const state = job.pausing ? "Pausing" : job.finalizing ? "Finalizing"
        : critical && job.state === "running" ? "Waiting for recorder" : capitalize(job.state);
      const title = state + (job.position ? " #" + job.position : "") + (job.direct ? " · Direct" : "");
      const lines = progress(job, critical);
      const signature = JSON.stringify([title, lines, job.missing_bars, job.coverage, job.error]);
      if (row.progressKey === signature) return;
      row.progressKey = signature;
      const label = element("strong", job.state === "ready" ? "live" : "", title);
      const status = row.cells[2].firstElementChild;
      status.replaceChildren(label, ...lines.map(line => element("span", "sub", line)));
      if (job.missing_bars != null) status.append(element("span", job.missing_bars ? "sub caution" : "sub", counted(job.missing_bars, "missing candle")));
      const coverage = coverageHint(job.coverage);
      if (coverage) status.append(element("span", "sub caution", coverage));
      if (job.error) status.append(element("p", "failed", job.error));
    });
    while (body.rows.length > list.length) body.lastChild.remove();
  }
  function stopQueueTimer() {
    clearTimeout(queueTimer);
    queueTimer = null;
  }
  function leave() {
    sample = null;
    pollFailures = 0;
    stopQueueTimer();
    polling?.abort();
    polling = null;
    refresh.disabled = false;
  }
  async function refreshJobs(force = false) {
    if (!session || view !== "history" || document.hidden) return;
    if (force) leave();
    if (polling) return;
    stopQueueTimer();
    const controller = polling = new AbortController();
    refresh.disabled = true;
    try {
      const data = await request("/history/jobs", "GET", undefined, false, controller.signal);
      if (polling !== controller) return;
      renderQueue(data);
      queueError.textContent = "";
      pollFailures = 0;
      queueTimer = setTimeout(refreshJobs, historyPollDelay(data.jobs, directPending, serverNow()));
    } catch (e) {
      if (polling !== controller) return;
      sample = null;
      const seconds = Math.min(60, 2 ** Math.min(6, ++pollFailures));
      queueError.textContent = "Queue refresh failed. " + e.message + " Retrying in " + seconds + " s.";
      queueTimer = setTimeout(refreshJobs, seconds * 1000);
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
  return {open, reset, sync, leave, getSources, accepts, schemaSelection, buildQuery, downloadName, sourceName, description, setDates, adjustCandleDates, dateMode, configureEnd,
    priorityOptions, conversionOptions, withOptions, supportsCursor, addCursor, jobBody, jobPath, prepared, nextAction, canPrioritize, waitingToRetry};
})();
