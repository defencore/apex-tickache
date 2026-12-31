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
  const dateTrigger = $("#history-date-range");
  const calendar = createHistoryCalendar(from, to, setRange);
  const lastYear = $("#history-last-year");
  const settings = $("#history-settings");
  const resources = $("#history-resources");
  const resourceDialog = $("#history-resource-dialog");
  const resourceForm = $("#history-resource-form");
  const queueJump = $("#history-jump");
  const mib = 1024 ** 2;
  const resourceInputs = {
    scratch_bytes: [$("#history-scratch"), 1024 ** 3],
    raw_cache_limit: [$("#history-raw"), mib],
    download_bytes_per_second: [$("#history-input"), mib],
    output_bps: [$("#history-output"), mib],
    cpu_percent: [$("#history-cpu"), 1],
  };
  let resourceSpec, lastLimits, checkedBytes = 0, loadingResources = false;
  const limitDialog = $("#history-limit-dialog");
  const limitForm = $("#history-limit-form");
  const limitInputs = {
    daily_files: $("#history-limit-daily"), monthly_files: $("#history-limit-monthly"),
    hourly_files: $("#history-limit-hourly"), kline_days: $("#history-limit-kline"),
  };
  const afterId = $("#history-after-id");
  const submit = $("#history-submit");
  const priority = $("#history-priority");
  const conversion = $("#history-conversion");
  const enqueue = $("#history-enqueue");
  const serverOrder = $("#history-order");
  const serverOption = $("#history-server-option");
  const serverSave = $("#history-server-save");
  const seriesPanel = $("#history-series");
  const seriesCancel = $("#history-series-cancel");
  let series;
  const jobs = $("#history-jobs");
  const refresh = $("#history-refresh");
  const queueUpdated = $("#history-updated");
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
    after_download: ["After all downloads", "Store up to 64 files including parts and required neighbors. Convert in time order."],
    parallel: ["While downloading", "Fetch the next file while converting the current file."],
  };

  const saved = createSavedHistory({
    canDelete: () => canManage() && catalog?.server_export_delete === true,
    deleteBlock: () => seriesActive() ? "Wait for the active server export to finish." :
      !lastLimits ? "Waiting for the export queue." : "",
    onDeleted: () => refreshJobs(true),
    selection() {
      if (!dayMode(current)) return;
      const pair = normalize(symbol.value), start = from.valueAsNumber, end = to.valueAsNumber;
      if (pair.length < 2 || !(end > start)) return;
      return {start, end, symbol: pair, exchange: exchange.value, market: market.value,
        feed: feed.value, source: current.source, version: current.schema_version,
        interval: feed.value === "kline" ? candle.value : null};
    },
    apply(item) {
      if (active || submitting) return;
      const option = find(item.exchange, item.market)?.options.find(o => o.feed === item.feed && o.source === item.source);
      if (!option || (item.kline_interval && !option.kline_intervals.includes(item.kline_interval))) {
        return message("This stream is no longer offered. View files to read the saved data.", true);
      }
      exchange.value = item.exchange;
      symbol.value = item.symbol;
      configureMarkets(item.market, item.feed);
      configureChoices(item.source);
      if (item.kline_interval) candle.value = item.kline_interval;
      setRange(item.from_ms, item.to_ms);
      dateTrigger.focus({preventScroll: true});
      search.scrollIntoView({block: "nearest"});
    },
    download: downloadFile, copy: copyRequest,
  });

  function priorityOptions(input, value = "normal") {
    const names = canManage() ? ["low", "normal", "high"] : ["low", "normal"];
    input.replaceChildren(...names.map(name => new Option(capitalize(name), name)));
    input.value = names.includes(value) ? value : "normal";
  }
  function conversionOptions(input, value = "sequential") {
    input.replaceChildren(...Object.keys(modes).map(name => new Option(modes[name][0], name)));
    input.value = value;
  }
  function orderOptions(input, value) {
    const orders = catalog?.server_export_orders;
    const supported = Array.isArray(orders) && orders.includes("newest_first");
    const choices = supported ? ["newest_first", "oldest_first"].filter(key => orders.includes(key)) : ["oldest_first"];
    input.replaceChildren(...choices.map(key => new Option(key === "newest_first" ? "Newest first" : "Oldest first", key)));
    input.value = choices.includes(value) ? value : choices[0];
    input.disabled = choices.length < 2;
    input.title = supported ? "" : "Update the recorder to save the newest parts first.";
  }
  function seriesEndpoint(order) {
    return "/history/series" + (catalog?.server_export_orders?.includes(order) ? "?order=" + order : "");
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
  function capacityWarning() {
    const warning = $("#history-capacity");
    const free = lastLimits && Math.max(0, lastLimits.scratch_bytes - lastLimits.used_bytes);
    const large = lastLimits && checkedBytes > free;
    const full = lastLimits && free < lastLimits.scratch_bytes * 0.1;
    const text = large
      ? "Selected source files total " + bytes(checkedBytes) + ". The queue has " + bytes(free) +
        " left. Output size can differ. Use a direct download or raise the temporary disk limit."
      : full ? "Only " + bytes(free) + " left for queued results and source files. Check Resource limits." : "";
    if (warning.textContent !== text) warning.textContent = text;
    warning.hidden = !text;
  }
  function queueFocus() {
    $("#history-queue-title").focus({preventScroll: true});
    $("#history-queue").scrollIntoView({block: "start"});
  }
  queueJump.onclick = queueFocus;
  function configureOptions() {
    if (dayMode(current)) calendar.sync();
    saved.compare();
    $("#history-options").hidden = current.source === "recorded";
    serverOption.hidden = !supportsSeries(current);
    $("#history-reuse").hidden = catalog?.server_export_reuse !== true;
    $("#history-reuse").textContent = ["trades", "agg_trades", "kline"].includes(current.feed)
      ? "Verified saved parts for this stream can be reused even for partial overlaps."
      : "Verified whole parts saved for this stream can be reused across date ranges.";
    const long = needsServerExport();
    const archive = current.source === "archive";
    const direct = ["samples", "recent"].includes(current.source);
    conversion.parentElement.hidden = !archive || long;
    enqueue.hidden = !canManage() || long;
    submit.hidden = long && direct;
    submit.classList.toggle("primary", !long);
    serverSave.classList.toggle("primary", long);
    $("#history-direct").hidden = !direct || long;
    if (long) {
      const count = archive ? counted(periods(current, from.valueAsNumber, to.valueAsNumber), "archive period")
        : counted(Math.ceil((to.valueAsNumber - from.valueAsNumber) / day), "day");
      $("#history-mode").textContent = count + " · Choose a priority and click Save on server to split this range automatically." +
        (archive ? " Checking exchange availability is optional." : "");
    } else {
      const staged = conversion.value === "after_download" && catalog?.server_export_orders?.includes("newest_first");
      $("#history-mode").textContent = archive ? (staged ? "Fetch newest first. " : "") + modes[conversion.value][1]
        : "Priority applies to waiting exports. Running jobs continue.";
    }
    updateEnqueue();
  }
  conversion.onchange = configureOptions;
  function dayMode(option) {
    return option?.source === "archive" || (option?.source === "samples" && option.feed === "kline");
  }
  function supportsSeries(option) {
    return catalog?.server_export === true && canManage() && dayMode(option);
  }
  function needsServerExport() {
    if (!supportsSeries(current)) return false;
    const start = from.valueAsNumber, end = to.valueAsNumber;
    return current.source === "archive"
      ? periods(current, start, end) > current.max_files
      : end - start > current.max_days * day;
  }
  function seriesActive() {
    return series?.state === "running" || series?.state === "cancelling";
  }

  // History and the API guide share the server's exact capability matrix.
  function sameLimits(a, b) {
    return Object.keys(limitInputs).every(key => a?.[key] === b?.[key]);
  }
  function supportsLimits(data) {
    return [data?.range_limits, data?.range_maxima, data?.range_defaults].every(values =>
      values && Object.keys(limitInputs).every(key => Number.isSafeInteger(values[key]) && values[key] > 0));
  }
  function applySources(data) {
    if (!Array.isArray(data?.sources) || !data.sources.every(s => Array.isArray(s.options))) {
      throw new Error("Update the server to load history sources.");
    }
    const changed = !sameLimits(catalog?.range_limits, data.range_limits) || catalog?.server_export !== data.server_export ||
      catalog?.server_export_reuse !== data.server_export_reuse;
    const order = catalog?.server_export_orders ? serverOrder.value : undefined;
    catalog = data;
    orderOptions(serverOrder, order);
    settings.disabled = !canManage() || !supportsLimits(data);
    if (changed && !search.hidden) {
      // Keep the selected pair, source, UTC inputs and scheduling options.
      configureChoices(provider.value);
      clearResults();
    }
    return catalog;
  }
  async function getSources(reload = false) {
    if (catalog && !reload) return catalog;
    if (loading) return loading;
    const owner = session;
    loading = request("/history/sources").then(data => {
      if (session !== owner) throw new Error("Disconnected.");
      return applySources(data);
    }).finally(() => {
      if (owner === session) loading = null;
    });
    return loading;
  }

  // The server counts touched archive periods. A UTC year may span an
  // additional daily or monthly file when the venue has a non-UTC cutoff.
  function fillLimits(values) {
    for (const [key, input] of Object.entries(limitInputs)) {
      input.valueAsNumber = values[key];
    }
  }
  function yearLimits() {
    const max = catalog.range_maxima;
    limitInputs.daily_files.valueAsNumber = Math.min(367, max.daily_files);
    limitInputs.monthly_files.valueAsNumber = Math.min(13, max.monthly_files);
    limitInputs.kline_days.valueAsNumber = Math.min(366, max.kline_days);
  }
  async function editLimits(year = false) {
    if (settings.disabled || !canManage()) return;
    const owner = session;
    settings.disabled = true;
    try {
      const data = await getSources(true);
      if (session !== owner || view !== "history" || !canManage() || !supportsLimits(data)) return;
      for (const [key, input] of Object.entries(limitInputs)) {
        input.max = data.range_maxima[key];
        const label = input.labels[0];
        const range = label.querySelector(".sub") || label.appendChild(element("span", "sub"));
        range.textContent = " (1–" + input.max + ")";
      }
      fillLimits(data.range_limits);
      if (year) yearLimits();
      limitDialog.showModal();
    } catch (e) {
      if (owner === session) showNotice(e.message);
    } finally {
      if (owner === session) settings.disabled = !canManage() || !supportsLimits(catalog);
    }
  }
  function setResourcesBusy(busy) {
    for (const input of resourceForm.elements) input.disabled = busy;
    $("#history-resource-save").textContent = busy ? "Saving…" : "Save limits";
  }
  function fillResources(values) {
    for (const [key, [input, scale]] of Object.entries(resourceInputs)) {
      input.min = resourceSpec.resource_minima[key] / scale;
      input.max = resourceSpec.resource_maxima[key] / scale;
      input.valueAsNumber = values[key] / scale;
    }
    updateResourceBounds();
  }
  function updateResourceBounds() {
    const [cache, unit] = resourceInputs.raw_cache_limit;
    const disk = $("#history-scratch").valueAsNumber * 1024 ** 3;
    const max = Math.min(resourceSpec.resource_maxima.raw_cache_limit, Math.floor(disk / 4));
    if (Number.isFinite(max) && max >= 0) cache.max = max / unit;
    $("#history-resource-bounds").textContent = "CPU " + $("#history-cpu").min + "–" + $("#history-cpu").max +
      "% · Cache up to " + number(Number(cache.max)) + " MiB for this disk budget.";
  }
  $("#history-scratch").oninput = updateResourceBounds;
  $("#history-resource-defaults").onclick = () => fillResources(resourceSpec.resource_defaults);
  function updateDiskUsage(limits) {
    const text = bytes(limits.used_bytes) + " of " + bytes(limits.scratch_bytes) + " currently in use.";
    if ($("#history-disk-usage").textContent !== text) $("#history-disk-usage").textContent = text;
  }
  resources.onclick = async () => {
    if (!canManage() || resources.disabled || loadingResources) return;
    const owner = session;
    loadingResources = resources.disabled = true;
    try {
      const data = await request("/history/jobs");
      if (session !== owner || view !== "history" || !canManage() || resourceDialog.open) return;
      if (!data.resource_limits) throw new Error("Update the server to edit resource limits.");
      resourceSpec = data;
      fillResources(data.resource_limits);
      updateDiskUsage(data.limits);
      resourceDialog.showModal();
    } catch (e) {
      if (owner === session) showNotice(e.message);
    } finally {
      if (owner === session) {
        loadingResources = false;
        resources.disabled = !canManage();
      }
    }
  };
  resourceDialog.oncancel = event => {
    if ($("#history-resource-save").disabled) event.preventDefault();
  };
  resourceForm.onsubmit = async event => {
    event.preventDefault();
    if (!canManage() || $("#history-resource-save").disabled || !resourceForm.reportValidity()) return;
    const owner = session;
    const body = {};
    for (const [key, [input, scale]] of Object.entries(resourceInputs)) {
      body[key] = Math.round(input.valueAsNumber * scale);
    }
    setResourcesBusy(true);
    try {
      const data = await request("/history/resources", "POST", body);
      if (owner !== session) return;
      if (!Object.keys(body).every(key => data.resource_limits?.[key] === body[key])) {
        throw new Error("Could not verify the limits. Reopen Resource limits to check the saved settings.");
      }
      dismiss(resourceDialog);
      showNotice("Resource limits saved.");
      refreshJobs(true);
    } catch (e) {
      if (owner === session) error(resourceForm, e.message);
    } finally {
      if (owner === session) setResourcesBusy(false);
    }
  };

  settings.onclick = () => editLimits();
  $("#history-limit-year").onclick = yearLimits;
  $("#history-limit-defaults").onclick = () => fillLimits(catalog.range_defaults);
  function savingLimits(busy) {
    for (const control of limitForm.elements) control.disabled = busy;
    $("#history-limit-save").textContent = busy ? "Saving…" : "Save limits";
  }
  limitDialog.oncancel = event => {
    if ($("#history-limit-save").disabled) event.preventDefault();
  };
  limitForm.onsubmit = async event => {
    event.preventDefault();
    if (!canManage() || $("#history-limit-save").disabled || !limitForm.reportValidity()) return;
    const owner = session;
    const limits = Object.fromEntries(Object.entries(limitInputs).map(([key, input]) => [key, input.valueAsNumber]));
    savingLimits(true);
    try {
      const data = await request("/history/limits", "POST", limits);
      if (owner !== session) return;
      if (!supportsLimits(data) || !sameLimits(data.range_limits, limits)) throw new Error("The server did not confirm the new limits.");
      applySources(data);
      dismiss(limitDialog);
      showNotice("History limits saved.");
    } catch (e) {
      if (owner === session) error(limitForm, e.message);
    } finally {
      if (owner === session) savingLimits(false);
    }
  };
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
        " per direct download or queue job. Exchange limits can shorten the available range.", option.note, merge].filter(Boolean).join(" ");
    }
    const hours = (option.recent_limits?.max_request_ms ?? day) / hour;
    const limit = option.source === "archive"
      ? "Up to " + counted(option.max_files, option.period) + " per direct download or queue job."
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
    // The API explorer still suggests a single native exchange period.
    const wholeDays = start === from && dayMode(option);
    if (option.source === "archive") {
      const offset = wholeDays ? 0 : option.utc_offset_minutes * 60000;
      if (option.period === "month") {
        const local = new Date(now + offset);
        const y = local.getUTCFullYear(), m = local.getUTCMonth();
        start.valueAsNumber = Date.UTC(y, m - 1, 1) - offset;
        end.valueAsNumber = Date.UTC(y, m, 1) - offset;
      } else {
        start.valueAsNumber = (Math.floor((now + offset) / day) - 4) * day - offset;
        end.valueAsNumber = start.valueAsNumber + (!wholeDays && option.period === "hour" ? hour : day);
      }
    } else if (wholeDays) {
      end.valueAsNumber = now - now % day;
      start.valueAsNumber = end.valueAsNumber - day;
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
    if (wholeDays || option.feed === "kline" || option.source === "recorded") {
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
  function periods(option, start, end) {
    const bucket = ms => {
      const t = ms + option.utc_offset_minutes * 60000;
      if (option.period !== "month") return Math.floor(t / (option.period === "hour" ? hour : day));
      const date = new Date(t);
      return date.getUTCFullYear() * 12 + date.getUTCMonth();
    };
    return bucket(end - 1) - bucket(start) + 1;
  }
  // Use the venue's calendar, including partial first periods and short months.
  // Keep each probe within the normal 31-file timeout budget and server limit.
  function archiveCheckEnd(option, start, end) {
    const size = Math.min(31, option.max_files);
    const offset = option.utc_offset_minutes * 60000;
    const local = start + offset;
    const span = option.period === "hour" ? hour : day;
    const date = new Date(local);
    const boundary = option.period === "month"
      ? Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + size, 1)
      : (Math.floor(local / span) + size) * span;
    if (!(boundary - offset > start)) throw new Error("Invalid archive calendar or range limit.");
    return Math.min(end, boundary - offset);
  }
  function previousYear(option) {
    const year = new Date(serverNow()).getUTCFullYear();
    const start = Date.UTC(year - 1, 0, 1), end = Date.UTC(year, 0, 1);
    const fits = option.source === "archive"
      ? periods(option, start, end) <= option.max_files
      : end - start <= option.max_days * day;
    return {start, end, fits};
  }
  function setRange(start, end) {
    from.valueAsNumber = start;
    to.valueAsNumber = end;
    delete from.dataset.suggested;
    delete to.dataset.suggested;
    afterId.value = "";
    clearResults();
  }
  lastYear.onclick = () => {
    const {start, end, fits} = previousYear(current);
    setRange(start, end);
    if (!fits && current.period !== "hour") editLimits(true);
  };
  function limitHint(key, needed) {
    if (catalog?.server_export && canManage()) return " Use Save on server in History to split longer ranges automatically.";
    return !settings.disabled && needed <= catalog.range_maxima[key]
      ? " You can raise it in Range limits."
      : " Split longer ranges across requests.";
  }
  function buildQuery(exchange, market, option, pair, from_ms, end, interval, serverExport = false) {
    if (serverExport && !supportsSeries(option)) throw new Error("Server export is unavailable for this source.");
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
      const count = periods(option, from_ms, to_ms);
      if (!serverExport && count > option.max_files) {
        const key = {day: "daily_files", hour: "hourly_files", month: "monthly_files"}[option.period];
        throw new Error("This range covers " + counted(count, "archive period") + " on the exchange calendar. " +
          "The limit is " + option.max_files + "." + limitHint(key, count));
      }
    } else if (option.feed === "kline") {
      if (!option.kline_intervals.includes(interval)) throw new Error("Select a supported candle interval.");
      if (!serverExport && to_ms - from_ms > option.max_days * day) throw new Error("Select at most " + counted(option.max_days, "day") +
        " per Kline request." + limitHint("kline_days", (to_ms - from_ms) / day));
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
    saved.actionState(!!active || !!submitting);
    const unavailable = current?.source === "archive" && !results.hidden && !selection;
    const busy = $("#history-fields").disabled || !!submitting;
    enqueue.disabled = busy || enqueue.hidden || unavailable;
    // A failed exchange probe does not rule out an already saved part.
    serverSave.disabled = busy || !lastLimits || seriesActive() || !supportsSeries(current);
    serverSave.title = seriesActive() ? "A server export is already active. See the export queue." : "";
  }
  function clearResults() {
    selectionRevision++;
    selection = null;
    checkedBytes = 0;
    capacityWarning();
    results.hidden = true;
    if (current) configureOptions();
    $("#history-files").replaceChildren();
    if (!active) message("");
  }
  function setBusy(controller, checking = false) {
    active = controller;
    dateTrigger.disabled = !!active;
    lastYear.disabled = !!active;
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
    const days = dayMode(option);
    $("#history-time-fields").hidden = days;
    $("#history-day-fields").hidden = !days;
    from.disabled = to.disabled = days;
    const keepRange = days && dayMode(current) && !from.dataset.suggested &&
      from.valueAsNumber % day === 0 && to.valueAsNumber % day === 0;
    const preferred = current ? candle.value || current.recording?.kline_interval : source()?.kline_interval;
    configureCandles(candle, option.kline_intervals, preferred);
    const recorded = option.source === "recorded";
    if (recorded && current?.source === "recorded" && feed.value === "kline") {
      if (option.recording && dateMode(current) !== dateMode(option)) adjustCandleDates(option, from, to, candle.value);
    } else if (!keepRange && (resetDates || !current || dateMode(current) !== dateMode(option))) setDates(option, from, to, candle.value);
    else if (option.feed === "kline" && preferred !== candle.value) adjustCandleDates(option, from, to, candle.value);
    current = option;
    const annual = option.source === "archive" ? option.period !== "hour" || supportsSeries(option) : option.feed === "kline" && !recorded;
    lastYear.hidden = !annual || ((!canManage() || !supportsLimits(catalog)) && !previousYear(option).fits);
    const direct = ["samples", "recent"].includes(option.source);
    submit.textContent = direct ? "Download NDJSON.gz" : recorded ? "Find recordings" : "Check availability";
    submit.disabled = !!active || (recorded && !option.recording);
    configureOptions();
    $("#history-resume").hidden = !supportsCursor(exchange.value, option);
    if ($("#history-resume").hidden) afterId.value = "";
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
      settings.disabled = !canManage() || !supportsLimits(catalog);
      resources.disabled = true;
      if (!canManage()) {
        dismiss(limitDialog);
        dismiss(resourceDialog);
      }
      if (current) configureSource();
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
  candle.onchange = () => {
    adjustCandleDates(current, from, to, candle.value);
    clearResults();
  };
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
    if (!search.hidden) return saved.open(catalog?.server_export_inventory);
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
      saved.open(catalog.server_export_inventory);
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
  function query(serverExport = false) {
    const params = buildQuery(exchange.value, market.value, current, symbol.value, from.valueAsNumber, to, candle.value, serverExport);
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
      (!request || window.showSaveFilePicker ? "" : " Use curl for exports over " + bytes(fallbackLimit) + " in this browser.");
    $("#history-info").classList.toggle("caution", warn);
    $("#history-files").replaceChildren(...(content ? [content] : []));
    $("#history-files").hidden = !content;
    selection = request;
    copy.parentElement.hidden = !selection;
    copy.disabled = !selection;
    privacy();
    results.hidden = false;
  }
  function checkArchiveRange(params) {
    const option = current;
    const start = Number(params.get("from_ms")), end = Number(params.get("to_ms"));
    const total = periods(option, start, end);
    let cursor = start, checked = 0, available = 0, neighbors = 0;
    const issues = [];
    function inspect(file, neighbor) {
      const large = file.bytes > catalog.max_archive_bytes;
      if (!large && file.status === "available") {
        if (!neighbor) available++;
        return;
      }
      if (neighbor) neighbors++;
      if (issues.length < 24) issues.push([file.date + (neighbor ? " (required neighbor)" : ""),
        stamp(file.start_ms) + " – " + stamp(file.end_ms), large ? "Over size limit" : capitalize(file.status)]);
    }
    // Bound both background traffic and memory for multi-year hourly ranges.
    async function batch(signal) {
      for (let page = 0; page < 40 && cursor < end; page++) {
        const next = archiveCheckEnd(option, cursor, end);
        const piece = new URLSearchParams(params);
        piece.set("from_ms", cursor);
        piece.set("to_ms", next);
        message("Checking exchange archives… " + number(checked) + " of " + counted(total, "period") + " checked.");
        const data = await request("/history/archives?" + piece, "GET", undefined, false, signal);
        signal.throwIfAborted();
        if (data.archives?.length !== periods(option, cursor, next)) throw new Error("Incomplete archive calendar.");
        for (const file of data.archives) inspect(file, false);
        for (const file of data.required_neighbors ?? []) {
          // Internal OKX neighbors are counted in their own nominal pages.
          if (file.end_ms <= start || file.start_ms >= end) inspect(file, true);
        }
        checked += data.archives.length;
        cursor = next;
      }
      const count = checked - available + neighbors;
      const content = element("div", "");
      if (cursor < end) content.append(button("Continue checking", () => runCheck(batch)));
      if (issues.length) content.append(table(["File date", "Coverage (UTC)", "Exchange status"], issues));
      render(number(checked) + " of " + counted(total, "period") + " checked · " + number(available) + " available on the exchange" +
        (neighbors ? " · " + counted(neighbors, "required neighbor") + " unresolved" : ""),
        (count > issues.length ? "Showing the first " + issues.length + " of " + number(count) + " issues. " : "") +
        "This check only queries the exchange. " + (catalog.server_export_reuse === true
          ? "Save on server can reuse verified saved data without a full check."
          : "Choose Save on server to export this range in parts."),
        count > 0, content.childElementCount ? content : null, null);
    }
    return runCheck(batch);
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
    checkedBytes = allFiles.reduce((total, file) => total + (file.bytes ?? 0), 0);
    capacityWarning();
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

  async function runCheck(check) {
    if (active) return;
    const controller = new AbortController();
    setBusy(controller, true);
    try {
      await check(controller.signal);
      message("");
    } catch (e) {
      if (active === controller) message(controller.signal.aborted ? "Check cancelled." : e.message, !controller.signal.aborted);
    } finally {
      if (active === controller) setBusy(null);
    }
  }
  search.onsubmit = async event => {
    event.preventDefault();
    if (active) return;
    clearResults();
    const long = needsServerExport();
    let params;
    try {
      params = query(long);
      symbol.value = normalize(symbol.value);
    } catch (e) { return message(e.message, true); }
    if (long) {
      if (current.source === "archive") return checkArchiveRange(params);
      return message("Choose Save on server to export the full candle range.");
    }
    if (current.source === "recent" || current.source === "samples") return downloadFile(downloadRequest(params));
    const s = current.recording;
    if (!s && current.source === "recorded") return message("Choose a recorded pair.", true);
    return runCheck(async signal => {
      message(s ? "Checking closed recordings…" : "Checking exchange archives… Large ranges can take several minutes.");
      const path = s ? streamPath(s) + "/snapshots" : "/history/archives";
      const totals = s && session.cacheVersion ? "&limit=1&summary=true" : "";
      const data = await request(path + "?" + params + totals, "GET", undefined, false, signal);
      signal.throwIfAborted();
      if (s) renderRecording(data, params, s);
      else renderArchives(data, params);
    });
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
  function transferRate(rate, remaining, label = "ETA") {
    if (!(rate > 0)) return "";
    let text = " · " + bytes(rate) + "/s";
    if (remaining > 0) {
      const seconds = Math.ceil(remaining / rate);
      text += " · " + label + " " + (seconds < 60 ? seconds + "s" : seconds < 3600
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
  function seriesPath(item) {
    if (typeof item.id !== "string" || !/^[a-zA-Z0-9_-]+$/.test(item.id)) throw new Error("Unexpected server export ID.");
    return "/history/series/" + item.id;
  }
  function prepared(job) {
    const filename = /^[a-zA-Z0-9][a-zA-Z0-9_.-]*\.ndjson\.gz$/.test(job.filename)
      ? job.filename : "history-" + job.id + ".ndjson.gz";
    return {method: "GET", path: jobPath(job) + "/download", filename};
  }
  async function submitExport(onServer) {
    if (submitting || !canManage() || current.source === "recorded" || !search.reportValidity()) return;
    if (onServer && serverSave.disabled) return;
    const owner = session;
    submitting = true;
    updateEnqueue();
    try {
      const body = jobBody(withOptions(query(onServer), priority.value, onServer ? "sequential" : conversion.value));
      const job = await request(onServer ? seriesEndpoint(serverOrder.value) : "/history/jobs", "POST", body);
      if (session === owner) {
        if (onServer) renderSeries(job);
        queueFocus();
        showNotice(onServer ? body.symbol + " server export · " + capitalize(job.state) : job.reused
          ? body.symbol + " export already exists · " + capitalize(job.state)
          : body.symbol + " added to the export queue.");
      }
    } catch (e) {
      if (session === owner) showNotice(e.message);
    } finally {
      if (session === owner) {
        submitting = false;
        updateEnqueue();
        refreshJobs(true);
      }
    }
  }
  enqueue.onclick = () => submitExport(false);
  serverSave.onclick = () => submitExport(true);
  seriesCancel.onclick = () => {
    if (series?.state !== "running" || !canManage()) return;
    change("Cancel " + series.symbol + " server export?",
      "Completed parts stay on the server. Save the same range again to resume.", "Cancel export",
      seriesPath(series), "DELETE", undefined, null, () => refreshJobs(true));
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
  function jobStage(job, critical, serverPart) {
    if (job.pausing) return "Pausing";
    if (job.finalizing) return "Finalizing";
    if (job.waiting_for_reader) return serverPart ? "Saving on server" : "Waiting for client";
    if (job.state === "queued") return job.position === 1 ? "Up next · #1"
      : job.position ? "Waiting · #" + job.position : "Waiting";
    if (job.state !== "running") return capitalize(job.state);
    if (critical) return "Waiting for recorder";
    const activity = job.activity;
    if (activity?.checks_total) return "Checking availability";
    const stages = [];
    for (const name of ["downloading", "converting", "scanning", "reusing"]) {
      if (activity?.[name]) stages.push(capitalize(name) + " " + activity[name].date);
    }
    if (stages.length) return stages.join(" · ");
    if (job.source !== "archive") return "Fetching " + feedName(job.feed).toLowerCase();
    return job.downloaded || job.converted || job.downloaded_bytes ? "Processing archives" : "Preparing export";
  }
  function fileProgress(job) {
    if (job.source !== "archive" || !job.files_total) return;
    const a = job.activity;
    if (a?.checks_total) return [a.checks_done, a.checks_total, "checked"];
    if (job.state === "running" && job.conversion === "after_download" &&
        !job.converted && job.downloaded < job.files_total) {
      return [job.downloaded, job.files_total, "loaded"];
    }
    return [job.converted, job.files_total, "processed"];
  }
  function progress(job, critical, serverPart) {
    const info = [];
    const receiving = job.state === "running" && !critical;
    const activity = job.activity;
    const files = fileProgress(job);
    if (files && job.state !== "ready") {
      const [done, total, phase] = files;
      info.push(number(done) + " of " + counted(total, "file") + " " + phase +
        " · " + number(Math.max(0, total - done)) + " left");
    }
    if (activity?.checking?.length) info.push(activity.checking.map(file => file.date).join(", "));
    if (job.state === "running") {
      const speed = receiving ? rates(job) : {};
      if (job.source === "archive" && !activity?.checks_total) {
        const input = job.downloaded_bytes + (job.cached_bytes || 0);
        const total = job.reused_files ? null : job.input_bytes_total;
        const amount = bytes(input) + (total >= input && total > 0 ? " of " + bytes(total) : "");
        if (input || total) {
          const loaded = job.cached_bytes ? " loaded" : " downloaded";
          info.push(counted(job.downloaded, "file") + loaded + " · " + amount + transferRate(speed.input, total - input, "Input ETA"));
        }
      } else if (job.downloaded_bytes) {
        info.push("Input " + bytes(job.downloaded_bytes) + transferRate(speed.input));
      }
      if (job.rows || job.bytes) info.push(counted(job.rows, "row") + " · " + bytes(job.bytes) + " output" +
        (speed.rows > 0 ? " · " + counted(Math.round(speed.rows), "row") + "/s" : ""));
    } else if (job.bytes && job.state !== "ready") {
      info.push(bytes(job.bytes) + " output");
    }
    if (job.waiting_for_reader && !serverPart) info.push("Waiting for the client to read more data. Other jobs can run.");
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
    if (job.error_status === 507) info.push("Check temporary disk space and Resource limits before retrying.");
    if (job.error_status != null) info.push("HTTP " + job.error_status);
    if (waitingToRetry(job)) info.push("Retry after " + preciseStamp(job.retry_at_ms) + " UTC");
    if (job.expires_ms) info.push("Expires " + clock(job.expires_ms));
    return info;
  }
  function jobCells(job, serverPart) {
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
    const schedule = element("div", "", serverPart ? capitalize(job.priority) : jobPriority(job),
      element("span", "sub", mode + " · Schema v" + job.schema_version),
      element("span", "sub", serverPart ? "Server export part" : job.direct ? "Direct download" : "Temporary export"));
    return [name, schedule, element("div"), serverPart ? "—" : jobActions(job)];
  }
  const columns = ["Export", "Priority & conversion", "Progress", "Actions"];
  function setText(id, text) {
    const node = $(id);
    if (node.textContent !== text) node.textContent = text;
  }
  function renderSeries(item) {
    series = item;
    updateEnqueue();
    seriesPanel.hidden = !series;
    seriesCancel.hidden = !canManage() || series?.state !== "running";
    if (!series) return;
    const title = $("#history-series-title");
    title.className = series.state === "failed" ? "failed" : series.state === "ready" ? "live" : "";
    setText("#history-series-title", ["Server export", capitalize(series.state), exchangeName(series.exchange),
      marketName(series.exchange, series.market), series.symbol, feedName(series.feed), series.kline_interval].filter(Boolean).join(" · "));
    const bar = $("#history-series-progress");
    bar.max = series.to_ms - series.from_ms;
    const newest = series.order === "newest_first";
    bar.value = newest ? series.to_ms - series.next_ms : series.next_ms - series.from_ms;
    setText("#history-series-range", stamp(series.from_ms) + " – " + stamp(series.to_ms) + " UTC · " +
      (newest ? "Newest first" : "Oldest first"));
    const detail = [counted(series.parts, "part") + " saved", counted(series.rows, "row"), bytes(series.bytes)];
    if (series.reused_parts) detail.push("Reused " + counted(series.reused_parts, "part") +
      " (" + counted(series.reused_rows, "row") + ", " + bytes(series.reused_bytes) + ")");
    if (series.schema_version) detail.push("Schema v" + series.schema_version);
    if (series.missing_bars) detail.push(counted(series.missing_bars, "missing candle"));
    if (waitingToRetry(series)) detail.push("Retry after " + preciseStamp(series.retry_at_ms) + " UTC");
    const start = series.part_from_ms ?? series.next_ms;
    if (seriesActive() && series.part_to_ms > start && (series.job_id || !series.parts)) {
      detail.push("Current part " + stamp(start) + " – " + stamp(series.part_to_ms) + " UTC");
    } else if (series.state === "failed" || series.state === "cancelled") {
      detail.push("Save the same range to resume " + (newest ? "before " : "at ") + stamp(series.next_ms) + " UTC.");
    }
    setText("#history-series-detail", detail.join(" · "));
    setText("#history-series-directory", series.directory ? "In the server data directory · " + series.directory +
      (series.key && series.parts ? " · API → Saved part metadata · Start at " + (newest ? series.next_ms : series.from_ms) : "") : "");
    setText("#history-series-error", series.error || "");
  }
  function renderQueue({jobs: list, limits, resource_limits, server_export}) {
    lastLimits = limits;
    renderSeries(server_export);
    saved.observe(server_export);
    setText("#history-server-budget", "Only temporary inputs count toward the shared " + bytes(limits.scratch_bytes) + " limit.");
    resources.disabled = loadingResources || !canManage() || !resource_limits;
    const access = $("#history-access");
    const notice = !canManage() ? "Read-only access. Connect with an admin token to change limits."
      : !resource_limits ? "Update the server to edit resource limits." : "";
    access.hidden = !notice;
    if (access.textContent !== notice) access.textContent = notice;
    if (resourceDialog.open) updateDiskUsage(limits);
    capacityWarning();
    const running = list.filter(job => job.state === "running").length;
    const waiting = list.filter(job => job.state === "queued").length;
    const paused = list.filter(job => job.state === "paused").length;
    const load = limits.pressure ?? (limits.throttled ? "high" : "normal");
    const critical = load === "critical";
    const rate = limits.effective_download_bps ?? (limits.throttled ? Math.max(1, Math.floor(limits.download_bytes_per_second / 4)) : limits.download_bytes_per_second);
    const cpu = limits.effective_cpu_percent ?? (limits.throttled ? Math.min(10, limits.cpu_percent) : limits.cpu_percent);
    if (!running || critical) sample = null;
    const failed = list.filter(job => job.state === "failed").length;
    const ready = list.filter(job => job.state === "ready").length;
    const counts = [running + " running", waiting + " waiting", seriesActive() && "server export " + series.state,
      paused && paused + " paused", ready && ready + " ready", failed && failed + " failed"].filter(Boolean).join(" · ");
    const summary = [
      bytes(limits.used_bytes) + " of " + bytes(limits.scratch_bytes) + " temporary disk",
      limits.pending_removals ? counted(limits.pending_removals, "output") + " awaiting cleanup" : "",
      bytes(rate) + "/s input limit",
      limits.output_bps == null ? "" : bytes(limits.output_bps) + "/s output limit",
      cpu + "% CPU target (one core)",
    ].filter(Boolean).join(" · ");
    setText("#history-jump", "Export queue · " + counts);
    setText("#history-counts", counts);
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
    setText("#history-retention", "Up to " + limits.max_waiting + " waiting or paused jobs. Sources and temporary results share the disk limit. Temporary results last up to " +
      number(limits.ttl_ms / 60000) + " min. Direct downloads leave the queue when finished.");
    $("#history-queue-privacy").hidden = !list.some(job => job.state === "ready");
    if (!list.length) return jobs.replaceChildren();
    if (!jobs.firstChild) jobs.append(table(columns, []));
    const body = jobs.querySelector("tbody");
    list.forEach((job, index) => {
      // Preserve focus on action buttons while the counters change.
      const serverPart = job.id === series?.job_id;
      const key = [job.id, job.state, job.priority, job.pausing, job.finalizing, job.retry_at_ms, waitingToRetry(job), serverPart].join("/");
      let row = body.rows[index];
      if (row?.jobKey !== key) {
        const next = tableRow(columns, jobCells(job, serverPart));
        next.jobKey = key;
        if (row) row.replaceWith(next);
        else body.append(next);
        row = next;
      }
      const title = jobStage(job, critical, serverPart);
      const lines = progress(job, critical, serverPart);
      const signature = JSON.stringify([title, lines, job.missing_bars, job.coverage, job.error]);
      if (row.progressKey === signature) return;
      row.progressKey = signature;
      row.dataset.state = job.state;
      const label = element("strong", job.state === "ready" ? "live" : job.state === "failed" ? "failed" : "", title);
      const status = row.cells[2].firstElementChild;
      status.replaceChildren(label);
      const files = fileProgress(job);
      if (files && (job.state === "running" || (files[0] && job.state !== "ready"))) {
        const bar = element("progress");
        bar.max = files[1];
        bar.value = files[0];
        bar.setAttribute("aria-label", job.symbol + " files " + files[2]);
        status.append(bar);
      }
      status.append(...lines.map(line => element("span", "sub", line)));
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
  function stopPolling() {
    sample = null;
    pollFailures = 0;
    stopQueueTimer();
    polling?.abort();
    polling = null;
    refresh.disabled = false;
  }
  function leave() {
    calendar.close();
    saved.closeQuality();
    stopPolling();
  }
  async function refreshJobs(force = false) {
    if (!session || view !== "history" || document.hidden) return;
    if (force) stopPolling();
    if (polling) return;
    stopQueueTimer();
    const controller = polling = new AbortController();
    refresh.disabled = true;
    try {
      const data = await request("/history/jobs", "GET", undefined, false, controller.signal);
      if (polling !== controller) return;
      renderQueue(data);
      queueUpdated.textContent = "Queue updated " + clock(data.server_ms ?? serverNow());
      queueUpdated.classList.remove("caution");
      queueError.textContent = "";
      pollFailures = 0;
      // A different administrator may have saved new limits. Reuse the
      // queue poll and only fetch the full source catalog on a change.
      if (catalog && !loading && data.range_limits && !sameLimits(data.range_limits, catalog.range_limits) &&
          !active && !limitDialog.open) {
        const owner = session;
        getSources(true).catch(e => {
          if (session === owner && view === "history" && !queueError.textContent) {
            queueError.textContent = "Range limits could not be refreshed. " + e.message;
          }
        });
      }
      queueTimer = setTimeout(refreshJobs, historyPollDelay(data.jobs, directPending || seriesActive(), serverNow()));
    } catch (e) {
      if (polling !== controller) return;
      sample = null;
      queueUpdated.classList.add("caution");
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
  document.addEventListener("visibilitychange", () => document.hidden ? stopPolling() : refreshJobs());
  window.addEventListener("online", () => refreshJobs(true));
  window.addEventListener("pageshow", event => { if (event.persisted) refreshJobs(true); });

  function reset() {
    leave();
    saved.reset();
    role = null;
    lastYear.hidden = true;
    settings.disabled = resources.disabled = true;
    loadingResources = false;
    resourceSpec = lastLimits = null;
    series = null;
    serverOption.hidden = seriesPanel.hidden = seriesCancel.hidden = true;
    dismiss(resourceDialog);
    setResourcesBusy(false);
    $("#history-counts").textContent = "";
    queueUpdated.textContent = "";
    queueUpdated.classList.remove("caution");
    queueJump.textContent = "Export queue";
    $("#history-access").hidden = true;
    dismiss(limitDialog);
    savingLimits(false);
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
    supportsSeries, seriesPath, archiveCheckEnd, orderOptions, seriesEndpoint,
    priorityOptions, conversionOptions, withOptions, supportsCursor, addCursor, jobBody, jobPath, prepared, nextAction, canPrioritize, waitingToRetry};
})();
