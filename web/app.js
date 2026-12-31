"use strict";

const $ = (selector) => document.querySelector(selector);
const all = (selector) => document.querySelectorAll(selector);
const local = "http://127.0.0.1:8787";
const pagesHost = "apex.tickache.defencore.com";
const api = "/api/v1";
const fallbackLimit = 128 * 1024 * 1024;
function element(tag, className, ...content) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  node.append(...content);
  return node;
}
function button(label, click, style = "") {
  const node = element("button", style, label);
  node.type = "button";
  node.onclick = click;
  return node;
}
function tableRow(columns, row) {
  return element("tr", "", ...row.map((value, index) => {
    const cell = element("td", "", value);
    cell.dataset.label = columns[index];
    return cell;
  }));
}
function table(columns, rows, responsive = true) {
  const head = element("tr", "", ...columns.map(text => element("th", "", text)));
  const body = element("tbody");
  for (const row of rows) body.append(tableRow(columns, row));
  return element("div", "scroll", element("table", responsive ? "responsive" : "", element("thead", "", head), body));
}
function empty(title, description) {
  return element("div", "empty", element("h3", "", title), element("p", "", description));
}
const number = value => value == null ? "—" : value.toLocaleString("en-US");
const counted = (value, name) => number(value) + " " + name + (value === 1 ? "" : "s");
const percent = value => value == null ? "—" : value.toFixed(1) + "%";
const latency = value => value == null ? "—" : value.toFixed(3) + " ms";
const milliseconds = value => value == null ? "—" : number(value) + " ms";
const stamp = value => new Date(value).toISOString().slice(0, 16).replace("T", " ");
const preciseStamp = value => value == null ? "—" : new Date(value).toISOString().slice(0, 23).replace("T", " ");
const clock = value => new Date(value).toISOString().slice(11, 19) + " UTC";
const capitalize = str => str.charAt(0).toUpperCase() + str.slice(1);
const exchanges = new Map([
  ["binance", {name: "Binance", futures: "USD-M Futures"}],
  ["bingx", {name: "BingX", futures: "USDT perpetuals"}],
  ["bitget", {name: "Bitget", futures: "USDT perpetuals"}],
  ["bybit", {name: "Bybit", futures: "Linear perpetuals"}],
  ["gate", {name: "Gate.io", futures: "USDT perpetuals"}],
  ["htx", {name: "HTX", futures: "USDT perpetuals"}],
  ["hyperliquid", {name: "Hyperliquid", futures: "Perpetuals"}],
  ["kucoin", {name: "KuCoin", futures: "USDT perpetuals"}],
  ["mexc", {name: "MEXC", futures: "USDT perpetuals"}],
  ["okx", {name: "OKX", futures: "Perpetual swaps"}],
]);
const exchangeName = exchange => exchanges.get(exchange)?.name ?? capitalize(exchange);
const marketName = (exchange, market) => market === "futures" ? exchanges.get(exchange)?.futures ?? "Futures" : capitalize(market);
function feedName(feed) {
  if (feed === "agg_trades") return "Aggregate trades";
  if (feed === "order_book_l2") return "Order book L2";
  if (feed === "book_ticker") return "Best bid / ask";
  return capitalize(feed.replaceAll("_", " "));
}
const bookOptions = (exchange, market, feed) => session?.books?.[exchange]?.[market]?.[feed];
function feedSettingsLabel(s) {
  if (s.feed === "kline") return s.kline_interval + " candles";
  const options = bookOptions(s.exchange, s.market, s.feed);
  const depth = s.depth ?? options?.depths?.[0];
  const speed = s.update_ms ?? options?.update_ms?.[0];
  return [depth && counted(depth, "level"), speed && speed + " ms"].filter(Boolean).join(" · ");
}
const streamName = s => [s.symbol, exchangeName(s.exchange), marketName(s.exchange, s.market), feedName(s.feed), feedSettingsLabel(s)].filter(Boolean).join(" · ");
const isTradeFeed = feed => feed === "trades" || feed === "agg_trades";
const isBookFeed = feed => ["order_book", "order_book_l2", "book_ticker"].includes(feed);
// Older servers advertised recovery only for Binance trade streams.
const recoveryMode = s => s.recovery_mode ?? (s.exchange === "binance" && isTradeFeed(s.feed) ? "sequential" : "none");
const hasSequence = s => recoveryMode(s) === "sequential";
const checksHistory = s => ["paged", "recent"].includes(recoveryMode(s));
const canRecover = s => hasSequence(s) || checksHistory(s);
const incompleteCheck = item => ["partial", "unrecoverable"].includes(item.reconciliation);
const marketFeeds = (exchange, market) => session?.feeds?.get(exchange)?.get(market) ?? [];
const supportsFeed = (exchange, market, feed) => marketFeeds(exchange, market).includes(feed);
const streamPath = s => "/subscriptions/" + encodeURIComponent(s.id);

function feedCatalog(catalog) {
  const result = new Map();
  for (const name of catalog.exchanges) {
    const markets = new Map();
    for (const market of ["spot", "futures"]) {
      // Servers that predate market_feeds only provided trade feeds.
      const feeds = catalog.market_feeds
        ? catalog.market_feeds[name]?.[market]
        : catalog.feeds?.[name]?.filter(isTradeFeed);
      if (Array.isArray(feeds) && feeds.length) markets.set(market, feeds);
    }
    if (markets.size) result.set(name, markets);
  }
  return result;
}
function configureMarket(exchange, picker) {
  for (const option of picker.options) {
    option.textContent = marketName(exchange, option.value);
    option.disabled = !marketFeeds(exchange, option.value).length;
  }
  if (!marketFeeds(exchange, picker.value).length) picker.value = session.feeds.get(exchange).keys().next().value;
}
function configureFeedPicker(exchange, market, picker, preferred) {
  const feeds = marketFeeds(exchange, market);
  picker.replaceChildren(...feeds.map(feed => new Option(feedName(feed), feed)));
  if (feeds.includes(preferred)) picker.value = preferred;
  picker.disabled = feeds.length <= 1;
}

function candleMinutes(interval) {
  const match = /^(\d+)([mhd])$/.exec(interval);
  return match ? Number(match[1]) * ({m: 1, h: 60, d: 1440})[match[2]] : NaN;
}
const dailyKline = s => s?.feed === "kline" && s.interval_minutes === 1440;
const windowLabel = s => dailyKline(s) ? "Daily UTC" : s.interval_minutes + " min";

// The API preserves saved file boundaries unless an explicit change is
// requested. Only migrate empty, paused recordings when editing settings.
function fileWindowInfo(settings, input, retention) {
  const {exchange, market, symbol, feed, kline_interval} = settings;
  const kline = feed === "kline";
  input.parentElement.hidden = kline;
  input.disabled = kline || input.dataset.locked === "true";
  const saved = kline && streams.find(s => s.feed === feed && s.exchange === exchange && s.market === market &&
    s.symbol === symbol && s.kline_interval === kline_interval);
  const locked = saved && (saved.state !== "paused" || saved.current_rows || saved.snapshot_count);
  const step = kline ? candleMinutes(kline_interval) : 0;
  const hours = retention.valueAsNumber;
  const minimum = kline && step ? Math.ceil((locked ? saved.interval_minutes : step) / 60) : 1;
  retention.min = minimum;
  if (!Number.isInteger(hours) || hours < minimum || hours > 720)
    return {error: "Choose " + minimum + " to 720 whole hours of retention."};
  if (kline && !step) return {error: "Choose a supported candle interval."};
  const minutes = !kline ? input.valueAsNumber : locked ? saved.interval_minutes : hours >= 24 ? 1440 : step;
  if (!Number.isInteger(minutes) || minutes < 1 || 1440 % minutes !== 0)
    return {error: "Choose a window in whole minutes that divides evenly into 1,440."};
  if (hours * 60 < minutes) return {error: "Retention must cover at least one file window."};
  const count = Math.ceil(hours * 60 / minutes);
  if (count > 10000) return {error: kline
    ? "Reduce retention to stay within 10,000 snapshots. Daily files require a paused, empty stream."
    : "Choose a longer window or shorter retention to keep at most 10,000 snapshots."};
  const estimate = "Up to " + counted(count, "snapshot") + " · UTC boundaries";
  if (!kline) return {minutes, estimate};
  const migration = saved && minutes !== saved.interval_minutes ? minutes : undefined;
  if (minutes === 1440) return {minutes, migration, estimate: "One file per day · Closes at 00:00 UTC · Up to " + counted(count, "snapshot")};
  if (!locked) return {minutes, migration, estimate: minutes + " min per file · Choose at least 24 hours of retention for daily files."};
  return {minutes, estimate: "Saved file length " + minutes + " min · " + estimate};
}

function configureCandles(input, intervals = [], preferred = input.value) {
  input.replaceChildren(...intervals.map(value => new Option(value, value)));
  if (intervals.includes(preferred)) input.value = preferred;
  input.parentElement.hidden = !intervals.length;
  input.disabled = intervals.length <= 1;
}
// Both subscription entry points use the defaults and valid choices from this server.
function feedPickers(depth, speed, candle) {
  const group = depth.closest(".book-options");
  function choose(node, options = [], label, value) {
    node.replaceChildren(...options.map(n => new Option(label(n), n)));
    if (options.includes(value)) node.value = String(value);
    node.parentElement.hidden = !options.length;
    node.disabled = options.length <= 1;
  }
  function configure(exchange, market, feed, saved) {
    const options = bookOptions(exchange, market, feed);
    choose(depth, options?.depths, n => counted(n, "level"), saved?.depth);
    choose(speed, options?.update_ms, n => n + " ms", saved?.update_ms);
    group.hidden = !depth.value && !speed.value;
    configureCandles(candle, feed === "kline" ? session.klineIntervals?.[exchange]?.[market] : [], saved?.kline_interval);
    // Changing these settings can create a different stream ID.
    if (saved) depth.disabled = speed.disabled = candle.disabled = true;
  }
  function values() {
    return {
      ...(depth.value && {depth: Number(depth.value)}),
      ...(speed.value && {update_ms: Number(speed.value)}),
      ...(candle.value && {kline_interval: candle.value}),
    };
  }
  return {configure, values};
}
function bytes(value) {
  if (value == null) return "—";
  const idx = Math.min(4, Math.max(0, Math.floor(Math.log2(value) / 10)));
  return (value / 1024 ** idx).toFixed(idx ? 1 : 0) + " " + ["B", "KiB", "MiB", "GiB", "TiB"][idx];
}
function uptime(seconds) {
  const hours = Math.floor(seconds / 3600);
  return (hours > 23 ? Math.floor(hours / 24) + "d " : "") + hours % 24 + "h " + Math.floor(seconds / 60) % 60 + "m";
}

let session = null;
// Time ranges and retry deadlines share the recorder's UTC clock. Only older
// servers require the browser wall clock. Keep the sample local to the session.
function serverNow() {
  const clock = session?.serverClock;
  return clock ? clock.ms + Math.floor(performance.now() - clock.at) : Date.now();
}
// Servers predating reader tokens only accept the admin credential.
const canManage = () => session?.role === "admin" || session?.role === "legacy";
let view = "streams";
let streams = [];
let selected = "";
let snapshots = [];
let snapshotPage = 0;
let snapshotCount = 0;
let snapshotCursors = [];
let noticeTimeout;

function showNotice(text) {
  clearTimeout(noticeTimeout);
  $("#notice").textContent = text;
  $("#notice").hidden = false;
  noticeTimeout = setTimeout(() => { $("#notice").hidden = true; }, 5500);
}
function error(container, message) {
  const block = container.querySelector(".error") || element("p", "error");
  block.setAttribute("role", "alert");
  block.hidden = !message;
  block.textContent = message;
  if (!block.isConnected) container.append(block);
}
function dismiss(dialog) {
  if (dialog.open) dialog.close();
  dialog.querySelector(".error")?.remove();
}
for (const node of all("[data-close]")) node.onclick = () => dismiss(node.closest("dialog"));
for (const dialog of all("dialog")) {
  dialog.addEventListener("close", () => dialog.querySelector(".error")?.remove());
}

// The hosted dashboard has no API. Never send a bearer token to Pages.
function isPagesHost(hostname) {
  const host = hostname.toLowerCase().replace(/\.+$/, "");
  return host === pagesHost || host.endsWith(".github.io");
}

async function endpoint(value) {
  const target = value.trim();
  const explicit = target.includes("://");
  let url;
  try {
    url = new URL(explicit ? target : "https://" + target);
  } catch {
    throw new Error("Enter a valid IP address or domain with an optional port.");
  }
  if (isPagesHost(url.hostname)) {
    throw new Error("This is a dashboard address. Enter your server’s HTTPS address or choose Use localhost.");
  }
  const loopback = ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname);
  if (!explicit && loopback) url.protocol = "http:";
  if (url.username || url.password || url.hash || url.search || !["/", api, api + "/"].includes(url.pathname)) {
    throw new Error("Enter only the server origin, such as https://ticks.example.com.");
  }
  if (url.protocol === "https:" || (loopback && url.protocol === "http:")) return url.origin;
  // Check the opt-in on the embedded dashboard before sending any credentials.
  // Hosted Pages and other origins cannot use this private HTTP path.
  if (url.protocol === "http:" && url.origin === location.origin) {
    const response = await fetch("/healthz", {mode: "same-origin", cache: "no-store", credentials: "omit",
      redirect: "error", signal: AbortSignal.timeout(5000)});
    if (response.headers.get("x-tickache-tailnet") === "same-origin") return url.origin;
  }
  throw new Error("Use HTTPS, localhost or the embedded dashboard on an enabled Tailscale node.");
}

const apiUrl = path => session.origin + (path === "/healthz" ? "" : api) + path;

async function apiResponse(path, method = "GET", data, download = false, cancel, {etag, ifMatch, createOnly} = {}) {
  const current = session;
  if (!current) throw new Error("Connect to a server first.");
  if (method !== "GET" && method !== "HEAD" && !canManage()) throw new Error("This action requires an admin token.");
  const headers = path === "/healthz" ? {} : { Authorization: "Bearer " + current.token };
  if (data) headers["Content-Type"] = "application/json";
  if (etag) headers["If-None-Match"] = etag;
  if (createOnly) headers["If-None-Match"] = "*";
  if (ifMatch != null) {
    if (!/^[0-9a-f]{64}$/.test(ifMatch)) throw new Error("Invalid revision. Refresh and try again.");
    headers["If-Match"] = '"' + ifMatch + '"';
  }
  const discovery = path.startsWith("/pairs?") || (path === "/subscriptions" && method === "POST");
  // Allow the longest archive listing (744 hourly files) to return partial results.
  const inspection = method === "POST" && path.startsWith("/history/series/") && path.endsWith("/quality");
  const timeoutMs = path.startsWith("/history/archives?") || inspection ? 14 * 60_000 : discovery ? 65000 : 20000;
  // A download may wait for a queue slot before the response starts. Once
  // headers arrive, only time spent waiting for new bytes counts.
  const deadline = download ? new AbortController() : null;
  const timer = download ? setTimeout(() => deadline.abort(), 3600000) : null;
  const timeout = deadline?.signal ?? AbortSignal.timeout(timeoutMs);
  const signal = AbortSignal.any([current.abort.signal, timeout, cancel].filter(Boolean));
  try {
    return await fetch(apiUrl(path), {
      method, headers, signal, cache: "no-store", redirect: "error", credentials: "omit",
      body: data && JSON.stringify(data),
    });
  } catch {
    if (timeout.aborted) throw new Error(download
      ? "Timed out waiting for the download to start. Check the export queue."
      : "The API did not respond in time. Try again.");
    signal.throwIfAborted();
    throw new Error("Cannot reach the API. Check the address, HTTPS certificate, allowed origins and local network permissions.");
  } finally {
    if (timer != null) clearTimeout(timer);
  }
}

function apiFailure(response, body) {
  const text = body?.error || "API request failed (HTTP " + response.status + ").";
  const wait = Number(response.headers.get("retry-after"));
  const error = new Error(Number.isSafeInteger(wait) && wait > 0
    ? text + " Retry in " + counted(wait, "second") + "." : text);
  error.status = response.status;
  return error;
}

// Keep large integer tokens exact for display in older browsers too. Quoted
// strings, including text IDs with leading zeros, must never be rewritten.
function snapshotJson(text, lines) {
  if (!lines && !/[:,\[]\s*-?\d{16}/.test(text)) return JSON.parse(text);
  let depth = 0, start;
  return JSON.parse(text.replace(/"(?:\\.|[^"\\])*"|[{}]|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g, (token, offset) => {
    if (token === "{") {
      depth++;
      if (depth === 2) start = offset;
    } else if (token === "}") {
      depth--;
      if (depth === 1 && lines) lines.push(text.slice(start, offset + 1));
    }
    return /^-?\d{16,}$/.test(token) && !Number.isSafeInteger(Number(token)) ? '"' + token + '"' : token;
  }));
}
function isCacheClear(method, path) {
  return method === "DELETE" && (path === "/cache" || path.startsWith("/cache?") || path.startsWith("/cache/"));
}

async function readJson(response, current, method = "GET", snapshots = false, path = "") {
  const deletingExport = method === "DELETE" && path.startsWith("/history/series/") && path.includes("/parts?");
  if ((isCacheClear(method, path) || deletingExport) && response.ok && response.status !== 204) {
    // A proxy page or an acceptance response cannot confirm deletion.
    response.body?.cancel().catch(() => {});
    if (deletingExport) throw new Error("Deletion was not confirmed. Refresh Saved on server before retrying.");
    throw new Error("Cache clear was not confirmed.");
  }
  const body = response.status === 204 ? {} : await (snapshots
    ? response.text().then(text => snapshotJson(text))
    : response.json()).catch(() => null);
  if (session !== current) throw new Error("Disconnected.");
  if (response.status === 401) throw apiFailure(response, {error: "Access denied. Check that your token is current."});
  if (!response.ok) throw apiFailure(response, body);
  if (body == null && method === "GET") throw new Error("Unexpected API response. Check the server address.");
  return body;
}

async function request(path, method = "GET", data, download = false, cancel, conditions) {
  const current = session;
  const started = performance.now();
  const response = await apiResponse(path, method, data, download, cancel, conditions);
  if (response.ok && download) return response.body;
  const at = performance.now();
  const body = await readJson(response, current, method, false, path);
  // A slow earlier request must not replace a newer clock sample.
  if (Number.isSafeInteger(body?.server_ms) && body.server_ms > 0 && started >= (current.serverClock?.started ?? 0)) {
    current.serverClock = {ms: body.server_ms, at, started};
  }
  return body;
}

function reveal(show, input = $("#token"), toggle = $("#reveal")) {
  toggle.textContent = show ? "Hide" : "Show";
  input.type = show ? "text" : "password";
  toggle.setAttribute("aria-pressed", String(show));
  toggle.setAttribute("aria-label", (show ? "Hide" : "Show") + " token");
}
$("#origin").textContent = location.origin;
$("#endpoint").value = isPagesHost(location.hostname) || !location.host ? local : location.origin;
$("#local").onclick = () => { $("#endpoint").value = local; $("#token").focus(); };
$("#reveal").onclick = () => reveal($("#token").type === "password");
$("#connect").onsubmit = async event => {
  event.preventDefault();
  const submit = $("#connect-btn");
  if (submit.disabled) return;
  submit.disabled = true;
  submit.textContent = "Connecting…";
  error($("#connect"), "");
  try {
    const address = $("#endpoint").value;
    const origin = await endpoint(address);
    if (address !== $("#endpoint").value) throw new Error("The server address changed. Connect again.");
    const token = $("#token").value.trim();
    if (!token) throw new Error("Enter your access token.");
    session = {origin, token, abort: new AbortController()};
    const [status, catalog] = await Promise.all([request("/status"), request("/exchanges")]);
    if (!Array.isArray(catalog?.exchanges)) throw new Error("Exchange catalog unavailable.");
    session.feeds = feedCatalog(catalog);
    session.books = catalog.books;
    session.klineIntervals = catalog.kline_intervals;
    if (!session.feeds.size) throw new Error("No exchange feeds available.");
    $("#exchange").replaceChildren(...Array.from(session.feeds.keys(), name => new Option(exchangeName(name), name)));
    if (!Array.isArray(status?.subscriptions)) throw new Error("This address did not return Tickache service data.");
    $("#server").textContent = new URL(origin).host;
    $("#server").className = "dot live";
    $("#gateway").hidden = true;
    $("nav").hidden = $("#disconnect").hidden = $("#dashboard").hidden = false;
    $("#token").value = "";
    reveal(false);
    render(status);
    switchView("streams");
  } catch (e) {
    disconnect();
    error($("#connect"), e.message);
  } finally {
    submit.disabled = false;
    submit.textContent = "Connect";
  }
};

function disconnect() {
  $("#clear-alert").hidden = true;
  session?.abort.abort();
  apiGuide.reset();
  historyGuide.reset();
  schemaGuide.reset();
  session = null;
  view = "streams";
  clearSnapshots();
  ++pairRequest;
  symbols = [];
  streams = [];
  selected = "";
  $("#filter").value = "";
  $("#new-token").value = "";
  $("#token").value = "";
  reveal(false);
  for (const modal of all("dialog[open]")) dismiss(modal);
  for (const target of ["#stream-list", "#resources", "#storage-metrics", "#storage-alert", "#files", "#detail-content", "#source", "#pairs"]) {
    $(target).replaceChildren();
  }
  $("#server").className = "dot";
  $("#server").textContent = "Disconnected";
  $("#scope").hidden = $("#integrity-alert").hidden = true;
  $("#gateway").hidden = false;
  $("nav").hidden = $("#disconnect").hidden = $("#dashboard").hidden = true;
  $("#problem").hidden = true;
  $("#storage-alert").hidden = true;
  $("#notice").hidden = true;
  $("#token").focus();
}
$("#disconnect").onclick = disconnect;
// Static documentation and History have no live status table. History has
// its own, much smaller jobs poll. Refresh on return to the recorder.
function monitorsRecorder(tab) {
  return tab === "streams" || tab === "snapshots" || tab === "service";
}
function switchView(next, schemaSelection) {
  const returning = !monitorsRecorder(view) && monitorsRecorder(next);
  const historySchema = view === "history" && next === "schemas" ? historyGuide.schemaSelection() : null;
  if (view === "api" && next !== view) apiGuide.cancel();
  if (view === "history" && next !== view) historyGuide.leave();
  view = next;
  for (const item of all("nav button")) {
    const active = next === item.dataset.view;
    $("#" + item.dataset.view).hidden = !active || (monitorsRecorder(view) && !$("#problem").hidden);
    if (active) item.setAttribute("aria-current", "page");
    else item.removeAttribute("aria-current");
  }
  $("#add").hidden = next !== "streams" || !canManage();
  $("#status-controls").hidden = view === "schemas";
  // History has an independent clock and refresh button for the export queue.
  $("#refreshed").hidden = view === "history";
  $("#refresh").textContent = view === "history" ? "Refresh streams" : "Refresh";
  $("#schema-back").hidden = view !== "schemas" || !!session;
  $("#page-title").textContent = $("nav button[aria-current]").textContent;
  $("#page-title").focus({preventScroll: true});
  if (returning) refresh();
  else if (view === "snapshots" && $("#problem").hidden) loadSnapshots();
  if (view === "history") historyGuide.open();
  if (view === "api") apiGuide.open();
  if (view === "schemas") schemaGuide.open(schemaSelection ?? historySchema);
}
for (const node of all("nav button")) node.onclick = () => switchView(node.dataset.view);
function showProblem(message) {
  $("#problem").textContent = message;
  $("#problem").hidden = !message;
  if (message) $("#storage-alert").hidden = $("#integrity-alert").hidden = true;
  for (const item of all("nav button")) {
    $("#" + item.dataset.view).hidden = (!!message && monitorsRecorder(view)) || view !== item.dataset.view;
  }
}
async function refresh(automatic = false) {
  const current = session;
  const recovering = view === "history" && !$("#problem").hidden;
  if (!current || (automatic && !monitorsRecorder(view) && !recovering)) return;
  if (current.refreshing) {
    // Run a deferred refresh after a manual action, but skip overlapping timer ticks.
    if (!automatic) current.refreshAgain = true;
    return;
  }
  current.refreshing = true;
  try {
    const status = await request("/status");
    if (current !== session) return;
    render(status);
    showProblem("");
    $("#server").className = "dot live";
    if (view === "snapshots") loadSnapshots();
  } catch (e) {
    if (current !== session) return;
    $("#server").className = "dot retrying";
    clearSnapshots();
    $("#refreshed").textContent = "Offline";
    showProblem("Recorder status unavailable. " + e.message + " Refresh to reconnect.");
  } finally {
    current.refreshing = false;
    if (current === session && current.refreshAgain) {
      current.refreshAgain = false;
      refresh();
    }
  }
}
$("#refresh").onclick = () => refresh();
setInterval(() => {
  if (session && !document.hidden && !$("#dashboard").hidden && !$("dialog[open]")) refresh(true);
}, 10000);

function writeMetrics(storage) {
  const rate = storage.write_bytes_per_second;
  return {
    "Live input": bytes(storage.input_bytes),
    "Recent write rate": rate == null ? "—" : bytes(rate) + "/s",
    "Journal writes": bytes(storage.journal_bytes),
    "Archive writes": bytes(storage.archive_bytes),
  };
}

function renderAccess(status) {
  session.role = status.role ?? "legacy";
  $("#scope").hidden = false;
  $("#scope").textContent = canManage() ? "Admin" : "Read-only";
  $("#add").hidden = view !== "streams" || !canManage();
  $("#tokens").hidden = $("#service-controls").hidden = !canManage();
  $("#reader-actions").hidden = session.role !== "admin";
  session.hasReader = status.reader_token_enabled === true;
  $("#reader-description").textContent = session.hasReader
    ? "Reader token active. Clients can monitor streams and download data."
    : "Give other tools read-only access to live data, snapshots and status.";
  $("#issue-reader").textContent = session.hasReader ? "Rotate reader token" : "Create reader token";
  $("#revoke-reader").hidden = !session.hasReader;
}

function quarantineSummary(count, journals) {
  return counted(count, "quarantined window") + (journals ? ", including " + counted(journals, "damaged journal") : "") +
    ". Downloads exclude quarantined data.";
}

function renderIntegrity() {
  const count = streams.reduce((total, s) => total + (s.integrity?.quarantined_windows ?? 0), 0);
  const alert = $("#integrity-alert");
  alert.hidden = !count;
  if (count) {
    const journals = streams.reduce((total, s) => total + (s.integrity?.quarantined_journals ?? 0), 0);
    const message = quarantineSummary(count, journals) + " Check the affected streams before using their data.";
    if (alert.textContent !== message) alert.textContent = message;
  }
}

function storageForecast(forecast, pressure) {
  const {enabled_streams: enabled, sampled_streams: sampled, projected_cache_bytes: projected} = forecast;
  const limit = pressure.max_cache_bytes;
  const partial = sampled < enabled;
  const estimate = sampled
    ? bytes(projected) + (limit > 0 ? " of " + bytes(limit) : "") + (partial ? " (partial)" : "")
    : enabled ? "Waiting for a full window" : "No active streams";
  const summary = element("div", "between",
    element("strong", "", "Projected cache · " + estimate),
    element("span", "sub", "Streams sampled · " + number(sampled) + " of " + number(enabled)));
  const panel = element("div", "forecast", summary);
  if (sampled && limit > 0) {
    const meter = element("meter", forecast.cache_limit_exceeded ? "at-limit" : "");
    meter.max = limit;
    meter.value = Math.min(projected, limit);
    meter.setAttribute("aria-label", "Projected share of cache limit");
    meter.setAttribute("aria-valuetext", bytes(projected) + " of " + bytes(limit));
    panel.append(meter);
  }
  const warnings = [];
  const timeLeft = ms => {
    if (ms === 0) return "reached";
    if (ms < 60000) return "under 1 min";
    const minutes = Math.floor(ms / 60000);
    return minutes < 60 ? minutes + " min" : Math.floor(minutes / 60) + " h " + minutes % 60 + " min";
  };
  if (forecast.cache_limit_eta_ms != null || forecast.disk_reserve_eta_ms != null) {
    panel.append(details({
      ...(forecast.cache_limit_eta_ms != null ? {"Estimated time to cache limit": timeLeft(forecast.cache_limit_eta_ms)} : {}),
      ...(forecast.disk_reserve_eta_ms != null ? {"Estimated time to disk reserve": timeLeft(forecast.disk_reserve_eta_ms)} : {}),
    }));
  }
  if (forecast.cache_limit_exceeded) warnings.push("The projected cache reaches the cache limit.");
  if (forecast.disk_reserve_at_risk) warnings.push(pressure.min_free_bytes
    ? "Projected growth could consume the disk reserve."
    : "Projected growth could fill the disk.");
  if (warnings.length) {
    warnings.push(forecast.disk_reserve_at_risk
      ? "Free up disk space or shorten retention."
      : "Review retention or check free disk space before raising the limit.");
  }
  if (forecast.incomplete_streams) warnings.push("Cache totals may be incomplete for " +
    counted(forecast.incomplete_streams, "stream") + ". Check storage access.");
  if (forecast.estimated_streams) warnings.push("Cache totals use file sizes for " +
    counted(forecast.estimated_streams, "stream") + " while the index is unavailable.");
  if (forecast.disk_reserve_at_risk == null) warnings.push("Disk headroom is unknown.");
  if (warnings.length) panel.append(element("p", "caution", warnings.join(" ")));
  panel.append(element("p", "sub", "Estimates assume activity in every interval and use recent complete windows. " +
    "Allow extra space for traffic spikes, temporary journals and filesystem overhead."));
  return panel;
}

function renderStorage(pressure, disk, forecast) {
  const alert = $("#storage-alert");
  alert.hidden = !pressure?.suspended;
  if (pressure?.suspended) {
    const reason = {
      cache_limit: "Cache limit reached. Wait for expiry or download needed snapshots before clearing a stream’s cache.",
      disk_reserve: "Free disk space is below the reserve. Free up space on the cache volume.",
      disk_unavailable: "Free disk space could not be checked. Check the cache volume and permissions.",
    }[pressure.reason] ?? "Check disk space and cache limits.";
    const message = "Storage pressure. " + reason + " Affected streams resume automatically when storage is available.";
    if (alert.textContent !== message) alert.textContent = message;
  }
  $("#storage").hidden = !pressure;
  if (!pressure) return;
  const totals = {input_bytes: 0, journal_bytes: 0, archive_bytes: 0, write_bytes_per_second: 0, allocated_bytes: 0, quarantine_bytes: 0};
  const keys = Object.keys(totals);
  for (const {storage} of streams) {
    for (const key of keys) {
      totals[key] = totals[key] == null || storage?.[key] == null ? null : totals[key] + storage[key];
    }
  }
  const metrics = $("#storage-metrics");
  metrics.replaceChildren(details({
    ...disk,
    ...(totals.allocated_bytes != null ? {"Allocated on disk": bytes(totals.allocated_bytes)} : {}),
    ...(totals.quarantine_bytes ? {"In quarantine": bytes(totals.quarantine_bytes)} : {}),
    "Cache limit": pressure.max_cache_bytes === 0 ? "Disabled" : bytes(pressure.max_cache_bytes),
    "Free space reserve": pressure.min_free_bytes === 0 ? "Disabled" : bytes(pressure.min_free_bytes),
    ...writeMetrics(totals),
  }));
  if (forecast?.enabled_streams || forecast?.incomplete_streams || forecast?.estimated_streams) {
    metrics.append(storageForecast(forecast, pressure));
  }
}

function clearReceipt(status, operation) {
  if (!operation?.id || !operation.id.startsWith(status.instance_id + "-")) return null;
  return status.cache_clears?.find(row => row.clear_id === operation.id) ?? null;
}

function renderClear(status) {
  const panel = $("#clear-alert");
  const operation = session.pendingClear;
  const active = status.cache_clears?.some(item => item.state === "running");
  session.clearInstance = Array.isArray(status.cache_clears) ? status.instance_id : null;
  session.clearing = !!active;
  const receipt = clearReceipt(status, operation);
  if (receipt?.state === "completed" || receipt?.state === "failed") {
    session.pendingClear = null;
    showNotice(receipt.state === "completed" ? "Cache cleared." :
      "Cache clear failed. " + (receipt.error || "Review the current cache before retrying."));
  }
  $("#clear").disabled = !!active || !!session.pendingClear;
  panel.hidden = !$("#clear").disabled;
  if (panel.hidden) return;
  if (active) {
    panel.textContent = "Clearing cache. Wait for confirmation before clearing again.";
    return;
  }
  // The operation might have completed just before a restart or its
  // receipt may have expired. Never infer the outcome from row counts.
  panel.replaceChildren("Clear outcome unknown. Review the current cache before retrying. ",
    button("Dismiss", () => {
      session.pendingClear = null;
      panel.hidden = true;
      $("#clear").disabled = false;
    }, "link"));
}

function render(status) {
  if (!Array.isArray(status?.subscriptions)) throw new Error("Stream data unavailable.");
  streams = status.subscriptions;
  session.cachePolicySupported = status.cache_policy_supported === true;
  session.cacheVersion = status.cache_version;
  renderClear(status);
  renderAccess(status);
  renderIntegrity();
  const totalBytes = streams.reduce((total, s) => total + s.cache_bytes, 0);
  const projected = status.storage_forecast?.projected_cache_bytes ?? totalBytes;
  const limit = status.storage_pressure?.max_cache_bytes;
  session.cacheHeadroom = limit > 0 ? limit - projected : null;
  session.diskHeadroom = status.disk_free_bytes == null ? null
    : status.disk_free_bytes - (status.storage_pressure?.min_free_bytes ?? 0) - Math.max(0, projected - totalBytes);
  const accounting = status.storage_forecast?.incomplete_streams ? " (incomplete)"
    : status.storage_forecast?.estimated_streams ? " (estimated)" : "";
  const disk = {"Logical cache": bytes(totalBytes) + accounting, "Free disk": bytes(status.disk_free_bytes)};
  renderStorage(status.storage_pressure, disk, status.storage_forecast);
  $("#resources").replaceChildren(details({
    "Service CPU": percent(status.cpu_percent),
    "Host CPU": percent(status.host_cpu_percent),
    "Service memory": bytes(status.memory_bytes),
    ...(status.history_ready === false ? {"History": "Waiting for storage"} : {}),
    ...(status.live_burst?.limit_bytes ? {
      "Live buffer reserve": bytes(status.live_burst.reserved_bytes) + " of " + bytes(status.live_burst.limit_bytes),
    } : {}),
    "Host memory": status.host_memory_bytes == null ? "—" : bytes(status.host_memory_bytes) + " of " + bytes(status.host_memory_total_bytes),
    ...(status.storage_pressure ? {} : disk),
    "Receive p99.9": latency(status.receive_p999_ms),
    "Live samples": number(status.samples),
    ...(status.shared_socket_queue ? {
      "Shared sockets": bytes(status.shared_socket_queue.used_bytes) + " of " + bytes(status.shared_socket_queue.limit_bytes),
      "Queue overflows": counted(status.shared_socket_queue.rejected_payloads, "payload") + " · " + counted(status.shared_socket_queue.full_readers, "reader"),
    } : {}),
    ...(status.writer_queue ? {
      "Writer queue": bytes(status.writer_queue.used_bytes) + " of " + bytes(status.writer_queue.limit_bytes),
      "Memory waits": number(status.writer_queue.waits),
    } : {}),
    "Uptime": uptime(status.uptime_ms / 1000),
    "Live streams": number(streams.filter(s => s.state === "live").length) + " of " + number(streams.length),
  }));
  $("#refreshed").textContent = "Updated " + clock(serverNow());
  $("#filter").disabled = streams.length === 0;
  renderStreams();
  if (!streams.some(s => s.id === selected)) {
    selected = streams[0]?.id || "";
    clearSnapshots();
  }
  $("#source").replaceChildren(...streams.map(s => new Option(streamName(s), s.id)));
  $("#source").value = selected;
  $("#source").disabled = !selected;
  if (view === "api") apiGuide.sync();
  if (view === "history") historyGuide.sync();
}

// A currently ready feed can still have timing issues in its rolling sample.
function qualityWarning(assessment, skew) {
  if (skew || assessment === "clock_skew") return "Clock skew";
  return {book_anomaly: "Book anomaly", slow: "High latency", idle: "Idle feed"}[assessment] ?? "";
}
function renderStreams() {
  const query = $("#filter").value.trim().toLowerCase();
  const warning = s => s.state === "live" ? qualityWarning(s.quality?.assessment, s.quality?.clock_skew) : "";
  const visible = query ? streams.filter(s =>
    [streamName(s), s.market, s.feed, s.state, warning(s)].join(" ").toLowerCase().includes(query)) : streams;
  if (!visible.length) {
    $("#stream-list").replaceChildren(streams.length
      ? empty("No matching streams", "Try a different pair, market or status.")
      : empty("No subscriptions yet", canManage() ? "Choose New stream to select a pair and start caching market data."
        : "An administrator can add streams to this server."));
    return;
  }
  const rows = visible.map(s => {
    const status = element("div", "", element("span", "dot " + s.state, capitalize(s.state)));
    const settings = feedSettingsLabel(s);
    if (s.storage?.budget_pressure) status.append(element("span", "sub caution", s.storage.budget_pressure === "priority_reserve" ? "Yielding to higher priority" : "Cache budget reached"));
    if (s.integrity?.quarantined_windows) status.append(element("span", "sub failed", number(s.integrity.quarantined_windows) + " quarantined"));
    else if (s.last_error) status.append(element("span", "sub failed", "See details"));
    else if (s.book_sync?.sync_state === "stale") status.append(element("span", "sub failed", "Stale book"));
    else if (s.book_sync?.sync_state === "syncing") status.append(element("span", "sub", "Syncing book"));
    else if (s.state === "live" && s.freshness?.ready === false) status.append(element("span", "sub caution", "Not ready"));
    else if (s.kline_coverage?.missing_intervals) status.append(element("span",
      overdueCandles(s.kline_coverage) ? "sub caution" : "sub", candleCounts(s.kline_coverage)));
    else if ((hasSequence(s) && s.gaps) || incompleteCheck(s) || s.recovery?.last_error || s.late_rows ||
        s.book_sync?.sequence_gaps || s.book_sync?.checksum_errors) status.append(element("span", "sub caution", "Check coverage"));
    else if (s.pending_checks) status.append(element("span", "sub", counted(s.pending_checks, "pending check")));
    else if (s.recovered) status.append(element("span", "sub", number(s.recovered) + " recovered"));
    const issue = warning(s);
    if (issue) {
      const flag = element("span", "sub caution", issue);
      flag.title = s.quality.reason || "Check Performance and data quality.";
      status.append(flag);
    }
    return [
      element("div", "", element("strong", "", s.symbol), element("span", "sub", exchangeName(s.exchange) + " · " + marketName(s.exchange, s.market))),
      settings ? element("div", "", feedName(s.feed), element("span", "sub", settings)) : feedName(s.feed),
      status,
      element("div", "", windowLabel(s), element("span", "sub", "Keep " + s.retention_hours + " h")),
      element("div", "", bytes(s.cache_bytes), element("span", "sub", counted(s.snapshot_count, "snapshot"))),
      element("div", "row", button("Snapshots", () => openSnapshots(s), "link"), button(canManage() ? "Manage" : "Details", () => streamDetail(s))),
    ];
  });
  const position = Array.from(all("#stream-list button")).indexOf(document.activeElement);
  $("#stream-list").replaceChildren(table(["Pair", "Feed", "Status", "Window", "Cache", "Actions"], rows));
  if (position >= 0) all("#stream-list button")[position]?.focus({preventScroll: true});
}
$("#filter").oninput = renderStreams;
function openSnapshots(s) {
  selected = s.id;
  $("#source").value = selected;
  clearSnapshots();
  switchView("snapshots");
}
function details(fields) {
  return element("dl", "", ...Object.entries(fields).map(([name, value]) =>
    element("div", "", element("dt", "", name), element("dd", "", value ?? "—"))));
}
function coverageText(s, item = s) {
  if (hasSequence(s)) return counted(item.gaps, "missing ID") + " · " + number(item.recovered) + " recovered";
  if (!checksHistory(s)) return "ID gaps unknown";
  const parts = [];
  if (item.reconciliation) parts.push("Reconnect check · " + capitalize(item.reconciliation));
  if (item.pending_checks) parts.push(counted(item.pending_checks, "pending check"));
  if (item.recovered) parts.push(counted(item.recovered, "restored trade"));
  return parts.join(" · ") || "Coverage unknown";
}
function bookWarning({book_freshness: book}) {
  if (book?.stale_ms) return book.idle_ms ? "Stale source and idle" : "Stale source";
  return book?.idle_ms ? "Idle" : "";
}
function bookRangeNote({stale_book_windows: warnings, unknown_book_windows: unknown}) {
  return [warnings ? counted(warnings, "window") + " with stale or idle periods." : "",
    unknown ? "Freshness unavailable for " + counted(unknown, "window") + "." : ""].filter(Boolean).join(" ");
}
function historyNote(s) {
  const source = recoveryMode(s) === "paged" ? "paginated trade history" : "recent trades";
  return "Checks use " + source + " and cover only detected interruptions. ID gaps remain unknown.";
}
function hasNextClose(s) {
  return s.next_close_ms && (s.current_rows || !["paused", "suspended"].includes(s.state));
}

function overdueCandles({overdue_intervals, missing_intervals}) {
  // Older recorders only report the combined count.
  return overdue_intervals ?? missing_intervals;
}

function candleCounts({missing_intervals, pending_intervals, overdue_intervals}) {
  if (overdue_intervals == null) return counted(missing_intervals, "pending close");
  const labels = [];
  if (pending_intervals) labels.push(counted(pending_intervals, "pending close"));
  if (overdue_intervals) labels.push(counted(overdue_intervals, "overdue close"));
  return labels.join(" · ") || "All elapsed candles finalized";
}

function candleCoverage(coverage) {
  const {from_open_ms, through_open_ms} = coverage;
  if (through_open_ms == null) return "Waiting for the first candle to close.";
  return candleCounts(coverage) + " · Candle opens from " + stamp(from_open_ms) +
    " through " + stamp(through_open_ms) + " UTC." + (overdueCandles(coverage)
      ? " Final updates can arrive late. Some exchanges skip intervals without trades. Check History for persistent gaps." : "");
}

function quarantineNote(s) {
  const info = s.integrity;
  const latest = info.last_quarantined_start_ms;
  const reason = {
    metadata: "Invalid window metadata.",
    missing: "A snapshot file is missing.",
    size: "The file size changed.",
    sha256: "The SHA-256 checksum failed.",
    gzip: "The archive could not be decompressed.",
    trade_history: "The trade history could not be verified.",
    journal: "A damaged open journal was isolated during recovery.",
  }[info.last_reason];
  return quarantineSummary(info.quarantined_windows, info.quarantined_journals) +
    (latest == null ? "" : " Last affected window started " + stamp(latest) + " UTC.") +
    (reason ? " " + reason : "");
}

function streamSummary(s) {
  const summary = element("div", "", details({
    "Status": capitalize(s.state), "Last received": s.last_received_ms ? stamp(s.last_received_ms) + " UTC" : "—",
    "File window": windowLabel(s), "Retention": s.retention_hours + " h",
    ...(s.cache_policy ? {
      "Stream budget": s.cache_policy.max_bytes ? bytes(s.cache_policy.max_bytes) +
        (s.cache_policy.auto_trim ? " · Trim oldest files" : " · Suspend recording") : "No individual limit",
      "Recording priority": capitalize(s.cache_policy.priority),
    } : {}),
    "Open rows": number(s.current_rows), "Next file boundary": hasNextClose(s) ? stamp(s.next_close_ms) + " UTC" : "—",
    "Snapshots": number(s.snapshot_count), "Logical cache": bytes(s.cache_bytes) +
      (s.cache_accounting === "incomplete" ? " (incomplete)" : s.cache_accounting === "estimated" ? " (estimated)" : ""),
    ...(s.storage?.forecast_windows != null && (s.state !== "paused" || s.storage.forecast_windows > 0) ? {
      ["Projected archives (" + s.retention_hours + " h)"]: s.storage.projected_archive_bytes == null
        ? "Waiting for a full window" : bytes(s.storage.projected_archive_bytes),
      "Full windows sampled": number(s.storage.forecast_windows),
    } : {}),
  }));
  if (s.integrity?.quarantined_windows) summary.append(element("p", "error", quarantineNote(s)));
  if (s.storage?.budget_pressure) summary.append(element("p", "caution",
    s.storage.budget_pressure === "priority_reserve" ? "Recording will resume when shared storage has enough headroom for this priority." :
    "This stream reached its cache budget. Pause it to edit the limit or wait for files to expire."));
  if (s.last_error) summary.append(element("p", "error", s.last_error));
  if (s.state === "suspended") summary.append(element("p", "caution", "Recording resumes automatically when storage is available." +
    (canManage() ? " Pause this stream to keep it stopped." : "")));
  if (canRecover(s)) {
    const state = s.recovery ? capitalize(s.recovery.state) : "Unknown";
    summary.append(element("p", s.gaps || incompleteCheck(s) ? "caution" : "hint", "Automatic backfill · " + state + " · " + coverageText(s)));
    if (s.recovery?.last_error) summary.append(element("p", "caution", s.recovery.last_error));
    if (checksHistory(s)) summary.append(element("p", "hint", historyNote(s)));
    else if (s.gaps || s.recovered) summary.append(element("p", "hint", "Recovered trades may wait for the open window to close. Check partial flags even after all detected gaps are filled."));
  } else if (isTradeFeed(s.feed)) {
    summary.append(element("p", "hint", "Automatic recovery is unavailable for this feed. ID gaps remain unknown."));
  } else {
    summary.append(element("p", "hint", feedInfo(s)));
  }
  if (s.kline_coverage) summary.append(element("p", overdueCandles(s.kline_coverage) ? "caution" : "hint",
    candleCoverage(s.kline_coverage)));
  if (s.late_rows) summary.append(element("p", "caution", counted(s.late_rows, "late row") + ". Check snapshot coverage before use."));
  return summary;
}

// Compare actual slow rows. The independent p99.9 values below the panel
// cannot be added together to explain one specific receipt.
function slowAdmissions() {
  const title = element("summary");
  const body = element("div");
  const panel = element("details", "", title, body);
  let sample;
  function update(next) {
    sample = next;
    panel.hidden = !next;
    if (!next) return;
    title.textContent = "Receipts taking ≥" + number(next.threshold_ms) + " ms · " + number(next.rows_total);
    if (panel.open) render();
  }
  function render() {
    if (!sample?.worst || !sample.latest) {
      body.replaceChildren(element("p", "hint", "No slow receipts have been observed."));
      return;
    }
    const {worst, latest} = sample;
    const rows = [
      ["Received (UTC)", preciseStamp(worst.received_ms), preciseStamp(latest.received_ms)],
      ["Total", latency(worst.total_ms), latency(latest.total_ms)],
    ];
    if (worst.fill_position || latest.fill_position) {
      const fill = row => row.fill_position ? row.fill_position + " of " + row.frame_fills : "—";
      rows.push(["Fill in message", fill(worst), fill(latest)]);
    }
    for (const [field, label] of [
      ["input_ms", "Receipt to input"], ["shared_dispatch_ms", "↳ Shared dispatch"],
      ["inflate_ms", "↳ Decompression"], ["decode_ms", "↳ Decoding"],
      ["normalize_ms", "Normalization"], ["admission_ms", "Capacity wait"],
      ["publish_ms", "Provisional delivery"], ["enqueue_ms", "Enqueue"],
    ]) {
      if (worst[field] != null || latest[field] != null) rows.push([label, latency(worst[field]), latency(latest[field])]);
    }
    body.replaceChildren(table(["Stage", "Slowest", "Latest"], rows),
      element("p", "hint", "Individual receipts since recording started. Indented times are part of receipt to input. Decoding may include earlier fills in a message."));
  }
  panel.ontoggle = () => {
    if (panel.open) render();
    else body.replaceChildren();
  };
  return {panel, update};
}

// Preserve the disclosure, its focus, and the table's horizontal scroll position.
function timingPanel(initial, modal, summary) {
  const source = isTradeFeed(initial.feed) ? "trade" : "source";
  const label = capitalize(source);
  const candle = initial.feed === "kline";
  const status = element("strong");
  status.setAttribute("role", "status");
  const reason = element("span");
  const readiness = element("p");
  const failure = element("p", "caution");
  failure.hidden = true;
  const sample = element("p", "hint");
  const limits = element("p", "hint");
  const note = element("p", "hint");
  const times = element("div");
  const totals = element("div");
  const slow = slowAdmissions();
  // Opening time identifies a candle. The exchange does not timestamp each
  // poll, so execution latency and source age would be misleading here.
  const metrics = candle ? [] : [
    [label + " to event", "exchange_processing_ms"],
    ["Event to receipt", "delivery_ms"],
    [label + " to receipt", source + "_age_ms"],
  ];
  metrics.push(["Receipt to queue", "local_queue_ms"]);
  if (initial.quality?.receipt_interval_ms) metrics.push(["Between receipts", "receipt_interval_ms"]);
  const columns = ["latest", "p50", "p95", "p99", "p999", "samples"];
  const cells = metrics.map(() => columns.map(() => element("span")));
  const chart = table(["Duration (ms)", "Latest", "p50", "p95", "p99", "p99.9", "Samples"],
    metrics.map(([label], i) => [label, ...cells[i]]), false);
  chart.tabIndex = 0;
  chart.setAttribute("aria-label", "Rolling timing percentiles in milliseconds");
  const readings = element("div", "", readiness, element("p", "", status, " ", reason), times, sample, chart, limits, note);
  const panel = element("details", "quality", element("summary", "", "Performance and data quality"),
    failure, readings, slow.panel, totals, element("p", "hint", "Stream ID " + initial.id));

  function update(s) {
    slow.update(s.timing?.receive_outliers);
    const age = s[source + "_age_p999_ms"];
    const fresh = s.freshness;
    readiness.hidden = !fresh;
    if (fresh) {
      const paused = s.state === "paused";
      const state = paused ? "Paused" : fresh.ready ? "Ready" : "Not ready";
      const indicator = element("strong", paused ? "" : fresh.ready ? "live" : "failed", "Live data · " + state);
      const elapsed = ms => ms == null ? "unavailable" : number(ms) + " ms";
      indicator.title = (candle ? "Since poll " : "Since receipt ") + elapsed(fresh.receive_age_ms) +
        (candle ? "" : " · " + label + " age " + elapsed(fresh.source_age_ms));
      const explanation = {
        waiting: "Waiting for an event",
        syncing: "Waiting for a synchronized book",
        receipt_only: candle ? "Polling the exchange" : "Receipt time only",
        idle: "No recent receipt",
        stale_source: "Exchange data is stale",
        clock_skew: "Timestamp ahead of server clock",
        unhealthy: "Writer unhealthy",
        book_anomaly: "Repeated invalid book levels or quotes",
        reconfiguring: "Applying stream settings",
      }[fresh.reason] ?? capitalize(fresh.reason.replaceAll("_", " "));
      readiness.replaceChildren(indicator, paused || fresh.reason === "fresh" ? "" : " · " + explanation);
    }
    totals.replaceChildren(details({
      [candle ? "Changed live candles" : "Received"]: number(s.received), "Queue depth": number(s.queue_depth) + (s.queue_capacity ? " / " + number(s.queue_capacity) : ""),
      ...(s.queue_activity ? {
        "Recent peak · rows": number(s.queue_activity.recent_peak_rows) + " / " + number(s.queue_capacity),
        "Oldest waiting row": s.queue_activity.oldest_ms == null ? "Queue empty" : latency(s.queue_activity.oldest_ms),
        "Recent longest wait": latency(s.queue_activity.recent_max_wait_ms),
        "Total time at ≥75%": number(s.queue_activity.high_total_ms) + " ms",
        ...(s.queue_activity.timer_promotions != null ? {"Maintenance priority boosts": number(s.queue_activity.timer_promotions)} : {}),
      } : {}),
      "Reconnects": number(s.reconnects), "Late rows": number(s.late_rows),
      ...(fresh ? {"Watchdog reconnects": number(fresh.watchdog_reconnects)} : {}),
      "Overall receive p99.9": latency(s.receive_p999_ms),
      ...(s.quality?.clock_skew_rows_total ? {"Rows with clock skew": number(s.quality.clock_skew_rows_total)} : {}),
      ...(!candle ? {["Overall " + source + " age p99.9"]: age == null ? "—" : number(age) + " ms"} : {}),
    }));
    if (s.timing) {
      if (s.timing.receive_windows) {
        const summary = {};
        for (const period of ["1m", "5m", "15m"]) {
          const window = s.timing.receive_windows[period];
          if (window) summary[period + " · " + counted(window.samples, "sample")] =
            latency(window.p99_ms) + " / " + latency(window.p999_ms);
        }
        totals.append(element("h3", "", "Receive latency · p99 / p99.9"), details(summary),
          element("p", "hint", "Five-second buckets. Below 1,000 samples, p99.9 is the highest observed bucket."));
      }
      totals.append(element("h3", "", "Local processing · p99.9"), details({
        ...(s.timing.shared_frames ? {"Shared feed dispatch": latency(s.timing.shared_dispatch_p999_ms)} : {}),
        ...(s.timing.input_p999_ms != null ? {
          "Receipt to recorder input": latency(s.timing.input_p999_ms),
          "Normalize and validate": latency(s.timing.normalize_p999_ms),
        } : {}),
        "Prepare record": latency(s.timing.prepare_p999_ms),
        "Wait for capacity": latency(s.timing.admission_p999_ms),
        "Time in queue": latency(s.timing.queue_p999_ms),
        "Append to storage": latency(s.timing.append_p999_ms),
        ...(s.timing.disk_wait_samples ? {"Wait for disk worker": latency(s.timing.disk_wait_p999_ms)} : {}),
        ...(s.timing.barrier_append_samples ? {"Append with disk barrier": latency(s.timing.barrier_append_p999_ms)} : {}),
        ...(s.timing.receive_to_append_p999_ms != null ? {"Receipt to append": latency(s.timing.receive_to_append_p999_ms)} : {}),
        ...(s.timing.admitted_samples ? {"Receipt to admitted buffer": latency(s.timing.receive_to_admitted_p999_ms)} : {}),
        ...(s.timing.seal_samples ? {"Seal archive": latency(s.timing.seal_p999_ms)} : {}),
        ...(s.timing.live_samples ? {"Receipt to Live buffer": latency(s.timing.receive_to_live_p999_ms)} : {}),
        ...(s.timing.sync_samples ? {"Oldest receipt to disk sync": latency(s.timing.oldest_to_sync_p999_ms)} : {}),
      }), element("p", "hint", "Receive latency ends at queue admission. Live timing ends at the server buffer. Disk timing samples the oldest pending receipt per sync. Percentiles are independent." +
        (s.queue_activity ? " Recent queue peaks cover the current second and the previous two seconds." : "") +
        (candle ? " Only changed current candles contribute to timing. Closed backfills do not count as live samples." : "")));
      if (s.timing.disk_work_p999_ms != null) {
        const stages = {};
        for (const [key, label] of [["permit", "Wait for a slot"], ["dispatch", "Worker dispatch"],
          ["work", "Total worker time"], ["encode", "Compression and hashing"],
          ["write", "Buffered writes"], ["sync", "Durability calls"]]) {
          const ms = s.timing["disk_" + key + "_p999_ms"];
          const count = s.timing["disk_" + key + "_samples"] ?? s.timing.disk_wait_samples;
          if (ms != null) stages[label + " · " + counted(count, "sample")] = latency(ms);
        }
        totals.append(element("h3", "", "Disk operations · p99.9"), details(stages),
          element("p", "hint", "Pooled writer operations. Compression, writes and sync are parts of worker time. Each percentile is calculated independently."));
      }
    }
    for (const [name, delivery] of [["Live readers", s.live_delivery], ["Admitted readers", s.admitted_delivery]]) {
      if (!delivery || (!delivery.readers && !delivery.lag_resets && !delivery.retained_events && !delivery.expired_cursors)) continue;
      totals.append(element("h3", "", name), details({
        "Connected": number(delivery.readers),
        "Largest backlog": counted(delivery.max_pending_events, "event"),
        "Resets after lag": number(delivery.lag_resets),
        ...(delivery.retained_events != null ? {
          "Buffered events": number(delivery.retained_events) + " / " + number(delivery.limit_events),
          "Buffer usage": bytes(delivery.retained_bytes) + " / " + bytes(delivery.limit_bytes),
          "Buffered time span": number(delivery.retained_ms) + " ms",
          ...(delivery.limit_bytes > delivery.base_bytes || delivery.limit_events > delivery.base_events ? {
            "Base buffer": counted(delivery.base_events, "event") + " · " + bytes(delivery.base_bytes),
          } : {}),
          ...(delivery.burst_denials ? {"Reserve unavailable": counted(delivery.burst_denials, "request")} : {}),
          ...(delivery.trimmed_events ? {"Old events trimmed": number(delivery.trimmed_events)} : {}),
          "Evicted events": number(delivery.evicted_events),
          ...(delivery.evicted_events && delivery.evicted_by_bytes != null ? {
            "Due to byte limit": number(delivery.evicted_by_bytes),
          } : {}),
          "Expired resume attempts": number(delivery.expired_cursors),
        } : {}),
      }), delivery.short_span
        ? element("p", "caution", "The buffer covers less than the " + number(delivery.target_ms) +
          " ms target. A reconnect may require a fresh snapshot.")
        : element("p", "hint", "Backlog counts events waiting for the HTTP connection. Buffered time spans the oldest and newest retained events and changes with traffic."));
    }
    const q = s.quality;
    if (!q) throw new Error("Timing data unavailable for this stream.");
    if (s.kline_coverage) {
      const coverage = s.kline_coverage;
      totals.append(element("h3", "", "Candle coverage"), details({
        "Pending closes": number(coverage.pending_intervals ?? coverage.missing_intervals),
        ...(coverage.overdue_intervals != null && {"Overdue closes": number(coverage.overdue_intervals)}),
        "Last finalized open (UTC)": preciseStamp(coverage.last_finalized_open_ms),
      }), element("p", "hint", "The latest close can take time to settle. Check History for overdue closes."));
    }
    if (s.book_sync) {
      const sync = s.book_sync;
      totals.append(element("h3", "", "Book synchronization"), details({
        "State": capitalize(sync.sync_state.replaceAll("_", " ")),
        "Resynchronizations": number(sync.resync_count),
        ...(["binance", "mexc"].includes(s.exchange) && sync.reserve_refills != null
          ? {"Verified depth refills": number(sync.reserve_refills)} : {}),
        "Sequence gaps": number(sync.sequence_gaps),
        "Checksum errors": number(sync.checksum_errors),
      }), element("p", "hint", "Checks depend on the exchange feed. A fresh snapshot restores the current book. Changes during an interruption remain unknown."));
    }
    const book = q.order_book;
    if (book) {
      totals.append(element("h3", "", "Order book checks"), details({
        ...(book.status ? {"Current condition": capitalize(book.status), "Consecutive anomalies": number(book.consecutive_anomalies)} : {}),
        "Unsorted or duplicate prices": number(book.unordered),
        "Missing side": number(book.missing_side),
        "Locked books": number(book.locked),
        "Crossed books": number(book.crossed),
        "Repeated source times": number(book.source_repeats),
        "Source time moved back": number(book.source_regressions),
      }), element("p", "hint", "Counts cover the current timing window. Repeated timestamps can belong to different updates."));
    }
    const storage = s.storage;
    if (storage) {
      totals.append(element("h3", "", "Storage and compression"), details({
        ...writeMetrics(storage),
        ...(storage.journal_codec ? {
          "Allocated on disk": bytes(storage.allocated_bytes),
          "Allocation sample (UTC)": preciseStamp(storage.allocation_sample_ms),
          "Journal sync interval": storage.journal_sync_ms ? number(storage.journal_sync_ms) + " ms" : "Periodic sync off",
          "Compact snapshots": storage.compact_snapshots ? "Enabled" : "Disabled",
          ...(storage.batch_bytes ? {
            "Write batch": bytes(storage.batch_bytes) + (storage.adaptive_batching ? " (adaptive)" : " (fixed)"),
            "Configured journal": storage.journal_codec === "gzip" ? "Indexed gzip" : storage.journal_codec.toUpperCase(),
          } : {}),
        } : {}),
        "Open journal": storage.journal_format ? storage.journal_format.toUpperCase() : "—",
        "Archive ratio": storage.compression_ratio == null ? "—" : storage.compression_ratio.toFixed(2) + "×",
        "Last flush": latency(storage.last_flush_ms),
        "Last seal": latency(storage.last_seal_ms),
        ...(Object.hasOwn(storage, "peak_seal_ms") ? {
          "Peak seal": latency(storage.peak_seal_ms),
          ...(storage.last_seal_sync_ms != null ? {
            "Disk sync during last seal": latency(storage.last_seal_sync_ms),
            "Peak disk sync per seal": latency(storage.peak_seal_sync_ms),
          } : {}),
          "Publication lag": latency(storage.last_publication_lag_ms),
          "Peak publication lag": latency(storage.peak_publication_lag_ms),
        } : {}),
        "Peak queue depth": number(storage.peak_queue_depth),
      }), element("p", "hint", "Publication lag runs from the UTC window boundary to durable publication. Seal time measures writer work only. Totals reset when the writer starts."));
    }
    const integrity = s.integrity;
    if (integrity) {
      totals.append(element("h3", "", "Cache integrity"), details({
        "Successful checks": number(integrity.verified_windows),
        ...(integrity.verified_bytes != null ? {
          "Bytes verified": bytes(integrity.verified_bytes),
          "Last check passed (UTC)": preciseStamp(integrity.last_verified_at_ms),
          "Pending archive revisions": number(integrity.pending_revisions),
          "Deferred archive revisions": number(integrity.deferred_revisions),
        } : {}),
        "Last verified window (UTC)": preciseStamp(integrity.last_verified_start_ms),
        "Check errors": number(integrity.check_errors),
        "Quarantined windows": number(integrity.quarantined_windows),
        ...(integrity.quarantined_journals ? {"Including damaged journals": number(integrity.quarantined_journals)} : {}),
        ...(integrity.quarantined_windows ? {"In quarantine": bytes(storage?.quarantine_bytes)} : {}),
      }), element("p", "hint", "Successful checks include repeat scans." + (integrity.quarantined_windows
        ? " Inspect the preserved files in this stream’s .quarantine directory on the server." : "")));
    }
    failure.hidden = true;
    readings.hidden = totals.hidden = false;
    const assessment = "Live timing · " + capitalize(q.assessment.replaceAll("_", " "));
    if (status.textContent !== assessment) status.textContent = assessment;
    status.className = q.assessment === "healthy" ? "live" : q.assessment === "failed" ? "failed" :
      ["no_timestamp", "receipt_only", "waiting", "insufficient", "paused"].includes(q.assessment) ? "" : "caution";
    reason.textContent = q.reason;
    const since = q["since_" + source + "_ms"];
    times.replaceChildren(details(candle ? {
      "Last successful poll (UTC)": preciseStamp(q.last_poll_ms),
      "Since poll": milliseconds(q.last_poll_ms == null ? null : q.server_ms - q.last_poll_ms),
      "Last candle change (UTC)": preciseStamp(q.last_received_ms),
      "Since change": milliseconds(q.since_update_ms),
      "Server now (UTC)": preciseStamp(q.server_ms),
    } : {
      [label + " (UTC)"]: preciseStamp(q["last_" + source + "_ms"]), "Event (UTC)": preciseStamp(q.last_event_ms),
      "Receipt (UTC)": preciseStamp(q.last_received_ms), "Server now (UTC)": preciseStamp(q.server_ms),
      [label + " age now"]: milliseconds(since),
      "Since receipt": milliseconds(q.since_update_ms),
    }));
    const skew = q.clock_skew_details;
    if (q.clock_skew && skew) {
      times.append(element("h3", "", "Timestamp warnings in this window"), details({
        "Affected rows": number(skew.affected_rows),
        "Last warning (UTC)": preciseStamp(skew.last_ms),
        ...(skew.poll_ahead_ms != null ? {"Poll ahead of server": milliseconds(skew.poll_ahead_ms)} : {}),
        ...(skew.receipt_ahead ? {"Receipts ahead of server": number(skew.receipt_ahead)} : {}),
        ...(skew.min_source_age_ms != null ? {["Min " + source + " to receipt"]: milliseconds(skew.min_source_age_ms)} : {}),
        ...(skew.min_exchange_processing_ms != null ? {["Min " + source + " to event"]: milliseconds(skew.min_exchange_processing_ms)} : {}),
        ...(skew.min_delivery_ms != null ? {"Min event to receipt": milliseconds(skew.min_delivery_ms)} : {}),
        ...(skew.min_receipt_interval_ms != null ? {"Min between receipts": milliseconds(skew.min_receipt_interval_ms)} : {}),
      }), element("p", "hint", "The same row can trigger several warnings and remain visible across refreshes."));
    }
    sample.textContent = counted(q.samples, "sample") + " · Up to " + number(q.capacity) + " in the last " +
      number(q.window_ms / 1000) + " s · Refreshes every 2 s";
    metrics.forEach(([, key], i) => {
      columns.forEach((column, j) => {
        cells[i][j].textContent = number(q[key]?.[column]);
      });
    });
    const t = q.thresholds ?? {};
    const limit = t[source + "_age_p95_ms"];
    const targets = [];
    if (!candle && limit != null && q.assessment !== "no_timestamp") targets.push(label + " to receipt p95 ≤ " + number(limit) + " ms");
    if (t.local_queue_p999_ms != null) targets.push("Receipt to queue p99.9 < " + number(t.local_queue_p999_ms) + " ms");
    if (t.min_samples != null) targets.push("Minimum " + counted(t.min_samples, "sample"));
    if (fresh?.source_limit_ms != null) targets.push("Stale source after " + milliseconds(fresh.source_limit_ms));
    const idle = fresh?.idle_limit_ms ?? t.idle_ms;
    if (idle != null) targets.push("Idle after " + milliseconds(idle));
    limits.textContent = targets.length ? "Targets · " + targets.join(" · ") : "";
    note.textContent = (q.max_receipt_interval_ms == null ? "" : "The longest interval between receipts was " +
      number(q.max_receipt_interval_ms) + " ms. A long interval alone cannot confirm data loss. ") + (candle
      ? "An unchanged candle confirms a successful poll. Timing samples count only changed current candles."
      : q.assessment === "no_timestamp"
      ? "Only the local processing delay can be measured without exchange timestamps."
      : "Exchange and server clock differences affect delays. " + label + " age includes any polling delay." +
        (q.last_event_ms == null ? " Separate stages require an exchange event time." : "")) +
      (s.recovered ? " Live timing excludes recovered trades." : "") +
      (q.negative_deltas ? " Check clock sync. " + counted(q.negative_deltas, "negative delay") + " detected." : "");
    note.classList.toggle("caution", !!q.clock_skew);
  }
  function unavailable(message) {
    failure.textContent = message;
    failure.hidden = false;
    slow.panel.hidden = readings.hidden = totals.hidden = true;
  }

  const owner = session;
  let timer, controller;
  function active() {
    return panel.open && modal.open && panel.isConnected && !document.hidden && session === owner;
  }
  async function readStream(signal) {
    if (!owner.legacySubscriptions) {
      const response = await apiResponse(streamPath(initial), "GET", undefined, false, signal);
      if (response.status !== 404 && response.status !== 405) {
        return readJson(response, owner);
      }
      await response.body?.cancel();
      if (!active() || signal.aborted) return;
    }
    // Older servers only expose the complete list. A missing stream on a
    // newer server must not switch all other streams to the legacy path.
    const data = await request("/subscriptions", "GET", undefined, false, signal);
    const stream = data.subscriptions.find(s => s.id === initial.id);
    if (stream) owner.legacySubscriptions = true;
    return stream;
  }
  async function poll(signal) {
    if (!active() || signal.aborted) return;
    const start = performance.now();
    try {
      const stream = await readStream(signal);
      if (!active() || signal.aborted) return;
      if (stream?.id !== initial.id || stream.config_version !== initial.config_version ||
        (stream.state === "paused") !== (initial.state === "paused")) {
        staleSettings(modal);
        return;
      }
      summary.replaceChildren(streamSummary(stream));
      update(stream);
    } catch (e) {
      if (active() && !signal.aborted) unavailable(e.message);
    }
    if (active() && !signal.aborted) timer = setTimeout(() => poll(signal), Math.max(500, 2000 - (performance.now() - start)));
  }
  function stop() {
    clearTimeout(timer);
    controller?.abort();
  }
  function toggle() {
    stop();
    if (!active()) return;
    controller = new AbortController();
    poll(controller.signal);
  }
  if (initial.quality) update(initial);
  else unavailable("Timing data unavailable for this stream.");
  panel.ontoggle = toggle;
  document.addEventListener("visibilitychange", toggle);
  modal.addEventListener("close", () => {
    stop();
    panel.ontoggle = null;
    document.removeEventListener("visibilitychange", toggle);
  }, {once: true});
  return panel;
}

function staleSettings(modal) {
  dismiss(modal);
  showNotice("The stream or cache changed. Refreshing the list. Review the latest data before retrying.");
  refresh();
}

function subscriptionConditions(saved) {
  if (!saved) return {createOnly: session.cachePolicySupported};
  if (!saved.config_version && !session.cachePolicySupported) return {};
  if (!/^[0-9a-f]{64}$/.test(saved.config_version)) throw new Error("Missing configuration version. Refresh and try again.");
  return {ifMatch: saved.config_version};
}

function mutationConditions(stream) {
  // A current recorder protects DELETE with a different tag from POST.
  // Bind it to what the user reviewed, including the sealed manifest.
  if (session.cacheVersion == null) return {};
  const tag = stream ? stream.mutation_version : session.cacheVersion;
  if (!/^[0-9a-f]{64}$/.test(tag)) throw new Error("Missing cache revision. Refresh and try again.");
  return {ifMatch: tag};
}
// Fetch only on demand. A comparison can queue a large exchange download,
// so the details panel never starts one automatically.
function archiveCheckPanel(stream, modal) {
  const owner = session;
  const path = streamPath(stream) + "/archive-check";
  const panel = element("details", "quality", element("summary", "", "Compare with exchange archive"));
  panel.id = "archive-check";
  const latest = element("div");
  latest.setAttribute("aria-live", "polite");
  const reload = button("Refresh check", () => load());
  const controls = element("div", "end", reload);
  const day = 86400000;
  const end = Math.floor(serverNow() / day) * day;
  const dates = element("div", "two");
  function boundary(name, label, time) {
    const input = element("input");
    input.id = "archive-" + name;
    input.type = "datetime-local";
    input.min = "2017-01-01T00:00";
    input.step = "0.001";
    input.value = iso(time);
    const title = element("label", "", label);
    title.htmlFor = input.id;
    dates.append(element("div", "", title, input));
    return input;
  }
  const from = boundary("from", "From (UTC)", end - day);
  const to = boundary("to", "To (UTC, exclusive)", end);
  const queue = button("Check period…", confirmPeriod, "primary");
  queue.id = "archive-submit";
  panel.append(latest);
  if (canManage()) {
    panel.append(element("p", "hint", "Compare a closed period of up to 24 hours by trade time. This does not overwrite the cache."), dates);
    controls.append(queue);
  }
  panel.append(controls);
  function display(check) {
    if (!panel.isConnected || session !== owner) return;
    const c = check.counts;
    latest.replaceChildren(details({
      "Latest check": capitalize(check.state),
      ...(check.automatic != null && {"Automatic checks": check.automatic ? "On" : "Off"}),
      ...(check.from_ms != null && {
        "From (UTC)": preciseStamp(check.from_ms), "To (UTC, exclusive)": preciseStamp(check.to_ms),
      }),
      ...(check.job_id && {"History job": check.job_id}),
      ...(c && check.state !== "stale" && {
        "Cache / archive rows": number(c.local_rows) + " / " + number(c.archive_rows),
        "Matched": number(c.matched), "Missing from cache": number(c.missing),
        "Only in cache": number(c.extra), "Different values": number(c.changed),
        "Previously recovered": number(c.recovered), "Duplicate IDs": number(c.duplicate_ids),
      }),
    }));
    const busy = ["queued", "checking"].includes(check.state);
    const note = check.error || (check.state === "stale" ? "The selected files changed. Run a new comparison."
      : busy ? "Refresh to see progress. Downloads appear in History."
      : check.supported === false ? "No compatible archive is available." : "");
    if (note) latest.append(element("p", busy ? "hint" : "caution", note));
    queue.disabled = busy || !check.supported;
  }
  function confirmPeriod() {
    const start = from.valueAsNumber, stop = to.valueAsNumber;
    const windowMs = stream.interval_minutes * 60000;
    if (!from.checkValidity() || !to.checkValidity() || !(start < stop && stop - start <= day)) {
      return error(panel, "Select a valid UTC period of up to 24 hours.");
    }
    if (stop > Math.floor(serverNow() / windowMs) * windowMs) {
      return error(panel, "Choose an end within a closed window.");
    }
    error(panel, "");
    const warning = streamName(stream) + " from " + preciseStamp(start) + " to " + preciseStamp(stop) +
      " UTC (exclusive). This may download large exchange files and use temporary disk space in the low-priority History queue.";
    change("Compare this period?", warning, "Queue check", path, "POST", {from_ms: start, to_ms: stop}, null, display);
  }
  let controller;
  async function load() {
    if (document.hidden || !modal.open || !panel.open || !panel.isConnected || owner !== session) return;
    controller?.abort();
    controller = new AbortController();
    const {signal} = controller;
    reload.disabled = queue.disabled = true;
    error(panel, "");
    try {
      const check = await request(path, "GET", undefined, false, signal);
      if (!signal.aborted) display(check);
    } catch (e) {
      if (!signal.aborted) error(panel, e.status === 404 ? "Archive checks unavailable. Refresh the stream list or update the recorder." : e.message);
    } finally {
      if (!signal.aborted) reload.disabled = false;
    }
  }
  const toggle = () => {
    controller?.abort();
    if (panel.open && !document.hidden) load();
  };
  panel.ontoggle = toggle;
  document.addEventListener("visibilitychange", toggle);
  modal.addEventListener("close", () => {
    controller?.abort();
    document.removeEventListener("visibilitychange", toggle);
  }, {once: true});
  return panel;
}

function streamDetail(s) {
  const modal = $("#detail");
  const target = $("#detail-content");
  const paused = s.state === "paused";
  const run = action => () => { dismiss(modal); action(); };
  $("#detail-title").textContent = streamName(s);
  const summary = element("div", "", streamSummary(s));
  target.replaceChildren(summary, timingPanel(s, modal, summary));
  if ((s.exchange === "binance" && isTradeFeed(s.feed)) || (s.exchange === "okx" && s.feed === "trades")) {
    target.append(archiveCheckPanel(s, modal));
  }
  if (!canManage()) return modal.showModal();
  const actions = element("div", "end");
  if (s.current_rows || s.snapshot_count || !paused) {
    actions.append(button("Clear cache", run(() => change("Clear stream cache?", "Delete all cached records for " + streamName(s) + "?", "Clear cache", "/cache/" + encodeURIComponent(s.id), "DELETE", undefined, s)), "danger"));
  } else {
    actions.append(button("Forget stream", run(() => change("Forget stream?", "Remove the saved configuration for " + streamName(s) + "?", "Forget", streamPath(s) + "?forget=true", "DELETE", undefined, s)), "danger"));
  }
  if (paused && !supportsFeed(s.exchange, s.market, s.feed)) {
    target.append(element("p", "caution", "This feed is unavailable. Create a new stream to use a supported feed."));
  } else if (paused) {
    actions.append(button("Edit settings", run(() => subscription(s))),
      button("Resume", run(() => change("Resume stream?", streamName(s), "Resume", "/subscriptions", "POST", config(s), s)), "primary"));
  } else {
    target.append(element("p", "hint", "Pause this stream to edit its settings."));
    actions.append(button("Pause stream", run(() => change("Pause stream?", "Stop collecting " + streamName(s) + "? Existing snapshots remain subject to retention.", "Pause", streamPath(s), "DELETE", undefined, s))));
  }
  target.append(actions);
  modal.showModal();
}

let symbols = [];
let pairRequest = 0;
let pairPage = 0;
const pairPageSize = 50;
const feedSettings = feedPickers($("#depth"), $("#update-ms"), $("#kline-interval"));
const mib = 1024 ** 2;
function configureCachePolicy(policy) {
  $("#cache-policy").hidden = !session.cachePolicySupported;
  $("#cache-policy").open = !!policy?.max_bytes || (!!policy && policy.priority !== "normal");
  $("#cache-mib").value = (policy?.max_bytes ?? 0) / mib;
  $("#cache-priority").value = policy?.priority ?? "normal";
  $("#cache-trim").disabled = !policy?.max_bytes;
  $("#cache-trim").checked = policy?.auto_trim === true;
}

function readCachePolicy() {
  if ($("#cache-policy").hidden) return undefined;
  const limit = $("#cache-mib").valueAsNumber;
  const max_bytes = Math.round(limit * mib);
  const trim = $("#cache-trim");
  trim.disabled = !(max_bytes > 0);
  if (trim.disabled) trim.checked = false;
  return {max_bytes, priority: $("#cache-priority").value, auto_trim: trim.checked};
}

function sameFeed(s, settings) {
  if (s.exchange !== settings.exchange || s.market !== settings.market || s.feed !== settings.feed) return false;
  if (s.feed === "kline") return s.kline_interval === settings.kline_interval;
  if (!isBookFeed(s.feed)) return true;
  const options = bookOptions(s.exchange, s.market, s.feed);
  const depth = options?.depths?.[0], speed = options?.update_ms?.[0];
  return (s.depth ?? depth) === (settings.depth ?? depth) && (s.update_ms ?? speed) === (settings.update_ms ?? speed);
}

function savedSubscription(settings) {
  return streams.find(s => s.symbol === settings.symbol && sameFeed(s, settings));
}

// Scale the recorder's full-window estimate by the duration of all retained
// files, accounting for a partially overlapping first window.
function archiveEstimate(settings, minutes) {
  const horizon = (hours, window) => Math.ceil(hours * 60 / window) * window;
  const duration = horizon(settings.retention_hours, minutes);
  let best;
  for (const stream of streams) {
    const projected = stream.storage?.projected_archive_bytes;
    if (projected == null || !stream.storage.forecast_windows || !sameFeed(stream, settings)) continue;
    const estimate = Math.ceil(projected * duration / horizon(stream.retention_hours, stream.interval_minutes));
    const sample = {estimate, symbol: stream.symbol};
    if (stream.symbol === settings.symbol) return sample;
    if (!best || estimate > best.estimate) best = sample;
  }
  return best;
}

function renderArchiveEstimate(settings, minutes) {
  const node = $("#archive-estimate");
  node.hidden = !minutes || !settings.symbol || (!subscriptionForm?.saved && !symbols.includes(settings.symbol));
  if (node.hidden) return;
  const sample = archiveEstimate(settings, minutes);
  const notes = [sample ? "Estimated archives · " + bytes(sample.estimate) +
    (sample.symbol === settings.symbol ? " from this stream." : " based on " + sample.symbol + ". Activity varies by pair.")
    : "No complete windows for a comparable archive estimate."];
  const budget = settings.cache_policy?.max_bytes;
  const saved = savedSubscription(settings);
  const expected = Math.max(saved?.cache_bytes ?? 0, sample?.estimate ?? 0);
  const overBudget = budget > 0 && expected >= budget;
  if (overBudget) notes.push(settings.cache_policy.auto_trim
    ? "The budget may delete older files early." : "The budget may pause recording.");
  // Saved streams are paused before editing. Their current files are already
  // counted in the service projection. Only additional bytes need headroom.
  const growth = expected - (saved?.cache_bytes ?? 0);
  const overLimit = session.cacheHeadroom != null && growth >= session.cacheHeadroom;
  const lowDisk = session.diskHeadroom != null && growth >= session.diskHeadroom;
  if (overLimit) notes.push("Combined cache estimates reach the shared limit.");
  if (lowDisk) notes.push("Estimated growth could exhaust available disk space above the reserve.");
  node.classList.toggle("caution", overBudget || overLimit || lowDisk);
  node.textContent = notes.join(" ");
}

function config({exchange, market, symbol, feed, interval_minutes, retention_hours, depth, update_ms, kline_interval, cache_policy}) {
  return {exchange, market, symbol, feed, retention_hours, depth, update_ms, kline_interval, cache_policy,
    ...(feed !== "kline" && {interval_minutes})};
}
function currentConfig() {
  return config({
    exchange: $("#exchange").value, market: $("#market").value, symbol: normalize($("#pair").value),
    feed: $("#feed").value, ...feedSettings.values(),
    interval_minutes: $("#interval").valueAsNumber, retention_hours: $("#retention").valueAsNumber,
    cache_policy: readCachePolicy(),
  });
}
function normalize(value) {
  return value.toUpperCase().replace(/[-/_\s]/g, "");
}
function browsePairs(show) {
  $("#pairs").hidden = !show;
  $("#browse").textContent = show ? "Hide" : "Browse";
  $("#browse").setAttribute("aria-expanded", String(show));
  if (show) filterPairs();
  else $("#pair-nav").hidden = true;
}
$("#browse").onclick = () => browsePairs($("#pairs").hidden);

function filterPairs(page = 0) {
  const symbol = normalize($("#pair").value);
  const matches = symbol ? symbols.filter(pair => pair.includes(symbol)) : symbols;
  $("#pair-count").textContent = counted(matches.length, "pair");
  estimate();
  if ($("#pairs").hidden) return;
  const pages = Math.ceil(matches.length / pairPageSize);
  pairPage = Math.max(0, Math.min(page, pages - 1));
  $("#pair-nav").hidden = pages <= 1;
  $("#pair-page").textContent = pages > 1 ? "Page " + (pairPage + 1) + " of " + pages : "";
  $("#pair-prev").disabled = !pairPage;
  $("#pair-next").disabled = pairPage >= pages - 1;
  const exact = symbol ? matches.indexOf(symbol) : -1;
  if (exact > 0) matches.unshift(...matches.splice(exact, 1));
  const start = pairPage * pairPageSize;
  $("#pairs").replaceChildren(...matches.slice(start, start + pairPageSize).map(pair => {
    const option = element("button", "", pair);
    option.type = "button";
    option.setAttribute("aria-pressed", String(pair === symbol));
    return option;
  }));
  if (!matches.length) $("#pairs").append(element("p", "hint", "No matching pairs."));
  $("#pairs").scrollTop = 0;
}
$("#pair-prev").onclick = () => filterPairs(pairPage - 1);
$("#pair-next").onclick = () => filterPairs(pairPage + 1);
$("#pairs").onclick = event => {
  const option = event.target.closest("button");
  if (!option) return;
  $("#pair").value = option.textContent;
  browsePairs(false);
  filterPairs();
  $($("#feed").disabled ? ($("#interval").disabled ? "#retention" : "#interval") : "#feed").focus();
};
$("#pair").onkeydown = event => {
  if (event.key !== "ArrowDown" || $("#browse").disabled) return;
  event.preventDefault();
  if ($("#pairs").hidden) browsePairs(true);
  $("#pairs button")?.focus();
};
$("#pairs").onkeydown = event => {
  const option = event.target;
  if (event.key === "ArrowDown") (option.nextElementSibling ?? option).focus();
  else if (event.key === "ArrowUp") (option.previousElementSibling ?? $("#pair")).focus();
  else if (event.key === "PageDown" || event.key === "PageUp") {
    filterPairs(pairPage + (event.key === "PageDown" ? 1 : -1));
    $("#pairs button")?.focus();
  } else return;
  event.preventDefault();
};
function configureFeeds(preferred, saved) {
  const exchange = $("#exchange").value;
  configureMarket(exchange, $("#market"));
  configureFeedPicker(exchange, $("#market").value, $("#feed"), preferred);
  feedSettings.configure(exchange, $("#market").value, $("#feed").value, saved);
  if ($("#exchange").disabled) $("#feed").disabled = true;
}
function feedInfo({exchange, market, feed, update_ms, book_mode}) {
  const contracts = market === "futures" && ["gate", "htx", "kucoin", "mexc", "okx"].includes(exchange);
  const sizeNote = contracts ? " Quantities are in contracts." : "";
  if (feed === "kline") return "Files group updates by receipt time. Each candle can have several updates. The final update (closed=true) can arrive in the next file.";
  if (feed === "liquidations") {
    const detail = exchange === "bitget" ? " Quantities are in the quote asset. Reports are capped per side each second." : sizeNote;
    return "Liquidation reports can be sparse or partial. Side refers to the closing order." + detail;
  }
  if (!isTradeFeed(feed)) {
    const book = bookOptions(exchange, market, feed);
    const cadence = update_ms ?? book?.update_ms?.[0];
    const mode = book_mode ?? (book?.snapshot_diff_update_ms?.includes(cadence) ? "snapshot_diff" : book?.mode);
    const notes = {
      order_book: book ? "Complete samples up to the selected depth per side. Changes between samples are omitted."
        : "Sampled order book with up to five bid and five ask levels. Changes between samples are omitted.",
      order_book_l2: (mode === "snapshot_diff"
        ? "Deltas between sampled books. Changes between samples are omitted."
        : "Deltas from the exchange’s incremental feed.") + " Each window starts with a snapshot. Includes best bid and ask with sizes.",
      book_ticker: mode === "native" ? "Best bid and ask with sizes from the exchange’s quote stream."
        : "Best bid and ask with sizes from each sampled book. Changes between samples are omitted.",
      mark_price: "Mark price with index price and funding details when available.",
      open_interest: "Outstanding position size for the instrument at each sample.",
    };
    const hints = [notes[feed] ?? feedName(feed)];
    const sampledBook = feed === "order_book" || ["snapshot_diff", "derived"].includes(mode);
    const bybitTicker = exchange === "bybit" && ["mark_price", "open_interest"].includes(feed);
    if (bybitTicker || (sampledBook && ["bybit", "hyperliquid"].includes(exchange))) hints.push("REST polling about once a second.");
    if (bybitTicker) hints.push("Source time is the exchange response time.");
    if (feed === "open_interest") {
      if (["binance", "bingx", "htx", "kucoin"].includes(exchange)) hints.push("REST polling about every five seconds.");
      if (exchange === "bingx") hints.push("BingX returns this amount without a unit.");
      if (exchange === "gate") hints.push("Includes both sides of open positions.");
    }
    if (exchange === "htx" && feed === "mark_price") hints.push("Uses the latest close of the live one-minute mark price candle.");
    if ((exchange === "hyperliquid" && ["mark_price", "open_interest"].includes(feed)) ||
        (exchange === "binance" && market === "spot" && ["order_book", "book_ticker"].includes(feed))) {
      hints.push("Only local receipt time is available.");
    }
    return hints.join(" ") + (feed === "mark_price" ? "" : sizeNote);
  }
  if (exchange === "binance" && market === "futures" && feed === "trades") {
    return "Individual trades · REST polling about once a second.";
  }
  const description = feed === "agg_trades" ? "Aggregated executions" : "Individual trades";
  const info = description + " · WebSocket." + sizeNote;
  if (exchange === "bingx" || (exchange === "mexc" && market === "spot")) {
    return info + " Automatic trade recovery is unavailable for this market.";
  }
  if (market === "futures" && exchange === "hyperliquid") return info + " Default perpetuals use USD symbols such as BTCUSD.";
  return info;
}
let subscriptionForm;
function checkSettings(settings) {
  const info = fileWindowInfo(settings, $("#interval"), $("#retention"));
  const budget = settings.cache_policy?.max_bytes;
  if (settings.cache_policy && (!Number.isSafeInteger(budget) || budget < 0 ||
    (budget === 0 && $("#cache-mib").valueAsNumber !== 0))) {
    return {error: "Enter a budget in MiB of at least one byte, or use zero for no limit."};
  }
  if (!subscriptionForm?.saved && savedSubscription(settings)) {
    return {error: "This stream already exists. Use Manage to resume or edit it."};
  }
  return info;
}
function estimate() {
  const settings = currentConfig();
  const info = checkSettings(settings);
  $("#estimate").textContent = info.error || info.estimate;
  $("#estimate").classList.toggle("caution", !!info.error);
  renderArchiveEstimate(settings, info.minutes);
  const {exchange, market, feed, symbol} = settings;
  $("#settings .primary").disabled = !!subscriptionForm?.saving || !!info.error || !supportsFeed(exchange, market, feed) || !symbols.includes(symbol);
  const locked = $("#exchange").disabled && (feed === "kline" || !$("#settings .book-options").hidden);
  $("#feed-info").textContent = feedInfo(settings) +
    (locked ? " Choose New stream to change the " + (feed === "kline" ? "candle interval." : "book settings.") : "");
}
async function loadPairs() {
  const id = ++pairRequest;
  symbols = [];
  browsePairs(false);
  $("#browse").disabled = true;
  $("#pairs").replaceChildren();
  $("#pair-count").textContent = "Loading…";
  error($("#settings"), "");
  estimate();
  try {
    const query = new URLSearchParams({exchange: $("#exchange").value, market: $("#market").value});
    const data = await request("/pairs?" + query);
    if (id !== pairRequest || !$("#subscribe").open) return;
    if (!Array.isArray(data.symbols)) throw new Error("Trading pairs unavailable.");
    symbols = data.symbols;
    $("#browse").disabled = false;
    if ($("#pair").value && !$("#pair").disabled) browsePairs(true);
    else filterPairs();
  } catch (e) {
    if (id !== pairRequest || !$("#subscribe").open) return;
    $("#pair-count").replaceChildren(button("Retry", loadPairs, "link"));
    error($("#settings"), e.message);
  }
}
function subscription(s) {
  if (!canManage()) return;
  subscriptionForm = {owner: session, saving: false, saved: s};
  $("#settings").reset();
  configureCachePolicy(s?.cache_policy);
  for (const field of ["exchange", "market", "pair"]) $("#" + field).disabled = !!s;
  $("#subscription-title").textContent = s ? "Edit stream" : "New stream";
  $("#settings .primary").textContent = s ? "Save and resume" : "Subscribe";
  if (s) {
    $("#exchange").value = s.exchange;
    $("#market").value = s.market;
    $("#pair").value = s.symbol;
    $("#interval").value = s.interval_minutes;
    $("#retention").value = s.retention_hours;
  }
  configureFeeds(s?.feed ?? "trades", s);
  const locked = !!s && !!(s.snapshot_count || s.current_rows);
  $("#interval").dataset.locked = String(locked);
  $("#interval").title = locked ? "Clear cached data to change the window." : "";
  $("#browse").hidden = !!s;
  $("#subscribe").showModal();
  loadPairs();
  $(s ? "#retention" : "#pair").focus();
}
$("#add").onclick = () => subscription();
$("#exchange").onchange = $("#market").onchange = () => {
  $("#pair").value = "";
  configureFeeds($("#feed").value);
  loadPairs();
};
$("#pair").oninput = () => {
  if ($("#browse").disabled) return;
  if ($("#pair").value) browsePairs(true);
  else { browsePairs(false); filterPairs(); }
};
$("#feed").oninput = () => {
  feedSettings.configure($("#exchange").value, $("#market").value, $("#feed").value);
  estimate();
};
for (const field of ["interval", "retention", "depth", "update-ms", "kline-interval", "cache-mib", "cache-trim"]) $("#" + field).oninput = estimate;
$("#settings").onsubmit = async event => {
  event.preventDefault();
  const submit = $("#settings .primary");
  const form = subscriptionForm;
  const active = () => form === subscriptionForm && form.owner === session && $("#subscribe").open;
  if (!form || !active() || form.saving || submit.disabled ||
    !supportsFeed($("#exchange").value, $("#market").value, $("#feed").value)) return;
  form.saving = true;
  submit.disabled = true;
  try {
    const data = currentConfig();
    const info = checkSettings(data);
    if (info.error) throw new Error(info.error);
    if (info.migration) data.interval_minutes = info.migration;
    await request("/subscriptions", "POST", data, false, undefined, subscriptionConditions(form.saved));
    if (!active()) return;
    dismiss($("#subscribe"));
    showNotice(data.symbol + " subscription saved.");
    refresh();
  } catch (e) {
    if (active() && e.status === 412) staleSettings($("#subscribe"));
    else if (active()) error($("#settings"), e.message);
  } finally {
    form.saving = false;
    if (active()) estimate();
  }
};

let snapshotRequest, manifestEtag, manifestVersion;
let rangeSelection;
const pageSize = 20;
const source = () => streams.find(s => s.id === selected);
function clearSnapshots() {
  snapshotRequest?.abort();
  snapshotRequest = manifestEtag = manifestVersion = null;
  snapshotCount = snapshotPage = 0;
  snapshotCursors = [];
  snapshots = [];
}
function renderSnapshots(unchanged = false) {
  $("#download-open").hidden = !dailyKline(source());
  $("#download-open").disabled = !source()?.current_rows;
  const pages = Math.ceil(snapshotCount / pageSize);
  snapshotPage = Math.max(0, Math.min(snapshotPage, pages - 1));
  $("#pagination").hidden = pages <= 1;
  $("#page-info").textContent = "Page " + (snapshotPage + 1) + " of " + pages;
  $("#newer").disabled = !snapshotPage;
  $("#older").disabled = snapshotPage >= pages - 1;
  $("#download").disabled = !snapshots.length;
  $("#coverage").hidden = !selected;
  if (!selected) {
    $("#files").replaceChildren(empty("No streams", canManage() ? "Create a stream to see available snapshots."
      : "An administrator can add streams to this server."));
    return;
  }
  const s = source();
  const next = hasNextClose(s) ? " · Next file boundary " + stamp(s.next_close_ms) + " UTC" : "";
  $("#coverage").textContent = counted(snapshotCount, "snapshot") + " · " + windowLabel(s) + " · " + s.retention_hours + " h retention · NDJSON.gz" + next;
  if (s.integrity?.quarantined_windows) $("#coverage").append(element("span", "coverage-note failed", quarantineNote(s)));
  if (s.kline_coverage) $("#coverage").append(element("span",
    overdueCandles(s.kline_coverage) ? "coverage-note caution" : "coverage-note", candleCoverage(s.kline_coverage)));
  if (hasSequence(s)) {
    $("#coverage").append(element("span", "coverage-note",
      "Binance backfill runs automatically. A window may still be partial with zero missing IDs."));
  } else if (checksHistory(s)) {
    $("#coverage").append(element("span", "coverage-note", historyNote(s)));
  } else if (dailyKline(s)) {
    $("#coverage").append(element("span", "coverage-note",
      "Files use the UTC date of receipt. The last candle can finalize in the next file. For closed candles by opening date, use History → Exchange candles."));
  } else if (!isTradeFeed(s.feed)) {
    $("#coverage").append(element("span", "coverage-note", feedInfo(s)));
  }
  // Preserve focus and scroll position when only the stream status changed.
  if (unchanged) return;
  if (!snapshots.length) {
    $("#files").replaceChildren(empty("No closed snapshots", s.feed === "liquidations"
      ? "A snapshot appears after a window with reported liquidation orders closes."
      : dailyKline(s) ? "The first file closes at 00:00 UTC. Download today's updates as plain NDJSON before then."
      : "Completed windows will appear here after the service packs them."));
    return;
  }
  const page = session.cacheVersion ? snapshots : snapshots.slice(snapshotPage * pageSize, (snapshotPage + 1) * pageSize);
  const rows = page.map(file => [
    dailyKline(s) ? stamp(file.start_ms).slice(0, 10)
      : element("div", "", stamp(file.start_ms), element("span", "sub", "to " + stamp(file.end_ms))),
    element("div", "", number(file.rows), element("span", "sub", bytes(file.bytes))),
    element("div", "", element("span", file.partial || (hasSequence(s) && file.gaps) ? "caution" : "", file.partial ? "Partial" : "Closed"),
      isTradeFeed(s.feed) ? element("span", "sub", coverageText(s, file))
        : bookWarning(file) ? element("span", "sub caution", bookWarning(file))
        : isBookFeed(s.feed) && !file.book_freshness ? element("span", "sub", "Freshness unknown") : ""),
    element("div", "row", button("Preview", () => preview(s, file), "link"),
      button("Download", () => download(s, file.start_ms, file.end_ms, file))),
  ]);
  $("#files").replaceChildren(table(s.feed === "kline"
    ? [dailyKline(s) ? "Receipt date (UTC)" : "Receipt window (UTC)", "Updates", "File status", "Actions"]
    : ["Window (UTC)", "Rows", "Coverage", "Actions"], rows));
}
// Both the dashboard and the API guide page through one pinned manifest.
// The cursor points to an older UTC window when order=desc.
function snapshotPath(s, {cursor, version, summary, from, to, basis} = {}) {
  const path = streamPath(s) + "/snapshots";
  if (!session.cacheVersion) return path;
  const query = new URLSearchParams({order: "desc", limit: summary ? 1 : pageSize});
  if (cursor != null) query.set("after_start_ms", cursor);
  if (version) query.set("manifest_version", version);
  if (summary) query.set("summary", "true");
  if (from != null) query.set("from_ms", from);
  if (to != null) query.set("to_ms", to);
  if (basis) query.set("time_basis", basis);
  return path + "?" + query;
}
async function loadSnapshots(page = snapshotPage) {
  if (snapshotRequest) return;
  $("#download-open").hidden = !dailyKline(source());
  if (!selected) { renderSnapshots(); return; }
  const s = source();
  const current = session;
  const controller = snapshotRequest = new AbortController();
  if (!snapshots.length && !manifestEtag) {
    $("#files").replaceChildren(empty("Loading snapshots…", streamName(s)));
    $("#coverage").hidden = $("#pagination").hidden = $("#download").disabled = true;
  }
  $("#older").disabled = $("#newer").disabled = true;
  try {
    const path = snapshotPath(s, {cursor: snapshotCursors[page], version: page ? manifestVersion : null});
    const etag = page === snapshotPage ? manifestEtag : null;
    const response = await apiResponse(path, "GET", undefined, false, controller.signal, {etag});
    if (controller.signal.aborted) return;
    if (response.status === 304 && etag) return renderSnapshots(true);
    if (response.status === 409 && page) {
      clearSnapshots();
      showNotice("Snapshots changed. Showing the newest page.");
      return loadSnapshots();
    }
    const data = await readJson(response, current, "GET", true);
    if (controller.signal.aborted) return;
    if (current.cacheVersion && !Number.isSafeInteger(data.total_count)) throw new Error("Missing snapshot count.");
    snapshots = current.cacheVersion ? data.snapshots : data.snapshots.reverse();
    snapshotCount = current.cacheVersion ? data.total_count : snapshots.length;
    snapshotPage = page;
    if (!page) snapshotCursors = [];
    snapshotCursors[page + 1] = data.next_after_start_ms;
    manifestVersion = data.manifest_version;
    manifestEtag = response.headers.get("ETag");
    renderSnapshots();
  } catch (e) {
    if (controller.signal.aborted) return;
    clearSnapshots();
    $("#download").disabled = $("#pagination").hidden = $("#coverage").hidden = true;
    $("#files").replaceChildren(empty("Snapshots unavailable", e.message));
  } finally {
    if (snapshotRequest === controller) snapshotRequest = null;
  }
}
$("#source").onchange = () => {
  selected = $("#source").value;
  clearSnapshots();
  loadSnapshots();
};
function turnPage(delta) {
  if (session.cacheVersion) return loadSnapshots(snapshotPage + delta);
  snapshotPage += delta;
  renderSnapshots();
}
$("#newer").onclick = () => turnPage(-1);
$("#older").onclick = () => turnPage(1);
function tradePreview(trades, file) {
  const columns = ["Trade time (UTC)", "ID", "Price", "Quantity", "Buyer maker"];
  const hasCount = trades.some(t => t.trade_count != null);
  const recovered = file.recovered || trades.some(t => t.recovered);
  if (hasCount) columns.push("Trade count");
  if (recovered) columns.push("Recovered", "Receipt (UTC)");
  const rows = trades.map(t => {
    const quantity = t.quantity_unit ? t.quantity + " " + t.quantity_unit : t.quantity;
    const row = [
      new Date(t.trade_ms).toISOString().slice(11, 23), element("span", "trade-id", t.id),
      t.price, quantity, t.buyer_maker ? "Yes" : "No",
    ];
    if (hasCount) row.push(number(t.trade_count));
    if (recovered) row.push(t.recovered ? "Yes" : "No", preciseStamp(t.received_ms));
    return row;
  });
  const preview = element("div");
  if (recovered) preview.append(element("p", "hint",
    "Recovered trades keep the actual fetch time in received_ms, which may be later than this window."));
  preview.append(table(columns, rows, false));
  return preview;
}

function quantityUnit(unit) {
  if (unit === "base") return "base asset";
  if (unit === "quote") return "quote asset";
  return unit === "unspecified" ? "(unit unspecified)" : unit;
}

// Rebuild only the preview prefix. Use exact decimal prices as keys so a
// change in padding matches the same level, even beyond Number precision.
function replayBook(records, end) {
  const bids = new Map();
  const asks = new Map();
  function apply(side, changes) {
    for (const level of changes) {
      const [whole, fraction = ""] = level[0].split(".");
      const key = whole.padStart(64, "0") + fraction.replace(/0+$/, "");
      if (/^0+(\.0+)?$/.test(level[1])) side.delete(key);
      else side.set(key, level);
    }
  }
  let start = end;
  while (start >= 0 && records[start].kind !== "snapshot") start--;
  if (start < 0) return null;
  for (let i = start; i <= end; i++) {
    const row = records[i];
    if (i !== start && (row.gap || row.kind !== "delta")) return null;
    apply(bids, row.bids);
    apply(asks, row.asks);
  }
  return {
    bids: [...bids.keys()].sort().reverse().map(key => bids.get(key)),
    asks: [...asks.keys()].sort().map(key => asks.get(key)),
  };
}

function bookPreview(records) {
  const picker = element("select");
  picker.id = "book-sample";
  const label = element("label", "", "Book by receipt time (UTC)");
  label.htmlFor = picker.id;
  for (const [index, item] of records.entries()) {
    const kind = item.kind && capitalize(item.kind) + (item.reason ? " · " + item.reason : "");
    picker.add(new Option([index + 1, preciseStamp(item.received_ms), kind].filter(Boolean).join(" · "), String(index)));
  }
  const book = element("div", "book");
  function show() {
    const item = records[picker.selectedIndex];
    const state = item.kind ? replayBook(records, picker.selectedIndex) : item;
    if (!state) {
      book.replaceChildren(element("p", "caution", "A new snapshot is needed before these deltas can be replayed."));
      return;
    }
    const size = Math.max(state.bids.length, state.asks.length);
    const rows = Array.from({length: size}, (_, index) => {
      const [bid, bidSize] = state.bids[index] ?? [];
      const [ask, askSize] = state.asks[index] ?? [];
      return [index + 1, bid ?? "—", bidSize ?? "—", ask ?? "—", askSize ?? "—"];
    });
    const levels = table(["Level", "Bid price", "Bid size", "Ask price", "Ask size"], rows, false);
    levels.tabIndex = 0;
    levels.setAttribute("aria-label", "Order book levels");
    book.replaceChildren(details({
      "Size unit": quantityUnit(item.quantity_unit),
      ...(item.kind ? {"Best bid": item.best_bid, "Best ask": item.best_ask} : {}),
      ...(item.id != null ? {"Update ID": item.id} : {}),
      ...(item.source_ms != null ? {"Source (UTC)": preciseStamp(item.source_ms)} : {}),
      ...(item.event_ms != null ? {"Event (UTC)": preciseStamp(item.event_ms)} : {}),
    }));
    if (item.gap) book.append(element("p", "caution", "Fresh snapshot after a reconnect or exchange reset. Changes during the gap are unknown."));
    if (item.kind === "delta") book.append(element("p", "hint", "Book after applying this delta. View JSON Lines for the recorded changes."));
    book.append(levels);
  }
  picker.onchange = show;
  show();
  return element("div", "book-picker", label, picker, book);
}

function recordPreview(feed, records) {
  if (feed === "order_book" || feed === "order_book_l2") return bookPreview(records);
  const columns = [];
  function field(title, key, format = value => value, optional = false) {
    if (optional && !records.some(item => item[key] != null)) return;
    columns.push({title, render: item => item[key] == null ? "—" : format(item[key], item)});
  }
  function time(ms) {
    const [date, clock] = preciseStamp(ms).split(" ");
    return element("div", "", clock, element("span", "sub", date));
  }
  const quantity = (value, item) => item.quantity_unit ? value + " " + quantityUnit(item.quantity_unit) : value;
  field("Receipt (UTC)", "received_ms", time);
  if (feed === "kline") {
    field("Candle open (UTC)", "open_ms", time);
    field("State", "closed", closed => closed ? "Closed" : "In progress");
    for (const key of ["open", "high", "low", "close"]) field(capitalize(key), key);
    field("Volume", "volume", (value, item) => value + " " + quantityUnit(item.volume_unit));
    field("Quote volume", "quote_volume", undefined, true);
    field("Trades", "trade_count", number, true);
    field("Candle close (UTC)", "close_ms", time);
  } else if (feed === "book_ticker") {
    field("Best bid", "best_bid");
    field("Bid size", "best_bid_qty");
    field("Best ask", "best_ask");
    field("Ask size", "best_ask_qty");
    field("Size unit", "quantity_unit", quantityUnit);
  } else if (feed === "liquidations") {
    field("Order side", "side", capitalize);
    field("Price", "price");
    field("Price type", "price_type", type => capitalize(type.replaceAll("_", " ")));
    field("Quantity", "quantity", quantity);
    field("Average price", "average_price", undefined, true);
    field("Filled", "filled_quantity", quantity, true);
  } else if (feed === "open_interest") {
    field("Open interest", "open_interest", quantity);
  } else if (feed === "mark_price") {
    field("Mark price", "mark_price");
    field("Index price", "index_price", undefined, true);
    field("Funding rate", "funding_rate", undefined, true);
    field("Next funding (UTC)", "next_funding_ms", time, true);
  }
  if (feed !== "kline") {
    field("Source (UTC)", "source_ms", time, true);
    field("Event (UTC)", "event_ms", time, true);
    field("ID", "id", id => element("span", "trade-id", id), true);
  }
  const preview = table(columns.map(c => c.title), records.map(row => columns.map(c => c.render(row))), false);
  preview.tabIndex = 0;
  preview.setAttribute("aria-label", feedName(feed) + " preview");
  return preview;
}

function bookTiming(book) {
  if (!book) return element("p", "hint", "Book freshness was not measured for this window.");
  const section = element("div", "", element("h3", "", "Book freshness"), details({
    "Observed from (UTC)": preciseStamp(book.observed_from_ms),
    "Source age limit": milliseconds(book.source_limit_ms),
    "Idle limit": milliseconds(book.idle_limit_ms),
    "Time with stale source": milliseconds(book.stale_ms),
    "Time idle": milliseconds(book.idle_ms),
  }), element("p", "hint", "Source age is checked at receipt when the exchange provides a timestamp. An idle period can also mean a quiet market."));
  if (book.intervals?.length) {
    section.append(element("details", "", element("summary", "", "View warning intervals (UTC)"),
      table(["From", "To (exclusive)", "Condition"], book.intervals.map(span =>
        [preciseStamp(span.from_ms), preciseStamp(span.to_ms), span.reason === "stale_source" ? "Stale source" : "Idle"]), false),
      book.truncated ? element("p", "caution", "Only the first " + book.intervals.length + " intervals are shown. Totals include all intervals.") : ""));
  }
  return section;
}
async function preview(s, file) {
  $("#detail-title").textContent = streamName(s) + " · " + stamp(file.start_ms) + " UTC";
  const trades = isTradeFeed(s.feed);
  const info = element("p", "", "Loading preview…");
  const target = element("div", "", details({
    ...(trades ? {"First ID": file.first_id, "Last ID": file.last_id} : {}),
    Rows: number(file.rows), "Packed size": bytes(file.bytes), Coverage: file.partial ? "Partial" : "Closed",
    ...(trades ? {"Missing IDs": hasSequence(s) ? number(file.gaps) : "Unknown"} : {}),
    ...(canRecover(s) ? {"Recovered trades": number(file.recovered)} : {}),
    ...(checksHistory(s) ? {"Reconnect check": capitalize(file.reconciliation ?? (file.pending_checks ? "pending" : "unknown"))} : {}),
    ...(file.pending_checks ? {"Pending checks": number(file.pending_checks)} : {}),
    ...(file.source_rows != null ? {"Rows with source time": number(file.source_rows)} : {}),
    ...(file.source_min_ms != null ? {"Earliest source (UTC)": preciseStamp(file.source_min_ms)} : {}),
    ...(file.source_max_ms != null ? {"Latest source (UTC)": preciseStamp(file.source_max_ms)} : {}),
    ...(file.sha256 ? {"Gzip SHA-256": element("code", "", file.sha256)} : {}),
  }), info);
  if (isBookFeed(s.feed)) info.before(bookTiming(file.book_freshness));
  $("#detail-content").replaceChildren(target);
  $("#detail").showModal();
  try {
    const owner = session;
    const path = streamPath(s) + "/snapshots/" + file.start_ms + "/preview";
    const response = await apiResponse(path, "GET", undefined, false, undefined, {ifMatch: file.revision});
    if (!response.ok) throw apiFailure(response, await response.json().catch(() => null));
    const lines = [];
    const data = snapshotJson(await response.text(), lines);
    if (owner !== session || !target.isConnected) return;
    const tag = response.headers.get("etag");
    if (tag && file.revision && tag !== '"' + file.revision + '"') throw new Error("Snapshot changed. Refresh the snapshot list.");
    const pinned = !!tag && !!file.revision;
    // A server predating preview pinning can still show rows without mixing
    // them with potentially stale metadata from a previous revision.
    if (!pinned) target.replaceChildren(info);
    const rows = trades ? data.trades : data.records;
    if (!Array.isArray(rows)) throw new Error("Unexpected snapshot format.");
    info.textContent = counted(rows.length, "preview row") +
      (pinned ? " · Revision matched. Preview reads only the file prefix." : " · This server did not confirm the revision.");
    if (!rows.length) return;
    if (!trades) target.append(element("p", "hint", feedInfo(s)));
    target.append(trades ? tradePreview(rows, pinned ? file : {}) : recordPreview(s.feed, rows),
      element("details", "", element("summary", "", "View JSON Lines"),
        element("pre", "", lines.join("\n"))));
  } catch (e) {
    info.textContent = e.message;
  }
}
const iso = ms => new Date(ms).toISOString().slice(0, 16);
const utc = field => $(field).valueAsNumber;
// Older servers have already sent the whole manifest. Current ones return
// these totals over every matching window while sending just one file entry.
function localSummary(windows, from, to, bySource) {
  const indexed = f => f.source_rows === f.rows && f.source_min_ms != null && f.source_max_ms != null;
  const files = from == null ? windows : windows.filter(f => bySource
    ? !indexed(f) || (f.source_max_ms >= from && f.source_min_ms < to)
    : f.end_ms > from && f.start_ms < to);
  const sum = field => files.reduce((total, item) => total + (item[field] ?? 0), 0);
  const earliest = files.reduce((start, file) => Math.min(start, file.source_min_ms ?? Infinity), Infinity);
  return {
    first_start_ms: files.at(-1)?.start_ms, last_end_ms: files[0]?.end_ms,
    source_min_ms: Number.isFinite(earliest) ? earliest : null,
    total_count: files.length, rows: sum("rows"), bytes: sum("bytes"), gaps: sum("gaps"), recovered: sum("recovered"),
    pending_checks: sum("pending_checks"), partial_windows: files.some(f => f.partial),
    unknown_source_windows: files.some(f => !indexed(f)),
    stale_book_windows: files.filter(bookWarning).length,
    unknown_book_windows: files.filter(f => !f.book_freshness).length,
  };
}
function windowSummary(data, version) {
  if (!data.summary || !Number.isSafeInteger(data.total_count) ||
    !/^[0-9a-f]{32}$/.test(data.manifest_version) || (version && version !== data.manifest_version)) {
    throw new Error("Invalid range summary. Refresh the snapshots and retry.");
  }
  return {...data.summary, total_count: data.total_count};
}
function renderRange(s, summary, bySource) {
  const {total_count: count, bytes: size, pending_checks: pending} = summary;
  const tooLarge = !window.showSaveFilePicker && size > fallbackLimit;
  const notes = [];
  if (isTradeFeed(s.feed)) notes.push(hasSequence(s) ? counted(summary.gaps, "missing ID") : "ID gaps unknown");
  if (canRecover(s)) notes.push(number(summary.recovered) + " recovered");
  if (s.feed === "kline") notes.push("May include interim candle updates");
  const bookNote = isBookFeed(s.feed) ? bookRangeNote(summary) : "";
  if (pending) notes.push(counted(pending, "pending check"));
  $("#size").textContent = count
    ? [counted(count, "whole window"), bytes(size), "NDJSON.gz", ...notes].join(" · ") +
      ". Filter individual rows after download." +
      (bySource && summary.unknown_source_windows ? " Includes windows with unknown source times." : "") +
      (summary.partial_windows ? " Includes partial windows." : "") +
      (bookNote ? " " + bookNote : "") +
      (tooLarge ? " " + snapshotSizeError : !window.showSaveFilePicker ? " Your browser buffers the file in memory." : "")
    : "Select a time range that includes at least one closed snapshot.";
  $("#range .primary").disabled = !count || tooLarge;
}
function suggestRange({stream: s, all}) {
  let start = all.first_start_ms;
  if (s.feed === "kline" && $("#time-basis").value === "source_ms") {
    // A final update can arrive in a later file, even on a new UTC day.
    const duration = candleMinutes(s.kline_interval) * 60000;
    start = Math.min(start, all.source_min_ms ?? start);
    start -= start % duration;
  }
  $("#from").dataset.suggested = $("#from").value = iso(start);
  $("#to").dataset.suggested = $("#to").value = iso(all.last_end_ms);
}

async function checkRange(range, filter = {}) {
  const {stream, owner, version, windows} = range;
  const controller = range.controller = new AbortController();
  const {from, to, basis} = filter;
  const bySource = basis === "source_ms";
  try {
    let summary;
    if (owner.cacheVersion) {
      const path = snapshotPath(stream, {...filter, version, summary: true});
      const data = await request(path, "GET", undefined, false, controller.signal);
      if (controller.signal.aborted || range !== rangeSelection || !$("#range").open) return;
      summary = windowSummary(data, version);
    } else {
      summary = localSummary(windows, from, to, bySource);
    }
    if (from == null) {
      if (!summary.total_count) throw new Error("No closed windows remain. Refresh the snapshots.");
      range.all = summary;
      suggestRange(range);
      $("#from").disabled = $("#to").disabled = $("#time-basis").disabled = false;
    }
    renderRange(stream, summary, bySource);
  } catch (e) {
    if (controller.signal.aborted || range !== rangeSelection) return;
    $("#size").textContent = e.status === 409
      ? "The snapshots changed. Close this dialog and review the updated list." : e.message;
    if (e.status === 409) {
      range.changed = true;
      $("#from").disabled = $("#to").disabled = $("#time-basis").disabled = true;
    }
  }
}
function updateRange() {
  const range = rangeSelection;
  if (!range?.all || range.changed) return;
  clearTimeout(range.timer);
  range.controller?.abort();
  $("#range .primary").disabled = true;
  const from = utc("#from"), to = utc("#to"), basis = $("#time-basis").value;
  if (!(from >= 0 && from < to)) {
    $("#size").textContent = "Enter a complete UTC range with From earlier than To.";
    return;
  }
  if (basis === "received_ms" && from === range.all.first_start_ms && to === range.all.last_end_ms) {
    return renderRange(range.stream, range.all, false);
  }
  $("#size").textContent = "Checking range…";
  range.timer = setTimeout(() => checkRange(range, {from, to, basis}), 250);
}
$("#download").onclick = () => {
  const stream = source();
  if (!stream || !snapshots.length) return;
  rangeSelection = {owner: session, stream, windows: snapshots, version: manifestVersion};
  $("#range-name").textContent = streamName(stream);
  $("#time-basis").options[1].textContent = stream.feed === "kline" ? "Candle open time" : "Exchange source time";
  $("#time-basis").value = "received_ms";
  $("#from").value = $("#to").value = "";
  $("#from").disabled = $("#to").disabled = $("#time-basis").disabled = $("#range .primary").disabled = true;
  $("#size").textContent = "Checking range…";
  $("#range").showModal();
  checkRange(rangeSelection);
};
$("#range").addEventListener("close", () => {
  if ($("#range").open || !rangeSelection) return;
  clearTimeout(rangeSelection.timer);
  rangeSelection.controller?.abort();
  if (rangeSelection.changed && session === rangeSelection.owner) loadSnapshots();
  rangeSelection = null;
});
$("#from").oninput = $("#to").oninput = updateRange;
$("#time-basis").onchange = () => {
  if (rangeSelection?.all && ["#from", "#to"].every(key => $(key).value === $(key).dataset.suggested)) suggestRange(rangeSelection);
  updateRange();
};
$("#period").onsubmit = event => {
  event.preventDefault();
  const range = rangeSelection;
  if (!range || $("#range .primary").disabled) return;
  if (range.owner !== session || range.stream.id !== selected || range.version !== manifestVersion ||
    (!range.version && range.windows !== snapshots)) {
    return error($("#period"), "The snapshot list changed. Close this dialog and review the updated range.");
  }
  download(range.stream, utc("#from"), utc("#to"), null, $("#time-basis").value, range.version);
};
const snapshotSizeError = "This browser buffers up to " + bytes(fallbackLimit) + ". Select fewer files or use curl in the API tab.";
// Start the idle clock only when the destination is ready for another chunk.
// Slow local writes therefore do not count as upstream stalls.
function guardDownload(body, timeoutMs = 300000) {
  const reader = body.getReader();
  return new ReadableStream({
    async pull(controller) {
      let expired = false;
      const timer = setTimeout(() => {
        expired = true;
        controller.error(new Error("Download stalled while waiting for data. Check the export queue and try again."));
        reader.cancel().catch(() => {});
      }, timeoutMs);
      try {
        const {done, value} = await reader.read();
        if (!expired) {
          if (done) controller.close();
          else controller.enqueue(value);
        }
      } finally {
        clearTimeout(timer);
      }
    },
    cancel: reason => reader.cancel(reason),
  }, {highWaterMark: 0});
}
async function saveBody(body, target, name, signal, sizeError = snapshotSizeError) {
  if (target) {
    let file;
    try {
      file = await target.createWritable();
    } catch (error) {
      await body.cancel().catch(() => {});
      throw error;
    }
    await guardDownload(body).pipeTo(file, {signal});
  } else {
    // A streamed response can lack Content-Length or grow after the estimate.
    let size = 0;
    const limited = guardDownload(body).pipeThrough(new TransformStream({
      transform(chunk, output) {
        size += chunk.byteLength;
        if (size > fallbackLimit) throw new Error(sizeError);
        output.enqueue(chunk);
      },
    }), {signal});
    const link = document.createElement("a");
    const blob = await new Response(limited).blob();
    signal.throwIfAborted();
    link.href = URL.createObjectURL(blob);
    link.download = name;
    link.click();
    setTimeout(() => URL.revokeObjectURL(link.href), 60000);
  }
}
function dailyKlineFilename(stream, start, end) {
  const day = 86400000;
  if (stream.feed !== "kline" || start % day !== 0 || end - start !== day) return null;
  return iso(start).slice(0, 10) + "-" + stream.id.replace(/[^a-zA-Z0-9_-]/g, "_") + ".ndjson.gz";
}
$("#download-open").onclick = async () => {
  const s = source();
  if (!dailyKline(s) || !s.current_rows) return;
  const current = session;
  const start = s.next_close_ms - 86400000;
  const name = dailyKlineFilename(s, start, s.next_close_ms).replace(".ndjson.gz", "-open.ndjson");
  try {
    const target = window.showSaveFilePicker && await window.showSaveFilePicker({suggestedName: name});
    if (current !== session) return;
    const response = await apiResponse(streamPath(s) + "/open", "GET", undefined, true);
    if (response.status === 204) return showNotice("No updates in the current UTC day yet.");
    if (!response.ok) throw new Error((await response.json().catch(() => null))?.error || "Open file unavailable.");
    const rows = Number(response.headers.get("X-Window-Rows"));
    if (Number(response.headers.get("X-Window-Start-Ms")) !== start || !Number.isSafeInteger(rows) || rows < 1) {
      await response.body.cancel();
      throw new Error("The UTC window changed. Refresh and try again.");
    }
    // Check the final count before committing the file, even for streamed saves.
    let lines = 0;
    const body = response.body.pipeThrough(new TransformStream({
      transform(chunk, controller) {
        for (let i = chunk.indexOf(10); i !== -1; i = chunk.indexOf(10, i + 1)) lines++;
        controller.enqueue(chunk);
      },
      flush() {
        if (lines !== rows) throw new Error("Incomplete open file. Try again.");
      },
    }));
    await saveBody(body, target, name, current.abort.signal);
    showNotice("Saved " + counted(rows, "update") + " · " + name);
  } catch (e) {
    if (e.name !== "AbortError" && current === session) showNotice(e.message);
  }
};
async function download(s, from, to, file, basis = "received_ms", version) {
  if (!window.showSaveFilePicker && file?.bytes > fallbackLimit) return showNotice(snapshotSizeError);
  const bySource = basis === "source_ms";
  const suffix = (bySource ? "&time_basis=source_ms" : "") +
    (version ? "&manifest_version=" + encodeURIComponent(version) : "");
  const path = streamPath(s) + (file ? "/snapshots/" + from : "/download?from_ms=" + from + "&to_ms=" + to + suffix);
  const name = (file && dailyKlineFilename(s, from, to)) ||
    [s.id + (bySource ? "-source" : ""), from, to].join("-") + ".ndjson.gz";
  const current = session;
  try {
    const target = window.showSaveFilePicker && await window.showSaveFilePicker({suggestedName: name});
    if (session !== current) return;
    dismiss($("#range"));
    showNotice("Downloading " + s.symbol + "…");
    const body = await request(path, "GET", undefined, true, undefined, {ifMatch: file?.sha256});
    await saveBody(body, target, name, current.abort.signal);
    showNotice("Download ready · " + name);
  } catch (e) {
    if (e.name === "AbortError" || current !== session) return;
    if ($("#range").open) error($("#period"), e.message);
    else showNotice(e.message);
  }
}

function change(title, warning, action, path, method = "POST", data, saved, onSuccess) {
  if (!canManage()) return;
  const modal = $("#confirm");
  const clearing = isCacheClear(method, path);
  if (clearing && (session.clearing || session.pendingClear)) {
    showNotice("Check the previous cache clear before continuing.");
    refresh();
    return;
  }
  let conditions;
  try {
    if (method === "DELETE" && (saved || path === "/cache")) conditions = mutationConditions(saved);
    else if (saved) conditions = subscriptionConditions(saved);
  } catch (e) {
    showNotice(e.message);
    return;
  }
  $("#question").textContent = title;
  $("#warning").textContent = warning;
  $("#accept").textContent = action;
  $("#accept").className = ["Resume", "Pause", "Restart", "Create token", "Queue check"].includes(action) ? "primary" : "danger";
  modal.showModal();
  const form = modal.querySelector("form");
  form.onsubmit = async event => {
    event.preventDefault();
    $("#accept").disabled = true;
    form.querySelector("[data-close]").disabled = true;
    modal.oncancel = e => e.preventDefault();
    const owner = session;
    let clearId;
    try {
      if (clearing && conditions?.ifMatch && owner.clearInstance) {
        const nonce = Array.from(crypto.getRandomValues(new Uint8Array(16)),
          byte => byte.toString(16).padStart(2, "0")).join("");
        clearId = owner.clearInstance + "-" + nonce;
      }
      const result = await request(clearId ? path + "?clear_id=" + clearId : path, method, data, false, undefined, conditions);
      dismiss(modal);
      if (onSuccess) return onSuccess(result);
      if (path === "/token" || (path === "/reader-token" && method === "POST")) {
        const admin = path === "/token";
        if (admin) session.token = result.token;
        $("#rotated-title").textContent = admin ? "Admin token replaced" : "Reader token issued";
        $("#rotated-message").textContent = admin
          ? "This session uses the new token. Update your other admin clients."
          : "Use this token for read-only clients. The server saved it in data/reader-token. This session still uses your admin token.";
        reveal(false, $("#new-token"), $("#show-new"));
        $("#new-token").value = result.token;
        $("#copy").textContent = "Copy token";
        $("#rotated").showModal();
      } else if (path === "/reader-token") {
        showNotice("Reader token revoked.");
      } else if (path === "/service/stop") {
        disconnect();
        showNotice("Stop requested. Start the service on its host to reconnect.");
        return;
      } else if (path === "/service/restart") {
        showNotice("Restart requested. Waiting for the service to return.");
        $("#server").className = "dot connecting";
        setTimeout(() => { if (session) refresh(); }, 3000);
        return;
      } else {
        showNotice("Request completed.");
      }
      refresh();
    } catch (e) {
      if (session !== owner) return;
      if (clearing && (!e.status || e.status === 408 || e.status >= 500)) {
        // A timeout does not cancel queued disk work. Read status only.
        owner.pendingClear = {id: clearId};
        dismiss(modal);
        const panel = $("#clear-alert");
        panel.hidden = false;
        panel.textContent = "Cache clear reply unavailable. Checking recorder status…";
        refresh();
      } else if (conditions?.ifMatch && e.status === 412) staleSettings(modal);
      else error(form, e.message);
    } finally {
      $("#accept").disabled = false;
      form.querySelector("[data-close]").disabled = false;
      modal.oncancel = null;
    }
  };
}
$("#rotate").onclick = () => change("Rotate admin token?", "Other admin clients will need the new token to reconnect.", "Rotate token", "/token");
$("#issue-reader").onclick = () => session.hasReader
  ? change("Rotate reader token?", "The previous reader token will stop working and its live connections will close. Admin access stays active.", "Rotate token", "/reader-token")
  : change("Create reader token?", "This token lets clients read all streams and service status. It replaces any previous reader token.", "Create token", "/reader-token");
$("#revoke-reader").onclick = () => change("Revoke reader token?", "Clients using this token will lose access and their live connections will close.", "Revoke", "/reader-token", "DELETE");
$("#restart").onclick = () => change("Restart service?", "The API and data collection may be unavailable briefly. A gap in market data is possible.", "Restart", "/service/restart");
$("#stop").onclick = () => change("Stop service?", "The API and data collection will stop. You will need access to the host to start the service again.", "Stop service", "/service/stop");
$("#clear").onclick = () => change("Clear all cached data?", "Permanently delete cached records and snapshots for every stream. This action cannot be undone.", "Clear all", "/cache", "DELETE");
$("#rotated").onclose = () => {
  $("#new-token").value = "";
  $("#copy-help").hidden = true;
};
$("#show-new").onclick = () => reveal($("#new-token").type === "password", $("#new-token"), $("#show-new"));
$("#copy").onclick = async () => {
  try {
    await navigator.clipboard.writeText($("#new-token").value);
    $("#copy-help").hidden = true;
    $("#copy").textContent = "Copied";
  } catch {
    $("#copy-help").hidden = false;
  }
};
