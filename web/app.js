"use strict";

const $ = (selector) => document.querySelector(selector);
const all = (selector) => document.querySelectorAll(selector);
const local = "http://127.0.0.1:8787";
const pagesHost = "apex.tickache.defencore.com";
const api = "/api/v1";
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
function bookLabel(s) {
  const options = bookOptions(s.exchange, s.market, s.feed);
  const depth = s.depth ?? options?.depths?.[0];
  const speed = s.update_ms ?? options?.update_ms?.[0];
  return [depth && counted(depth, "level"), speed && speed + " ms"].filter(Boolean).join(" · ");
}
const streamName = s => [s.symbol, exchangeName(s.exchange), marketName(s.exchange, s.market), feedName(s.feed), bookLabel(s)].filter(Boolean).join(" · ");
const isTradeFeed = feed => feed === "trades" || feed === "agg_trades";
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

// Both subscription entry points use the defaults and valid choices from
// this server. Older servers provide no book settings.
function bookPickers(depth, speed) {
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
    // Changing either setting can create a different stream ID.
    if (saved) depth.disabled = speed.disabled = true;
  }
  function values() {
    return {
      ...(depth.value && {depth: Number(depth.value)}),
      ...(speed.value && {update_ms: Number(speed.value)}),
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
// Servers predating reader tokens only accept the admin credential.
const canManage = () => session?.role === "admin" || session?.role === "legacy";
let view = "streams";
let streams = [];
let selected = "";
let snapshots = [];
let snapshotPage = 0;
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

function endpoint(value) {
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
  if (url.protocol !== "https:" && !(loopback && url.protocol === "http:")) {
    throw new Error("Remote connections require HTTPS. HTTP is only available for loopback addresses.");
  }
  if (url.username || url.password || url.hash || url.search || !["/", api, api + "/"].includes(url.pathname)) {
    throw new Error("Enter only the server origin, such as https://ticks.example.com.");
  }
  return url.origin;
}

const apiUrl = path => session.origin + (path === "/healthz" ? "" : api) + path;

async function apiResponse(path, method = "GET", data, download = false, cancel) {
  const current = session;
  if (!current) throw new Error("Connect to a server first.");
  if (method !== "GET" && method !== "HEAD" && !canManage()) throw new Error("This action requires an admin token.");
  const headers = path === "/healthz" ? {} : { Authorization: "Bearer " + current.token };
  if (data) headers["Content-Type"] = "application/json";
  const discovery = path.startsWith("/pairs?") || (path === "/subscriptions" && method === "POST");
  const timeoutMs = download ? 3600000 : path.startsWith("/history/archives?") ? 120000 : discovery ? 65000 : 20000;
  const signal = AbortSignal.any([current.abort.signal, AbortSignal.timeout(timeoutMs), cancel].filter(Boolean));
  try {
    return await fetch(apiUrl(path), {
      method, headers, signal, cache: "no-store", redirect: "error", credentials: "omit",
      body: data && JSON.stringify(data),
    });
  } catch {
    throw new Error("Cannot reach the API. Check the address, HTTPS certificate, allowed origins and local network permissions.");
  }
}

async function request(path, method = "GET", data, download = false, cancel) {
  const current = session;
  const response = await apiResponse(path, method, data, download, cancel);
  if (response.ok && download) return response.body;
  const body = response.status === 204 ? {} : await response.json().catch(() => null);
  if (session !== current) throw new Error("Disconnected.");
  if (response.status === 401) throw new Error("Access denied. Check that your token is current.");
  if (!response.ok) throw new Error(body?.error || "API request failed (HTTP " + response.status + ").");
  if (body == null && method === "GET") throw new Error("Unexpected API response. Check the server address.");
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
    const origin = endpoint($("#endpoint").value);
    const token = $("#token").value.trim();
    if (!token) throw new Error("Enter your access token.");
    session = {origin, token, abort: new AbortController()};
    const [status, catalog] = await Promise.all([request("/status"), request("/exchanges")]);
    if (!Array.isArray(catalog?.exchanges)) throw new Error("Exchange catalog unavailable.");
    session.feeds = feedCatalog(catalog);
    session.books = catalog.books;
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
  session?.abort.abort();
  apiGuide.reset();
  historyGuide.reset();
  schemaGuide.reset();
  session = null;
  view = "streams";
  ++statusRequest;
  ++snapshotRequest;
  ++pairRequest;
  symbols = [];
  streams = [];
  selected = "";
  snapshots = [];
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
function switchView(next, schemaSelection) {
  const historySchema = view === "history" && next === "schemas" ? historyGuide.schemaSelection() : null;
  if (view === "api" && next !== view) apiGuide.cancel();
  if (view === "history" && next !== view) historyGuide.leave();
  view = next;
  for (const item of all("nav button")) {
    const active = next === item.dataset.view;
    $("#" + item.dataset.view).hidden = !active || (view !== "api" && view !== "schemas" && !$("#problem").hidden);
    if (active) item.setAttribute("aria-current", "page");
    else item.removeAttribute("aria-current");
  }
  $("#add").hidden = next !== "streams" || !canManage();
  $("#status-controls").hidden = view === "schemas";
  $("#schema-back").hidden = view !== "schemas" || !!session;
  $("#page-title").textContent = $("nav button[aria-current]").textContent;
  $("#page-title").focus({preventScroll: true});
  if (view === "snapshots" && $("#problem").hidden) loadSnapshots();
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
    $("#" + item.dataset.view).hidden = (!!message && view !== "api" && view !== "schemas") || view !== item.dataset.view;
  }
}
let statusRequest = 0;
async function refresh() {
  const current = session;
  const id = ++statusRequest;
  try {
    const status = await request("/status");
    if (current !== session || statusRequest !== id) return;
    render(status);
    showProblem("");
    $("#server").className = "dot live";
    if (view === "snapshots") loadSnapshots();
  } catch (e) {
    if (current !== session || statusRequest !== id) return;
    $("#server").className = "dot retrying";
    ++snapshotRequest;
    snapshots = [];
    $("#refreshed").textContent = "Offline";
    showProblem(e.message + " Refresh to reconnect.");
  }
}
$("#refresh").onclick = refresh;
setInterval(() => {
  if (session && !document.hidden && !$("#dashboard").hidden && !$("dialog[open]")) refresh();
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
    : "Waiting for a full window";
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
  if (forecast.cache_limit_exceeded) warnings.push("The projected cache reaches the cache limit.");
  if (forecast.disk_reserve_at_risk) warnings.push(pressure.min_free_bytes
    ? "Projected growth could consume the disk reserve."
    : "Projected growth could fill the disk.");
  if (warnings.length) {
    warnings.push(forecast.disk_reserve_at_risk
      ? "Free up disk space or shorten retention."
      : "Review retention or check free disk space before raising the limit.");
  }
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
    const message = "Recording suspended. " + reason + " Enabled streams resume automatically when storage is available.";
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
  if (forecast?.enabled_streams) metrics.append(storageForecast(forecast, pressure));
}

function render(status) {
  if (!Array.isArray(status?.subscriptions)) throw new Error("Stream data unavailable.");
  streams = status.subscriptions;
  renderAccess(status);
  renderIntegrity();
  const totalBytes = streams.reduce((total, s) => total + s.cache_bytes, 0);
  const disk = {"Logical cache": bytes(totalBytes), "Free disk": bytes(status.disk_free_bytes)};
  renderStorage(status.storage_pressure, disk, status.storage_forecast);
  $("#resources").replaceChildren(details({
    "Service CPU": percent(status.cpu_percent),
    "Host CPU": percent(status.host_cpu_percent),
    "Service memory": bytes(status.memory_bytes),
    "Host memory": status.host_memory_bytes == null ? "—" : bytes(status.host_memory_bytes) + " of " + bytes(status.host_memory_total_bytes),
    ...(status.storage_pressure ? {} : disk),
    "Receive p99.9": latency(status.receive_p999_ms),
    "Received records": number(status.samples),
    "Uptime": uptime(status.uptime_ms / 1000),
    "Live streams": number(streams.filter(s => s.state === "live").length) + " of " + number(streams.length),
  }));
  $("#refreshed").textContent = "Updated " + clock(Date.now());
  $("#filter").disabled = streams.length === 0;
  renderStreams();
  if (!streams.some(s => s.id === selected)) {
    selected = streams[0]?.id || "";
    snapshotPage = 0;
    snapshots = [];
  }
  $("#source").replaceChildren(...streams.map(s => new Option(streamName(s), s.id)));
  $("#source").value = selected;
  $("#source").disabled = !selected;
  if (view === "api") apiGuide.sync();
  if (view === "history") historyGuide.sync();
}

function renderStreams() {
  const query = $("#filter").value.trim().toLowerCase();
  const visible = streams.filter(s => [streamName(s), s.market, s.feed, s.state].join(" ").toLowerCase().includes(query));
  if (!visible.length) {
    $("#stream-list").replaceChildren(streams.length
      ? empty("No matching streams", "Try a different pair, market or status.")
      : empty("No subscriptions yet", canManage() ? "Choose New stream to select a pair and start caching market data."
        : "An administrator can add streams to this server."));
    return;
  }
  const rows = visible.map(s => {
    const status = element("div", "", element("span", "dot " + s.state, capitalize(s.state)));
    const book = bookLabel(s);
    if (s.integrity?.quarantined_windows) status.append(element("span", "sub failed", number(s.integrity.quarantined_windows) + " quarantined"));
    else if (s.last_error) status.append(element("span", "sub failed", "See details"));
    else if (s.book_sync?.sync_state === "stale") status.append(element("span", "sub failed", "Stale book"));
    else if (s.book_sync?.sync_state === "syncing") status.append(element("span", "sub", "Syncing book"));
    else if (s.state === "live" && s.freshness?.ready === false) status.append(element("span", "sub caution", "Not ready"));
    else if ((hasSequence(s) && s.gaps) || incompleteCheck(s) || s.recovery?.last_error || s.late_rows ||
        s.book_sync?.sequence_gaps || s.book_sync?.checksum_errors) status.append(element("span", "sub caution", "Check coverage"));
    else if (s.pending_checks) status.append(element("span", "sub", counted(s.pending_checks, "pending check")));
    else if (s.recovered) status.append(element("span", "sub", number(s.recovered) + " recovered"));
    return [
      element("div", "", element("strong", "", s.symbol), element("span", "sub", exchangeName(s.exchange) + " · " + marketName(s.exchange, s.market))),
      book ? element("div", "", feedName(s.feed), element("span", "sub", book)) : feedName(s.feed),
      status,
      element("div", "", s.interval_minutes + " min", element("span", "sub", "Keep " + s.retention_hours + " h")),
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
  snapshotPage = 0;
  snapshots = [];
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
function historyNote(s) {
  const source = recoveryMode(s) === "paged" ? "paginated trade history" : "recent trades";
  return "Checks use " + source + " and cover only detected interruptions. ID gaps remain unknown.";
}
function hasNextClose(s) {
  return s.next_close_ms && (s.current_rows || !["paused", "suspended"].includes(s.state));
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
    "Window": s.interval_minutes + " min", "Retention": s.retention_hours + " h",
    "Open rows": number(s.current_rows), "Next close": hasNextClose(s) ? stamp(s.next_close_ms) + " UTC" : "—",
    "Snapshots": number(s.snapshot_count), "Logical cache": bytes(s.cache_bytes),
    ...(s.storage?.forecast_windows != null && s.state !== "paused" ? {
      ["Projected archives (" + s.retention_hours + " h)"]: s.storage.projected_archive_bytes == null
        ? "Waiting for a full window" : bytes(s.storage.projected_archive_bytes),
      "Full windows sampled": number(s.storage.forecast_windows),
    } : {}),
  }));
  if (s.integrity?.quarantined_windows) summary.append(element("p", "error", quarantineNote(s)));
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
  if (s.late_rows) summary.append(element("p", "caution", counted(s.late_rows, "late row") + ". Check snapshot coverage before use."));
  return summary;
}

// Preserve the disclosure, its focus, and the table's horizontal scroll position.
function timingPanel(initial, modal, summary) {
  const source = isTradeFeed(initial.feed) ? "trade" : "source";
  const label = capitalize(source);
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
  const metrics = [
    [label + " to event", "exchange_processing_ms"],
    ["Event to receipt", "delivery_ms"],
    [label + " to receipt", source + "_age_ms"],
    ["Receipt to queue", "local_queue_ms"],
  ];
  if (initial.quality?.receipt_interval_ms) metrics.push(["Between receipts", "receipt_interval_ms"]);
  const columns = ["latest", "p50", "p95", "p99", "p999", "samples"];
  const cells = metrics.map(() => columns.map(() => element("span")));
  const chart = table(["Duration (ms)", "Latest", "p50", "p95", "p99", "p99.9", "Samples"],
    metrics.map(([label], i) => [label, ...cells[i]]), false);
  chart.tabIndex = 0;
  chart.setAttribute("aria-label", "Rolling timing percentiles in milliseconds");
  const readings = element("div", "", readiness, element("p", "", status, " ", reason), times, sample, chart, limits, note);
  const panel = element("details", "quality", element("summary", "", "Performance and data quality"),
    failure, readings, totals, element("p", "hint", "Stream ID " + initial.id));

  function update(s) {
    const age = s[source + "_age_p999_ms"];
    const fresh = s.freshness;
    readiness.hidden = !fresh;
    if (fresh) {
      const paused = s.state === "paused";
      const state = paused ? "Paused" : fresh.ready ? "Ready" : "Not ready";
      const indicator = element("strong", paused ? "" : fresh.ready ? "live" : "failed", "Live data · " + state);
      const elapsed = ms => ms == null ? "unavailable" : number(ms) + " ms";
      indicator.title = "Since receipt " + elapsed(fresh.receive_age_ms) + " · " + label + " age " + elapsed(fresh.source_age_ms);
      const explanation = {
        waiting: "Waiting for an event",
        syncing: "Waiting for a synchronized book",
        receipt_only: "Receipt time only",
        idle: "No recent receipt",
        stale_source: "Exchange data is stale",
        clock_skew: "Timestamp ahead of server clock",
        unhealthy: "Writer unhealthy",
      }[fresh.reason] ?? capitalize(fresh.reason.replaceAll("_", " "));
      readiness.replaceChildren(indicator, paused || fresh.reason === "fresh" ? "" : " · " + explanation);
    }
    totals.replaceChildren(details({
      "Received": number(s.received), "Queue depth": number(s.queue_depth) + (s.queue_capacity ? " / " + number(s.queue_capacity) : ""),
      "Reconnects": number(s.reconnects), "Late rows": number(s.late_rows),
      ...(fresh ? {"Watchdog reconnects": number(fresh.watchdog_reconnects)} : {}),
      "Overall receive p99.9": latency(s.receive_p999_ms),
      ["Overall " + source + " age p99.9"]: age == null ? "—" : number(age) + " ms",
    }));
    const q = s.quality;
    if (!q) throw new Error("Timing data unavailable for this stream.");
    if (s.book_sync) {
      const sync = s.book_sync;
      totals.append(element("h3", "", "Book synchronization"), details({
        "State": capitalize(sync.sync_state.replaceAll("_", " ")),
        "Resynchronizations": number(sync.resync_count),
        "Sequence gaps": number(sync.sequence_gaps),
        "Checksum errors": number(sync.checksum_errors),
      }), element("p", "hint", "Checks depend on the exchange feed. A fresh snapshot restores the current book. Changes during an interruption remain unknown."));
    }
    const book = q.order_book;
    if (book) {
      totals.append(element("h3", "", "Order book checks"), details({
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
      ["no_timestamp", "waiting", "insufficient", "paused"].includes(q.assessment) ? "" : "caution";
    reason.textContent = q.reason;
    const since = q["since_" + source + "_ms"];
    times.replaceChildren(details({
      [label + " (UTC)"]: preciseStamp(q["last_" + source + "_ms"]), "Event (UTC)": preciseStamp(q.last_event_ms),
      "Receipt (UTC)": preciseStamp(q.last_received_ms), "Server now (UTC)": preciseStamp(q.server_ms),
      [label + " age now"]: since == null ? "—" : number(since) + " ms",
      "Since receipt": q.since_update_ms == null ? "—" : number(q.since_update_ms) + " ms",
    }));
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
    if (limit != null && q.assessment !== "no_timestamp") targets.push(label + " to receipt p95 ≤ " + number(limit) + " ms");
    if (t.local_queue_p999_ms != null) targets.push("Receipt to queue p99.9 < " + number(t.local_queue_p999_ms) + " ms");
    if (t.min_samples != null) targets.push("Minimum " + counted(t.min_samples, "sample"));
    if (t.idle_ms != null) targets.push("Idle after " + number(t.idle_ms) + " ms");
    limits.textContent = targets.length ? "Targets · " + targets.join(" · ") : "";
    note.textContent = (q.max_receipt_interval_ms == null ? "" : "The longest interval between receipts was " +
      number(q.max_receipt_interval_ms) + " ms. A long interval alone cannot confirm data loss. ") + (q.assessment === "no_timestamp"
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
    readings.hidden = totals.hidden = true;
  }

  const owner = session;
  let timer, controller;
  function active() {
    return panel.open && modal.open && panel.isConnected && !document.hidden && session === owner;
  }
  async function poll(signal) {
    if (!active() || signal.aborted) return;
    const start = performance.now();
    try {
      const data = await request("/subscriptions", "GET", undefined, false, signal);
      if (!active() || signal.aborted) return;
      const stream = data.subscriptions.find(s => s.id === initial.id);
      if (!stream) throw new Error("Stream no longer available.");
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

function streamDetail(s) {
  const modal = $("#detail");
  const target = $("#detail-content");
  const paused = s.state === "paused";
  const run = action => () => { dismiss(modal); action(); };
  $("#detail-title").textContent = streamName(s);
  const summary = element("div", "", streamSummary(s));
  target.replaceChildren(summary, timingPanel(s, modal, summary));
  if (!canManage()) return modal.showModal();
  const actions = element("div", "end");
  if (s.current_rows || s.snapshot_count || !paused) {
    actions.append(button("Clear cache", run(() => change("Clear stream cache?", "Delete all cached records for " + streamName(s) + "?", "Clear cache", "/cache/" + encodeURIComponent(s.id), "DELETE")), "danger"));
  } else {
    actions.append(button("Forget stream", run(() => change("Forget stream?", "Remove the saved configuration for " + streamName(s) + "?", "Forget", streamPath(s) + "?forget=true", "DELETE")), "danger"));
  }
  if (paused && !supportsFeed(s.exchange, s.market, s.feed)) {
    target.append(element("p", "caution", "This feed is unavailable. Create a new stream to use a supported feed."));
  } else if (paused) {
    actions.append(button("Edit settings", run(() => subscription(s))),
      button("Resume", run(() => change("Resume stream?", streamName(s), "Resume", "/subscriptions", "POST", config(s))), "primary"));
  } else {
    target.append(element("p", "hint", "Pause this stream to edit its settings."));
    actions.append(button("Pause stream", run(() => change("Pause stream?", "Stop collecting " + streamName(s) + "? Existing snapshots remain subject to retention.", "Pause", streamPath(s), "DELETE"))));
  }
  target.append(actions);
  modal.showModal();
}

let symbols = [];
let pairRequest = 0;
const bookSettings = bookPickers($("#depth"), $("#update-ms"));
function config({exchange, market, symbol, feed, interval_minutes, retention_hours, depth, update_ms}) {
  return {exchange, market, symbol, feed, interval_minutes, retention_hours, depth, update_ms};
}
function normalize(value) {
  return value.toUpperCase().replace(/[-/_\s]/g, "");
}
function browsePairs(show) {
  $("#pairs").hidden = !show;
  $("#browse").textContent = show ? "Hide" : "Browse";
  $("#browse").setAttribute("aria-expanded", String(show));
  if (show) filterPairs();
}
$("#browse").onclick = () => browsePairs($("#pairs").hidden);

function filterPairs() {
  const symbol = normalize($("#pair").value);
  const matches = symbols.filter(pair => pair.includes(symbol));
  const exact = matches.indexOf(symbol);
  if (exact > 0) matches.unshift(...matches.splice(exact, 1));
  $("#pair-count").textContent = counted(matches.length, "pair");
  estimate();
  if ($("#pairs").hidden) return;
  $("#pairs").replaceChildren(...matches.map(pair => {
    const option = element("button", "", pair);
    option.type = "button";
    option.setAttribute("aria-pressed", String(pair === symbol));
    option.onclick = () => {
      $("#pair").value = pair;
      browsePairs(false);
      filterPairs();
      $($("#feed").disabled ? "#interval" : "#feed").focus();
    };
    return option;
  }));
  $("#pairs").scrollTop = 0;
}
function configureFeeds(preferred, saved) {
  const exchange = $("#exchange").value;
  configureMarket(exchange, $("#market"));
  configureFeedPicker(exchange, $("#market").value, $("#feed"), preferred);
  bookSettings.configure(exchange, $("#market").value, $("#feed").value, saved);
  if ($("#exchange").disabled) $("#feed").disabled = true;
}
function feedInfo({exchange, market, feed, update_ms, book_mode}) {
  const contracts = market === "futures" && ["gate", "htx", "kucoin", "mexc", "okx"].includes(exchange);
  const sizeNote = contracts ? " Quantities are in contracts." : "";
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
function estimate() {
  const interval = Number($("#interval").value);
  const retention = Number($("#retention").value);
  const count = Math.ceil(retention * 60 / interval);
  const invalid = 1440 % interval !== 0 ? "Choose a window that divides evenly into 1,440 minutes."
    : retention * 60 < interval ? "Retention must cover at least one window."
    : count > 10000 ? "Choose a longer window or shorter retention to keep at most 10,000 snapshots."
    : "";
  $("#estimate").textContent = invalid || "Up to " + counted(count, "snapshot") + " · UTC boundaries";
  $("#estimate").classList.toggle("caution", !!invalid);
  const exchange = $("#exchange").value;
  const feed = $("#feed").value;
  $("#settings .primary").disabled = !!invalid || !supportsFeed(exchange, $("#market").value, feed) || !symbols.includes(normalize($("#pair").value));
  const locked = $("#exchange").disabled && !$("#settings .book-options").hidden;
  $("#feed-info").textContent = feedInfo({exchange, market: $("#market").value, feed, ...bookSettings.values()}) +
    (locked ? " Choose New stream to use different book settings." : "");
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
  $("#settings").reset();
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
  $("#interval").disabled = !!s && !!(s.snapshot_count || s.current_rows);
  $("#interval").title = $("#interval").disabled ? "Clear cached data to change the window." : "";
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
  bookSettings.configure($("#exchange").value, $("#market").value, $("#feed").value);
  estimate();
};
for (const field of ["interval", "retention", "update-ms"]) $("#" + field).oninput = estimate;
$("#settings").onsubmit = async event => {
  event.preventDefault();
  const submit = $("#settings .primary");
  if (submit.disabled || !supportsFeed($("#exchange").value, $("#market").value, $("#feed").value)) return;
  submit.disabled = true;
  try {
    const data = {
      exchange: $("#exchange").value,
      market: $("#market").value,
      symbol: normalize($("#pair").value),
      feed: $("#feed").value,
      ...bookSettings.values(),
      interval_minutes: Number($("#interval").value),
      retention_hours: Number($("#retention").value),
    };
    await request("/subscriptions", "POST", data);
    dismiss($("#subscribe"));
    showNotice(data.symbol + " subscription saved.");
    refresh();
  } catch (e) {
    error($("#settings"), e.message);
  } finally {
    estimate();
  }
};

let snapshotRequest = 0;
const pageSize = 20;
const source = () => streams.find(s => s.id === selected);
function renderSnapshots() {
  const pages = Math.ceil(snapshots.length / pageSize);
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
  const next = hasNextClose(s) ? " · Next close " + stamp(s.next_close_ms) + " UTC" : "";
  $("#coverage").textContent = counted(snapshots.length, "snapshot") + " · " + s.interval_minutes + " min · " + s.retention_hours + " h retention · NDJSON.gz" + next;
  if (s.integrity?.quarantined_windows) $("#coverage").append(element("span", "coverage-note failed", quarantineNote(s)));
  if (hasSequence(s)) {
    $("#coverage").append(element("span", "coverage-note",
      "Binance backfill runs automatically. A window may still be partial with zero missing IDs."));
  } else if (checksHistory(s)) {
    $("#coverage").append(element("span", "coverage-note", historyNote(s)));
  } else if (!isTradeFeed(s.feed)) {
    $("#coverage").append(element("span", "coverage-note", feedInfo(s)));
  }
  if (!snapshots.length) {
    $("#files").replaceChildren(empty("No closed snapshots", s.feed === "liquidations"
      ? "A snapshot appears after a window with reported liquidation orders closes."
      : "Completed windows will appear here after the service packs them."));
    return;
  }
  const rows = snapshots.slice(snapshotPage * pageSize, (snapshotPage + 1) * pageSize).map(file => [
    element("div", "", stamp(file.start_ms), element("span", "sub", "to " + stamp(file.end_ms))),
    element("div", "", number(file.rows), element("span", "sub", bytes(file.bytes))),
    element("div", "", element("span", file.partial || (hasSequence(s) && file.gaps) ? "caution" : "", file.partial ? "Partial" : "Closed"),
      isTradeFeed(s.feed) ? element("span", "sub", coverageText(s, file)) : ""),
    element("div", "row", button("Preview", () => preview(s, file), "link"),
      button("Download", () => download(s, file.start_ms, file.end_ms, true))),
  ]);
  $("#files").replaceChildren(table(["Window (UTC)", "Rows", "Coverage", "Actions"], rows));
}
async function loadSnapshots() {
  const id = ++snapshotRequest;
  if (!selected) { renderSnapshots(); return; }
  const s = source();
  if (!snapshots.length) {
    $("#files").replaceChildren(empty("Loading snapshots…", streamName(s)));
    $("#coverage").hidden = $("#pagination").hidden = $("#download").disabled = true;
  }
  try {
    const data = await request(streamPath(s) + "/snapshots");
    if (id !== snapshotRequest || selected !== s.id) return;
    snapshots = data.snapshots.reverse();
    renderSnapshots();
  } catch (e) {
    if (id !== snapshotRequest || selected !== s.id) return;
    snapshots = [];
    $("#download").disabled = $("#pagination").hidden = $("#coverage").hidden = true;
    $("#files").replaceChildren(empty("Snapshots unavailable", e.message));
  }
}
$("#source").onchange = () => {
  selected = $("#source").value;
  snapshots = [];
  snapshotPage = 0;
  loadSnapshots();
};
$("#newer").onclick = () => { snapshotPage--; renderSnapshots(); };
$("#older").onclick = () => { snapshotPage++; renderSnapshots(); };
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
  if (feed === "book_ticker") {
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
  field("Source (UTC)", "source_ms", time, true);
  field("Event (UTC)", "event_ms", time, true);
  field("ID", "id", id => element("span", "trade-id", id), true);
  const preview = table(columns.map(c => c.title), records.map(row => columns.map(c => c.render(row))), false);
  preview.tabIndex = 0;
  preview.setAttribute("aria-label", feedName(feed) + " preview");
  return preview;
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
  $("#detail-content").replaceChildren(target);
  $("#detail").showModal();
  try {
    const data = await request(streamPath(s) + "/snapshots/" + file.start_ms + "/preview");
    const rows = trades ? data.trades : data.records;
    if (!Array.isArray(rows)) throw new Error("Unexpected snapshot format.");
    info.textContent = counted(rows.length, "preview row") + " from the compressed snapshot.";
    if (!rows.length) return;
    if (!trades) target.append(element("p", "hint", feedInfo(s)));
    target.append(trades ? tradePreview(rows, file) : recordPreview(s.feed, rows),
      element("details", "", element("summary", "", "View JSON Lines"),
        element("pre", "", rows.map(row => JSON.stringify(row)).join("\n"))));
  } catch (e) {
    info.textContent = e.message;
  }
}
const iso = ms => new Date(ms).toISOString().slice(0, 16);
const utc = field => $(field).valueAsNumber;
function updateRange() {
  const from = utc("#from");
  const to = utc("#to");
  const bySource = $("#time-basis").value === "source_ms";
  // Mirror Snapshot::source_overlap. Unknown times cannot exclude a window.
  const indexed = f => f.source_rows === f.rows && f.source_min_ms != null && f.source_max_ms != null;
  const files = snapshots.filter(f => bySource
    ? !indexed(f) || (f.source_max_ms >= from && f.source_min_ms < to)
    : f.end_ms > from && f.start_ms < to);
  const valid = from < to && files.length > 0;
  const size = files.reduce((total, item) => total + item.bytes, 0);
  const s = source();
  const sum = field => files.reduce((total, item) => total + (item[field] ?? 0), 0);
  const notes = [];
  if (isTradeFeed(s.feed)) notes.push(hasSequence(s) ? counted(sum("gaps"), "missing ID") : "ID gaps unknown");
  if (canRecover(s)) notes.push(number(sum("recovered")) + " recovered");
  const pending = sum("pending_checks");
  if (pending) notes.push(counted(pending, "pending check"));
  $("#size").textContent = valid
    ? [counted(files.length, "whole window"), bytes(size), "NDJSON.gz", ...notes].join(" · ") +
      ". Filter individual rows after download." +
      (bySource && files.some(f => !indexed(f)) ? " Includes windows with unknown source times." : "") +
      (files.some(f => f.partial) ? " Includes partial windows." : "") +
      (!window.showSaveFilePicker ? " Your browser buffers the file in memory." : "")
    : "Select a time range that includes at least one closed snapshot.";
  $("#range .primary").disabled = !valid;
}
$("#download").onclick = () => {
  $("#range-name").textContent = streamName(source());
  $("#time-basis").value = "received_ms";
  $("#from").value = iso(snapshots.at(-1).start_ms);
  $("#to").value = iso(snapshots[0].end_ms);
  updateRange();
  $("#range").showModal();
};
$("#from").oninput = $("#to").oninput = $("#time-basis").oninput = updateRange;
$("#period").onsubmit = event => {
  event.preventDefault();
  download(source(), utc("#from"), utc("#to"), false, $("#time-basis").value);
};
async function saveBody(body, target, name, signal) {
  if (target) {
    await body.pipeTo(await target.createWritable(), {signal});
  } else {
    const link = document.createElement("a");
    const blob = await new Response(body).blob();
    signal.throwIfAborted();
    link.href = URL.createObjectURL(blob);
    link.download = name;
    link.click();
    setTimeout(() => URL.revokeObjectURL(link.href), 60000);
  }
}
async function download(s, from, to, single, basis = "received_ms") {
  const bySource = basis === "source_ms";
  const suffix = bySource ? "&time_basis=source_ms" : "";
  const path = streamPath(s) + (single ? "/snapshots/" + from : "/download?from_ms=" + from + "&to_ms=" + to + suffix);
  const name = [s.id + (bySource ? "-source" : ""), from, to].join("-") + ".ndjson.gz";
  const current = session;
  try {
    const target = window.showSaveFilePicker && await window.showSaveFilePicker({suggestedName: name});
    if (session !== current) return;
    dismiss($("#range"));
    showNotice("Downloading " + s.symbol + "…");
    const body = await request(path, "GET", undefined, true);
    await saveBody(body, target, name, current.abort.signal);
    showNotice("Download ready · " + name);
  } catch (e) {
    if (e.name === "AbortError" || current !== session) return;
    if ($("#range").open) error($("#period"), e.message);
    else showNotice(e.message);
  }
}

function change(title, warning, action, path, method = "POST", data) {
  if (!canManage()) return;
  const modal = $("#confirm");
  $("#question").textContent = title;
  $("#warning").textContent = warning;
  $("#accept").textContent = action;
  $("#accept").className = ["Resume", "Pause", "Restart", "Create token"].includes(action) ? "primary" : "danger";
  modal.showModal();
  const form = modal.querySelector("form");
  form.onsubmit = async event => {
    event.preventDefault();
    $("#accept").disabled = true;
    form.querySelector("[data-close]").disabled = true;
    modal.oncancel = e => e.preventDefault();
    try {
      const result = await request(path, method, data);
      dismiss(modal);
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
      error(form, e.message);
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
