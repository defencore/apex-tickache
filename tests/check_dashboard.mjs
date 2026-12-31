// Exercise the embedded dashboard over a private loopback port. Disabled
// subscriptions expose the real stream routes without contacting a venue.
import assert from "node:assert/strict";
import {spawn} from "node:child_process";
import {once} from "node:events";
import {mkdir, mkdtemp, readFile, rm, writeFile} from "node:fs/promises";
import {createHash} from "node:crypto";
import {gzipSync} from "node:zlib";
import {tmpdir} from "node:os";
import {join, resolve} from "node:path";
import {setTimeout as sleep} from "node:timers/promises";

const binary = resolve(process.argv[2] ?? "target/debug/apex-tickache");
const chrome = process.env.CHROME_BIN || (process.platform === "darwin"
  ? "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" : "google-chrome");
const root = await mkdtemp(join(tmpdir(), "tickache-ui-"));
const env = Object.fromEntries(Object.entries(process.env).filter(([key]) =>
  !key.startsWith("TICKACHE_") && !key.startsWith("WATCHDOG_") && key !== "NOTIFY_SOCKET"));
const children = [];

function start(program, args, options) {
  const child = spawn(program, args, {cwd: root, env, ...options});
  child.on("error", error => { child.startError = error; });
  children.push(child);
  return child;
}

async function until(check, label) {
  for (let i = 0; i < 200; i++) {
    for (const child of children) {
      if (child.startError) throw child.startError;
      if (child.exitCode != null) throw new Error("Child process exited while waiting for " + label);
    }
    if (await check()) return;
    await sleep(75);
  }
  throw new Error("Timed out waiting for " + label);
}

// Chrome DevTools Protocol over private pipes. No listening debug port.
async function browser() {
  const process = start(chrome, [
    "--headless=new", "--disable-background-networking", "--disable-extensions", "--disable-dev-shm-usage",
    "--no-first-run", "--disable-sync", "--no-default-browser-check", "--remote-debugging-pipe",
    "--user-data-dir=" + join(root, "profile"), "about:blank",
  ], {stdio: ["ignore", "ignore", "ignore", "pipe", "pipe"]});
  const pending = new Map();
  const errors = [];
  let sequence = 0, buffer = "", sessionId;
  let loaded;
  process.once("exit", (code, signal) => {
    const error = {message: "Browser exited " + (signal ?? code)};
    for (const respond of pending.values()) respond({error});
  });
  process.stdio[4].setEncoding("utf8").on("data", chunk => {
    buffer += chunk;
    let boundary;
    while ((boundary = buffer.indexOf("\0")) >= 0) {
      const event = JSON.parse(buffer.slice(0, boundary));
      buffer = buffer.slice(boundary + 1);
      if (event.method === "Runtime.exceptionThrown") errors.push(event.params.exceptionDetails.text);
      if (event.method === "Page.loadEventFired" && event.sessionId === sessionId) loaded?.();
      pending.get(event.id)?.(event);
    }
  });
  function call(method, params = {}) {
    const id = ++sequence;
    // Preserve the caller across timer callbacks without logging evaluated
    // expressions, which can contain the ephemeral recorder token.
    const timeout = new Error("No reply to " + method);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        pending.delete(id);
        reject(timeout);
      }, 15000);
      pending.set(id, event => {
        clearTimeout(timer);
        pending.delete(id);
        if (event.error) reject(new Error(event.error.message));
        else resolve(event.result);
      });
      process.stdio[3].write(JSON.stringify({id, sessionId, method, params}) + "\0");
    });
  }
  const {targetId} = await call("Target.createTarget", {url: "about:blank"});
  ({sessionId} = await call("Target.attachToTarget", {targetId, flatten: true}));
  await call("Runtime.enable");
  await call("Page.enable");
  // History intentionally suspends its queue requests in hidden tabs.
  await call("Page.bringToFront");
  async function navigate(url) {
    // Page.navigate acknowledges the request before Chrome replaces the
    // blank page's execution context. Do not evaluate in that context.
    let complete = false;
    loaded = () => { complete = true; };
    const result = await call("Page.navigate", {url});
    if (result.errorText) throw new Error("Dashboard navigation failed");
    await until(() => complete, "dashboard page load");
    loaded = null;
  }
  async function evaluate(expression) {
    const reply = await call("Runtime.evaluate", {expression, returnByValue: true, awaitPromise: true});
    if (reply.exceptionDetails) {
      const details = reply.exceptionDetails;
      throw new Error(details.exception?.description?.split("\n")[0] ?? details.text);
    }
    return reply.result.value;
  }
  return {call, evaluate, errors, navigate};
}

try {
  const config = {exchange: "binance", market: "futures", symbol: "SOLUSDT",
    feed: "agg_trades", interval_minutes: 15, retention_hours: 48};
  const candles = {...config, feed: "kline", kline_interval: "1m", interval_minutes: 1440};
  // Use public captures to exercise discovery independently of the job queue.
  const schemas = JSON.parse(await readFile(new URL("../web/history-schemas.json", import.meta.url), "utf8"));
  async function saveCapture(key, from, to, version, row) {
    const folder = join(root, "exports", key, String(from));
    await mkdir(folder, {recursive: true});
    const payload = gzipSync(JSON.stringify(row) + "\n");
    const digest = createHash("sha256").update(payload).digest("hex");
    await writeFile(join(folder, "data.ndjson.gz"), payload);
    await writeFile(join(folder, "part.json"), JSON.stringify({
      from_ms: from, to_ms: to, rows: 1, bytes: payload.length,
      missing_bars: 0, sha256: digest, schema_version: version,
    }));
    return {payload, digest};
  }
  const capture = schemas["binance.futures.trades.archive"].example;
  const trade = JSON.parse(capture.row);
  const savedStart = trade.trade_ms;
  const savedKey = ["binance", "futures", capture.symbol, "trades", "archive", savedStart, savedStart + 1, "v1"].join("-");
  const {payload, digest} = await saveCapture(savedKey, savedStart, savedStart + 1, 1, trade);
  const candleCapture = schemas["binance.futures.kline.samples"].example;
  const bar = JSON.parse(candleCapture.row);
  const barKey = ["binance", "futures", candleCapture.symbol, "kline", bar.interval, "samples", bar.open_ms, bar.close_ms + 1, "v2"].join("-");
  await writeFile(join(root, "subscriptions.json"), JSON.stringify([
    {config, enabled: false}, {config: candles, enabled: false},
  ]));
  const recorder = start(binary, [], {
    env: {...env, TICKACHE_DATA_DIR: root, TICKACHE_BIND: "127.0.0.1:0"},
    stdio: ["ignore", "pipe", "pipe"],
  });
  let log = "";
  for (const stream of [recorder.stdout, recorder.stderr]) stream.on("data", chunk => { log += chunk; });
  const address = () => log.match(/ready address=127\.0\.0\.1:(\d+)/)?.[1];
  await until(address, "local recorder");
  const port = Number(address());
  assert(port > 1024 && port !== 8787);
  const token = (await readFile(join(root, "token"), "utf8")).trim();
  const {call, evaluate, errors, navigate} = await browser();
  const run = (fn, ...args) => evaluate("(" + fn + ")(..." + JSON.stringify(args) + ")");
  const wait = selector => until(() => run(s => !!document.querySelector(s), selector), selector);
  await navigate("http://127.0.0.1:" + port + "/");
  await until(() => evaluate('!document.hidden && document.readyState === "complete" && !!document.querySelector("#connect")'), "visible login");
  await run(key => {
    window.controls = {
      el: id => document.getElementById(id),
      show: name => document.querySelector("[data-view=" + name + "]").click(),
      fill(id, value, kind = "input") {
        const input = document.getElementById(id);
        input.value = value;
        if (input.value !== value) throw Error("Invalid test selection " + id);
        input.dispatchEvent(new Event(kind, {bubbles: true}));
      },
      select: (id, value) => controls.fill(id, value, "change"),
      calendarDay(ms) {
        const date = new Date(ms);
        controls.select("history-calendar-year", String(date.getUTCFullYear()));
        controls.select("history-calendar-month", String(date.getUTCMonth()));
        return controls.el("history-calendar").querySelector('button[data-date="' + date.toISOString().slice(0, 10) + '"]');
      },
    };
    const {el} = controls;
    el("endpoint").value = location.origin;
    el("token").value = key;
    el("connect").requestSubmit();
  }, token);
  await wait("nav:not([hidden])");
  assert(await run(() => {
    const saved = streams[0];
    const resume = {path: "/subscriptions", method: "POST", body: config(saved)};
    const edit = curlCommand({...resume, ...subscriptionConditions(saved)});
    const create = curlCommand({...resume, ...subscriptionConditions()});
    return /^[0-9a-f]{64}$/.test(saved.config_version) && savedSubscription(config(saved)) === saved &&
      edit.includes('If-Match: "' + saved.config_version + '"') && !edit.includes("If-None-Match") &&
      create.includes("If-None-Match: *") && !create.includes("If-Match:") &&
      edit.includes('"cache_policy"') && !archiveEstimate(saved, saved.interval_minutes);
  }), "Saved settings must keep the policy and revision. New subscriptions must be create-only");
  assert(await run(() => {
    const {el} = controls;
    const budget = el("cache-mib"), trim = el("cache-trim");
    configureCachePolicy();
    try {
      if (el("cache-policy").hidden || trim.checked || !trim.disabled || readCachePolicy().max_bytes !== 0) return false;
      budget.value = "16.5";
      el("cache-priority").value = "high";
      const configured = readCachePolicy();
      if (configured.max_bytes !== 17301504 || configured.priority !== "high" || configured.auto_trim || trim.disabled) return false;
      trim.checked = true;
      const optedIn = readCachePolicy();
      if (!optedIn.auto_trim) return false;
      budget.value = "0";
      if (readCachePolicy().auto_trim || !trim.disabled) return false;
      configureCachePolicy(optedIn);
      return budget.value === "16.5" && trim.checked && !trim.disabled && el("cache-priority").value === "high";
    } finally {
      configureCachePolicy();
    }
  }), "Stream budgets must round-trip in MiB and never enable early deletion implicitly");
  // Exercise the full u64 transport domain without generating market records.
  assert(await run(() => {
    const lines = [];
    const text = '{"max":18446744073709551615,"text":"0027","nested":{"brace":"}"}}';
    const obj = snapshotJson("[" + text + "]")[0];
    snapshotJson('{"rows":[' + text + ']}', lines);
    return obj.max === "18446744073709551615" && obj.text === "0027" && lines[0] === text;
  }));
  assert(await run(async () => {
    // Feed real bytes through the download guard. A busy destination must
    // not exhaust the deadline while no upstream read is pending.
    const body = (await fetch("/schemas.json")).body;
    const stream = guardDownload(body, 100);
    await new Promise(resolve => setTimeout(resolve, 150));
    const catalog = await new Response(stream).json();
    if (!catalog.binance) return false;
    let cancelled = false;
    const idle = new ReadableStream({cancel() { cancelled = true; }});
    try {
      await guardDownload(idle, 10).getReader().read();
      return false;
    } catch (error) {
      return cancelled && error.message.includes("stalled");
    }
  }), "Only a stalled upstream read should time out");
  // The expanded panel only needs one report, including for a paused stream.
  const streamUrl = await run(() => {
    performance.clearResourceTimings();
    document.querySelector("#stream-list tbody tr button:last-of-type").click();
    document.querySelector("#detail .quality").open = true;
    return apiUrl(streamPath(streams[0]));
  });
  await until(() => run(url => performance.getEntriesByName(url).length > 0, streamUrl), "focused stream report");
  assert(await run(() => {
    const panel = document.querySelector("#detail .quality");
    const labels = [...panel.querySelectorAll("dt")].map(node => node.textContent);
    const ok = !performance.getEntriesByName(apiUrl("/subscriptions")).length &&
      !panel.querySelector(":scope > .caution:not([hidden])") &&
      labels.includes("Bytes verified") && labels.includes("Pending archive revisions") &&
      panel.textContent.includes("Receipts taking");
    controls.el("detail").close();
    return ok;
  }), "The performance panel should avoid a full subscription list");
  await run(() => {
    const stream = streams.find(s => s.feed === "agg_trades");
    streamDetail(stream);
    controls.el("archive-check").open = true;
  });
  await wait("#archive-check dl");
  assert(await run(() => {
    const {el} = controls;
    const from = el("archive-from"), to = el("archive-to");
    const day = 86400000;
    const end = Math.floor(serverNow() / day) * day;
    if (!el("archive-check").textContent.includes("Unchecked") ||
        from.valueAsNumber !== end - day || to.valueAsNumber !== end) return false;
    from.valueAsNumber -= day;
    el("archive-submit").click();
    if (el("confirm").open || !el("archive-check").textContent.includes("24 hours")) return false;
    from.valueAsNumber = end - 900000;
    el("archive-submit").click();
    return el("confirm").open && el("warning").textContent.includes("low-priority History") &&
      el("warning").textContent.includes(preciseStamp(end - 900000)) &&
      el("warning").textContent.includes(preciseStamp(end));
  }), "Archive checks require valid closed UTC bounds and explicit confirmation");
  // The real disabled stream has no closed receipts. The recorder must
  // reject before downloading an exchange archive or submitting a job.
  await run(() => controls.el("accept").click());
  await wait("#confirm .error:not([hidden])");
  assert(await run(() => {
    const message = controls.el("confirm").querySelector(".error").textContent;
    controls.el("confirm").close();
    controls.el("detail").close();
    return message.includes("No matching closed receipts");
  }), "A rejected archive comparison must show the recorder error");
  assert(await run(() => {
    const stream = streams.find(s => s.feed === "kline");
    streamDetail(stream);
    if (controls.el("archive-check")) return false;
    const labels = [...document.querySelectorAll("#detail .quality dt")].map(node => node.textContent);
    controls.el("detail").close();
    return Object.hasOwn(stream.quality, "last_poll_ms") && labels.includes("Last successful poll (UTC)") &&
      labels.includes("Last candle change (UTC)") && !labels.includes("Since receipt");
  }), "Kline timing should separate the last successful poll from the last candle change");
  assert(await run(() => qualityWarning("healthy", true) === "Clock skew" &&
    qualityWarning("clock_skew") === "Clock skew" && qualityWarning("book_anomaly") === "Book anomaly" &&
    qualityWarning("slow") === "High latency" && !qualityWarning("healthy")),
  "Rolling warnings should remain visible even when a feed is ready");
  assert(await run(async () => {
    const {el, fill} = controls;
    // Exercise the picker with symbols from real captures without querying a venue.
    const catalog = await (await fetch("/schemas.json")).json();
    const saved = symbols;
    try {
      symbols = Object.values(catalog).flatMap(market =>
        Object.values(market).map(row => row.example?.symbol).filter(Boolean));
      configureFeeds("agg_trades");
      el("subscribe").showModal();
      el("browse").click();
      const list = el("pairs");
      const press = key => document.activeElement.dispatchEvent(new KeyboardEvent("keydown", {key, bubbles: true}));
      const page = () => [...list.children].map(option => option.textContent);
      if (list.childElementCount !== 50 || el("pair-nav").hidden || !el("pair-prev").disabled) return false;
      const seen = page();
      el("pair").focus();
      press("ArrowDown");
      if (document.activeElement !== list.firstChild) return false;
      while (seen.length < symbols.length) {
        press("PageDown");
        if (el("pair-prev").disabled || document.activeElement !== list.firstChild ||
            !list.childElementCount || list.childElementCount > 50) return false;
        seen.push(...page());
      }
      if (!el("pair-next").disabled || seen.join() !== symbols.join()) return false;
      press("PageUp");
      if (el("pair-next").disabled || document.activeElement !== list.firstChild) return false;
      press("ArrowUp");
      if (document.activeElement !== el("pair")) return false;
      fill("pair", "sol/usdt");
      if (list.firstChild.textContent !== "SOLUSDT" || !el("pair-nav").hidden) return false;
      list.firstChild.click();
      return list.hidden && el("pair").value === "SOLUSDT" && el("browse").getAttribute("aria-expanded") === "false";
    } finally {
      symbols = saved;
      el("subscribe").close();
      el("settings").reset();
    }
  }), "Keyboard paging should reach every pair and filtering should reset the page");
  await run(() => {
    performance.clearResourceTimings();
    controls.show("snapshots");
  });
  await until(() => run(() => controls.el("files").textContent.includes("No closed snapshots")), "snapshot page");
  assert(await run(async () => {
    const stream = source();
    const page = performance.getEntriesByName(apiUrl(streamPath(stream) + "/snapshots?order=desc&limit=20"));
    const summary = await request(snapshotPath(stream, {version: manifestVersion, summary: true}));
    return page.length > 0 && summary.total_count === 0 && summary.summary?.bytes === 0 &&
      summary.manifest_version === manifestVersion && controls.el("download").disabled;
  }), "The dashboard should fetch a bounded latest page and request totals separately");
  await run(() => {
    controls.show("api");
    controls.select("api-operation", "streamDetails");
    controls.el("api-send").click();
  });
  await wait("#api-response:not([hidden])");
  assert(await run(url => {
    const {el} = controls;
    const value = JSON.parse(el("api-response").textContent);
    return value.id === streams[0].id && value.state === "paused" &&
      !!value.quality && el("api-command").textContent.includes(url);
  }, streamUrl), "Stream details should return the selected report directly");
  assert(await run(async () => {
    const {el, select} = controls;
    performance.clearResourceTimings();
    await refresh(true);
    if (performance.getEntriesByName(apiUrl("/status")).length) return false;
    for (const operation of ["pause", "forget", "clear", "clearAll"]) {
      select("api-operation", operation);
      const tag = operation === "clearAll" ? session.cacheVersion :
        streams.find(s => s.id === el("api-stream").value).mutation_version;
      if (!/^[0-9a-f]{64}$/.test(tag) || !el("api-command").textContent.includes('If-Match: "' + tag + '"')) return false;
    }
    return true;
  }), "The API guide should suspend status polling and pin each destructive curl example to its own revision");
  assert(await run(() => {
    const {el, select} = controls;
    select("api-operation", "rangeCoverage");
    const stream = el("api-stream");
    return stream.options.length === streams.length && !!el("api-manifest-version") &&
      el("api-command").textContent.includes("/coverage?id=" + encodeURIComponent(stream.value));
  }), "Period coverage should offer every saved stream and pin an optional manifest version");
  await run(() => controls.select("api-operation", "list"));
  await wait("#api-after-start");
  assert(await run(() => {
    const instance = session.clearInstance;
    const key = instance + "-" + crypto.randomUUID().replaceAll("-", "");
    const operation = {id: key};
    const report = state => ({instance_id: instance, cache_clears: [{clear_id: key, state}]});
    return /^[a-f0-9]{32}$/.test(instance) &&
      ["running", "completed", "failed"].every(state => clearReceipt(report(state), operation)?.state === state) &&
      !clearReceipt({...report("completed"), instance_id: "changed"}, operation) &&
      !clearReceipt({instance_id: instance, cache_clears: []}, operation) &&
      !clearReceipt(report("completed"), {id: null});
  }), "A lost clear reply should be resolved by the same instance and receipt only");
  assert(await run(async () => {
    const read = (path, status, body = null) =>
      readJson(new Response(body, {status}), session, "DELETE", false, path);
    for (const path of ["/cache", "/cache?clear_id=key", "/cache/stream?clear_id=key", "/history/series/key/parts?parts=1&bytes=64"]) {
      await read(path, 204);
      for (const status of [401, 403, 409, 412]) {
        const error = await read(path, status).catch(e => e);
        if (error?.status !== status) return false;
      }
      for (const status of [200, 202]) {
        const error = await read(path, status, status === 200 ? "<html>" : "{}").catch(e => e);
        if (!(error instanceof Error) || error.status) return false;
      }
    }
    return (await read("/history/jobs/id", 200, "{}")) != null;
  }), "Only 204 confirms a cache clear or saved export deletion. Preserve HTTP rejection codes");
  assert(await run(() => candleCounts({pending_intervals: 1, overdue_intervals: 0}) === "1 pending close" &&
    candleCounts({pending_intervals: 0, overdue_intervals: 2}) === "2 overdue closes" &&
    candleCounts({missing_intervals: 1}) === "1 pending close" &&
    overdueCandles({missing_intervals: 1, overdue_intervals: 0}) === 0 &&
    overdueCandles({missing_intervals: 3, overdue_intervals: 2}) === 2 &&
    overdueCandles({missing_intervals: 1}) === 1
  ), "Distinguish pending and overdue candles and support older recorders");
  assert(await run(() => {
    const {el, fill} = controls;
    const command = el("api-command");
    if (el("api-limit").value !== "50" || !command.textContent.includes("limit=50")) return false;
    fill("api-limit", "100");
    if (!command.textContent.includes("limit=100")) return false;
    fill("api-limit", "");
    return command.textContent.includes("limit=50");
  }), "The API guide should use a bounded page for both default and cleared limits");
  assert(await run(async () => {
    const large = await apiPreviewText(await fetch("/schemas.json"));
    const small = await apiPreviewText(await fetch("/mark.svg"));
    return large.truncated && new TextEncoder().encode(large.text).length <= 256 * 1024 &&
      !small.truncated && small.text.includes("<svg");
  }), "The API preview should cap large responses and retain complete small files");
  assert(await run(() =>
    historyPollDelay([], false, 0) === 20000 && historyPollDelay([], true, 0) === 2000 &&
    historyPollDelay([{state: "running"}], false, 0) === 2000 &&
    historyPollDelay([{state: "failed", retry_at_ms: 500, expires_ms: 700}], false, 0) === 500 &&
    historyPollDelay([{state: "failed", retry_at_ms: 500, expires_ms: 700}], false, 600) === 250
  ), "History should slow down when idle and refresh at retry or expiry deadlines");
  for (const change of [
    ["api-order", "desc", "change"],
    ["api-time-basis", "source_ms", "change"],
    ["api-from", "2026-01-01T00:00"],
    ["api-to", "2026-01-02T00:00"],
  ]) {
    assert(await run(edit => {
      const {fill, el} = controls;
      fill("api-after-start", "1700000000000");
      const command = el("api-command");
      const before = command.textContent.includes("after_start_ms=");
      fill(...edit);
      return before && !el("api-after-start").value && !command.textContent.includes("after_start_ms=");
    }, change), "Snapshot cursor should reset after changing " + change[0]);
  }
  assert(await run(() => {
    controls.select("api-summary", "true");
    const command = controls.el("api-command").textContent;
    return command.includes("order=desc") && command.includes("summary=true");
  }), "The API guide should include the selected order and summary");
  await run(() => controls.select("api-operation", "archiveCheckStart"));
  await wait("#api-from");
  assert(await run(() => {
    const {fill, el, select} = controls;
    const command = el("api-command");
    if (!command.textContent.includes("/archive-check") || !command.textContent.includes("--data-raw '{}'")) return false;
    const end = Math.floor(serverNow() / 86400000) * 86400000;
    fill("api-from", iso(end - 900000));
    if (!el("api-copy").disabled) return false;
    fill("api-to", iso(end));
    if (!command.textContent.includes('"from_ms": ' + (end - 900000)) ||
        !command.textContent.includes('"to_ms": ' + end)) return false;
    select("api-operation", "archiveCheck");
    return command.textContent.includes("/archive-check") && !command.textContent.includes("--data-raw");
  }), "Archive check examples should use a complete UTC range or the previous UTC day");
  await run(() => controls.select("api-operation", "replay"));
  await wait("#api-verify");
  assert(await run(() => {
    const {select, fill, el} = controls;
    fill("api-after-id", "18446744073709551614");
    const command = el("api-command");
    if (command.textContent.includes("verify=")) return false;
    select("api-verify", "blocks");
    const indexed = command.textContent.includes("verify=blocks") &&
      command.textContent.includes("after_id=18446744073709551614");
    select("api-verify", "full");
    return indexed && !command.textContent.includes("verify=");
  }), "Block verification should be opt-in and preserve the full cursor");
  assert(await run(() => {
    const {select, fill, el} = controls;
    select("api-operation", "replayStream");
    fill("api-after-id", "18446744073709551614");
    fill("api-through-id", "18446744073709551615");
    const command = el("api-command").textContent;
    return document.querySelector(".api-test").hidden && !el("api-warning").hidden &&
      !el("api-copy").disabled && command.includes("--remove-on-error") && command.includes("--output") &&
      command.includes("--dump-header -") &&
      command.includes("/replay/stream?after_id=18446744073709551614&through_id=18446744073709551615");
  }), "Sealed replay must offer a file command without an inactive test button");
  await run(() => controls.select("api-operation", "historyResources"));
  await wait("#api-resource-scratch_bytes");
  assert(await run(() => {
    const {fill, el} = controls;
    fill("api-resource-scratch_bytes", "17179869184");
    const command = el("api-command").textContent;
    return command.includes("/history/resources") && command.includes('"scratch_bytes": 17179869184') &&
      command.includes('"raw_cache_limit": 268435456') && document.querySelector(".api-test").hidden;
  }), "Resource limit commands must include all five values and require explicit execution");
  await run(() => controls.select("api-operation", "historyLimits"));
  await wait("#api-range-daily_files");
  assert(await run(() => {
    const {fill, el} = controls;
    fill("api-range-daily_files", "367");
    const command = el("api-command").textContent;
    return command.includes("/history/limits") && command.includes('"daily_files": 367') &&
      command.includes('"hourly_files": 24') && document.querySelector(".api-test").hidden;
  }), "History limit changes should be copy-only with a complete JSON body");
  await run(() => controls.select("api-operation", "historyDownload"));
  await wait("#api-history-source");
  assert(await run(() => {
    const {select, fill, el} = controls;
    select("api-feed", "agg_trades");
    select("api-history-source", "recent");
    fill("api-history-after-id", "18446744073709551614");
    const command = el("api-command");
    const before = command.textContent.includes("--dump-header -") &&
      command.textContent.includes("after_id=18446744073709551614");
    select("api-feed", "trades");
    return before && !command.textContent.includes("after_id=");
  }), "History download should display headers and preserve only applicable cursors");
  await run(() => controls.select("api-operation", "historySeries"));
  await wait("#api-history-source");
  assert(await run(() => {
    const {select, fill, el} = controls;
    select("api-source", "binance-futures");
    select("api-feed", "trades");
    fill("api-symbol", "SOLUSDT");
    const start = Date.UTC(2023, 0, 1), end = Date.UTC(2025, 0, 1);
    fill("api-from", iso(start));
    fill("api-to", iso(end));
    const command = el("api-command").textContent;
    const archive = command.includes("--request POST") && command.includes("/history/series?order=newest_first") &&
      command.includes('"from_ms": ' + start) && command.includes('"to_ms": ' + end) &&
      command.includes('"source": "archive"') && command.includes('"conversion": "sequential"') &&
      !command.includes("--output") && document.querySelector(".api-test").hidden &&
      el("api-history-conversion").parentElement.hidden;
    select("api-history-order", "oldest_first");
    if (!el("api-command").textContent.includes("/history/series?order=oldest_first")) return false;
    select("api-feed", "kline");
    fill("api-from", iso(start));
    fill("api-to", iso(end));
    const candles = el("api-command").textContent;
    fill("api-from", iso(end));
    return archive && candles.includes('"source": "samples"') && candles.includes('"kline_interval"') &&
      candles.includes('"from_ms": ' + start) && el("api-copy").disabled;
  }), "Server export commands must accept multiple years without a browser transfer and still validate the UTC range");
  await run(() => controls.select("api-operation", "historySeriesCancel"));
  await until(() => run(() => controls.el("api-hint").textContent.includes("No server export")), "empty server export queue");
  assert(await run(() => controls.el("api-copy").disabled && document.querySelector(".api-test").hidden),
    "Cancel requires an actual running server export");
  await run(() => controls.select("api-operation", "historySeriesDelete"));
  await wait("#api-series-bytes");
  assert(await run(({key, size}) => {
    const {el, fill} = controls;
    if (!el("api-copy").disabled || el("api-series-key").value) return false;
    fill("api-series-key", key);
    fill("api-series-parts", "1");
    if (!el("api-copy").disabled) return false;
    fill("api-series-bytes", String(size));
    const command = el("api-command").textContent;
    return document.querySelector(".api-test").hidden && command.includes("--request DELETE") &&
      command.includes("/history/series/" + key + "/parts?parts=1&bytes=" + size);
  }, {key: savedKey, size: payload.length}), "Permanent deletion must be copy-only with an explicit key and inventory totals");
  for (const [operation, post] of [["historyQuality", false], ["historyQualityCheck", true]]) {
    await run(id => controls.select("api-operation", id), operation);
    await wait("#api-series-key");
    assert(await run(({key, post}) => {
      const {el, fill} = controls;
      fill("api-series-key", key);
      const command = el("api-command").textContent;
      const valid = command.includes("/history/series/" + key + "/quality") &&
        command.includes("--request POST") === post && document.querySelector(".api-test").hidden === post &&
        !el("api-series-from") && !el("api-series-limit");
      fill("api-series-key", "../" + key);
      return valid && el("api-copy").disabled;
    }, {key: barKey, post}), "Report requests need just a valid key. Only the GET should be runnable in the guide");
  }
  for (const [operation, download] of [["historyPart", false], ["historyPartDownload", true]]) {
    await run(id => controls.select("api-operation", id), operation);
    await wait("#api-series-key");
    assert(await run(file => {
      const {el, fill} = controls;
      const ms = Date.UTC(2024, 0, 1);
      const key = "binance-futures-SOLUSDT-kline-1d-samples-" + ms + "-" + Date.UTC(2026, 0, 1) + "-v2";
      fill("api-series-key", key);
      fill("api-series-from", String(ms));
      const command = el("api-command").textContent;
      const path = "/history/series/" + key + "/parts/" + ms;
      const ok = command.includes(file ? path + "/download" : path) &&
        command.includes("--output") === file && document.querySelector(".api-test").hidden === file;
      fill("api-series-key", "../" + key);
      return ok && el("api-copy").disabled;
    }, download), "Saved parts should use a durable key, a UTC cursor and a safe download filename");
  }
  await run(() => controls.show("history"));
  await wait("#history-feed option");
  await wait("#history-refresh:enabled");
  await wait("#history-resources:enabled");
  await wait("#history-updated:not(:empty)");
  await wait("#saved-list .use-period:enabled");
  assert(await run(() => {
    const list = controls.el("saved-list");
    const status = list.querySelector(".quality-status");
    if (!list.textContent.includes("Complete") || status?.textContent !== "Unchecked") return false;
    status.click();
    return controls.el("saved-quality").open;
  }), "A saved trade file can cover the download without implying verified interval coverage");
  await wait("#saved-quality-refresh:enabled");
  assert(await run(() => {
    const {el} = controls;
    const unsupported = el("saved-quality-verify").hidden && !el("saved-quality-status").textContent;
    el("saved-quality").querySelector("[data-close]").click();
    return unsupported;
  }), "Trade reports should have no fixed interval check");
  assert(await run(({symbol, start}) => {
    const {el, fill} = controls;
    const saved = el("saved-list");
    if (!saved.textContent.includes(symbol) || !saved.textContent.includes("1 file")) return false;
    saved.querySelector(".use-period").click();
    const dates = el("history-from").valueAsNumber === start && el("history-to").valueAsNumber === start + 1;
    const full = el("saved-coverage").textContent.includes("Entire selection saved");
    fill("history-to", new Date(start + 2).toISOString().slice(0, 23));
    const partial = el("saved-coverage").textContent.includes("1 ms not saved");
    saved.querySelector(".view-files").click();
    return dates && full && partial && el("history-market").value === "futures" && el("history-symbol").value === symbol;
  }, {symbol: capture.symbol, start: savedStart}), "Select saved dates and compare partial coverage without an exchange request");
  await wait("#saved-list .download");
  assert(await run(sha => {
    const {el} = controls;
    const valid = el("saved-list").textContent.includes(sha) && el("saved-pages").textContent.includes("Page 1");
    el("saved-back").click();
    return valid;
  }, digest), "A published file must show its stored SHA-256 and download action");
  await wait("#saved-list .use-period:enabled");
  await wait("#saved-list .delete-export:enabled:not([hidden])");
  assert(await run(({symbol, start, size}) => {
    const {el} = controls;
    const modal = el("confirm");
    el("saved-list").querySelector(".delete-export").click();
    const warning = el("warning").textContent;
    const details = modal.open && el("question").textContent.includes(symbol + " · Trades") &&
      warning.includes("Permanently delete") && warning.includes("1 file") && warning.includes(bytes(size)) &&
      warning.includes("Binance · USD-M Futures") && warning.includes(preciseStamp(start)) &&
      warning.includes(preciseStamp(start + 1) + " UTC (exclusive)") && warning.includes("Shared files") &&
      el("accept").classList.contains("danger");
    modal.querySelector("[data-close]").click();
    return details && !modal.open;
  }, {symbol: capture.symbol, start: savedStart, size: payload.length}), "Deletion must identify the exact saved export and require confirmation");
  assert(await run(async key => (await request("/history/series")).series.some(s => s.key === key), savedKey),
    "Cancelling the dialog must leave the saved files intact");
  if (process.env.GITHUB_ACTIONS) {
    // Exercise deletion only on the temporary CI recorder created above.
    await run(() => {
      controls.el("saved-list").querySelector(".delete-export").click();
      controls.el("accept").click();
    });
    await wait("#confirm:not([open])");
    await wait("#saved-refresh:enabled");
    assert(await run(async () => {
      const {el} = controls;
      return !(await request("/history/series")).series.length && !el("saved-list").children.length &&
        el("saved-message").textContent.includes("No saved exports") &&
        el("saved-coverage").textContent.includes("No matching dates saved");
    }), "Deleting the test export must refresh the server inventory and selected coverage");
  }
  assert(await run(async () => {
    const {el} = controls;
    const updated = el("history-updated").textContent;
    const separateClocks = el("refreshed").hidden && /^Queue updated \d\d:\d\d:\d\d UTC$/.test(updated);
    // A recorder error must not suppress the independent History view.
    showProblem("Recorder status unavailable.");
    const visible = !el("history").hidden && !el("problem").hidden;
    await refresh(true);
    return separateClocks && visible && el("problem").hidden && !el("history").hidden;
  }), "History should stay visible and recover independently from a recorder status failure");
  await wait("#history-refresh:enabled");
  assert(await run(() => {
    const {el} = controls;
    const beforeResults = el("history-queue").compareDocumentPosition(el("history-results")) & Node.DOCUMENT_POSITION_FOLLOWING;
    const empty = el("history-counts").textContent.includes("0 waiting");
    el("history-resources").click();
    return !!beforeResults && empty && !el("history-settings").disabled;
  }), "Keep queue controls above the archive list and separate from range limits");
  await wait("#history-resource-dialog[open]");
  assert(await run(() => {
    const {el, fill} = controls;
    const form = el("history-resource-form");
    fill("history-scratch", "0.5");
    const blocked = !form.checkValidity();
    fill("history-scratch", "16");
    fill("history-input", "2.5");
    fill("history-output", "5");
    fill("history-raw", "128");
    fill("history-cpu", "30");
    const valid = form.checkValidity();
    form.requestSubmit();
    return blocked && valid;
  }), "Resources must reject oversized caches and support fractional rates");
  await wait("#history-resource-dialog:not([open])");
  assert(await run(async () => {
    const {resource_limits: r} = await request("/history/jobs");
    return r.scratch_bytes === 16 * 1024 ** 3 && r.raw_cache_limit === 128 * 1024 ** 2 &&
      r.download_bytes_per_second === 2.5 * 1024 ** 2 && r.output_bps === 5 * 1024 ** 2 && r.cpu_percent === 30;
  }), "The server must receive exact byte values");
  await run(() => controls.el("history-resources").click());
  await wait("#history-resource-dialog[open]");
  assert(await run(() => {
    const {el} = controls;
    const saved = el("history-scratch").valueAsNumber === 16;
    el("history-resource-defaults").click();
    const defaults = el("history-scratch").valueAsNumber === 1 && el("history-input").valueAsNumber === 4;
    el("history-resource-form").requestSubmit();
    return saved && defaults;
  }), "Reopening must show saved resources and allow restoring startup defaults");
  await wait("#history-resource-dialog:not([open])");
  assert(await run(() => {
    const {el, fill, select} = controls;
    select("history-exchange", "binance");
    select("history-market", "futures");
    select("history-feed", "trades");
    select("history-source", "archive");
    fill("history-symbol", "SOLUSDT");
    const trigger = el("history-date-range");
    if (!trigger.getClientRects().length || el("history-from").getClientRects().length ||
        el("history-to").getClientRects().length) return false;
    trigger.click();
    const calendar = el("history-calendar");
    const day = 86400000, today = Math.floor(serverNow() / day) * day;
    if (!calendar.open || controls.calendarDay(today - day).disabled) return false;
    const todayButton = calendar.querySelector('button[data-date="' + new Date(today).toISOString().slice(0, 10) + '"]');
    // On the first of the month the last selectable month ends yesterday.
    if (todayButton ? !todayButton.disabled : new Date(today).getUTCDate() !== 1) return false;
    calendar.querySelector('button[data-days="7"]').click();
    return !calendar.open && el("history-from").valueAsNumber === today - 7 * day &&
      el("history-to").valueAsNumber === today;
  }), "Archive ranges should hide times, disable today and offer the last seven complete UTC days");
  await run(() => controls.el("history-last-year").click());
  await wait("#history-limit-dialog[open]");
  assert(await run(() => {
    const {el, fill} = controls;
    const year = new Date(serverNow()).getUTCFullYear();
    const previous = el("history-from").valueAsNumber === Date.UTC(year - 1, 0, 1) &&
      el("history-to").valueAsNumber === Date.UTC(year, 0, 1);
    const limits = () => ["daily", "monthly", "hourly", "kline"].map(key => el("history-limit-" + key).value).join("/");
    const preset = limits() === "367/13/24/366";
    fill("history-limit-daily", "368");
    const invalid = !el("history-limit-form").checkValidity();
    el("history-limit-defaults").click();
    const defaults = limits() === "31/3/24/31";
    el("history-limit-year").click();
    el("history-limit-form").requestSubmit();
    return previous && preset && invalid && defaults;
  }), "Last year should respect UTC dates and present editable limits before any download");
  await wait("#history-limit-dialog:not([open])");
  assert(await run(async () => {
    const {el} = controls;
    const {range_limits, sources} = await historyGuide.getSources();
    const offer = sources.find(s => s.exchange === "binance" && s.market === "futures")
      .options.find(o => o.feed === "trades" && o.source === "archive");
    const params = historyGuide.buildQuery("binance", "futures", offer, el("history-symbol").value,
      el("history-from").valueAsNumber, el("history-to"));
    return range_limits.daily_files === 367 && offer.max_files === 367 &&
      params.get("symbol") === "SOLUSDT" && el("history-source").value === "archive" &&
      Number(params.get("to_ms")) - Number(params.get("from_ms")) >= 365 * 86400000;
  }), "Saving History limits must refresh the catalog without losing dates or the selected instrument");
  assert(await run(() => {
    const {el, select} = controls;
    const dialog = el("history-calendar"), trigger = el("history-date-range");
    const date = s => dialog.querySelector('button[data-date="' + s + '"]');
    const visible = () => Array.from(dialog.querySelectorAll(".calendar-grid"), g => g.getAttribute("aria-label")).join("/");
    trigger.click();
    select("history-calendar-year", "2019");
    select("history-calendar-month", "11");
    date("2019-12-31").click();
    select("history-calendar-end-year", "2024");
    select("history-calendar-end-month", "1");
    if (visible() !== "December 2019/February 2024" || !date("2019-12-31").classList.contains("range-start")) return false;
    date("2024-02-29").click();
    const exact = () => el("history-from").valueAsNumber === Date.UTC(2019, 11, 31) &&
      el("history-to").valueAsNumber === Date.UTC(2024, 2, 1);
    if (dialog.open || !exact()) return false;
    trigger.click();
    if (visible() !== "December 2019/February 2024" || !date("2024-02-29").classList.contains("range-end")) return false;
    el("history-calendar-prev").click();
    if (visible() !== "November 2019/January 2024") return false;
    el("history-calendar-next").click();
    select("history-calendar-end-year", "2019");
    if (visible() !== "January 2019/February 2019") return false;
    select("history-calendar-year", "2021");
    if (visible() !== "January 2021/February 2021") return false;
    select("history-calendar-end-year", "2024");
    date("2024-02-29").focus();
    document.activeElement.dispatchEvent(new KeyboardEvent("keydown", {key: "PageUp", bubbles: true}));
    if (visible() !== "January 2021/January 2024" || document.activeElement.dataset.date !== "2024-01-29") return false;
    el("history-calendar-close").click();
    return exact();
  }), "Both calendar headings must support independent years, leap days, reopening, crossing and keyboard navigation");
  assert(await run(() => {
    const {el, select} = controls;
    const calendar = el("history-calendar"), trigger = el("history-date-range");
    const from = el("history-from"), to = el("history-to");
    const start = from.valueAsNumber, end = to.valueAsNumber, label = trigger.textContent;
    const unchanged = () => start === from.valueAsNumber && end === to.valueAsNumber && label === trigger.textContent;
    const pickStart = () => {
      trigger.click();
      controls.calendarDay(Date.UTC(2024, 1, 29)).click();
    };
    pickStart();
    select("history-calendar-month", "2");
    if (!calendar.open || !unchanged()) return false;
    el("history-calendar-close").click();
    if (calendar.open || !unchanged()) return false;
    pickStart();
    if (!calendar.open || !unchanged()) return false;
    calendar.querySelector('button[data-date="2024-02-29"]').click();
    return !calendar.open && trigger.textContent !== label &&
      from.valueAsNumber === Date.UTC(2024, 1, 29) && to.valueAsNumber === Date.UTC(2024, 2, 1);
  }), "Cancel should discard a pending range and clicking leap day twice should select one complete UTC day");
  assert(await run(async () => {
    const {el, fill, select} = controls;
    const day = 86400000;
    const start = Date.UTC(serverNow() >= Date.UTC(2026, 11, 26) ? 2025 : 2023, 0, 1);
    const end = start + 724 * day;
    fill("history-from", iso(start));
    fill("history-to", iso(start + 367 * day));
    if (el("history-enqueue").hidden || !el("history-submit").classList.contains("primary")) return false;
    const calendar = el("history-calendar");
    el("history-date-range").click();
    controls.calendarDay(start).click();
    if (!calendar.open || el("history-to").valueAsNumber !== start + 367 * day) return false;
    controls.calendarDay(end - day).click();
    if (calendar.open || el("history-from").valueAsNumber !== start || el("history-to").valueAsNumber !== end) return false;
    select("history-priority", "high");
    const save = el("history-server-save");
    if (el("history-order").disabled || el("history-order").value !== "newest_first") return false;
    if (save.disabled || !save.classList.contains("primary") || !el("history-enqueue").hidden || el("history-reuse").hidden ||
        !el("history-conversion").parentElement.hidden || el("history-submit").hidden ||
        !el("history-mode").textContent.includes("724 archive periods")) return false;
    // Capture and abort the dashboard's actual requests before they reach a venue or write an export.
    const send = window.fetch, calls = [];
    try {
      window.fetch = (url, init) => {
        const dest = new URL(url, location.href);
        if (dest.pathname.startsWith("/api/v1/history/") && !(dest.pathname.endsWith("/jobs") && init.method === "GET")) {
          calls.push({dest, method: init.method, body: init.body});
          if (init.method === "GET") el("history-cancel").click();
          return send(url, {...init, signal: AbortSignal.abort()});
        }
        return send(url, init);
      };
      await el("history-search").onsubmit(new Event("submit"));
      if (calls.length !== 1 || calls[0].method !== "GET" || !calls[0].dest.pathname.endsWith("/history/archives") ||
          Number(calls[0].dest.searchParams.get("from_ms")) !== start ||
          Number(calls[0].dest.searchParams.get("to_ms")) !== start + 31 * day ||
          el("history-status").textContent !== "Check cancelled." || save.disabled) return false;
      await save.onclick();
      if (calls.length !== 2 || calls[1].method !== "POST" || !calls[1].dest.pathname.endsWith("/history/series")) return false;
      if (calls[1].dest.searchParams.get("order") !== "newest_first") return false;
      const body = JSON.parse(calls[1].body);
      return body.symbol === "SOLUSDT" && body.from_ms === start && body.to_ms === end &&
        body.priority === "high" && body.conversion === "sequential";
    } finally {
      window.fetch = send;
    }
  }), "A 724-day check must be cancellable, with a separate one-click server export of the whole range");
  // Submitting refreshes the queue in finally, even for an aborted POST.
  // Wait for it to finish before testing independent refresh actions.
  await wait("#history-refresh:enabled");
  assert(await run(async () => {
    const {sources} = await historyGuide.getSources();
    const offer = (venue, feed) => sources.find(s => s.exchange === venue && s.market === "futures")
      .options.find(o => o.feed === feed && o.source === "archive");
    const start = Date.UTC(2024, 1, 29, 15, 59, 59, 999), end = Date.UTC(2027, 0, 1);
    const next = historyGuide.archiveCheckEnd;
    return next(offer("okx", "trades"), start, end) === Date.UTC(2024, 2, 30, 16) &&
      next(offer("gate", "trades"), start, end) === Date.UTC(2025, 2, 1) &&
      next(offer("gate", "order_book"), start, end) === Date.UTC(2024, 2, 1, 15) &&
      next(offer("binance", "trades"), start, start + 1) === start + 1;
  }), "Check pages must respect exchange offsets, leap months, configured hourly limits and exclusive end times");
  assert(await run(async () => {
    const {select, el} = controls;
    const {sources, server_export} = await historyGuide.getSources();
    const start = Date.UTC(2023, 0, 1), end = el("history-to");
    end.valueAsNumber = Date.UTC(2025, 0, 1);
    const archive = sources.find(s => s.exchange === "binance" && s.market === "futures")
      .options.find(o => o.feed === "trades" && o.source === "archive");
    const build = server => historyGuide.buildQuery("binance", "futures", archive, "SOLUSDT", start, end, "", server);
    if (!server_export || el("history-server-option").hidden || el("history-server-save").disabled ||
        !el("history-series").hidden || Number(build(true).get("from_ms")) !== start) return false;
    try {
      build(false);
      return false;
    } catch (error) {
      if (!error.message.includes("Save on server")) return false;
    }
    select("history-exchange", "gate");
    select("history-market", "futures");
    select("history-feed", "order_book");
    select("history-source", "archive");
    if (el("history-last-year").hidden) return false;
    el("history-last-year").click();
    return !el("history-limit-dialog").open && !el("history-server-option").hidden &&
      end.valueAsNumber - el("history-from").valueAsNumber >= 365 * 86400000;
  }), "Keep individual request limits and offer year selection for server exports of hourly archives");
  assert(await run(() => {
    const {select, el, fill} = controls;
    select("history-exchange", "binance");
    select("history-market", "futures");
    select("history-feed", "agg_trades");
    select("history-source", "recent");
    const visible = id => el(id).getClientRects().length > 0;
    const trades = el("history-note").textContent.includes("native ID") && el("history-server-option").hidden &&
      visible("history-from") && visible("history-to") && !visible("history-date-range");
    fill("history-after-id", "18446744073709551614");
    select("history-feed", "kline");
    select("history-source", "samples");
    return trades && !el("history-after-id").value && el("history-note").textContent.includes("open_ms") &&
      !el("history-server-option").hidden && visible("history-date-range") && !visible("history-from") && !visible("history-to");
  }), "Switching from recent trades to Kline should clear the cursor, update merge keys and replace times with a day range");
  assert(await run(() => {
    const {el, fill} = controls;
    fill("history-from", iso(Date.UTC(2023, 0, 1)));
    fill("history-to", iso(Date.UTC(2025, 0, 1)));
    if (!el("history-submit").hidden || !el("history-direct").hidden || !el("history-enqueue").hidden ||
        el("history-server-save").disabled || !el("history-server-save").classList.contains("primary")) return false;
    fill("history-to", iso(Date.UTC(2023, 0, 2)));
    return !el("history-submit").hidden && !el("history-direct").hidden && !el("history-enqueue").hidden &&
      !el("history-server-save").classList.contains("primary");
  }), "Long Kline ranges should only offer server export and restore direct actions after shortening");
  await wait("#history-refresh:enabled");
  await run(() => {
    performance.clearResourceTimings();
    controls.el("refresh").click();
  });
  await until(() => run(() => performance.getEntriesByName(apiUrl("/history/jobs")).length > 0),
    "queue refresh after a regular dashboard refresh");
  assert(await run(async () => {
    const catalog = await historyGuide.getSources();
    const source = catalog.sources.find(s => s.exchange === "mexc" && s.market === "spot");
    const option = source.options.find(x => x.feed === "agg_trades" && x.source === "recent");
    const to = document.createElement("input");
    to.type = "datetime-local";
    const from = to.cloneNode();
    if (!Number.isSafeInteger(catalog.server_ms) || !Number.isSafeInteger(session.serverClock?.ms)) return false;
    const now = serverNow();
    historyGuide.setDates(option, from, to);
    if (Math.abs(now - 300000 - from.valueAsNumber) > 1000) return false;
    to.valueAsNumber = now - 60000;
    const build = span => historyGuide.buildQuery("mexc", "spot", option, "BTCUSDT", to.valueAsNumber - span, to);
    build(3600000);
    try {
      build(3600001);
      return false;
    } catch (error) {
      return error.message.includes("1 hour");
    }
  }), "History must use server time and respect the MEXC Spot one-hour limit");
  await call("Emulation.setDeviceMetricsOverride", {width: 375, height: 760, deviceScaleFactor: 1, mobile: true});
  assert(await run(() => document.documentElement.scrollWidth <= 375));
  assert(await run(() => {
    const {el} = controls;
    el("history-date-range").click();
    const calendar = el("history-calendar");
    const fits = calendar.open && calendar.offsetWidth <= window.innerWidth && calendar.scrollWidth <= calendar.clientWidth &&
      !el("history-calendar-right").getClientRects().length && calendar.querySelectorAll(".calendar-grid").length === 1;
    el("history-calendar-close").click();
    return fits;
  }), "The History calendar should fit a phone viewport without horizontal scrolling");
  // One complete captured candle requires no network probe.
  await saveCapture(barKey, bar.open_ms, bar.close_ms + 1, 2, bar);
  await run(() => controls.el("saved-refresh").click());
  await wait("#saved-refresh:enabled");
  await run(() => controls.el("saved-list").querySelector('.quality-status[aria-label*="Kline"]').click());
  await wait("#saved-quality-verify:enabled:not([hidden])");
  await run(() => controls.el("saved-quality-verify").click());
  await wait("#saved-quality-verify:enabled");
  assert(await run(() => {
    const {el} = controls;
    const dialog = el("saved-quality");
    const valid = dialog.open && dialog.scrollWidth <= dialog.clientWidth &&
      !el("saved-quality-status").textContent && el("saved-quality-report").textContent.includes("100.00000%") &&
      el("saved-list").querySelector('.quality-status[aria-label*="Kline"]').textContent === "Complete";
    dialog.querySelector("[data-close]").click();
    return valid;
  }), "Manual verification should update the saved report and the inventory status on mobile");
  await run(() => controls.show("schemas"));
  await wait("#schema-content:not([hidden])");
  assert(await run(() => {
    const {select, el} = controls;
    select("schema-feed", "order_book_l2");
    select("schema-exchange", "binance");
    const first = JSON.parse(el("schema-row").textContent);
    select("schema-example", "alternate");
    const other = JSON.parse(el("schema-row").textContent);
    return first.kind !== other.kind && first.depth === other.depth &&
      el("schema-raw").closest("section").hidden && el("schema-example").options.length === 2;
  }), "L2 examples should allow switching between genuine snapshots and deltas");
  assert.deepEqual(errors, []);
  console.log("Dashboard passed archive checks, stream budgets and revisions, focused reporting, Kline timing, quality warnings, pair paging, replay, snapshot cursor, download timeout, History polling, server time, merge keys and headers, MEXC limits, integer precision, mobile layout and L2 capture checks.");
} catch (error) {
  if (process.env.GITHUB_ACTIONS) {
    // Report only static labels and test line numbers in the public check.
    const reason = /^(?:Timed out waiting for |No reply to |Browser exited )/.test(error.message)
      ? error.message.split("\n")[0] : "Dashboard assertion or browser error";
    const lines = [...String(error.stack).matchAll(/check_dashboard\.mjs:(\d+):/g)].map(m => m[1]);
    console.log("::error::" + reason + " (check_dashboard.mjs lines " + lines.join(", ") + ")");
  }
  throw error;
} finally {
  for (const child of children.reverse()) {
    if (child.pid && child.exitCode == null && child.signalCode == null) {
      const done = once(child, "exit");
      child.kill();
      const timer = setTimeout(() => child.kill("SIGKILL"), 10000);
      await done;
      clearTimeout(timer);
    }
  }
  await rm(root, {recursive: true, force: true, maxRetries: 3});
}
