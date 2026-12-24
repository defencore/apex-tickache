// Exercise the embedded dashboard over a private loopback port. Disabled
// subscriptions expose the real stream routes without contacting a venue.
import assert from "node:assert/strict";
import {spawn} from "node:child_process";
import {once} from "node:events";
import {mkdtemp, readFile, rm, writeFile} from "node:fs/promises";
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
    "--headless=new", "--disable-background-networking", "--disable-extensions",
    "--no-first-run", "--disable-sync", "--no-default-browser-check", "--remote-debugging-pipe",
    "--user-data-dir=" + join(root, "profile"), "about:blank",
  ], {stdio: ["ignore", "ignore", "ignore", "pipe", "pipe"]});
  const pending = new Map();
  const errors = [];
  let sequence = 0, buffer = "", sessionId;
  process.stdio[4].setEncoding("utf8").on("data", chunk => {
    buffer += chunk;
    let boundary;
    while ((boundary = buffer.indexOf("\0")) >= 0) {
      const event = JSON.parse(buffer.slice(0, boundary));
      buffer = buffer.slice(boundary + 1);
      if (event.method === "Runtime.exceptionThrown") errors.push(event.params.exceptionDetails.text);
      pending.get(event.id)?.(event);
    }
  });
  function call(method, params = {}) {
    const id = ++sequence;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("No reply to " + method)), 15000);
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
  async function evaluate(expression) {
    const reply = await call("Runtime.evaluate", {expression, returnByValue: true, awaitPromise: true});
    if (reply.exceptionDetails) {
      const details = reply.exceptionDetails;
      throw new Error(details.exception?.description?.split("\n")[0] ?? details.text);
    }
    return reply.result.value;
  }
  return {call, evaluate, errors};
}

try {
  const config = {exchange: "binance", market: "futures", symbol: "SOLUSDT",
    feed: "agg_trades", interval_minutes: 15, retention_hours: 48};
  const candles = {...config, feed: "kline", kline_interval: "1m", interval_minutes: 1440};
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
  const {call, evaluate, errors} = await browser();
  const run = (fn, ...args) => evaluate("(" + fn + ")(..." + JSON.stringify(args) + ")");
  const wait = selector => until(() => run(s => !!document.querySelector(s), selector), selector);
  await call("Page.navigate", {url: "http://127.0.0.1:" + port + "/"});
  await until(() => evaluate('document.readyState === "complete" && !!document.querySelector("#connect")'), "login");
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
    for (const path of ["/cache", "/cache?clear_id=key", "/cache/stream?clear_id=key"]) {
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
  }), "Only 204 confirms a cache clear. Preserve HTTP rejection codes and check receipts for unexpected success responses");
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
  await run(() => controls.show("history"));
  await wait("#history-feed option");
  await wait("#history-refresh:enabled");
  assert(await run(() => {
    const {select, el, fill} = controls;
    select("history-exchange", "binance");
    select("history-market", "futures");
    select("history-feed", "agg_trades");
    select("history-source", "recent");
    const trades = el("history-note").textContent.includes("native ID");
    fill("history-after-id", "18446744073709551614");
    select("history-feed", "kline");
    select("history-source", "samples");
    return trades && !el("history-after-id").value && el("history-note").textContent.includes("open_ms");
  }), "History should identify merge keys and discard aggregate cursors after changing feeds");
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
