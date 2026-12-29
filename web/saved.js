"use strict";

// Saved files outlive queue entries and service restarts. Read their small
// manifests on demand, independently of the exchange availability check.
function createSavedHistory({selection, apply, download, copy, canDelete, deleteBlock, onDeleted}) {
  const panel = $("#saved-history"), title = $("#saved-title"), count = $("#saved-count");
  const refresh = $("#saved-refresh"), back = $("#saved-back"), info = $("#saved-message");
  const list = $("#saved-list"), pages = $("#saved-pages"), coverage = $("#saved-coverage");
  const day = 86400000;
  let exports = [], more = null, skipped = 0, detail = null, cursors = [];
  let pending, loaded = false, busy = false, observed, updated = 0;

  function label(item) {
    return [item.symbol, feedName(item.feed), item.kline_interval].filter(Boolean).join(" · ");
  }
  const venue = item => exchangeName(item.exchange) + " · " + marketName(item.exchange, item.market);
  function period({from_ms: start, to_ms: end}) {
    if (start % day === 0 && end % day === 0) {
      const date = ms => new Date(ms).toISOString().slice(0, 10);
      return date(start) + (end - start > day ? " – " + date(end - day) : "");
    }
    const format = start % 60000 || end % 60000 ? preciseStamp : stamp;
    return format(start) + " to " + format(end) + " (exclusive)";
  }
  const sub = text => element("span", "sub", text);
  const duration = ms => ms % day === 0 ? counted(ms / day, "day") : ms % 3600000 === 0
    ? counted(ms / 3600000, "hour") : ms % 60000 === 0 ? counted(ms / 60000, "minute") : number(ms) + " ms";

  function compare() {
    const query = selection();
    coverage.hidden = true;
    if (!query || !loaded) return;
    const {start, end} = query;
    // Merge clipped spans so linked files and overlapping series count once.
    const spans = exports.filter(s => s.exchange === query.exchange && s.market === query.market &&
      s.symbol === query.symbol && s.source === query.source && s.feed === query.feed &&
      s.schema_version === query.version && s.kline_interval === query.interval)
      .flatMap(s => s.ranges).filter(r => r.to_ms > start && r.from_ms < end)
      .sort((a, b) => a.from_ms - b.from_ms);
    let cursor = start, saved = 0;
    for (const span of spans) {
      const to = Math.min(end, span.to_ms);
      saved += Math.max(0, to - Math.max(cursor, span.from_ms));
      cursor = Math.max(cursor, to);
    }
    const incomplete = more != null || skipped > 0;
    const total = end - start;
    let text = saved === total ? "Entire selection saved" : !saved ? "No matching dates saved" : "Partially saved";
    if (incomplete && saved < total) text = "Saved in listed exports";
    const amount = total % day === 0 && saved % day === 0
      ? number(saved / day) + " of " + counted(total / day, "day")
      : duration(saved) + " of " + duration(total);
    coverage.replaceChildren(element("strong", "", text), " · " + amount +
      (incomplete && saved < total ? " · Inventory incomplete" : saved < total && saved ? " · " + duration(total - saved) + " not saved" : ""));
    coverage.hidden = false;
  }

  function actionState(active) {
    busy = active;
    for (const b of panel.querySelectorAll(".use-period, .download")) b.disabled = busy;
    const block = deleteBlock() || (busy || pending ? "Wait for the current operation to finish." : "") ||
      (!loaded ? "Refresh saved data before deleting." : "");
    for (const b of panel.querySelectorAll(".delete-export")) {
      b.hidden = !canDelete();
      b.title = block || b.dataset.block || "Permanently delete all files in this saved export.";
      b.disabled = b.hidden || !!block || !!b.dataset.block;
    }
  }
  function confirmDelete(item) {
    if (!canDelete() || deleteBlock() || busy || pending || !loaded || !exports.includes(item)) return;
    const params = new URLSearchParams({parts: item.parts, bytes: item.bytes});
    const path = "/history/series/" + item.key + "/parts?" + params;
    const dates = item.ranges.length === 1 ? period(item.ranges[0]) + " UTC" : counted(item.ranges.length, "saved range");
    const warning = "Permanently delete this " + (item.complete ? "export" : "partial export") +
      " from the server (" + counted(item.parts, "file") + ", " + bytes(item.bytes) + ")? " +
      venue(item) + " · Requested " + preciseStamp(item.from_ms) + " to " + preciseStamp(item.to_ms) +
      " UTC (exclusive). " + (item.complete ? "" : "Saved data covers " + dates + ". ") +
      "Live data and other exports stay intact. Shared files still take up space until their last copy is removed.";
    change("Delete " + label(item) + "?", warning, "Delete export", path, "DELETE", undefined, null, () => {
      exports = exports.filter(entry => entry.key !== item.key);
      showExports();
      showNotice("Deleted saved export for " + label(item) + ".");
      onDeleted();
      load();
    });
  }
  function showExports() {
    detail = null;
    cursors = [];
    title.textContent = "Saved on server";
    back.hidden = true;
    count.textContent = exports.length ? counted(exports.length, "export") + (more ? " shown" : "") : "";
    info.className = skipped ? "caution" : "";
    info.textContent = skipped ? counted(skipped, "unrecognized folder") + " skipped." : exports.length
      ? "" : "No saved exports yet. Use Save on server to keep files here. Temporary files appear in the export queue.";
    const rows = exports.map(item => {
      const dates = element("div");
      if (item.ranges.length <= 1) dates.append(item.ranges.length ? period(item.ranges[0]) : "No readable parts");
      else {
        const ranges = element("details", "", element("summary", "", counted(item.ranges.length, "saved range")));
        ranges.ontoggle = () => {
          if (ranges.open && ranges.childElementCount === 1) {
            for (const r of item.ranges) ranges.append(sub(period(r)));
          }
        };
        dates.append(ranges);
      }
      const issues = [];
      if (!item.complete) issues.push("Partial export");
      if (item.invalid_parts) issues.push(counted(item.invalid_parts, "invalid part"));
      if (item.missing_bars) issues.push(counted(item.missing_bars, "missing candle"));
      const size = item.ranges.reduce((ms, r) => ms + r.to_ms - r.from_ms, 0);
      if (size) dates.append(sub(duration(size) + " · " + counted(item.parts, "file")));
      if (issues.length) dates.append(element("span", "sub caution", issues.join(" · ")));
      const use = button("Use range", () => apply(item), "link use-period");
      use.title = "Fill the form with the requested range. No download will start.";
      const view = button("View files", () => openFiles(item, [null]), "link");
      view.disabled = !item.parts;
      const remove = button("Delete", () => confirmDelete(item), "link danger delete-export");
      if (item.invalid_parts || !Number.isSafeInteger(item.parts) || !Number.isSafeInteger(item.bytes) || !item.parts || !item.bytes) {
        remove.dataset.block = "Inspect the invalid files on the server before deleting this export.";
      }
      return [
        element("div", "", element("strong", "", label(item)), sub(venue(item))),
        dates, element("div", "", number(item.rows), sub("Schema v" + item.schema_version)),
        bytes(item.bytes), element("div", "row", use, view, remove),
      ];
    });
    list.replaceChildren(...(rows.length ? [table(["Stream", "Saved dates (UTC)", "Rows", "Size", "Actions"], rows)] : []));
    pages.replaceChildren();
    if (more) pages.append(button("Load more exports", () => load(more), "link"));
    actionState(busy);
    compare();
  }

  function showFiles(item, stack, data) {
    detail = item;
    cursors = stack;
    title.textContent = label(item);
    count.textContent = venue(item);
    back.hidden = false;
    info.className = data.invalid_parts ? "caution" : "";
    info.textContent = "NDJSON.gz · Schema v" + item.schema_version + " · Requested " + period(item) + " UTC" +
      (data.invalid_parts ? " · " + counted(data.invalid_parts, "invalid part") + " excluded" : "");
    const rows = data.parts.map(part => {
      const id = item.key + "-" + part.from_ms;
      const req = {method: "GET", path: "/history/series/" + item.key + "/parts/" + part.from_ms + "/download",
        filename: id + ".ndjson.gz", bytes: part.bytes};
      const buttons = element("div", "row", button("Copy curl", () => copy(req), "link"));
      if (window.showSaveFilePicker || part.bytes <= fallbackLimit) {
        buttons.append(button("Download", () => download(req), "link download"));
      }
      const dates = element("div", "", period(part));
      if (part.missing_bars) dates.append(element("span", "sub caution", counted(part.missing_bars, "missing candle")));
      const hash = element("details", "", element("summary", "", "SHA-256"), element("code", "", part.sha256));
      return [dates, number(part.rows), bytes(part.bytes), hash, buttons];
    });
    list.replaceChildren(table(["Saved dates (UTC)", "Rows", "Size", "Checksum", "Actions"], rows));
    const previous = button("Previous", () => openFiles(item, stack.slice(0, -1)), "link");
    previous.disabled = stack.length === 1;
    const next = button("Next", () => openFiles(item, [...stack, data.next_after_ms]), "link");
    next.disabled = data.next_after_ms == null;
    pages.replaceChildren(previous, sub("Page " + number(stack.length)), next);
    actionState(busy);
    title.focus({preventScroll: true});
  }

  async function read(path, render) {
    pending?.abort();
    const controller = pending = new AbortController();
    refresh.disabled = true;
    refresh.textContent = "Loading…";
    actionState(busy);
    try {
      const data = await request(path, "GET", undefined, false, controller.signal);
      if (pending === controller) render(data);
    } catch (error) {
      if (pending !== controller) return;
      info.className = "failed";
      info.textContent = "Could not refresh saved data. " + error.message;
      loaded = false;
      coverage.hidden = true;
    } finally {
      if (pending === controller) {
        pending = null;
        refresh.textContent = "Refresh";
        refresh.disabled = false;
        actionState(busy);
      }
    }
  }
  function openFiles(item, stack) {
    const params = new URLSearchParams({limit: 25});
    if (stack.at(-1) != null) params.set("after_ms", stack.at(-1));
    return read("/history/series/" + item.key + "/parts?" + params, data => showFiles(item, stack, data));
  }
  function load(after = null) {
    const params = new URLSearchParams({limit: 100});
    if (after) params.set("after", after);
    return read("/history/series?" + params, data => {
      if (!data.series.every(item => /^[a-zA-Z0-9_-]{1,180}-v[12]$/.test(item.key) && Array.isArray(item.ranges))) {
        throw new Error("Invalid server inventory.");
      }
      exports = after ? exports.concat(data.series) : data.series;
      more = data.next_after;
      skipped = (after ? skipped : 0) + data.skipped_series;
      loaded = true;
      updated = Date.now();
      showExports();
    });
  }
  back.onclick = () => load();
  refresh.onclick = () => detail ? openFiles(detail, cursors) : load();
  function open(enabled) {
    panel.hidden = !enabled;
    if (enabled && !pending) load();
  }
  function observe(job) {
    if (panel.hidden || detail || !job || pending || more) return;
    const key = [job.id, job.parts, job.state].join(":");
    if (key === observed) return;
    if (loaded && (job.state !== "running" || Date.now() - updated > 15000)) load();
    else if (job.state === "running") return;
    observed = key;
  }
  function reset() {
    pending?.abort();
    pending = null;
    panel.hidden = coverage.hidden = true;
    exports = [];
    loaded = false;
    detail = observed = more = null;
    skipped = 0;
    list.replaceChildren();
    pages.replaceChildren();
    count.textContent = info.textContent = "";
    refresh.disabled = false;
    refresh.textContent = "Refresh";
    title.textContent = "Saved on server";
    back.hidden = true;
  }
  return {open, compare, reset, observe, actionState};
}
