"use strict";

// The form stores exact [from, to) instants. Only a completed selection
// replaces them, so browsing months or cancelling never rounds saved data.
function createHistoryCalendar(from, to, commit) {
  const dialog = $("#history-calendar");
  const trigger = $("#history-date-range");
  const months = $("#history-calendar-days");
  const panels = ["", "end-"].map(prefix => ({
    month: $("#history-calendar-" + prefix + "month"),
    year: $("#history-calendar-" + prefix + "year"),
  }));
  const prev = $("#history-calendar-prev"), next = $("#history-calendar-next");
  const status = $("#history-calendar-status");
  const narrow = matchMedia("(max-width: 680px)");
  const day = 86400000, earliest = Date.UTC(2017, 0, 1);
  const midnight = ms => Math.floor(ms / day) * day;
  const monthId = ms => {
    const date = new Date(ms);
    return date.getUTCFullYear() * 12 + date.getUTCMonth();
  };
  const monthStart = id => Date.UTC(Math.floor(id / 12), id % 12, 1);
  const dateText = new Intl.DateTimeFormat("en-US", {month: "short", day: "numeric", year: "numeric", timeZone: "UTC"});
  const monthText = new Intl.DateTimeFormat("en-US", {month: "long", timeZone: "UTC"});
  const label = (a, b) => a === b ? dateText.format(a) : dateText.formatRange(a, b);
  const minMonth = monthId(earliest);
  let today, maxMonth, left, right, anchor, first, last;
  let cells = [];

  function sync() {
    const start = from.valueAsNumber, end = to.valueAsNumber;
    const valid = end > start;
    const partial = valid && (start % day !== 0 || end % day !== 0);
    $("#history-range-label").textContent = valid ? label(midnight(start), midnight(end - 1)) : "Choose dates";
    $("#history-range-count").textContent = !valid ? "" : partial ? "Partial days" : counted((end - start) / day, "day");
    trigger.title = partial ? "Exact range: " + preciseStamp(start) + " to " + preciseStamp(end) + " UTC (exclusive)" :
      "Select whole UTC days, including the end date";
  }
  function choose(date) {
    if (anchor == null) {
      anchor = date;
      paint();
    } else {
      finish(Math.min(anchor, date), Math.max(anchor, date) + day);
    }
  }
  function finish(start, end) {
    dialog.close();
    commit(start, end);
  }
  function paint(hover) {
    const picking = anchor != null;
    const a = picking ? Math.min(anchor, hover ?? anchor) : first;
    const b = picking ? Math.max(anchor, hover ?? anchor) : last;
    for (const {ms, node} of cells) {
      node.classList.toggle("in-range", a <= ms && ms <= b);
      node.classList.toggle("range-start", ms === a);
      node.classList.toggle("range-end", ms === b);
      node.setAttribute("aria-pressed", String(picking ? ms === anchor : a <= ms && ms <= b));
    }
    status.textContent = picking && hover == null ? dateText.format(anchor) + " · Choose an end date" :
      label(a, b) + " · " + counted(1 + (b - a) / day, "day");
  }
  function buildMonth(id) {
    const start = monthStart(id);
    const grid = element("div", "calendar-grid");
    grid.setAttribute("role", "group");
    grid.setAttribute("aria-label", monthText.format(start) + " " + Math.floor(id / 12));
    for (const name of ["Mo", "Tu", "We", "Th", "Fr", "Sa", "Su"]) {
      grid.append(element("span", "calendar-weekday", name));
    }
    const offset = (new Date(start).getUTCDay() + 6) % 7;
    for (let i = 0; i < offset; i++) grid.append(element("span"));
    const end = monthStart(id + 1);
    const preferred = [anchor, first, last].find(ms => ms >= start && ms < end && ms < today);
    for (let ms = start; ms < end; ms += day) {
      const node = button(String(1 + (ms - start) / day), () => choose(ms));
      node.dataset.date = new Date(ms).toISOString().slice(0, 10);
      node.setAttribute("aria-label", dateText.format(ms));
      node.disabled = ms >= today;
      node.tabIndex = ms === (preferred ?? start) ? 0 : -1;
      node.onpointerenter = () => { if (anchor != null) paint(node.disabled ? undefined : ms); };
      node.onfocus = () => {
        // Keep a tab stop in each visible month, even when years apart.
        for (const cell of grid.querySelectorAll("button")) cell.tabIndex = cell === node ? 0 : -1;
        if (anchor != null) paint(ms);
      };
      node.onkeydown = event => move(event, ms);
      cells.push({ms, node});
      grid.append(node);
    }
    return grid;
  }
  function heading({month, year}, id, min, max) {
    year.value = String(Math.floor(id / 12));
    month.value = String(id % 12);
    for (const option of month.options) {
      const candidate = Number(year.value) * 12 + option.index;
      option.disabled = candidate < min || candidate > max;
    }
    for (const option of year.options) {
      const january = Number(option.value) * 12;
      option.disabled = january > max || january + 11 < min;
    }
  }
  function render(focusDay) {
    const single = narrow.matches;
    heading(panels[0], left, minMonth, single ? maxMonth : maxMonth - 1);
    if (!single) heading(panels[1], right, minMonth + 1, maxMonth);
    prev.disabled = left <= minMonth;
    next.disabled = (single ? left : right) >= maxMonth;
    cells = [];
    months.replaceChildren(buildMonth(left));
    if (!single) months.append(buildMonth(right));
    paint();
    if (focusDay != null) cells.find(c => c.ms === focusDay)?.node.focus();
  }
  // A selector moves only its own month unless the calendars would cross.
  // Dates are committed exclusively by the second click or a preset.
  function browse(side, id, focusDay) {
    const chosen = Math.max(minMonth, Math.min(maxMonth, id));
    if (narrow.matches) {
      left = chosen;
    } else if (side === 0) {
      left = Math.min(chosen, maxMonth - 1);
      right = Math.max(right, left + 1);
    } else {
      right = Math.max(chosen, minMonth + 1);
      left = Math.min(left, right - 1);
    }
    render(focusDay);
  }
  function move(event, ms) {
    const steps = {ArrowLeft: -1, ArrowRight: 1, ArrowUp: -7, ArrowDown: 7};
    let target;
    if (Object.hasOwn(steps, event.key)) {
      target = ms + steps[event.key] * day;
    } else if (event.key === "PageUp" || event.key === "PageDown") {
      const id = monthId(ms), jump = (event.shiftKey ? 12 : 1) * (event.key === "PageUp" ? -1 : 1);
      target = Math.min(monthStart(id + jump) + ms - monthStart(id), monthStart(id + jump + 1) - day);
    } else return;
    event.preventDefault();
    if (target < earliest || target >= today) return;
    const cell = cells.find(c => c.ms === target);
    if (cell) cell.node.focus();
    else browse(monthId(ms) === left ? 0 : 1, monthId(target), target);
  }

  panels.forEach(({month, year}, side) => {
    for (let i = 0; i < 12; i++) month.add(new Option(monthText.format(Date.UTC(2017, i, 1)), i));
    month.onchange = year.onchange = () => browse(side, Number(year.value) * 12 + Number(month.value));
  });
  function shift(step) {
    left += step;
    if (!narrow.matches) right += step;
    render();
  }
  prev.onclick = () => shift(-1);
  next.onclick = () => shift(1);
  months.onpointerleave = () => { if (anchor != null) paint(); };
  narrow.onchange = () => {
    if (!dialog.open) return;
    const date = document.activeElement?.dataset.date;
    const focusDay = date ? Date.parse(date) : undefined;
    const id = date ? monthId(focusDay) : left;
    if (narrow.matches || id !== right) browse(0, id, focusDay);
    else {
      left = Math.max(minMonth, right - 1);
      render(focusDay);
    }
  };
  for (const preset of dialog.querySelectorAll("[data-days]")) {
    preset.onclick = () => {
      if (preset.dataset.days === "year") {
        const y = new Date(today).getUTCFullYear();
        finish(Date.UTC(y - 1, 0, 1), Date.UTC(y, 0, 1));
      } else finish(today - Number(preset.dataset.days) * day, today);
    };
  }
  trigger.onclick = () => {
    today = midnight(serverNow());
    anchor = null;
    first = midnight(from.valueAsNumber);
    last = midnight(to.valueAsNumber - 1);
    if (!(first <= last)) first = last = today - day;
    maxMonth = monthId(today - day);
    for (const {year} of panels) {
      year.replaceChildren();
      for (let y = Math.floor(maxMonth / 12); y >= 2017; y--) year.add(new Option(y, y));
    }
    // Show both ends of a saved multi-year range immediately.
    right = Math.min(maxMonth, Math.max(minMonth + 1, monthId(last)));
    browse(0, monthId(first));
    dialog.showModal();
    const start = cells.find(c => c.ms === first && !c.node.disabled);
    (start?.node ?? months.querySelector('[tabindex="0"]')).focus({preventScroll: true});
  };
  dialog.onclick = event => {
    if (event.target !== dialog) return;
    const box = dialog.getBoundingClientRect();
    if (event.clientX < box.left || event.clientX > box.right || event.clientY < box.top || event.clientY > box.bottom) dialog.close();
  };
  return {sync, close: () => dismiss(dialog)};
}
