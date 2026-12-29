"use strict";

// The form stores exact [from, to) instants. Only a completed selection
// replaces them, so browsing months or cancelling never rounds saved data.
function createHistoryCalendar(from, to, commit) {
  const dialog = $("#history-calendar");
  const trigger = $("#history-date-range");
  const months = $("#history-calendar-days");
  const month = $("#history-calendar-month"), year = $("#history-calendar-year");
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
  let today, viewMonth, anchor, first, last;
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
    for (let ms = start; ms < end; ms += day) {
      const node = button(String(1 + (ms - start) / day), () => choose(ms));
      node.dataset.date = new Date(ms).toISOString().slice(0, 10);
      node.setAttribute("aria-label", dateText.format(ms));
      node.disabled = ms >= today;
      node.tabIndex = -1;
      node.onpointerenter = () => { if (anchor != null) paint(node.disabled ? undefined : ms); };
      node.onfocus = () => {
        for (const cell of cells) cell.node.tabIndex = cell.node === node ? 0 : -1;
        if (anchor != null) paint(ms);
      };
      node.onkeydown = event => move(event, ms);
      cells.push({ms, node});
      grid.append(node);
    }
    return grid;
  }
  function render(id, focusDay) {
    const maxMonth = monthId(today - day);
    viewMonth = Math.min(maxMonth, Math.max(monthId(earliest), id));
    year.value = String(Math.floor(viewMonth / 12));
    month.value = String(viewMonth % 12);
    for (const option of month.options) option.disabled = Number(year.value) * 12 + option.index > maxMonth;
    prev.disabled = viewMonth === monthId(earliest);
    next.disabled = viewMonth + (narrow.matches ? 0 : 1) >= maxMonth;
    const second = viewMonth + 1;
    $("#history-calendar-next-title").textContent = monthText.format(monthStart(second)) + " " + Math.floor(second / 12);
    cells = [];
    months.replaceChildren(buildMonth(viewMonth));
    if (!narrow.matches) months.append(buildMonth(second));
    const target = cells.find(c => c.ms === (focusDay ?? anchor ?? first) && !c.node.disabled) ?? cells[0];
    target.node.tabIndex = 0;
    paint();
    if (focusDay != null) target.node.focus();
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
    else render(monthId(target), target);
  }

  for (let i = 0; i < 12; i++) month.add(new Option(monthText.format(Date.UTC(2017, i, 1)), i));
  month.onchange = year.onchange = () => render(Number(year.value) * 12 + Number(month.value));
  prev.onclick = () => render(viewMonth - 1);
  next.onclick = () => render(viewMonth + 1);
  months.onpointerleave = () => { if (anchor != null) paint(); };
  narrow.onchange = () => { if (dialog.open) render(viewMonth); };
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
    year.replaceChildren();
    for (let y = new Date(today - day).getUTCFullYear(); y >= 2017; y--) year.add(new Option(y, y));
    const initial = Math.min(monthId(first), monthId(today) - (narrow.matches ? 0 : 1));
    render(initial);
    dialog.showModal();
    months.querySelector('[tabindex="0"]').focus({preventScroll: true});
  };
  dialog.onclick = event => {
    if (event.target !== dialog) return;
    const box = dialog.getBoundingClientRect();
    if (event.clientX < box.left || event.clientX > box.right || event.clientY < box.top || event.clientY > box.bottom) dialog.close();
  };
  return {sync, close: () => dismiss(dialog)};
}
