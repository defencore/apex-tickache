"use strict";

// The examples are public reference material. Never send a dashboard token
// to the static host or subscribe to a market to render this view.
const schemaGuide = (() => {
  const feed = $("#schema-feed");
  const exchange = $("#schema-exchange");
  const market = $("#schema-market");
  const status = $("#schema-status");
  const content = $("#schema-content");
  const definition = $("#schema-definition");
  const panel = $("#schema-definition-panel");
  const spec = $("#schema-spec");
  const filter = $("#schema-filter");
  const types = ["trades", "agg_trades", "kline", "order_book", "order_book_l2", "book_ticker", "liquidations", "open_interest", "mark_price"];
  const provider = $("#schema-provider");
  const examplePicker = $("#schema-example");
  const pickers = $(".schema-pickers");
  const catalogs = new Map();
  const modes = {live: $("#schema-live"), history: $("#schema-history")};
  let mode = "live";
  let entries = [];
  let saved = {};
  let revision = 0;

  function reference(file, recorded) {
    if (!catalogs.has(file)) {
      const load = fetch("./" + file, {credentials: "omit"}).then(response => {
        if (!response.ok) throw new Error("Schema file unavailable");
        return response.json();
      }).then(catalog => {
        if (!recorded) return Object.entries(catalog).map(([key, data]) => {
          const [exchange, market, feed, source] = key.split(".");
          return {exchange, market, feed, source, data};
        });
        // Recorder downloads contain the same rows as closed live windows.
        return Object.entries(catalog).flatMap(([exchange, streams]) =>
          Object.entries(streams).map(([key, data]) => {
            const [market, feed] = key.split(".");
            return {exchange, market, feed, source: "recorded", data};
          }));
      }).catch(error => {
        catalogs.delete(file);
        throw error;
      });
      catalogs.set(file, load);
    }
    return catalogs.get(file);
  }

  async function sources(scope) {
    const recorded = reference("schemas.json", true);
    if (scope === "live") return recorded;
    const [live, historical] = await Promise.all([
      recorded, reference("history-schemas.json", false),
    ]);
    return historical.concat(live);
  }

  const unsigned = {type: "integer", minimum: 0};
  const nullableInteger = {...unsigned, type: ["integer", "null"]};
  // Keep the export timestamp bounds separate from native IDs and counts.
  const historyTime = {type: "integer", minimum: 1230768000000, maximum: 4102444799999};
  const decimal = {type: "string", maxLength: 64, pattern: "^[0-9]+(\\.[0-9]+)?$"};
  // Match the positive amount rule in the API contract without parsing a float.
  const positive = {...decimal, pattern: "^(?:[0-9]*[1-9][0-9]*(?:\\.[0-9]+)?|0+\\.[0-9]*[1-9][0-9]*)$"};
  const levels = amount => ({
    type: "array",
    items: {type: "array", minItems: 2, maxItems: 2, items: amount},
  });
  const tradeId = {type: ["integer", "string"], minimum: 0, minLength: 1};
  const optional = new Set(["trade_count", "quote_quantity", "quote_volume", "is_rpi_trade", "recovered",
    "average_price", "filled_quantity", "index_price", "funding_rate", "next_funding_ms", "reason", "gap", "book_mode"]);
  const choices = (...values) => ({type: "string", enum: values});

  // Each entry defines both the field reference and the copyable JSON Schema.
  function fields(type, historical) {
    const trade = isTradeFeed(type);
    const aggregate = type === "agg_trades";
    const timestamp = historical ? historyTime : unsigned;
    const fillId = aggregate ? nullableInteger : {type: "null"};
    const times = {
      event_ms: [{...timestamp, type: ["integer", "null"]}, "Publication time when separately reported."],
      received_ms: [timestamp, historical
        ? "UTC time when Tickache obtained the source data. Cached exports keep the original retrieval time."
        : "Local receipt time. For restored trades this is the history fetch or replay time."],
    };
    if (trade) return {
      id: historical
        ? [{...tradeId, type: ["integer", "string", "null"], maxLength: 128}, "Native trade or aggregate ID. Some historical sources provide no ID. Preserve strings and large integers exactly."]
        : [tradeId, aggregate ? "Aggregate ID or last fill ID. Preserve the original type." : "Exchange trade ID. Identify a fill by stream, trade_ms and id."],
      price: [positive, "Positive execution price."],
      quantity: [positive, "Positive executed size in the base asset unless a unit is specified."],
      quantity_unit: [choices("contracts"), "Contract count when present. Use the contract specification valid at the trade time before computing turnover."],
      ...(aggregate ? {
        trade_count: [{type: "integer", minimum: 1}, "Number of fills reported in the aggregate."],
      } : {}),
      ...(!aggregate || historical ? {
        quote_quantity: [decimal, "Exchange-reported value in the quote asset. Use this when available instead of multiplying price by a contract count."],
        is_rpi_trade: [{type: "boolean"}, "Retail Price Improvement flag."],
      } : {}),
      buyer_maker: [{type: "boolean"}, "True when the buyer supplied liquidity."],
      trade_ms: [timestamp, "Execution time at the exchange."],
      ...times,
      first_id: [fillId, aggregate ? "First fill ID in the inclusive range. Both IDs are null when unavailable." : "Null for an individual trade."],
      last_id: [fillId, aggregate ? "Last fill ID in the inclusive range. It must be at least first_id." : "Null for an individual trade."],
      ...(!historical ? {recovered: [{type: "boolean", const: true}, "Present only on restored trades."]} : {}),
    };
    const observation = {
      id: [{...tradeId, type: ["integer", "string", "null"], maxLength: 128}, "Native update ID or sequence when available."],
      source_ms: historical
        ? [timestamp, "Exchange time used to select this observation in the export interval."]
        : [nullableInteger, "Source time for this observation, or null when unavailable."],
      ...times,
      feed: [{type: "string", const: type}, "Observation type stored in each row."],
    };
    const quote = {
      best_bid: [positive, "Highest bid price after this update."],
      best_bid_qty: [positive, "Available size at the highest bid."],
      best_ask: [positive, "Lowest ask price after this update."],
      best_ask_qty: [positive, "Available size at the lowest ask."],
      quantity_unit: [choices("base", "contracts"), "Size unit for both sides of the book."],
    };
    const data = {
      kline: {
        id: [timestamp, "Equals open_ms. Identify each candle by stream and open_ms."],
        source_ms: [timestamp, "Candle opening time used for exchange-time filters."],
        event_ms: [{type: "null"}, "The candle endpoint does not provide a separate publication time."],
        interval: [choices("1m", "5m", "15m", "30m", "1h", "4h", "1d"), "Candle duration selected with kline_interval. Available intervals vary by market."],
        open_ms: [timestamp, "First UTC millisecond of this candle."],
        close_ms: [timestamp, "Final UTC millisecond of this candle, inclusive."],
        open: [positive, "Opening price."],
        high: [positive, "Highest price in this candle so far."],
        low: [positive, "Lowest price in this candle so far."],
        close: [positive, "Latest price while the candle is open, then its closing price."],
        volume: [decimal, "Cumulative volume for this candle. Use volume_unit when comparing markets."],
        volume_unit: [choices("base", "contracts", "quote"), "Base asset, contracts or quote asset."],
        quote_volume: [decimal, "Cumulative value in quote currency when reported."],
        trade_count: [{type: "integer", minimum: 0}, "Number of trades in this candle when reported."],
        closed: historical
          ? [{type: "boolean", const: true}, "Exchange history includes only completed candles."]
          : [{type: "boolean"}, "True for a completed candle. Replace interim updates for the same candle instead of summing volumes."],
      },
      order_book: {
        bids: [{...levels(positive), maxItems: 200}, "Buy levels, highest price first. Each pair is [price, quantity]."],
        asks: [{...levels(positive), maxItems: 200}, "Sell levels, lowest price first. Each pair is [price, quantity]."],
        quantity_unit: quote.quantity_unit,
      },
      book_ticker: quote,
      order_book_l2: {
        book_mode: [choices("incremental", "snapshot_diff"), "Source of this checkpoint and subsequent changes. Absent from deltas and older archives."],
        kind: [choices("snapshot", "delta"), "Replace both sides on a snapshot. Apply deltas in recording order."],
        reason: [choices("sync", "resync", "window", "checkpoint", "reset"), "Why a full snapshot was recorded."],
        gap: [{type: "boolean", const: true}, "Present on a fresh snapshot after a reconnect or exchange reset. Intermediate changes remain unknown."],
        depth: [{type: "integer", minimum: 1, maximum: 500}, "Maximum visible price levels per side after applying all changes."],
        bids: [{...levels(decimal), maxItems: 1000}, "Bid [price, quantity] pairs. Set the absolute quantity at each price. Zero removes that level."],
        asks: [{...levels(decimal), maxItems: 1000}, "Ask [price, quantity] pairs. A delta may change only one side."],
        ...quote,
      },
      liquidations: {
        side: [choices("buy", "sell"), "Closing order side. A sell closes a long position."],
        price: [decimal, "Price reported by the exchange."],
        price_type: [choices("order", "bankruptcy", "liquidation_mark", "liquidation"), "Which price the exchange reported."],
        quantity: [decimal, "Reported liquidation size."],
        quantity_unit: [choices("base", "quote", "contracts"), "Base asset, quote asset or contracts."],
        average_price: [decimal, "Average fill price."],
        filled_quantity: [decimal, "Cumulative executed size."],
      },
      open_interest: {
        open_interest: [decimal, "Total outstanding position size reported by the exchange."],
        quantity_unit: [choices("base", "contracts", "unspecified"), "An unspecified unit cannot be converted reliably."],
      },
      mark_price: {
        mark_price: [decimal, "Mark price for the contract."],
        index_price: [decimal, "Underlying index or oracle price."],
        funding_rate: [{type: "string", pattern: "^-?[0-9]+(\\.[0-9]+)?$"}, "Signed funding rate as a decimal fraction."],
        next_funding_ms: [unsigned, "Scheduled time of the next funding payment."],
      },
    };
    return {...observation, ...data[type]};
  }

  // Style the original text in place so copying keeps the exact integer and decimal tokens.
  function renderJSON(target, text) {
    const tokens = document.createDocumentFragment();
    let start = 0;
    for (const match of text.matchAll(/"(?:\\.|[^"\\])*"|\b(?:true|false|null)\b/g)) {
      const end = match.index + match[0].length;
      const kind = text[end] === ":" ? "json-key" : match[0][0] === '"' ? "json-string" : "json-literal";
      tokens.append(text.slice(start, match.index), element("span", kind, match[0]));
      start = end;
    }
    tokens.append(text.slice(start));
    target.replaceChildren(tokens);
    target.scrollTo(0, 0);
  }

  function capturedValue(value) {
    if (value === undefined) return element("span", "sub", "Absent");
    if (Array.isArray(value)) return value.length === 1 ? "1 entry" : number(value.length) + " entries";
    if (typeof value === "number" && !Number.isSafeInteger(value)) return "See unified record";
    return element("code", "", JSON.stringify(value));
  }

  function filterFields() {
    const query = filter.value.trim().toLowerCase();
    let visible = 0;
    for (const row of all("#schema-table tbody tr")) {
      row.hidden = !!query && !Array.from(row.cells).some(cell => cell.textContent.toLowerCase().includes(query));
      if (!row.hidden) visible++;
    }
    $("#schema-empty").hidden = visible > 0;
  }
  filter.oninput = filterFields;

  // Changing venues or moving from a snapshot to a delta only changes the
  // mapping and values. Keep one schema for the current feed and export type.
  let currentSchema;
  function schemaFor(historical) {
    if (currentSchema?.feed === feed.value && currentSchema.historical === historical) return currentSchema;
    const schema = {
      $schema: "https://json-schema.org/draft/2020-12/schema",
      title: "APEX Tickache · " + (historical ? "History · " : "") + feedName(feed.value),
      type: "object",
      additionalProperties: false,
      properties: {},
      required: [],
    };
    if (feed.value === "agg_trades") {
      schema.oneOf = [
        {properties: {first_id: {type: "null"}, last_id: {type: "null"}}},
        {properties: {first_id: unsigned, last_id: unsigned}},
      ];
    }
    if (feed.value === "order_book_l2") {
      const side = {minItems: 1, maxItems: 500};
      const snapshot = {kind: {const: "snapshot"}, bids: side, asks: side};
      schema.oneOf = [
        {properties: {...snapshot, reason: choices("sync", "window", "checkpoint"), gap: false}, required: ["reason"]},
        {properties: {...snapshot, reason: choices("resync", "reset")}, required: ["reason", "gap"]},
        {properties: {kind: {const: "delta"}, book_mode: false, reason: false, gap: false}},
      ];
    }
    for (const [key, [rule, description]] of Object.entries(fields(feed.value, historical))) {
      const required = !optional.has(key) && !(key === "quantity_unit" && isTradeFeed(feed.value));
      if (required) schema.required.push(key);
      schema.properties[key] = {...rule, description};
    }
    const text = JSON.stringify(schema, null, 2);
    if (panel.hidden) spec.textContent = text;
    else renderJSON(spec, text);
    currentSchema = {feed: feed.value, historical, schema};
    return currentSchema;
  }

  function renderFields(source, historical, captured) {
    const {schema} = schemaFor(historical);
    const mappings = {
      ...source.fields,
      received_ms: source.fields.received_ms ?? (historical ? "Local retrieval time" : "Recorder clock"),
      feed: JSON.stringify(feed.value),
      recovered: exchange.value === "bingx" || (exchange.value === "mexc" && market.value === "spot") ||
        (exchange.value === "okx" && feed.value === "agg_trades") ? "Omitted" : "Recorder recovery status",
    };
    const rows = [];
    for (const [key, rule] of Object.entries(schema.properties)) {
      const required = schema.required.includes(key);
      const type = Array.isArray(rule.type) ? rule.type.join(" | ") : rule.type;
      const field = element("div", "", element("code", "", key));
      field.append(element("span", "sub", type + (required ? "" : " · Optional")));
      rows.push([element("code", "", mappings[key] ?? "Omitted"), field, capturedValue(captured[key]), rule.description]);
    }
    $("#schema-table").replaceChildren(table(["Exchange field or rule", historical ? "Export field" : "Stored field", "Captured value", "Meaning"], rows));
    filterFields();
  }

  function render(event) {
    const selected = entries.find(entry => entry.exchange === exchange.value && entry.market === market.value
      && entry.feed === feed.value && entry.source === provider.value);
    const source = selected.data;
    if (event?.target !== examplePicker) {
      const examples = source.alternate ? ["example", "alternate"] : source.delta ? ["example", "delta"] : [];
      examplePicker.hidden = !examples.length;
      examplePicker.replaceChildren(...examples.map(key => {
        const capture = source[key];
        const kind = JSON.parse(capture.row).kind;
        return new Option(capitalize(kind) + (capture.original ? "" : " · Unified only"), key);
      }));
    }
    const example = source[examplePicker.value || "example"];
    const captured = example ? snapshotJson(example.row) : {};
    const historical = selected.source !== "recorded";
    const archived = selected.source === "archive";
    const csv = source.transport === "CSV";
    const type = isTradeFeed(feed.value) ? "Trade" : "Observation";
    $("#schema-storage").textContent = type + " · Schema v" + (isTradeFeed(feed.value) ? 1 : 2) + " · One line per record in NDJSON.gz";
    const combined = source.envelope === "combined";
    const directOrCombined = source.envelope === "direct_or_combined";
    $("#schema-source").textContent = archived ? "Original archive row" : historical ? "Original REST item"
      : combined || directOrCombined ? "Original payload" : "Original message";
    $("#schema-unified").textContent = mode === "history" ? "Unified export record" : "Unified record";
    $('[data-copy="schema-raw"]').textContent = csv ? "Copy CSV" : "Copy JSON";
    $("#schema-channel").textContent = (directOrCombined ? "Direct or combined WebSocket" : combined ? "Combined WebSocket" : source.transport) + " · " + source.channel;
    const item = $("#schema-item");
    const unifiedOnly = !!example && !example.original;
    $("#schema-raw").closest("section").hidden = unifiedOnly;
    $(".schema-samples").classList.toggle("unified-only", unifiedOnly);
    item.hidden = unifiedOnly;
    const code = text => element("code", "", text);
    item.replaceChildren();
    if (archived) {
      item.textContent = source.item;
    } else if (historical) {
      item.append("The original item comes from ", code(source.item), " in the REST response. Field paths are relative to the displayed item.");
    } else if (combined || directOrCombined) {
      if (directOrCombined) item.append("A dedicated socket sends this payload directly. ");
      item.append("In a combined Binance message, ", code("stream"), " identifies the channel and ",
        code("data"), " holds the payload shown above. The mapping starts at ", code("$"), " = ", code("data"), ".");
      if (source.item !== "$") item.append(" Unprefixed fields are relative to ", code("data." + source.item), ".");
    } else if (source.item === "$") {
      item.append("Fields refer to the root of the original message.");
    } else {
      item.append("Fields are relative to ", code(source.item), ". ", code("$"), " is the message root and ",
        code("[]"), " marks an array element.");
    }
    let exportNote = "";
    if (mode === "history" && !historical) {
      exportNote = "Recorder exports contain whole closed windows. The original message and recorded row follow the live stream schema.";
    } else if (archived || (historical && feed.value === "kline")) {
      exportNote = "Save on server uses this same schema for every part. Keep the exchange, market, symbol and feed with the exported rows.";
    }
    const alternate = unifiedOnly
      ? "This is a separate live capture. Only the normalized record was retained. Choose the other example to compare a wire message with its own record."
      : source.note;
    $("#schema-note").textContent = [exportNote, alternate, example?.note].filter(Boolean).join(" ");
    const time = historical ? "Exchange time " + preciseStamp(captured.trade_ms ?? captured.source_ms)
      : "Captured " + preciseStamp(example?.received_ms);
    $("#schema-capture").textContent = example
      ? exchangeName(exchange.value) + " · " + example.symbol + " · " + time + " UTC"
      : "No matching event was captured. The field mapping below describes this feed.";
    $(".schema-samples").hidden = !example;
    renderJSON($("#schema-row"), unifiedOnly ? JSON.stringify(captured, null, 2) : example?.row ?? "");
    if (csv) {
      $("#schema-raw").textContent = example.original;
      $("#schema-raw").scrollTo(0, 0);
    }
    else renderJSON($("#schema-raw"), example?.original ?? "");
    renderFields(source, historical, captured);
    saved = {exchange: exchange.value, feed: feed.value, market: market.value, source: provider.value};
  }

  function select(picker, keys, label, preferred) {
    picker.replaceChildren(...keys.map(key => new Option(label(key), key)));
    if (keys.includes(preferred)) picker.value = preferred;
    picker.disabled = keys.length < 2;
  }

  function changeSourceOptions() {
    const options = entries.filter(s => s.exchange === exchange.value && s.market === market.value && s.feed === feed.value);
    select(provider, options.map(s => s.source), source => historyGuide.sourceName({source, feed: feed.value}), saved.source);
    render();
  }

  function changeMarketOptions() {
    const markets = ["spot", "futures"].filter(name =>
      entries.some(s => s.market === name && s.exchange === exchange.value && s.feed === feed.value));
    select(market, markets, name => name === "spot" ? "Spot" : "Futures · " + marketName(exchange.value, name).replace(/ Futures$/, ""), saved.market);
    changeSourceOptions();
  }

  function changeExchangeOptions() {
    const venues = new Set(entries.filter(s => s.feed === feed.value).map(s => s.exchange));
    select(exchange, Array.from(venues).sort(), exchangeName, saved.exchange);
    changeMarketOptions();
  }

  async function open(selection) {
    if (!selection && !content.hidden) return;
    const version = ++revision;
    mode = selection?.mode ?? mode;
    for (const node of all("[data-schema-diagrams]")) node.hidden = node.dataset.schemaDiagrams !== mode;
    for (const [key, node] of Object.entries(modes)) node.setAttribute("aria-pressed", String(mode === key));
    pickers.hidden = content.hidden = true;
    status.hidden = false;
    status.textContent = "Loading schemas…";
    filter.value = "";
    toggle(false);
    try {
      const options = await sources(mode);
      if (version !== revision || view !== "schemas") return;
      entries = options;
      const active = streams.find(stream => stream.id === selected);
      saved = selection ?? (saved.feed ? saved : active ?? {});
      const present = new Set(entries.map(s => s.feed));
      select(feed, types.filter(type => present.has(type)), feedName, saved.feed);
      provider.parentElement.hidden = mode !== "history";
      changeExchangeOptions();
      pickers.hidden = content.hidden = false;
      status.hidden = true;
    } catch {
      if (version !== revision || view !== "schemas") return;
      status.replaceChildren("Could not load the schema reference. ", button("Retry", () => open(selection), "link"));
    }
  }

  for (const [scope, node] of Object.entries(modes)) {
    node.onclick = () => {
      if (mode === scope) return;
      if (!session) window.history.replaceState(null, "", scope === "history" ? "#schemas/history" : "#schemas");
      open({...saved, mode: scope, source: undefined});
    };
  }

  function toggle(show) {
    panel.hidden = !show;
    if (show && !spec.childElementCount) renderJSON(spec, spec.textContent);
    definition.textContent = show ? "Hide JSON Schema" : "View JSON Schema";
    definition.setAttribute("aria-expanded", String(show));
  }
  definition.onclick = () => toggle(panel.hidden);
  feed.onchange = changeExchangeOptions;
  exchange.onchange = changeMarketOptions;
  market.onchange = changeSourceOptions;
  provider.onchange = render;
  examplePicker.onchange = render;
  for (const control of all("#schemas [data-copy]")) {
    control.onclick = async () => {
      const target = document.getElementById(control.dataset.copy);
      try {
        await navigator.clipboard.writeText(target.textContent);
        showNotice(target.id === "schema-spec" ? "JSON Schema copied." : target.id === "schema-raw" && control.textContent === "Copy CSV" ? "CSV copied." : "JSON copied.");
      } catch {
        window.getSelection().selectAllChildren(target);
        showNotice("Text selected. Use your browser’s Copy command.");
      }
    };
  }

  function reset() {
    ++revision;
    mode = "live";
    saved = {};
    filter.value = "";
    pickers.hidden = content.hidden = true;
    toggle(false);
  }
  return {open, reset};
})();

// Load the selected diagram only on demand. Keep the links usable in a separate tab.
const diagram = $("#diagram");
const canvas = $("#diagram-canvas");
const zoom = $("#diagram-zoom");
function zoomDiagram(enlarge) {
  canvas.classList.toggle("enlarged", enlarge);
  zoom.textContent = enlarge ? "Fit diagram" : "Zoom in";
  canvas.scrollTo(0, 0);
}
zoom.onclick = () => zoomDiagram(!canvas.classList.contains("enlarged"));
for (const link of all("[data-diagram]")) {
  link.setAttribute("aria-haspopup", "dialog");
  link.onclick = event => {
    if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    $("#diagram-title").textContent = link.textContent;
    $("#diagram-download").href = link.href;
    const image = $("#diagram-image");
    image.alt = link.textContent + " diagram for APEX Tickache";
    image.src = link.href;
    diagram.showModal();
    zoomDiagram(false);
  };
}

// The same reference works on Pages and on the local service before sign-in.
function schemaRoute() {
  if (session) return;
  if (["#schemas", "#schemas/history"].includes(location.hash)) {
    $("#gateway").hidden = true;
    $("#dashboard").hidden = false;
    switchView("schemas", {mode: location.hash === "#schemas/history" ? "history" : "live"});
  } else if (view === "schemas") {
    disconnect();
  }
}
window.addEventListener("hashchange", schemaRoute);
schemaRoute();
