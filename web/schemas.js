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
  const filter = $("#schema-filter");
  const types = ["trades", "agg_trades", "order_book", "order_book_l2", "book_ticker", "liquidations", "open_interest", "mark_price"];
  let catalog;
  let pending;
  let initialized = false;
  let saved = {};

  const timestamp = {type: "integer", minimum: 0};
  const nullableInteger = {...timestamp, type: ["integer", "null"]};
  const decimal = {type: "string", pattern: "^[0-9]+(\\.[0-9]+)?$"};
  const levels = {
    type: "array",
    items: {type: "array", minItems: 2, maxItems: 2, items: decimal},
  };
  const tradeId = {type: ["integer", "string"], minimum: 0, minLength: 1};
  const optional = new Set(["trade_count", "quote_quantity", "is_rpi_trade", "recovered",
    "average_price", "filled_quantity", "index_price", "funding_rate", "next_funding_ms", "reason", "gap", "book_mode"]);
  const choices = (...values) => ({type: "string", enum: values});

  // Each entry defines both the field reference and the copyable JSON Schema.
  function fields(type) {
    const trade = isTradeFeed(type);
    const aggregate = type === "agg_trades";
    const times = {
      event_ms: [nullableInteger, "Publication time when separately reported."],
      received_ms: [timestamp, "Local receipt time. For restored trades this is the history fetch or replay time."],
    };
    if (trade) return {
      id: [tradeId, aggregate ? "Aggregate ID or last fill ID. Preserve the original type." : "Exchange trade ID. Identify a fill by stream, trade_ms and id."],
      price: [decimal, "Execution price."],
      quantity: [decimal, "Executed size in the base asset unless a unit is specified."],
      quantity_unit: [choices("contracts"), "Contract count when present."],
      ...(aggregate ? {
        trade_count: [{type: "integer", minimum: 1}, "Number of fills reported in the aggregate."],
      } : {
        quote_quantity: [decimal, "Exchange-reported value in the quote asset."],
        is_rpi_trade: [{type: "boolean"}, "Retail Price Improvement flag."],
      }),
      buyer_maker: [{type: "boolean"}, "True when the buyer supplied liquidity."],
      trade_ms: [timestamp, "Execution time at the exchange."],
      ...times,
      first_id: [nullableInteger, "First underlying fill ID, or null."],
      last_id: [nullableInteger, "Last underlying fill ID, or null."],
      recovered: [{type: "boolean", const: true}, "Present only on restored trades."],
    };
    const observation = {
      id: [{...tradeId, type: ["integer", "string", "null"]}, "Native update ID or sequence when available."],
      source_ms: [nullableInteger, "Source time for this observation, or null when unavailable."],
      ...times,
      feed: [{type: "string", const: type}, "Observation type stored in each row."],
    };
    const quote = {
      best_bid: [decimal, "Highest bid price after this update."],
      best_bid_qty: [decimal, "Available size at the highest bid."],
      best_ask: [decimal, "Lowest ask price after this update."],
      best_ask_qty: [decimal, "Available size at the lowest ask."],
      quantity_unit: [choices("base", "contracts"), "Size unit for both sides of the book."],
    };
    const data = {
      order_book: {
        bids: [{...levels, maxItems: 200}, "Buy levels, highest price first. Each pair is [price, quantity]."],
        asks: [{...levels, maxItems: 200}, "Sell levels, lowest price first. Each pair is [price, quantity]."],
        quantity_unit: quote.quantity_unit,
      },
      book_ticker: quote,
      order_book_l2: {
        book_mode: [choices("incremental", "snapshot_diff"), "Source of this checkpoint and subsequent changes. Absent from deltas and older archives."],
        kind: [choices("snapshot", "delta"), "Replace both sides on a snapshot. Apply deltas in recording order."],
        reason: [choices("sync", "resync", "window", "checkpoint", "reset"), "Why a full snapshot was recorded."],
        gap: [{type: "boolean", const: true}, "Present on a fresh snapshot after a reconnect or exchange reset. Intermediate changes remain unknown."],
        depth: [{type: "integer", minimum: 1, maximum: 500}, "Maximum visible price levels per side after applying all changes."],
        bids: [{...levels, maxItems: 1000}, "Bid [price, quantity] pairs. Set the absolute quantity at each price. Zero removes that level."],
        asks: [{...levels, maxItems: 1000}, "Ask [price, quantity] pairs. A delta may change only one side."],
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
        next_funding_ms: [timestamp, "Scheduled time of the next funding payment."],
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
    target.scrollTop = 0;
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
      row.hidden = !Array.from(row.cells).some(cell => cell.textContent.toLowerCase().includes(query));
      if (!row.hidden) visible++;
    }
    $("#schema-empty").hidden = visible > 0;
  }
  filter.oninput = filterFields;

  function renderFields(source) {
    const schema = {
      $schema: "https://json-schema.org/draft/2020-12/schema",
      title: "APEX Tickache · " + feedName(feed.value),
      type: "object",
      additionalProperties: false,
      properties: {},
      required: [],
    };
    const mappings = {
      ...source.fields,
      received_ms: "Recorder clock",
      feed: JSON.stringify(feed.value),
      recovered: exchange.value === "bingx" || (exchange.value === "mexc" && market.value === "spot") ||
        (exchange.value === "okx" && feed.value === "agg_trades") ? "Omitted" : "Recorder recovery status",
    };
    if (feed.value === "order_book_l2") {
      const side = {minItems: 1, maxItems: 500};
      const snapshot = {kind: {const: "snapshot"}, bids: side, asks: side};
      schema.oneOf = [
        {properties: {...snapshot, reason: choices("sync", "window", "checkpoint"), gap: false}, required: ["reason"]},
        {properties: {...snapshot, reason: choices("resync", "reset")}, required: ["reason", "gap"]},
        {properties: {kind: {const: "delta"}, book_mode: false, reason: false, gap: false}},
      ];
    }
    const rows = [];
    const captured = source.example ? JSON.parse(source.example.row) : {};
    for (const [key, [rule, description]] of Object.entries(fields(feed.value))) {
      const required = !optional.has(key) && !(key === "quantity_unit" && isTradeFeed(feed.value));
      if (required) schema.required.push(key);
      schema.properties[key] = {...rule, description};
      const type = Array.isArray(rule.type) ? rule.type.join(" | ") : rule.type;
      const field = element("div", "", element("code", "", key));
      field.append(element("span", "sub", type + (required ? "" : " · Optional")));
      rows.push([element("code", "", mappings[key] ?? "Omitted"), field, capturedValue(captured[key]), description]);
    }
    renderJSON($("#schema-spec"), JSON.stringify(schema, null, 2));
    $("#schema-table").replaceChildren(table(["Exchange field or rule", "Stored field", "Captured value", "Meaning"], rows));
    filterFields();
  }

  function render() {
    const source = catalog[exchange.value][market.value + "." + feed.value];
    const example = source.example;
    const type = isTradeFeed(feed.value) ? "Trade" : "Observation";
    $("#schema-storage").textContent = type + " · Schema v" + (isTradeFeed(feed.value) ? 1 : 2) + " · One line per record in NDJSON.gz";
    const combined = source.envelope === "combined";
    $("#schema-source").textContent = combined ? "Original payload" : "Original message";
    $("#schema-channel").textContent = (combined ? "Combined WebSocket" : source.transport) + " · " + source.channel;
    const item = $("#schema-item");
    const code = text => element("code", "", text);
    item.replaceChildren();
    if (combined) {
      item.append("In a combined Binance message, ", code("stream"), " identifies the channel and ",
        code("data"), " holds the payload shown above. The mapping starts at ", code("$"), " = ", code("data"), ".");
      if (source.item !== "$") item.append(" Unprefixed fields are relative to ", code("data." + source.item), ".");
    } else if (source.item === "$") {
      item.append("Fields refer to the root of the original message.");
    } else {
      item.append("Fields are relative to ", code(source.item), ". ", code("$"), " is the message root and ",
        code("[]"), " marks an array element.");
    }
    $("#schema-note").textContent = [source.note, example?.note].filter(Boolean).join(" ");
    $("#schema-capture").textContent = example
      ? exchangeName(exchange.value) + " · " + example.symbol + " · Captured " + preciseStamp(example.received_ms) + " UTC"
      : "No matching event was captured. The field mapping below describes this feed.";
    $(".schema-samples").hidden = !example;
    renderJSON($("#schema-row"), example?.row ?? "");
    renderJSON($("#schema-raw"), example?.original ?? "");
    renderFields(source);
    saved = {exchange: exchange.value, feed: feed.value, market: market.value};
  }

  function select(picker, keys, label, preferred) {
    picker.replaceChildren(...keys.map(key => new Option(label(key), key)));
    if (keys.includes(preferred)) picker.value = preferred;
    picker.disabled = keys.length < 2;
  }

  function changeMarketOptions() {
    const markets = ["spot", "futures"].filter(name => catalog[exchange.value][name + "." + feed.value]);
    select(market, markets, name => name === "spot" ? "Spot" : "Futures · " + marketName(exchange.value, name).replace(/ Futures$/, ""), saved.market);
    render();
  }

  function changeExchangeOptions() {
    const venues = Object.keys(catalog).filter(name => Object.keys(catalog[name]).some(key => key.endsWith("." + feed.value)));
    select(exchange, venues, exchangeName, saved.exchange);
    changeMarketOptions();
  }

  async function open() {
    if (initialized) return;
    status.hidden = false;
    status.textContent = "Loading schemas…";
    try {
      if (!catalog) {
        pending ??= fetch("./schemas.json", {credentials: "omit"}).then(response => {
          if (!response.ok) throw new Error("Schema file unavailable");
          return response.json();
        });
        catalog = await pending;
      }
      if (view !== "schemas") return;
      const active = streams.find(stream => stream.id === selected);
      saved = active ?? {exchange: "binance", market: "spot", feed: "trades"};
      const present = new Set(Object.values(catalog).flatMap(sources => Object.keys(sources).map(key => key.split(".")[1])));
      select(feed, types.filter(type => present.has(type)), feedName, saved.feed);
      changeExchangeOptions();
      initialized = true;
      content.hidden = false;
      status.hidden = true;
    } catch {
      pending = null;
      status.replaceChildren("Could not load the schema reference. ", button("Retry", open, "link"));
    }
  }

  function toggle(spec) {
    panel.hidden = !spec;
    definition.textContent = spec ? "Hide JSON Schema" : "View JSON Schema";
    definition.setAttribute("aria-expanded", String(spec));
  }
  definition.onclick = () => toggle(panel.hidden);
  feed.onchange = changeExchangeOptions;
  exchange.onchange = changeMarketOptions;
  market.onchange = render;
  for (const control of all("#schemas [data-copy]")) {
    control.onclick = async () => {
      const target = document.getElementById(control.dataset.copy);
      try {
        await navigator.clipboard.writeText(target.textContent);
        showNotice(target.id === "schema-spec" ? "JSON Schema copied." : "JSON copied.");
      } catch {
        window.getSelection().selectAllChildren(target);
        showNotice("Text selected. Use your browser’s Copy command.");
      }
    };
  }

  function reset() {
    initialized = false;
    filter.value = "";
    content.hidden = true;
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
  if (location.hash === "#schemas") {
    $("#gateway").hidden = true;
    $("#dashboard").hidden = false;
    switchView("schemas");
  } else if (view === "schemas") {
    disconnect();
  }
}
window.addEventListener("hashchange", schemaRoute);
schemaRoute();
