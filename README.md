# APEX Tickache

A Rust service for caching trades, [Kline candles](#record-and-download-kline-candles), order books, best quotes, liquidation reports, open interest and mark prices from [ten exchanges](#exchanges-and-feeds) on a small VPS. One binary serves a REST API, live NDJSON streams and a browser dashboard. The [hosted dashboard](https://apex.tickache.defencore.com/) connects directly to the API address you select. Market data comes from public exchange feeds and [historical data sources](#download-historical-data). No exchange credentials are needed.

Start with the [operator guide](docs/operator-guide.md) for service access and private Tailscale connections. See [Check saved data quality](#check-saved-data-quality) for verification. The [MCP server](mcp/README.md) supports private Streamable HTTP on the recorder and local stdio. A reader can inspect saved data and quality reports. An operator can also control recording, plan and run History exports, manage queues and monitor the service. Remote exports stay on the recorder.

## How it works

The dashboard and downstream services use the same authenticated HTTP API. Each subscription selects one exchange, market, pair and feed, with its own window length and retention period.

Tickache keeps a rolling cache. A downstream tool can [follow live records](#follow-live-records) as they arrive and [build longer histories](#build-longer-histories) from published windows. The tool owns its durable copies and checkpoints. Tickache expires old windows on schedule, regardless of whether a reader has downloaded them.

![Shared or dedicated feeds enter an ordered queue per stream. The writer sends provisional events to live readers, syncs the archive and journal, then publishes closed windows and any later revisions.](docs/service-flow.drawio.png)

Open **Data schemas** to zoom or download a diagram. Choose the view that matches the data you need.

| View | How data moves | Available data |
| --- | --- | --- |
| [Live streams](http://127.0.0.1:8787/#schemas) | [Data flow](docs/service-flow.drawio.png) from ingestion to publication | [Exchange coverage](docs/exchange-coverage.drawio.png) with book depths and trade recovery |
| [History](http://127.0.0.1:8787/#schemas/history) | [Export flow](docs/history-flow.drawio.png) for exchange data and recordings | [History sources](docs/history-coverage.drawio.png) by market, feed and source |

Each PNG contains the editable draw.io diagram. Open the downloaded file in draw.io and keep **Include a copy of my diagram** enabled when exporting a revised PNG.

| Consumer task | Where to read | What to keep |
| --- | --- | --- |
| Process live updates | [Live API](#follow-live-records) | Save the cursor after processing a record. Live rows can arrive before disk sync. |
| Start a trade consumer | [Cold and warm start](#cold-and-warm-start) | Buffer live first, read the open window, then match retained and historical data by stream and trade identity. |
| Build history | [Snapshot list and downloads](#snapshot-contract-for-consumers) | Copy each closed window before expiry. Store the stream ID, window start, digest and coverage metadata. |
| Retrieve historical data | [History](#download-historical-data) | Download normalized records or [save several years on the server](#save-history-on-the-server). |
| Reconcile a gap | [Trade recovery](#automatic-trade-recovery) and [L2 replay](#replay-l2-in-a-consumer) | Recheck revised windows even when the digest is unchanged. After an L2 interruption, wait for a fresh book snapshot. |

For a **15-minute SOLUSDT stream**, a record received at 12:14:59.999 UTC belongs to the 12:00–12:15 window. At 12:15:00 the next window starts. The writer finishes and syncs the previous archive before publishing it. With 48-hour retention, clients can retrieve up to 192 closed windows.

- **Recovery.** The stream supervisor reconnects interrupted feeds. Background workers request missing Binance IDs and check interrupted trade streams against compatible public history where available. The writer can [publish a repaired snapshot](#automatic-trade-recovery) after the window closes.
- **Monitoring.** The [timing report](#interpreting-live-delay) separates exchange data age from local queue delay. On Linux, the optional systemd watchdog can restart the service if the runtime or a writer stalls.

## Run locally

Build with Rust 1.90 or later and a C toolchain on Linux or macOS. Compile on a machine with enough RAM for the Rust toolchain, then copy the release binary to a compatible VPS.

Development and test builds keep line numbers for backtraces and disable incremental compilation to limit disk growth. Rebuilding after edits may take longer. To review old development artifacts before removing them, use `cargo clean --profile dev --dry-run`. Release settings are independent.

```sh
cargo build --release --locked
./target/release/apex-tickache
```

Open [the local console](http://127.0.0.1:8787/) and paste the value printed by `cat data/token` in a second terminal. The first launch generates a random 256-bit administrator token. Use a [reader token](#read-only-access) for downstream tools. Its file has mode 0600 on Unix. Keep the entire data directory private. The console holds the token in memory until disconnect or reload.

In **Streams → New stream**, choose **Binance**, **USD-M Futures**, **SOLUSDT**, **Trades**, **15 minutes**, and **48 hours**. Open **Snapshots** to inspect or download closed windows. Select **Manage** in **Streams** for health, latency and queue details.

### Exchanges and feeds

![Supported spot and futures feeds, including trade recovery by exchange and market](docs/exchange-coverage.drawio.png)

This matrix describes **live recording**. See [History sources](docs/history-coverage.drawio.png) for existing files and public REST endpoints.

Every adapter lists active Spot pairs and perpetual contracts. Set `market` to `spot` or `futures`. Each exchange has a separate symbol catalog and separate streams, so a pair on two exchanges produces two independent caches. Use `market_feeds[exchange][market]` from `GET /api/v1/exchanges` for the allowed choices. The older `feeds` field lists the union across both markets. Unsupported combinations are rejected before market discovery.

In **Streams → New stream**, type a pair or choose **Browse**. Search covers the full catalog and shows 50 matches per page. Press the down arrow to focus the first match. `sol/usdt`, `SOL-USDT` and `SOLUSDT` select the same symbol.

| Exchange | Futures market | Individual `trades` | `agg_trades` |
| --- | --- | --- | --- |
| `binance` | USDⓈ-M perpetuals | Spot WebSocket `@trade`, Futures REST `/fapi/v1/trades` | WebSocket `@aggTrade` |
| `bybit` | Linear perpetuals | V5 WebSocket `publicTrade` | Unavailable |
| `okx` | Perpetual swaps | Business WebSocket `trades-all` | Public WebSocket `trades` |
| `hyperliquid` | Default perpetual DEX | Mainnet WebSocket `trades` | Unavailable |
| `bitget` | USDT perpetuals | V3 WebSocket `publicTrade` | Unavailable |
| `bingx` | USDT perpetuals | WebSocket `trade` | Unavailable |
| `gate` (Gate.io) | USDT perpetuals | V4 WebSocket `spot.trades` and `futures.trades` | Unavailable |
| `htx` | USDT perpetuals | WebSocket `trade.detail` | Unavailable |
| `kucoin` | USDT perpetuals | WebSocket `/market/match` and `/contractMarket/execution` | Unavailable |
| `mexc` | USDT perpetuals | Spot Protobuf `aggre.deals` and Futures JSON `deal` over WebSocket | Unavailable |

The service refreshes each market catalog on demand after five minutes. It accepts `btc-usdt`, `btc/usdt` and `btc_usdt` as `BTCUSDT`. Each adapter maps that canonical name back to its native instrument. Only supported ASCII pairs with an unambiguous mapping are offered. The service keeps quote currencies distinct. A symbol ending in USDC does not become USDT.

Use `BTCUSDT` for KuCoin's `BTC-USDT` Spot pair and `XBTUSDTM` perpetual. For Gate.io, `/pairs` and `/subscriptions` accept `gate`, `gate.io` or `gateio` as the exchange. The API returns `gate` and uses it in stream IDs such as `gate-futures-BTCUSDT-trades`.

- **Binance** polls individual USDⓈ-M fills about once per second. It requests overlapping pages, retries possibly truncated pages with up to 1,000 rows and deduplicates by ID. Up to four enabled raw Futures streams share a five-request-per-second budget. Insurance fund and ADL trades are excluded upstream. A burst or outage longer than the recent-trade page can leave gaps. Binance Spot and aggregate feeds use WebSockets.
- **Bybit** uses Spot and linear market catalogs, including pagination for linear instruments. It uses the native symbol from each catalog to subscribe. Individual trade IDs can be long strings or UUIDs.
- **OKX** maps `BTC-USDT` and `BTC-USDT-SWAP` to `BTCUSDT` under separate markets. Swap quantities are counts of contracts. Use OKX instrument specifications for any conversion to base or quote currency.
- **Hyperliquid** labels the default BTC perpetual `BTCUSD`. USD is a contract naming convention. Spot symbols use the actual token names from `spotMeta`, such as `HYPEUSDC` and `UBTCUSDC`. The adapter maps them to exchange coin names and indices. Other perpetual DEXs are outside this adapter. Order books share a REST budget. Each other enabled stream uses one socket. The service caps Hyperliquid at ten enabled streams and spaces connection attempts by at least 2.1 seconds. Other programs sharing the public IP consume the same upstream budget.
- **KuCoin** obtains a temporary public WebSocket token automatically.
- **MEXC** Spot sends 50 ms batches. The adapter stores each trade with its own match ID.

Gate.io loads the USDT futures catalog in pages of 100 contracts, with up to four requests in flight. Discovery can take up to 60 seconds on a slow link. Successful catalogs are cached for five minutes.

Bitget, Bybit, Gate.io, HTX, KuCoin, MEXC and OKX request gzip for instrument discovery. If a connection fails or a transfer times out, the adapter retries that page once under the same REST pacing and cooldown. A rejected request, a rate limit or an invalid catalog still stops discovery. The service never substitutes a guessed instrument.

When starting several streams at once, allow for the minimum interval between WebSocket connection attempts on each exchange. This is 250 ms for Gate.io, 350 ms for BingX and HTX, 500 ms for KuCoin and MEXC, and 1,100 ms for Bitget.

A WebSocket reconnect can miss trades. The service marks known interruptions and never invents missing fills. An aggregate may contain multiple executions. Choose `trades` for an archive of individual executions.

Exchange references include [Binance Spot](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md), [Binance Futures](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data), [Bybit public trades](https://bybit-exchange.github.io/docs/v5/websocket/public/trade), [OKX market data](https://www.okx.com/docs-v5/en/), [Hyperliquid subscriptions](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions) and [Hyperliquid rate limits](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/rate-limits-and-user-limits).

### Record other market data

Select **Streams → New stream → Feed**. Add a separate subscription for each pair and feed. Every stream has independent UTC windows and retention. A 15-minute window groups all samples received in that period into one file. The sampling cadence depends on the feed.

[Kline candles](#record-and-download-kline-candles) and order books cover both Spot and Futures. Liquidations, open interest and mark prices are Futures only. Sources use WebSockets unless marked REST.

| Exchange | `order_book` | `liquidations` | `open_interest` | `mark_price` |
| --- | --- | --- | --- | --- |
| Binance | Partial depth, 1 s Spot and 500 ms Futures | `forceOrder` | REST, about 5 s | `markPrice@1s` |
| Bybit | REST, about 1 s | `allLiquidation` | REST ticker, about 1 s | REST ticker, about 1 s |
| OKX | `books5` on change | `liquidation-orders` | `open-interest` | `mark-price` |
| Hyperliquid | REST `l2Book`, about 1 s | Unavailable | `activeAssetCtx` | `activeAssetCtx` |
| Bitget | `books5` | `liquidation` | `ticker` | `ticker` |
| BingX | `depth5` | Unavailable | REST, about 5 s | `markPrice` |
| Gate.io | `order_book` | `public_liquidates` | `tickers` | `tickers` |
| HTX | Spot `mbp.refresh.5`, Futures `depth.step6` | `liquidation_orders` | REST, about 5 s | Latest close of `mark_price.1min` |
| KuCoin | `level2Depth5` | Unavailable | REST, about 5 s | `mark.index.price` |
| MEXC | Spot `limit.depth`, Futures `depth.full` | Unavailable | `ticker` hold volume | `ticker` fair price |

The table shows the default five-level snapshot channels. [Select a different depth or record changes](#order-book-depth-and-replay) in the stream form. Bybit and Hyperliquid polling is paced across streams. The Hyperliquid adapter issues at most eight book requests per second in total. The service caps concurrent open interest streams at 12 for Binance, 5 for BingX and 16 for KuCoin. BingX shares one open interest request per second across streams.

Liquidations appear only when the exchange reports an event. Empty windows produce no archive. On live WebSockets, Binance reports at most the largest liquidation order per symbol per second and Bitget reports at most one event per symbol and position side per second. OKX publishes a subset of reports. These feeds cannot establish a complete count. The dashboard shows **Waiting** during quiet periods. Order books, liquidations, mark prices and open interest are observations. The service never invents historical observations between samples.

For source details see [Binance liquidation snapshots](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/ws-streams/market), [Bybit liquidations](https://bybit-exchange.github.io/docs/v5/websocket/public/all-liquidation), [Bybit books](https://bybit-exchange.github.io/docs/v5/market/orderbook), [OKX liquidation orders](https://www.okx.com/docs-v5/en/#public-data-websocket-liquidation-orders-channel) and [Hyperliquid book snapshots](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint).

### Order book depth and replay

Choose an exchange, market and pair in **Streams → New stream**. When only the spread matters, choose **Best bid / ask**. A fast native quote feed can publish far more rows than sampled depth. Measure bytes per second before setting retention.

- **Order book** (`order_book`) records independent snapshots with bids descending and asks ascending. The recorder rejects duplicate numeric prices on the same side even if their decimal precision differs. Existing subscriptions keep five levels per side and their stream IDs.
- **Order book L2** (`order_book_l2`) records a complete book followed by changes to the selected levels. Each row also includes the resulting best prices and sizes.
- **Best bid / ask** (`book_ticker`) records just the best prices and sizes with their source metadata. It has no depth or cadence parameters. This is a separate subscription if you need an independent quote stream.

The API publishes the recorder's supported choices under `books[exchange][market][feed]` in `GET /api/v1/exchanges`. `depths` and `update_ms` list allowed values, default first. Omit a setting when its list is empty. A depth is a maximum on each side. An instrument can have fewer orders, including on KuCoin Futures. Limits reflect the selected public channel and the recorder's memory budget.

| Exchange | Snapshot depth, Spot / Futures | L2 depth, Spot / Futures | L2 source | Best quotes |
| --- | --- | --- | --- | --- |
| Binance | 5, 10, 20 | 5, 10, 20, 50, 100, 500 | Incremental | Native |
| Bybit | 5, 10, 20, 50, 100, 200 | 50, 200 | Incremental | Native |
| OKX | 5 | 400 | Incremental | Native |
| Bitget | 5 | 50, 200 | Incremental | Native |
| Gate.io | 5, 10, 20, 50, 100 plus 1 on Futures | Same as snapshots | Incremental, except Spot at 1,000 ms | Native |
| HTX | 5, 10, 20 / 5, 20, 150 | Same as snapshots | Incremental | Native |
| BingX | 5, 10, 20, 50, 100 | Same as snapshots | Incremental / Snapshot differences | Native |
| Hyperliquid | 5, 10, 20 | Same as snapshots | Incremental without sequence IDs | Native |
| KuCoin | 5, 50 | 5, 50, 100, 200, 500 | Incremental | Native |
| MEXC | 5, 10, 20 / 5, 10, 20, 50, 200 | 5, 10, 20, 50, 100, 200, 500 | Incremental | Native / Derived |

A single list applies to both markets. Binance Spot accepts 100 or 1,000 ms and USDⓈ-M accepts 100, 250 or 500 ms. Gate.io Spot accepts 100 or 1,000 ms. Its 1,000 ms L2 option compares samples, as indicated by `snapshot_diff_update_ms`. Other channels set their cadence upstream. The API returns the effective settings, `book_mode` and stream ID in `GET /api/v1/subscriptions`. Non-default options append `-d{depth}` and then `-u{update_ms}` to the ID. Different settings can run concurrently.

Each new L2 snapshot records `book_mode` for the following sequence of deltas. Older checkpoints may omit the field. Preserve that distinction when reading archives across an upgrade. The available continuity checks for `incremental` mode depend on the venue.

- Binance and MEXC join a REST snapshot of up to 1,000 levels per side with WebSocket updates. Both reject unordered levels, duplicate prices and nonpositive prices or sizes before applying changes. Initial receipt time is the later of the complete REST body and the last required socket frame. This includes subsequent decoding and validation in local processing time. Binance checks the previous update ID on USDⓈ-M. During a cold start the recorder allows two simultaneous Binance joins per market and shares the REST request budget with trade recovery. While waiting for REST, Binance retains up to 256 frames including the anchor, with a 2 MiB wire budget. A stale seed, exhausted buffer or broken link triggers a new join. The reconnect log distinguishes these failures from errors applying updates to the local book.
- Binance and MEXC attempt to refill the hidden reserve when half the spare levels on either bounded side are gone. A 100-level projection from a full 1,000-level seed reaches this threshold at 550 known levels. Live updates continue during the request. Binance uses spare recovery capacity. MEXC allows one optional refill across both markets at a time under its REST limits. Each stream waits at least 30 seconds between refill requests. A refill retains at most 64 frames or 512 KiB of wire data. The new book must reach the same update ID, match every visible price and size on both sides, and improve the shallower reserve. A rejected candidate leaves the active book intact. If a required level becomes unknown, the usual gap and resynchronization rules still apply.
- Bybit uses the channel update ID. OKX links previous sequence IDs. Bitget also checks previous sequence IDs with an initial overlap allowance.
- Gate.io and KuCoin seed the book on the socket and check update ranges. HTX Spot links the previous sequence number. HTX Futures checks increasing versions. BingX Spot starts with the full book and checks consecutive updates.
- Hyperliquid applies indexed removals against the previous book before inserting or replacing prices. The public [L2 channel](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions) has no sequence IDs. Structural and time checks cannot detect every missing update.

On a failed check the recorder discards the untrusted state and reconnects. The first accepted replacement book has `gap: true` and the affected window is partial. In `snapshot_diff` mode the recorder compares successive complete samples. It cannot observe changes between samples. A `derived` quote uses the best prices and sizes in the same kind of sample. A `native` quote uses a dedicated exchange channel.

#### Replay L2 in a consumer

1. Read files in window order and records in file order. Preserve decimal strings and use exact decimal price keys. The first row of each nonempty file is a post-update `kind: "snapshot"`. Replace both sides entirely on every snapshot.
2. For a `kind: "delta"`, set each listed price to its **absolute** quantity. Zero deletes that price. Leave unlisted prices unchanged. Process the entire row before reading the result. The recorder includes removals for prices leaving the selected depth and inserts newly visible levels. An empty side means no changes on that side.
3. Check the highest bid and lowest ask against `best_bid`, `best_ask`, `best_bid_qty` and `best_ask_qty`. Read `quantity_unit` before interpreting size. Native IDs may repeat or jump. The recorder keeps the venue's last update ID where available.
4. On `interrupted`, loss of a live cursor or `gap: true`, discard previous state. A new snapshot restores the current book. **Changes during the outage remain unknown.** No levels are generated for intervals with no source data.

Snapshot reasons are `sync` for initialization, `resync` for a restart or reconnect with previous data, `reset` for a new upstream snapshot, `window` for rotation and `checkpoint` for a periodic or reader-requested snapshot. A running book gets a checkpoint on the next update after 60 seconds. A new `/live` reader without `after` starts with a snapshot as its first L2 record.

- A new reader can start just before the most recent retained full snapshot. A reader resuming with `after` starts immediately after its own saved cursor. In either case, when `ready.replay_through` is present, process all events through that **inclusive** cursor before using the book. Processing may continue straight into live events. Timestamps and cursors are the originals. Never commit the end cursor in advance.
- Starting from a retained snapshot without `after` requires a fresh synchronized book and a complete chain in the chosen delivery buffer. In written mode the writer must also be caught up. Otherwise the recorder requests a checkpoint on a real update. Requests coalesce, with a one-second minimum between reader-triggered checkpoints. A quiet source can take longer.
- While `ready.awaiting_snapshot` is true, keep the book empty until the first snapshot record. Resuming with the handshake cursor or any intervening control cursor still waits for a snapshot. After that, resume only with the matching book state.

The live envelope `type: "snapshot"` announces a file. Only a `type: "record"` envelope contains book levels.

Use `book_sync.sync_state`, `sequence_gaps`, `resync_count` and `checksum_errors` to monitor L2. The `reserve_refills` counter tracks verified extensions of hidden Binance and MEXC levels. These preserve continuity and produce no additional rows. Checksum verification applies only to feeds supplying a usable checksum. Trade ID gap counts and trade backfills are separate.

### Browse data schemas

Open [Data schemas](https://apex.tickache.defencore.com/#schemas) or the [local reference](http://127.0.0.1:8787/#schemas) without signing in. The same tab is available after connecting. Choose a stream type, exchange and market. The exchange message and unified record appear side by side on a wide screen and stack on a phone. In **Field mapping**, search for a source key, stored field or conversion rule. **Captured value** shows the value in this example. An absent field is distinct from an explicit `null`. **View JSON Schema** shows a copyable schema for one stored row of the selected type across all exchanges.

Choose **Live streams** to inspect a live adapter. Choose **History** or open the [local History schema reference](http://127.0.0.1:8787/#schemas/history) to browse historical formats without connecting. From the **History** export form, select **Data schemas** to carry over the exchange, market, data type and source. Selecting **History** in the top navigation returns to the export form. The example pair and time identify a public capture. Changing the trading pair in the form does not fetch another example.

The [History reference](web/history-schemas.json) covers 105 exchange options across 10 venues. The 111 examples pair an original CSV row, archived JSON line or REST item with a normalized export record and field mapping. **Source** distinguishes 43 archive options, 23 recent trade options and 39 exchange sample options including 20 Kline sources. **Recorder** uses the live schema for the selected closed windows. The 6 archived L2 feeds include an **Initial snapshot** and its **Next delta**. The first selected event can be an exchange update because the decoder replays earlier messages before producing the initial snapshot.

Historical trade IDs can be null, including Bybit Spot archive trades and MEXC Spot REST results. Historical observations require an exchange `source_ms`. `received_ms` records retrieval time and stays unchanged on cache hits. **View JSON Schema** describes one normalized record across exchanges. The original item retains its exchange format and precision. All reference examples are static and need no API token or new subscription.

For programmatic validation, use the [OpenAPI components](docs/openapi.yaml) below for each decoded line. Read the feed and schema version from the source option or the snapshot manifest.

| Row | Exchange export | Recorder window | Exchange time |
| --- | --- | --- | --- |
| v1 trades and aggregates | `HistoricalTrade` | `Trade` | `trade_ms` |
| v2 observations | `HistoricalMarketRecord` | `MarketRecord` | `source_ms`, which can be null for a recording |

The [live reference captures](web/schemas.json) cover all 130 supported combinations. Each example comes from a public production feed and includes its actual receipt time. Sampled L2 and derived quote examples use recorded snapshots. Native L2 delta examples show the resulting quotes after applying the message to a synchronized book. The recorder writes one JSON object per line, using schema v1 for trades and aggregates and v2 for other observations. The viewer adds indentation for readability. It keeps original timestamp precision on the exchange side and shows normalized UTC milliseconds on the stored side.

For **Binance combined WebSockets**, `stream` names the channel and `data` contains the exchange payload. **Original payload** shows that inner object. The mapping uses `$` for the payload root. For example, a liquidation’s `$.E` reads `data.E`, while `p` under `o` reads `data.o.p`. This applies to Spot and Futures aggregate trades and partial books, plus Futures liquidations and mark prices. Tickache’s [live event envelope](#follow-live-records) carries a unified record in its own `data` field.

The reference uses decoded messages. MEXC Spot Protobuf frames appear as JSON. Notes identify shortened batches, five-level book excerpts and omitted participant identifiers. Copies preserve numeric text, including nanosecond timestamps larger than a JavaScript safe integer. Browsing the reference never starts a subscription or requests cached user data.

## Use the API

After connecting to the dashboard, open **API** in the top navigation. Expand **How to connect** for the base URL, authentication and the snapshot workflow. Select a request to build its curl command with the current server address. On smaller screens, use the **Request** dropdown.

- **Service status** and **List streams** include a collapsible guide to [storage fields](#interpreting-write-metrics). Compare the configured journal with the active window and distinguish queue admission time from snapshot publication lag.
- **Send request** runs a read-only request against the connected server and shows the HTTP status, elapsed time and response. The live preview reads a limited sample of events. Other response previews stop at 256 KiB. A truncated preview cannot be copied as a complete response. Use the generated curl command to retrieve the full result. The snapshot list in the API tab requests 50 windows per page by default, including when the field is blank. Elapsed time includes the browser round trip. The local queue latency is available separately as `receive_p999_ms` in **Service status**.
- **Copy curl** includes your current bearer token by default. The preview masks it. Paste the command into Bash or zsh on a trusted machine. Anyone with access to the clipboard or saved shell history may be able to use this token. To keep it out of the command, uncheck **Include token when copying** and set `TICKACHE_TOKEN` in your shell.
- **Create or resume** builds a subscription from the selected exchange’s active pairs and supported feeds. Commands that change the service are copy-only. They take effect when executed in a terminal.
- **List snapshots** accepts optional UTC dates and a time basis. **Preview records** and **Download file** use actual closed windows from the selected stream. Use **Refresh windows** to see new snapshots after a boundary. Downloads use curl to write a gzip file in the current directory.

[OpenAPI 3.1](docs/openapi.yaml) describes the routes and schemas. All routes under `/api/v1` require a bearer token. The examples below use an administrator credential for setup. The dashboard files and `GET /healthz` are public. In a second shell from the repository root, run the following example.

```sh
API=http://127.0.0.1:8787/api/v1
ID=binance-futures-SOLUSDT-trades
tickache_api() {
  curl --fail-with-body --silent --show-error \
    --header @- "$@" < <(printf 'Authorization: Bearer %s\n' "$(cat data/token)")
}

tickache_api "$API/exchanges"
tickache_api "$API/pairs?exchange=bybit&market=spot"
tickache_api "$API/pairs?exchange=okx&market=futures"
tickache_api "$API/pairs?exchange=hyperliquid&market=futures"
tickache_api "$API/pairs?exchange=gate&market=spot"
tickache_api "$API/pairs?exchange=kucoin&market=futures"
tickache_api "$API/pairs?exchange=binance&market=futures"
tickache_api --json '{
  "exchange": "binance",
  "market": "futures",
  "symbol": "SOLUSDT",
  "feed": "trades",
  "interval_minutes": 15,
  "retention_hours": 48
}' "$API/subscriptions"
tickache_api "$API/status"
tickache_api "$API/subscriptions/$ID/snapshots"
```

To record SOLUSDT order books alongside trades, use the same authenticated helper. Change `feed` to `liquidations`, `open_interest` or `mark_price` to enable another stream.

```sh
tickache_api --json '{
  "exchange": "binance", "market": "futures", "symbol": "SOLUSDT",
  "feed": "order_book", "interval_minutes": 15, "retention_hours": 48
}' "$API/subscriptions"
tickache_api "$API/subscriptions/binance-futures-SOLUSDT-order_book/snapshots"
```

The following requests create a 20-level SOLUSDT book at 250 ms and a separate best quote stream. The L2 stream already contains both quotes if its cadence is sufficient.

```sh
tickache_api --json '{
  "exchange": "binance", "market": "futures", "symbol": "SOLUSDT",
  "feed": "order_book_l2", "depth": 20, "update_ms": 250,
  "interval_minutes": 15, "retention_hours": 48
}' "$API/subscriptions"
tickache_api --json '{
  "exchange": "binance", "market": "futures", "symbol": "SOLUSDT",
  "feed": "book_ticker", "interval_minutes": 15, "retention_hours": 48
}' "$API/subscriptions"
BOOK=binance-futures-SOLUSDT-order_book_l2-d20-u250
tickache_api --no-buffer "$API/subscriptions/$BOOK/live?limit=5"
tickache_api --no-buffer "$API/subscriptions/binance-futures-SOLUSDT-book_ticker/live?limit=5"
```

After the first window closes, download all retained trade windows. Check the gzip file before importing it. A download can be interrupted by expiry, cache deletion or shutdown.

```sh
tickache_api --output SOLUSDT.ndjson.gz "$API/subscriptions/$ID/download" &&
  gzip -t SOLUSDT.ndjson.gz
```

| Method and path under `/api/v1` | Effect |
| --- | --- |
| `GET /exchanges` | List registered adapters, feeds, book sources, depths and cadences |
| `GET /pairs?exchange=binance&market=spot` | List tradable pairs for Spot or Futures |
| `GET /history/sources` | Discover supported historical markets, feeds, file calendars and limits |
| `POST /history/limits` | Replace all four [request range limits](#history-range-settings) for this recorder (admin) |
| `POST /history/resources` | Set shared [storage, bandwidth and CPU budgets](#history-resource-limits) for History (admin) |
| `GET /history/archives` | Check archive availability and get public links to the original files |
| `GET /history/download` | Export [historical data](#download-historical-data) by exchange time as NDJSON.gz |
| `GET /history/series` | [List saved server exports](#find-saved-history) with actual UTC coverage, counts and compressed sizes |
| `POST /history/series` | [Save a multi-year export on the server](#save-history-on-the-server) in consecutive parts (admin) |
| `DELETE /history/series/{id}` | Cancel remaining work and keep saved parts (admin) |
| `GET /history/series/{key}/quality` | [Read the latest data quality report](#check-saved-data-quality) and missing UTC intervals |
| `POST /history/series/{key}/quality` | [Verify saved data](#check-saved-data-quality) and replace the report (admin) |
| `GET /history/series/{key}/parts` | [List published files](#find-saved-history) for one key, including parts on either side of a gap |
| `DELETE /history/series/{key}/parts?parts=…&bytes=…` | [Permanently delete one saved export](#delete-a-saved-export) and all its parts (admin) |
| `GET /history/series/{key}/parts/{from_ms}` | [Read one saved part's time bounds, schema version, counts and SHA-256](#read-saved-history-parts) |
| `GET /history/series/{key}/parts/{from_ms}/download` | Download that part as normalized NDJSON.gz |
| `GET /history/jobs` | Inspect the [export queue](#queue-historical-exports), progress and resource limits |
| `POST /history/jobs` | Submit a background export or reuse a matching archive or in-flight Kline job |
| `GET /history/jobs/{id}` | Check a job's state and result expiry |
| `POST /history/jobs/{id}/priority` | Change a queued or paused job's priority |
| `POST /history/jobs/{id}/pause` | Pause a queued or running background job |
| `POST /history/jobs/{id}/resume` | Return a paused job to the queue |
| `POST /history/jobs/{id}/retry` | Retry a failed job |
| `GET /history/jobs/{id}/download` | Download a ready NDJSON.gz result |
| `DELETE /history/jobs/{id}` | Cancel an export or remove a retained job and its files |
| `GET /metrics` | Scrape Prometheus text metrics with a reader or administrator token |
| `GET /status` | Read CPU, RAM, disk space, [storage limits](#storage-limits), latency and per-stream state |
| `GET /readiness` | Check [stream readiness](#stream-readiness) by ID. Paused streams are excluded. |
| `GET /subscriptions` | List all streams, including paused and suspended ones, with timing and write metrics |
| `GET /subscriptions/{id}` | Inspect one saved stream with the same fields as its list entry |
| `POST /subscriptions` | Create or resume a stream, or update a paused stream |
| `DELETE /subscriptions/{id}` | Pause collection and retain the cache |
| `DELETE /subscriptions/{id}?forget=true` | Remove the configuration of a paused, empty stream |
| `GET /subscriptions/{id}/live` | Stream accepted records and snapshot events as newline-delimited JSON |
| `GET /coverage?id={id}` | Check [period coverage](#check-a-period-on-any-stream) for any stream, including Kline finals by opening time |
| `GET /subscriptions/{id}/coverage` | Check sealed trade windows for missing or suspect intervals |
| `GET /subscriptions/{id}/archive-check` | Inspect the last [exchange archive check](#compare-sealed-trades-with-an-exchange-archive) |
| `POST /subscriptions/{id}/archive-check` | Queue a comparison for sealed trades (admin only) |
| `GET /subscriptions/{id}/continuity` | Check [trade ID continuity](#check-trade-continuity) across sealed receipt windows |
| `GET /subscriptions/{id}/bootstrap` | Plan a [cold or warm start](#cold-and-warm-start) for trades |
| `GET /subscriptions/{id}/open` | Download a fixed prefix of the current trade or Kline file as plain NDJSON |
| `GET /subscriptions/{id}/replay` | Read consecutive Binance trades or aggregate trades after a numeric ID |
| `GET /subscriptions/{id}/replay/stream` | Stream [sealed Binance trades](#stream-sealed-trades) as NDJSON with verified checkpoints |
| `GET /subscriptions/{id}/snapshots` | List closed snapshots in ascending order with [pagination and conditional requests](#snapshot-contract-for-consumers) |
| `GET /subscriptions/{id}/snapshots/{start_ms}/preview` | Decode the first ten rows at most |
| `GET /subscriptions/{id}/snapshots/{start_ms}` | Download a single gzip file |
| `GET /subscriptions/{id}/download` | Stream matching snapshots as successive gzip members |
| `DELETE /cache/{id}` or `DELETE /cache` | Delete current and sealed data for one or all streams. Enabled streams resume when storage limits allow |
| `POST /token` | Rotate the administrator token and close its live readers |
| `POST /reader-token` | Create or rotate one read-only token for downstream tools |
| `DELETE /reader-token` | Revoke the reader token and close its live readers |
| `POST /service/restart` | Drain, reload persistent state and recreate the server runtime in the same process |
| `POST /service/stop` | Flush and exit successfully. Start the process externally to bring it back |

For [Kline](#record-and-download-kline-candles), choose a candle interval and let the service calculate the file length. Other feeds require a positive window in whole minutes dividing 1,440. Choose 1–720 whole hours of retention covering at least one file window. The service caps the requested history at 10,000 snapshots per stream and 32 saved streams. An identical active subscription is idempotent. Pause to change retention. Clear stored data before changing the file length. Lowering retention can immediately expire data.

During a cache clear, the affected stream reports `state: "clearing"`. New reads of that stream's data return HTTP 409 while the writer clears it or waits for journal recovery. Check `/status` before retrying. A clear invalidates saved live cursors.

### Read-only access

The administrator credential in `data/token` controls the recorder. To provision a consumer, open **Service → Access tokens** and choose **Create reader token**, or run the following in Bash or zsh after defining the helper above. The example discards the secret in the HTTP response. The recorder writes it to `data/reader-token` with mode 0600 on Unix.

```sh
tickache_api --request POST --output /dev/null "$API/reader-token"
tickache_read() {
  printf 'Authorization: Bearer %s\n' "$(cat data/reader-token)" |
    curl --fail-with-body --silent --show-error --header @- "$@"
}
tickache_read "$API/status"
tickache_read --no-buffer "$API/subscriptions/$ID/live?limit=5"
```

Use `tickache_read` for the data retrieval examples below. A reader can read all streams, service metrics and live data, inspect the export queue and download prepared files or [saved parts](#read-saved-history-parts). For direct exports, readers can select low or normal priority. High priority and all changes to the queue require an administrator token. Insufficient permissions return HTTP 403. Missing, invalid or revoked credentials return HTTP 401. Check `role` and `reader_token_enabled` in `GET /status`.

The reader credential is optional and disabled on first start. A second POST replaces it for **every** reader. To revoke it, use `tickache_api --request DELETE "$API/reader-token"`. Rotating either credential closes live connections authenticated with that credential. The other role keeps its current token. Keep both files private and send the reader credential to consumers through a secret manager.

### Time units

All stored timestamps and API time bounds are **integer Unix milliseconds in UTC**, across Spot, Futures, WebSocket messages, REST responses and recovered data. The adapters convert seconds, milliseconds, microseconds and nanoseconds before sorting, filtering or comparing timestamps. Conversion truncates sub-millisecond fractions. Invalid timestamp scales and dates outside 2009–2099 are rejected. Missing source timestamps remain null. Execution, publication and local receipt times describe different events and can differ after normalization.

Local latency is a duration in milliseconds with up to three decimal places. API clients should read `receive_p999_ms`, `quality.local_queue_ms`, `quality.thresholds.local_queue_p999_ms`, `quality.window_ms` and `uptime_ms`. These replace the earlier microsecond latency and second duration fields. The subscription settings `interval_minutes` and `retention_hours` retain their existing units.

### Record and download Kline candles

Choose **Streams → New stream → Kline** for current exchange candles. Choose **History → Kline → Exchange candles** for closed candles by date, including periods before the subscription started. Both Spot and Futures use the same [v2 observation schema](docs/openapi.yaml) on all ten exchanges. These are native market candles. Mark price samples and candles built independently from trades can differ.

Choose **Candle interval** and **Retention (hours)**. The recorder calculates the UTC file length automatically. This example uses the [API helper](#use-the-api) to record one-minute SOLUSDT candles with 48-hour retention. Use different `kline_interval` values to record several durations for the same pair.

```sh
tickache_api "$API/exchanges" | jq '.kline_intervals.binance.futures'
tickache_api --json '{
  "exchange": "binance", "market": "futures", "symbol": "SOLUSDT",
  "feed": "kline", "kline_interval": "1m", "retention_hours": 48
}' "$API/subscriptions"
CANDLES=binance-futures-SOLUSDT-kline-1m
tickache_api --no-buffer "$API/subscriptions/$CANDLES/live?limit=3"
```

**Daily files.** New Kline streams with at least 24 hours of retention use one file per UTC day for every candle duration. Each nonempty file closes at 00:00 UTC. With 720 hours of retention, a `1m` stream keeps up to 30 daily snapshots plus the open day. With less than 24 hours of retention, the recorder uses one candle interval per file. Retention must cover at least one candle.

Omit `interval_minutes` for automatic Kline windows. Read the effective value in `GET /api/v1/subscriptions`. An existing stream keeps its saved file length unless you request a change. To switch an older stream to daily files in the dashboard, pause it, save any files you need, clear the cache and edit retention to at least 24 hours. Only paused, empty streams can change file length. An explicit length must be a positive multiple of the candle interval that divides 1,440 minutes evenly.

| What you need | Where to look | Download name |
| --- | --- | --- |
| Updates received on a UTC day | **Snapshots → Download** on the date row | `YYYY-MM-DD-binance-futures-SOLUSDT-kline-1m.ndjson.gz` |
| Updates received today up to a fixed cutoff | **Snapshots → Download today** or `GET /subscriptions/{id}/open` | The dashboard adds `-open.ndjson` to the dated stream name |
| Closed candles that opened on a UTC day | **History → Exchange candles**. Click the same date twice in **Date range (UTC)**. | `YYYY-MM-DD-binance-futures-SOLUSDT-kline-1m-samples.ndjson.gz` |

The recorder groups updates by `received_ms`. The final update for the 23:59 one-minute candle normally arrives in the next day's file. A file can also contain late confirmations for earlier days. To locate the updates across files, select **Candle open time** in **Snapshots → Download range**. A first partial day contains only the collected updates. An open download has no gzip compression. Verify its line count against `X-Window-Rows` and use `X-Window-Start-Ms` for the date. HTTP 204 means the window is empty.

For the last 24 complete UTC hours, download using the [reader helper](#read-only-access). The query uses `source=samples`. A saved subscription is optional. A venue that relies on a current instrument catalog can reject an inactive or delisted symbol.

```sh
END_MS=$(($(date +%s) / 3600 * 3600000))
START_MS=$((END_MS - 86400000))
FILE="SOLUSDT-1m-$START_MS.ndjson.gz"
tickache_read --get --dump-header - --remove-on-error --output "$FILE.part" \
  --data-urlencode exchange=binance --data-urlencode market=futures \
  --data-urlencode symbol=SOLUSDT --data-urlencode feed=kline \
  --data-urlencode source=samples --data-urlencode kline_interval=1m \
  --data-urlencode "from_ms=$START_MS" --data-urlencode "to_ms=$END_MS" \
  "$API/history/download" && gzip -t "$FILE.part" && mv "$FILE.part" "$FILE"
```

**Read the result.** Exchange exports are ordered by `open_ms` and include only completed candles whose opening time falls in `[from_ms, to_ms)`. For direct and queued jobs the service fixes the closing boundary at the start of processing. [Server exports](#save-history-on-the-server) fix it at submission. A bar can close after the selected end if it was already complete when processing began. For whole candles within a requested range, use aligned bounds. UTC daily intervals start at midnight.

| Field | Meaning |
| --- | --- |
| `feed`, `interval` | `kline` and the selected duration. The request field is `kline_interval`, default `1m`. |
| `id`, `source_ms`, `open_ms` | The same UTC opening timestamp in Unix milliseconds. This ID repeats while a candle forms. |
| `close_ms`, `closed` | Inclusive final millisecond and finalization flag. The end is known even while the candle is forming. |
| `open`, `high`, `low`, `close` | Decimal strings. During formation `close` is the latest sampled price. |
| `volume`, `volume_unit` | Decimal string and unit. Gate, KuCoin and MEXC perpetuals use contracts. Check the unit before calculating notional. |
| `quote_volume`, `trade_count` | Optional quote turnover as a decimal string and optional integer count. Missing values stay absent. |
| `received_ms`, `event_ms` | Local response time and nullable publication time. Candle opening time is excluded from network latency metrics. |

**Merge live and History.** Upsert by exchange, market, symbol, interval and `open_ms`. Keep the latest provisional update until `closed=true`, then ignore older forming updates. Several records in one file can describe the same candle. The collector polls public REST roughly every three seconds, or six seconds for BingX and Hyperliquid, subject to network and exchange pacing. It honors explicit pending flags and checks elapsed UTC boundaries. Keep the host clock synchronized.

**Recover missing closes.** Live polls normally revisit the previous two intervals. After a restart the recorder uses its retained candle index to find missing closes within the last 60 completed intervals, bounded by retention. Each successful expanded poll starts a one-minute wait before the next expansion. Failed requests remain eligible for retry. On exchanges that return the latest candles by count, an expanded poll requests one extra slot to preserve the oldest missing close if the interval changes while the request waits. Recovered closes arrive as new records in the current receipt window. Check older or unresolved intervals against History. Exchanges can omit candles when no trades occur.

**Finalization timing.** Live and History honor the venue's finality flag once the UTC interval ends. Without a flag, an early close needs two matching post-close samples at least two seconds apart. The confirming request must start at least six seconds after close. A first request at least 15 seconds after close can stand alone. History rechecks the affected span up to four times if any returned candle is still provisional, including a candle inside a page. If any remains provisional, a direct export returns HTTP 503 and a queued job fails. Retry later. An absent opening counts as missing. The venue may revise a value later.

**Check coverage.** In **Streams → Manage** or **Snapshots**, look for pending closes. In `GET /api/v1/status` and `GET /api/v1/subscriptions`, `kline_coverage` appears as soon as tracking starts. Even if no candle has arrived yet, elapsed intervals count as missing within retention. It combines retained closed files and the open window. On startup, the recorder reconstructs missing indexes for all retained Kline files. A first restart with many unindexed files may take longer. A fresh poll and zero trade ID gaps do not guarantee complete candles.

| Field in `kline_coverage` | Meaning |
| --- | --- |
| `from_open_ms` | Earlier of the first indexed opening and the start expected within retention. |
| `through_open_ms` | Latest elapsed opening, inclusive. Null until the first interval ends. |
| `last_finalized_open_ms` | Latest opening with a recorded final value, or null. |
| `missing_intervals` | All elapsed openings without a final value. Equals `pending_intervals + overdue_intervals`. |
| `pending_intervals` | The newest elapsed candle awaiting confirmation during the first 30 seconds after its UTC close. Zero or one. |
| `overdue_intervals` | Elapsed openings still unconfirmed after that grace period. Thin markets may skip intervals without trades. |

The [strict monitoring checks](docs/soak.md) count overdue closes as coverage failures. The 30-second grace period affects reporting only. Exchange finality rules and recorded rows are unchanged.

The recorder saves the first expected UTC opening in `.kline-start` before the first exchange request. A restart can therefore detect an opening missing before the earliest stored row. Clearing or forgetting a subscription resets this marker. For older caches the recorder uses retained observations when it creates the marker. If clock synchronization moves UTC behind an empty cache, the recorder corrects the future marker and receipt boundary. When retained data prevents a safe correction, the poller reports clock skew and retries. Check the host clock before changing the cache.

**Plan a large download.** Check `/history/sources` for `kline_intervals`, `max_days` and the exchange note. Use [Save on server](#save-history-on-the-server) with low priority to span years or [Add to queue](#queue-historical-exports) for a temporary result within the configured range and scratch limits. Conversion choices apply only to exchange archives. Kline processes one page at a time. The queue checks local resource pressure and scheduling priority before each page request, including retries and settlement rechecks. Bytes read from discarded or malformed responses count toward the download budget. The 120-second budget for each logical page counts active HTTP time across its attempts and excludes local throttling, waiting for a turn and exchange pacing. After an interruption a queued job uses its [checkpoint](#queue-historical-exports), a resubmitted server export reuses complete parts and a direct download starts over.

- Choose `1m`, `5m`, `15m`, `30m`, `1h`, `4h` or `1d` where available. HTX uses a different day boundary, so UTC daily bars are unavailable there.
- Direct and queued requests use the configured Kline limit, initially 31 days and adjustable up to 366 days. Server exports apply a separate [per-part limit](#save-history-on-the-server). Shorter venue retention still applies. HTX Spot exposes the latest 2,000 candles, Hyperliquid 5,000 and Gate 10,000, including the current interval. The server checks rolling limits after waiting for each page request, including retries. If the first requested candle is missing, it checks again on receipt. If the opening has expired, the direct request returns HTTP 400 or the queued export fails without advancing its checkpoint. A sequence of smaller requests cannot recover expired data. BingX has interval-specific lookbacks and an older intraday Spot archive with different precision.
- Live polls have priority over historical pages within a shared per-exchange budget. A waiting export gets a turn after at most one round of live streams. Up to two live pages and one historical page can be in flight per exchange. Both use the same reset headers and HTTP `Retry-After` deadlines. Binance shares throttle deadlines across discovery, polling, depth snapshots, trade recovery and Kline requests for the same market. Both seconds and HTTP dates in `Retry-After` are supported. KuCoin spaces REST starts by at least 200 ms and shares cooldowns across both markets, including discovery, session requests, live polls, recovery and History. Hyperliquid shares request weight and cooldowns across candle, catalog, order book and recent trade calls to `/info`. Each request gets up to three attempts on transient errors. Long cooldowns can return HTTP 429 or fail a job.
- Compare `X-History-Rows`, `X-History-First-Ms`, `X-History-Last-Ms` and `X-History-Missing` on direct responses or `rows` and `missing_bars` on a ready job. Once a job selects its range, `effective_to_ms` is the exclusive UTC boundary after the last eligible opening. It can exceed `to_ms` when the request ends inside a candle that has already closed. The missing count compares returned rows with the requested completed UTC slots. No-trade intervals, listing dates and venue limits can all produce gaps. Empty results return 404. Tickache never invents candles.

### Download historical data

Open **History** to see [Saved on server](#find-saved-history), including permanent exports from earlier sessions. For a new request, choose an exchange, market, pair, data type, source and UTC interval. Type a delisted pair directly if it is missing from the suggestions. The choices come from the connected server. Each source explains its limits. Both reader and administrator tokens work for direct downloads. Public exports run independently of the rolling cache. They do not start subscriptions or feed historical rows into live latency statistics. Administrators can [save years of history on the server](#save-history-on-the-server) or [queue one temporary download](#queue-historical-exports) and collect it later.

![Exchange exports filter records by exchange time and use the export queue. Recorder downloads include overlapping closed windows without converting them again. Both produce NDJSON.gz.](docs/history-flow.drawio.png)

**Select dates in History.** For **Exchange archive** or **Exchange candles**, open **Date range (UTC)**. Choose the month and year above each calendar independently, then click the first and last dates. Both days are included. The calendars can be years apart. If the months cross, the other calendar moves to the adjacent month. Reopening a multi-month range shows both ends. On narrow screens, choose both dates on one calendar. Click the same date twice for one day, or choose **Yesterday**, **Last 7 days**, **Last 30 days** or **Last year**. The calendar covers complete UTC days through yesterday. Selecting dates does not start a transfer.

**Recent trades**, **Exchange samples** and **Recorder** keep precise time controls. The **API** tab and HTTP requests use UTC milliseconds with an inclusive start and exclusive end, `[from_ms, to_ms)`. For example, selecting May 5 through May 7 requests May 5 at 00:00 UTC up to May 8 at 00:00 UTC, covering all three days.

Recorder downloads keep each matching window intact. When combining them with exchange exports, trim individual trades downstream by exchange time. For L2, replay the checkpoint and all earlier deltas in order before reading the book at the requested start.

| Source | How to download | Coverage |
| --- | --- | --- |
| Exchange archive | **Check availability** pages through long ranges automatically. Choose **Save on server** for a multi-part export or **Download NDJSON.gz** for one bounded download. **Original** opens the native exchange file. | Published hours, days or months, depending on the feed |
| Recent trades | **Download NDJSON.gz** | A bounded set of public trades filtered to the requested interval. Some venues only return the latest page. |
| [Exchange candles](#record-and-download-kline-candles) | **Save on server**, **Download NDJSON.gz** or **Add to queue** | Closed Spot and Futures Kline bars, subject to exchange retention |
| Exchange samples | **Download NDJSON.gz** | Futures observations at the exchange's available frequency, including individual liquidation reports where supported |
| Recorder | **Find recordings** and then **Download NDJSON.gz** | [Whole closed windows](#snapshot-contract-for-consumers) that overlap the requested exchange times. Select the recording by depth and cadence when several exist. Includes L2 checkpoints. |

![Public History coverage for Spot and Futures. File means a published archive, API means recent trades or samples, and Both means both sources are integrated.](docs/history-coverage.drawio.png)

The matrix shows integrated public sources. The table below lists sources in addition to Kline candles. Availability still depends on the pair and date. A dash means you need a saved recording for that feed if live capture is supported. All ten exchanges support recent Spot and Futures trades. Binance also supports recent aggregates on both markets and MEXC on Spot.

| Exchange | Published files on Spot and Futures | Extra Futures files | Futures API samples |
| --- | --- | --- | --- |
| Binance | Daily trades and aggregate trades | Open interest, mark price, best quotes on selected dates | Mark price, open interest |
| Bybit | Daily trades, books, L2 and best quotes | — | Mark price, open interest |
| OKX | Daily trades, books, L2 and best quotes | — | Mark price, open interest |
| Hyperliquid | — | — | — |
| Bitget | Daily trades, including multipart files | — | Mark price, open interest, liquidations |
| BingX | — | — | Mark price |
| Gate.io | Monthly trades, hourly sampled books and best quotes | Monthly mark prices | Mark price, open interest, liquidations |
| HTX | Daily trades, books, L2 and best quotes | Daily mark prices | Mark price, open interest, liquidations |
| KuCoin | Daily trades | — | Mark price, open interest |
| MEXC | — | — | Mark price |

Use **Copy curl** for a terminal command. The dashboard allows up to one hour for response headers. The body has a five-minute idle timeout on pending reads. Saving to slow local storage does not consume the read deadline. Browsers without streaming file saves limit downloads to 128 MiB. Send your Tickache token only to the recorder. The **API → History** group builds the same public-source requests. For example, download Binance USD-M SOLUSDT aggregate trades on 5 May 2025 UTC with the [reader helper](#read-only-access).

```sh
QUERY='exchange=binance&market=futures&symbol=SOLUSDT&feed=agg_trades&source=archive&from_ms=1746403200000&to_ms=1746489600000'
FILE=binance-futures-SOLUSDT-agg_trades-2025-05-05.ndjson.gz
tickache_read "$API/history/sources"
tickache_read "$API/history/archives?$QUERY"
tickache_read --remove-on-error --output "$FILE.part" "$API/history/download?$QUERY&priority=low&conversion=sequential" &&
  gzip -t "$FILE.part" &&
  mv "$FILE.part" "$FILE"
```

- **Discover sources.** Read `sources[].options[]` for each market, including the supported feed, source, schema, quote restrictions, period and calendar offset. Supply `exchange`, `market`, `symbol`, `feed`, `from_ms` and `to_ms` for an exact interval. Set `source` explicitly to `archive`, `recent` or `samples`. Server exports require an explicit source. Other requests default to the first matching option, preferring files. A missing file never triggers a fallback to shorter public history. Recorder downloads use the existing snapshot routes with `time_basis=source_ms`.
- **Time range.** Supply UTC milliseconds from 1 January 2017 onward with `from_ms < to_ms <= now`. The upper bound is exclusive. Only `source=recent` with `feed=trades` allows you to leave **To** blank or omit `to_ms` for trades through retrieval time. For that open-ended request, `from_ms` must be at most 24 hours old both when retrieval starts and when the exchange returns the data. If the interval expires during a queue wait or transfer, direct downloads return HTTP 400 and queued exports report `error_status=400`. Choose a newer start or specify a fixed end. A single `GET /history/archives`, direct download or temporary job defaults to 24 hourly, 31 daily or 3 monthly periods. Read the current `max_files` for the selected option. [Save on server](#save-history-on-the-server) splits longer ranges automatically. Bitget, HTX and OKX trade files use UTC+8. HTX books and mark files also use UTC+8. OKX books and the other integrated file series use UTC. OKX trade downloads automatically check neighboring files for requests touching the first or last hour of a UTC+8 day.
- **OKX trade boundaries.** The `archives` array and the configured daily limit refer to nominal days. The availability response also lists any extra files in `required_neighbors` (up to two). Check both arrays before exporting. Each neighbor has its own date, availability and public URL. The downloader deduplicates the overlaps by exact native trade ID. A missing required neighbor returns HTTP 404. Retry when published or exclude that hour. A sequential resume rechecks the previous boundary and rejects a changed ID set. Restart the job from scratch on that conflict. Old prepared results stay downloadable by ID with unverified coverage and cannot seed new exports. Order by trade time when merging days.
- **Archive availability.** Only `archive` supports `/history/archives`. Each entry lists a nominal interval, public URL, checksum URL and byte count when known. `available` means the file answered a metadata request, `missing` can mean unpublished or still open, and `unknown` means the check was inconclusive. Bitget links and sizes describe the first part. The normalized download follows subsequent parts. Listings and export preflights each have 30 seconds plus one second per file beyond 31 for host permits and probes, including alternative layouts. If `probe_timed_out` is true, the response retains completed checks and reports unfinished probes as `unknown`. During export preflight, after each group of up to three files, a waiting job of equal or higher effective priority can run. Time spent yielding the queue slot does not count against the budget. A timeout produces HTTP 504 on a direct export or `error_status=504` on a queued job. Retry with fewer periods. A known missing or oversized file stops the export before the body starts.
- **Public API limits.** For a direct or queued [Kline](#record-and-download-kline-candles) request, read the option's `max_days`. MEXC Spot aggregate trade requests accept at most one hour. Split longer intervals at exact UTC millisecond boundaries. Other `recent` and non-Kline `samples` queries accept at most 24 hours. A request returns at most 4,000 trades or 10,000 observations, often much less. `X-History-Rows` reports the number of exported rows. Direct nonempty REST downloads also return `X-History-First-Ms` and `X-History-Last-Ms`. Even a successful response can contain gaps. Check the source notes and timestamps before merging.
- **Planning limits.** Read `recent_limits` on recent sources in `/history/sources` or in `/bootstrap`. `planning_horizon_ms` bounds the search to 48 hours for Binance USD-M aggregate trades and 24 hours otherwise. `max_request_ms` enforces one hour per MEXC Spot aggregate request and 24 hours for other recent sources. Overlong queries return HTTP 400 before contacting the exchange. A venue may provide fewer rows or only its latest page. Check `supports_after_id` and `max_rows` when paging.
- **Public coverage.** For recent trades and non-Kline samples, check `X-History-Coverage` on direct and prepared downloads or `coverage` on the ready job. `partial` flags detected gaps or truncation. `unverified` means the service cannot establish completeness. Neither value guarantees a continuous interval. A full Bybit page starting exactly at `from_ms` is flagged as partial because more trades can share that millisecond. The limits are 60 Spot fills or 1,000 Futures fills. For Kline, check `missing_bars` or the `X-History-Missing` download header.
- **Binance aggregates.** For `source=recent&feed=agg_trades`, Tickache starts at `from_ms` and continues by aggregate ID to avoid skipping trades in the same millisecond. For a capped result, commit the returned rows, keep `from_ms` and `to_ms` unchanged and enter the last committed aggregate `id` in **History → After aggregate ID**. Use `after_id` in the download query or job body. This exclusive cursor applies only to Binance Spot and USD-M recent aggregates. Preserve the integer exactly. Each continuation has its own job identity. Check adjacent IDs across pages and stop if the cursor fails to advance. Individual Binance trades still use the latest page of up to 1,000 rows.
- **Aggregate continuation.** On Binance recent aggregate downloads, read `X-History-Stop-Reason` or the ready job's `stop_reason`. A `row_limit` (4,000 rows) or `page_limit` (40 venue pages) allows a continuation using `X-History-Next-After-Id` or the exact decimal string `next_after_id`. More rows may or may not exist. Tickache avoids a speculative extra exchange request. A `range_end` or `source_exhausted` result stops pagination. A valid continuation with no rows returns an empty gzip member, HTTP 200 and `X-History-Rows: 0`. An initial empty request still returns 404. `X-History-Id-Gap: true` or `id_gap: true` flags a skipped native ID independently of the stopping reason. Keep affected ranges unresolved until reconciled.
- **Normalized records.** Direct downloads, ready jobs and server parts all use [the same row contracts](#browse-data-schemas) for exchange data. Decode each line of NDJSON.gz as a [trade or aggregate](#trade-format-and-deduplication) (v1, filtered by `trade_ms`) or a [market observation](#market-record-format) (v2, filtered by `source_ms`). Preserve decimal strings and quantity units. For public downloads `received_ms` records the original retrieval time. Reusing a cached source file preserves that timestamp. File exports preserve native row order except for sorting unordered Binance open interest and HTX mark samples. Sort independent events downstream if required. Keep L2 records in replay order.
- **Merging with live data.** A missing native ID remains null, including Bybit Spot archive IDs and some MEXC Spot REST trades. HTX archive IDs may repeat. BingX Spot history resolves pairs through the active instrument catalog. BingX REST trades can differ from live trades in Spot quantity or Futures timestamps. Follow the [merge strategy](#trade-format-and-deduplication) for the selected source. Check [quantity units](#market-record-format) before combining Bitget liquidation reports.
- **Books and samples.** For Bybit, OKX and HTX the decoder applies earlier changes before emitting the first selected L2 update as a complete checkpoint. A new source file starts a fresh replay. Snapshots contain up to 200 levels per side. Best quotes come from the reconstructed book. Gate.io uses independently sampled books. Mark candles contribute only their completed close at the last millisecond of the minute. Open interest samples are five minutes apart where available. No fills, deltas or reports are interpolated.
- **Archive limits.** Two archive lists can run concurrently. Even a short interval can require reading a whole file. Each file can be up to 512 MiB compressed and 4 GiB expanded. Tickache checks ZIP or gzip integrity and verifies the published SHA-256 for Binance and HTX.
- **Exchange throttling.** Archive probes, checksums, downloads and range retries share a cooldown per host. HTTP 429 or 418 uses the venue's `Retry-After` or a 60-second default. Server errors with `Retry-After` also pause requests. Check the response header `Retry-After` on HTTP 429 for a known cooldown in seconds. Public REST exports apply input pacing as response chunks arrive and check priority at page boundaries. Gate Futures candles and mark prices share a cooldown. BingX trade history, candles and mark prices also share deadlines. HTX mark closes must be confirmed by the exchange response time. Recent trades and non-Kline samples allow 120 seconds of HTTP transfers across requests and retries per export. Waiting for local rate limits, locks, queue pressure relief and decoding does not consume this budget. Bybit Spot and Futures share host pacing and cooldowns across Kline, catalog, public History, live REST and recovery requests. Bybit archive files use a separate host.
- **Failed transfers.** For direct exports, HTTP 404 indicates an unavailable file or no matching rows, 413 an oversized file, 429 a full queue, busy slots or exchange throttling, 502 a source or conversion failure, 504 a public API timeout and 507 insufficient temporary space. A later failure can interrupt an HTTP 200 response. Discard the partial download on any transfer or gzip error and retry smaller periods separately.

### Save History on the server

In **History**, choose **Exchange archive** or **Exchange candles**, select the full **Date range (UTC)** and choose **Save on server** with an administrator token. You can close the browser. The recorder needs no live subscription. If `GET /history/sources` reports `server_export: true`, the full range can span multiple years without raising the [ordinary request limits](#history-range-settings). The calendar starts on January 1, 2017 UTC. Exchange coverage can be shorter.

| Action | Request | Where the normalized data goes |
| --- | --- | --- |
| **Download NDJSON.gz** | `GET /history/download` | One bounded HTTP response to the client |
| **Add to queue** | `POST /history/jobs` | One temporary result under `history/`, available by job ID until expiry or eviction |
| **Save on server** | `POST /history/series` | Consecutive parts under `exports/`, accessible [by key and start time](#read-saved-history-parts) without automatic expiry |

**Example with 724 daily archives.** For Binance USD-M Futures SOLUSDT trades, select **Exchange archive** and click January 1, 2025 and December 25, 2026 in the calendar. The API request ends at December 26, 2026 at 00:00 UTC, exclusive. With a 367-period limit, **Check availability** automatically checks the dates in batches. This only probes the exchange. Choose **Save on server** to export the entire range in one submission. You can skip the availability check. **Add to queue** and **Download NDJSON.gz** each accept one bounded request.

**Newest first** is the default for **Save on server**. In the example above, the recorder publishes December 25, 2026 first, then December 24 and so on. You can read each file as soon as it appears in **Saved on server**. Rows within a file stay chronological. Check `server_export_orders` in `GET /history/sources` for supported choices.

| Order on `POST /history/series` | New archive parts | Progress in `server_export.next_ms` |
| --- | --- | --- |
| `?order=newest_first` (default) | One exchange hour, day or month at a time, starting at the end of the range | Falls from `to_ms` to `from_ms`. The remaining range is `[from_ms, next_ms)`. |
| `?order=oldest_first` | Up to 24 hourly periods, 31 daily periods or one calendar month, starting at the beginning | Rises from `from_ms` to `to_ms`. The remaining range is `[next_ms, to_ms)`. |

In either order, Kline uses parts of up to 31 days. Smaller configured limits reduce new part sizes. Verified parts keep their original boundaries when reused, so sizes can vary. The order does not change the export key.

The recorder processes one server export at a time. Each new part takes a turn in the shared History queue, using the selected priority and the service's CPU and transfer budgets. File boundaries follow the exchange calendar. Multipart files and required neighbors can add downloads. Exchange retention, individual file limits, missing data and rate limits still apply. Recent trades, other REST samples and recorded windows use the [ordinary download paths](#download-historical-data).

**Submit a range.** This [administrator helper](#use-the-api) example requests Binance USD-M SOLUSDT daily candles for 2024 and 2025. The upper bound is exclusive. For individual trades, use `"source":"archive","feed":"trades"` and omit `kline_interval`. A trade export can require much more disk space. The API requires an explicit source and both time bounds. Use sequential conversion (the default) and omit `after_id`.

```sh
SERIES=$(tickache_api --json '{
  "exchange":"binance", "market":"futures", "symbol":"SOLUSDT",
  "source":"samples", "feed":"kline", "kline_interval":"1d",
  "from_ms":1704067200000, "to_ms":1767225600000, "priority":"low"
}' "$API/history/series?order=newest_first")
echo "$SERIES" | jq '{id, key, schema_version, order, from_ms, to_ms, directory}'

# Repeat this status check until the run is ready, cancelled or failed.
tickache_api "$API/history/jobs" | jq --arg id "$(echo "$SERIES" | jq -er '.id')" \
  '.server_export | select(.id == $id)'
```

**Track the run.** HTTP 202 confirms admission. Keep the response, including `key`, `from_ms`, `to_ms` and the stream identity. For candles the response uses aligned boundaries fixed at submission, excluding the forming candle. `GET /history/jobs` reports only the latest run under `server_export` until restart. Inspect `state`, `parts`, `rows`, `bytes` and `missing_bars`. Read `next_ms` according to `order` in the table above. The current or most recent part covers `[part_from_ms, part_to_ms)`. The run's `id` is for cancellation with `DELETE /history/series/{id}`. Its transient `job_id` identifies the current queue slot. Use the stable `key` for reading saved data, even after restart.

**Resume an interruption.** A failed part stops the run. Inspect `error` and respect `retry_at_ms` when present. After a cancellation, failure or service restart, submit the same source, stream and effective time bounds again. The service verifies length and SHA-256 before reusing complete parts and starts the unfinished part over. A damaged saved part requires inspection on the recorder. Retention checks can still reject an old Kline range. A successful export alone does not prove every trade or candle was published.

**Reuse an earlier range.** When you extend a range or change its start date, Tickache can reuse complete parts saved under other keys in the same recorder's `exports/` directory. Exchange, market, symbol, feed, candle interval, source and schema version must match. Tickache checks the part boundaries, size and SHA-256 locally and hard-links the verified data into the new series. This avoids downloading, converting or storing a second copy of that part. When `/history/sources` reports `server_export_reuse: true`, partial matches for trades, aggregated trades and Kline are filtered to the requested interval and recompressed locally. Other feeds can require a download for partial overlaps. An exchange file that also covers a missing interval may still be needed. Standalone files outside the managed export store, including earlier downloads copied by hand, do not qualify automatically.

Under `server_export`, `reused_parts`, `reused_rows` and `reused_bytes` show how much of this run came from saved parts. The `parts`, `rows` and `bytes` totals already include them. The compressed byte count measures the logical export size. A hard-linked file uses disk space until the last link is removed.

**Plan for permanent disk use.** The returned `directory` is relative to `TICKACHE_DATA_DIR`. Each committed part contains `data.ndjson.gz` and `part.json` under `exports/<key>/<from_ms>/`. Ignore temporary `.writing-*` directories. Only temporary inputs and the input cache use the History scratch budget in this mode. Output stays outside both the scratch budget and rolling live cache, including while it is written. Keep exports on the data filesystem. Writes preserve the larger of 2 GiB or the live reserve plus 64 MiB. Cancellation keeps committed parts. Administrators can [delete a saved export](#delete-a-saved-export) after the run stops.

#### Find saved History

Open **History → Saved on server** to see what the connected recorder already stores. The list survives restarts and includes partial exports. **View files** lists published parts, checksums and download actions. **Use range** restores the original timestamps, including partial days, without starting an export. Selecting new dates in the calendar replaces those timestamps with complete UTC days. The form counts overlapping time intervals only once. For example, if 359 days of a 724-day selection are saved, it shows 365 days outside the saved ranges. Date coverage does not guarantee consecutive trade IDs or a candle for every interval.

**Export queue** shows temporary jobs and current progress. **Check availability** queries the exchange. An empty queue or an empty archive cache can coexist with years of saved data.

Reader and administrator tokens can use **API → History → Saved on server** and **List saved parts**. Check `server_export_inventory` in `GET /history/sources` when connecting to an older recorder. These lists read local receipts and file lengths without downloading data or recalculating file hashes.

- Compare the requested `[from_ms, to_ms)` with `ranges`, the merged intervals actually stored in exchange time. A gap between two intervals is missing from this export. `complete` requires coverage of the whole selection with no invalid parts. Check `quality.status` separately for missing samples. For trades, check ID continuity where the exchange supports it.
- `parts`, `rows` and `bytes` count valid published files, their records and their logical compressed size. The same file can appear in more than one export via hard links. Adding these totals can double-count records and disk use.
- Inspect `invalid_parts` and `skipped_series` for excluded files or directories. Unfinished writes stay out of the list. Verify the SHA-256 of each downloaded file before importing it.

This Bash example uses the [reader helper](#read-only-access) and `jq` to list saved data and inspect the first page of files for one export. Both endpoints default to 50 entries and accept `limit` from 1 to 100.

```bash
page=$(tickache_read "$API/history/series?limit=50")
jq '.series[] | {key, exchange, market, symbol, feed, kline_interval,
                 ranges, parts, rows, bytes, complete, invalid_parts, quality}' <<<"$page"
if key=$(jq -er 'first(.series[] | select(.parts > 0) | .key)' <<<"$page"); then
  tickache_read "$API/history/series/$key/parts?limit=50" |
    jq '{parts, next_after_ms, invalid_parts}'
fi
```

For the next page, pass `next_after` as `after` when listing series or `next_after_ms` as `after_ms` when listing files. Stop when the relevant cursor is null. The file cursor is an **exclusive start time**. Passing the last file’s end can skip the following file.

The files list always sorts by increasing `from_ms`. During a newest-first run, newly published files appear **before** the previous page cursor. Refresh `GET /history/series/{key}/parts` without `after_ms` to see them. Track files by `key` and `from_ms` to avoid reading a part twice.

#### Check saved data quality

Open **History → Saved on server** and select the status in **Data quality**. The report shows how many timestamps have records and which UTC intervals have gaps. An administrator can choose **Verify data** or **Recheck data**. Readers can open the last report without starting work or contacting an exchange.

**Download** and **Data quality** answer different questions. A download can be complete because its files span the whole requested range, even when the exchange omitted samples inside a file. The inventory field `complete` tracks file coverage. The receipt field `missing_bars` counts missing Kline openings within saved parts and is always zero for other feeds.

Verification checks the expected UTC timeline for saved exchange candles (`open_ms`) and Binance USD-M Futures open interest archives (`source_ms` every five minutes). A closed candle with zero trades is a valid observation. Event streams such as trades have no fixed interval, so `quality.supported` is false for those streams.

| `quality.status` | How to interpret it |
| --- | --- |
| `complete` | Every expected timestamp has a saved observation. |
| `source_gaps` | The exchange also omitted the missing samples. Preserve the gaps unless the exchange revises its data. |
| `recoverable_gaps` | The exchange returned samples missing from the saved data. Verification leaves the original export unchanged. |
| `corrupted` | A file or its metadata failed an integrity check. Inspect the export before using it. |
| `unchecked` | Check `supported`, `checked_ms`, `reason` and `unverified`. A report may be missing, stale or inconclusive. |

**Example from Binance Vision.** On August 29, 2025, the [SOLUSDT metrics archive](https://data.binance.vision/data/futures/um/daily/metrics/SOLUSDT/SOLUSDT-metrics-2025-08-29.zip) contains 285 of 288 expected samples. Open interest is absent at 06:25, 06:30 and 06:35 UTC. The corresponding gap spans `[06:25, 06:40)` UTC. The [five-minute Kline archive](https://data.binance.vision/data/futures/um/daily/klines/SOLUSDT/5m/SOLUSDT-5m-2025-08-29.zip) includes all 288 candles, with zero trades in the candles opening at 06:20, 06:25 and 06:30. To align open interest with candle boundaries, keep each candle and left join the sample on `source_ms = close_ms + 1`. Leave missing values null.

Use **API → History → Saved data quality** to read a report or **Verify saved data** to copy the administrator command. In Bash, set `key` to the exact value from [Saved on server](#find-saved-history). The following commands use the [admin helper](#use-the-api) for the optional check and the [reader helper](#read-only-access) for routine inspection.

```bash
read -r -p 'Saved export key: ' key
if [[ $key =~ ^[a-zA-Z0-9_-]{1,180}-v[12]$ ]]; then
  report="$API/history/series/$key/quality"
  # Run only when a fresh check is needed. No request body is required.
  tickache_api --request POST "$report" | jq '{status, checked_ms, reason}'
  # Read the stored result without repeating the check.
  tickache_read "$report" | jq '{status, expected, available, missing,
    coverage_percent, source_missing, recoverable, unverified, gaps}'
fi
```

Treat null counts as unknown. Inspect each gap's `reason` for mixed results. The API reports half-open ranges in UTC Unix milliseconds. A `source_gap` indicates a confirmed omission in the source, `recoverable` indicates a sample found there, `not_downloaded` identifies an interval outside the saved files and `unverified` means the probe could not confirm availability.

Keep the POST connection open while the recorder checks the files. Only missing timestamps inside saved parts trigger source probes. A check permits up to eight probes of up to 25 seconds each and up to 4,096 gap ranges. A failed or limited probe leaves the affected slots unverified. Verification never interpolates or installs replacement data. If the set of files or their metadata changes, run a new check. For confirmed source gaps, recheck only when the provider revises the archive.

#### Delete a saved export

In **History → Saved on server**, choose **Delete** on the export you want to remove. Review the market, pair, feed, UTC range, file count and size before choosing **Delete export**. **This permanently removes every saved part under that key**, including completed parts of an interrupted run. Other saved exports, temporary queue results and live recordings remain available. Shared files can still occupy disk space until the last hard link and open download are gone.

An administrator token and `server_export_delete: true` in `GET /history/sources` are required. Wait until no server export is running or cancelling. To stop a run and keep its files, use **Cancel export** or `DELETE /history/series/{id}` with the run ID.

For API deletion, copy the exact `key`, `parts` and `bytes` from the same [inventory entry](#find-saved-history). Use the total compressed bytes for that key, even if its files are shared. This Bash example uses the [admin helper](#use-the-api) and asks for the values explicitly.

```bash
read -r -p 'Export key to permanently delete: ' export_key
read -r -p 'Total parts and bytes, separated by a space: ' parts bytes
if [[ $export_key =~ ^[a-zA-Z0-9_-]{1,180}-v[12]$ && $parts =~ ^[0-9]+$ && $bytes =~ ^[0-9]+$ ]]; then
  tickache_api --include --request DELETE \
    "$API/history/series/$export_key/parts?parts=$parts&bytes=$bytes"
fi
```

HTTP 204 confirms deletion. On HTTP 409, refresh **Saved on server** and check for an active run or changed totals. If the recorder reports unexpected files, inspect the export directory before trying again.

#### Read saved History parts

In **API → History**, choose **Saved part metadata** or **Download saved part** with a reader or administrator token. The form suggests the first key and part start when available. You can paste another `key` from **Saved on server** and `from_ms` from **List saved parts**. The API serves existing files without fetching data from the exchange.

For an incomplete export, use the listed file starts to read across gaps. For a complete export, walk its consecutive parts as follows.

1. Start at the returned `from_ms`. Fetch `GET /history/series/{key}/parts/{from_ms}` for the JSON receipt. Confirm the expected `schema_version`, `from_ms` and increasing `to_ms` within the requested range.
2. Append `/download` for the gzip body. Compare `Content-Length`, `X-History-Rows`, `X-History-Schema-Version` and `X-History-SHA256` with `bytes`, `rows`, `schema_version` and `sha256`. The digest covers the compressed bytes. The metadata request alone does not hash the file.
3. Verify the downloaded bytes and decode every gzip member. Commit the rows before advancing the cursor to the receipt's exclusive `to_ms`. Stop at the series' `to_ms`.

A 404 means that part is unavailable. During a run, check `next_ms` before requesting unpublished parts. Inspect a 409 for a receipt or file problem. Discard a failed transfer, including an interrupted HTTP 200. Back off on 429 or 503 and honor `Retry-After` when present.

This Bash example uses `jq`, `shasum`, the [reader helper](#read-only-access) and the `SERIES` response above **after the run is ready**. It checks the two years of daily candles, including leap day, and keeps just one compressed part on the client. A complete grid contains 731 candles. A missing opening causes this strict check to fail.

```bash
(
  set -euo pipefail
  key=$(jq -er '.key' <<<"$SERIES")
  cursor=$(jq -er '.from_ms' <<<"$SERIES")
  end=$(jq -er '.to_ms' <<<"$SERIES")
  tmp=$(mktemp)
  trap 'rm -f -- "$tmp"' EXIT
  total=0
  while (( cursor < end )); do
    part="$API/history/series/$key/parts/$cursor"
    meta=$(tickache_read "$part")
    next=$(jq -er --argjson start "$cursor" --argjson stop "$end" '
      select(.schema_version == 2 and .from_ms == $start and
             .to_ms > $start and .to_ms <= $stop and .missing_bars == 0) | .to_ms' <<<"$meta")
    tickache_read --output "$tmp" "$part/download"
    [[ $(wc -c < "$tmp") -eq $(jq -er '.bytes' <<<"$meta") ]]
    [[ $(shasum -a 256 "$tmp" | cut -d" " -f1) == "$(jq -er '.sha256' <<<"$meta")" ]]
    rows=$(jq -er '.rows' <<<"$meta")
    gzip -dc "$tmp" | jq -es --argjson start "$cursor" --argjson stop "$next" --argjson rows "$rows" '
      . as $bars | length == $rows and $start + $rows * 86400000 == $stop and
      all(range(0; $rows); . as $i | $bars[$i] |
        .feed == "kline" and .interval == "1d" and .closed == true and
        .open_ms == $start + $i * 86400000 and .source_ms == .open_ms and
        ([.open, .high, .low, .close, .volume] | all(type == "string")))' >/dev/null
    total=$((total + rows))
    cursor=$next
  done
  [[ $total -eq 731 ]]
  echo "Verified $total daily candles"
)
```

**Use the [unified schema](#browse-data-schemas) for each decoded line.** This example buffers at most 31 daily candles. For high-volume feeds stream one line at a time with a decoder that preserves 64-bit integer IDs. Keep exchange, market, symbol, feed and stream parameters with the data. A v1 trade row has `trade_ms` and inherits the feed from the request. A v2 observation includes `feed` and `source_ms`. For Kline, `source_ms` equals `open_ms`. `received_ms` records local retrieval time. Decimal strings preserve exchange precision. Respect quantity units and nullable trade IDs. Use the source's [merge strategy](#trade-format-and-deduplication) when combining parts with live data. Use the receipt for file integrity and the [History reference](web/history-schemas.json) for the mapping from native exchange items to rows.

### History range settings

These limits apply to one API availability request, direct download or temporary job. The dashboard splits longer availability checks automatically. For longer exports use [Save on server](#save-history-on-the-server). Open **History → Range limits** with an admin token. Select **One year → Save limits** to allow a full year of daily archives, monthly archives or exchange candles. **Last year** selects January 1 through December 31 of the previous UTC calendar year.

| Setting | JSON field | Default | Allowed | One year |
| --- | --- | ---: | ---: | ---: |
| Daily files | `daily_files` | 31 | 1–367 | 367 |
| Monthly files | `monthly_files` | 3 | 1–13 | 13 |
| Hourly files | `hourly_files` | 24 | 1–744 | Unchanged |
| Kline days | `kline_days` | 31 | 1–366 | 366 |

The file count includes partial periods at both ends. A leap year in UTC can intersect 367 daily files on an exchange with a UTC+8 cutoff. An unaligned year can touch 13 months. For hourly order books, use **Save on server** or split direct and queued requests at exchange hour boundaries into at most 744 hours each. Recent trades, other public samples and recorded windows keep their own restrictions. Venue coverage, rate limits and retention always apply.

For large archives, use **One file at a time** and **Low** priority. Direct archive downloads stream the normalized output to the client. Use **Copy curl** if the browser cannot stream to disk. A temporary queued output must fit the shared History scratch budget (1 GiB by default) together with staged inputs. Check [resource limits](#history-resource-limits) before queuing a year. You can also split the export or download directly. **After all downloads** is limited to 64 physical files including required neighbors and multipart inputs.

`GET /history/sources` returns `range_limits`, `range_defaults` and `range_maxima`. Submit all four integer fields together. To preserve a customized hourly value, read it first. This example retains the standard hourly limit.

```sh
tickache_api --json '{"daily_files":367,"hourly_files":24,"monthly_files":13,"kline_days":366}' "$API/history/limits"
```

The recorder saves the policy in `TICKACHE_DATA_DIR/history-limits.json`. It takes effect immediately for new requests from all users. Running, paused and restored jobs retain their accepted ranges. A server export reads the limits again when planning the next part. Invalid requests return HTTP 400 and leave the saved values intact. If the file cannot be read at startup, the recorder logs a warning and uses defaults. Choose **Restore defaults → Save limits** to reset this policy.

### Queue historical exports

**History → Export queue** shows active work, waiting jobs and retained results. With **Add to queue**, a year of daily archives within the request limit creates **one temporary job**. Its file counters track work inside that job. **Save on server** shows a separate progress summary for all parts and one transient job for the current part. A waiting position of 1 means the next job eligible to run. A job can return to the queue between files or pages and keep its progress.

**Queue updated** shows when the dashboard last received the queue, in UTC. The visible History tab normally checks every two seconds during an export and every twenty seconds when idle. Use **Refresh** in the queue for an immediate check. **Refresh streams** updates recorder status separately. A temporary status error leaves the queue visible. After reloading the page, reconnect with your token and open **History**. Server-side exports continue while disconnected.

In `GET /history/jobs` or `GET /history/jobs/{id}`, check the optional `activity` object for the exchange file currently being processed. Each file has a calendar label (`date`) and a UTC interval (`start_ms` inclusive, `end_ms` exclusive). These are full exchange periods and can extend beyond the selection.

| Activity field | What the recorder is doing |
| --- | --- |
| `checking` | Checking archive availability before transfer. Up to three file checks can be in flight. Compare `checks_done` with `checks_total` for this pass. |
| `downloading` | Fetching an exchange file, including waits, retries and checksum verification. |
| `scanning` | Checking a Bitget file for additional parts. |
| `converting` | Normalizing an archive. In parallel mode a different file can already be downloading. |
| `reusing` | Copying an already normalized period from a ready export. |

The recorder omits `activity` between archive operations and for REST requests. Use `state`, `position` and the progress counters to track those jobs. Availability checks on resume cover the remaining periods and any required neighboring files. During these checks the downloaded file count can stay at zero.

To inspect active and waiting exports in scheduler order, use the [API helper](#use-the-api) and `jq`.

```sh
tickache_api "$API/history/jobs" | jq '.jobs[] |
  select(.state == "running" or .state == "queued") |
  {id, exchange, market, symbol, feed, state, position, activity,
   files_total, downloaded, converted, checkpoint_files, bytes}'
```

The History tab refreshes the job list every two seconds during active work and every 20 seconds when idle. It checks sooner at retry or expiration deadlines and pauses while hidden. If a refresh fails, the wait increases from two seconds to a maximum of 60 seconds. Use **Refresh** to check immediately.

On a failed job, inspect `error`, `error_status` and `retry_at_ms`. The last two fields may be absent. If startup finds missing or truncated checkpoint output, it records a failed job with `error_status=409` and preserves its expiry across restarts. While the failed job is retained, the recorder persists the retry deadline across restarts. Retrying or submitting the same input before that UTC millisecond returns HTTP 429 with the remaining `Retry-After` in seconds. The dashboard shows the deadline and disables Retry until then. Removing or expiring the job removes its stored deadline. Archive host limits are independent of job retention.

Archive probes, downloads, range retries and checksum requests share each host's cooldown. The recorder saves active deadlines in `history-cooldowns.json` in the data directory and restores them on the first archive request after a restart. Deleting a job does not shorten an exchange wait. If the file is unreadable or invalid, archive requests that need it return HTTP 503 until it can be read. If a write fails, the recorder logs the failure and keeps the deadline in memory.

**REST limits.** The recorder restores quota waits from `rest-cooldowns.json` before creating adapters. An unreadable or invalid REST state file stops startup with an error. Check permissions and restore the file from a trusted copy before continuing. Deadlines use UTC milliseconds on disk and a monotonic clock in memory. Binance Spot and USD-M have independent limits. Related endpoints on the same quota share the wait across pairs. Writes run on the blocking pool and concurrent updates are combined. An abrupt process loss before a write finishes can lose the latest wait. If a write fails, the running recorder still honors the deadline and logs the error.

After a clock rollback at startup, a previously prepared file stays available by ID. A queued interval now in the future is paused. Synchronize UTC before resuming. A forward jump can expire results early, so ensure the host clock is synchronized before starting the recorder.

On a small VPS, start with **Low** priority. For archives select **One file at a time**. Use **Add to queue** as an administrator to let the server finish the export after you close the browser. **Download NDJSON.gz** keeps the request open while it waits and streams the result directly. Direct requests can reuse a matching single-member ready archive. A sequential request for one period can also stream a matching member of a larger ready result. Otherwise, direct requests appear in **Export queue** with `direct: true` and disappear when processing ends. A direct Kline export releases the worker before transferring the completed temporary file. Saved recorder windows and original exchange links bypass conversion.

The queue has one execution slot and 12 waiting slots. Paused jobs, direct requests and the current server export part count toward this limit. Priority defaults to `normal`. Each uninterrupted minute in the queue promotes a waiting job by one level up to `high`. Tickache chooses the highest effective priority, breaking ties by the time each job last entered the queue. When a job yields, resumes, or is restored after restart, it rejoins at its base priority. Running time, pauses and reader stalls earn no promotions. All priorities share the same resource limits.

For a temporary multi-day archive import within the request and disk limits, queue one export in `sequential` mode. Tickache saves a checkpoint after each complete archive period, including every part of a multipart file. At a checkpoint the worker hands the slot to the oldest waiter at the highest rank if its effective priority equals or exceeds the worker's base priority. Public REST exports can rotate between requests. A running archive period can still delay a new high-priority request until the next checkpoint. If interrupted, it resumes at the first unfinished period. Other archive conversion modes start over when resumed.

**Kline checkpoints.** A temporary queued export fixes the closing boundary at the start of processing. For an unaligned end it saves the cutoff before fetching the first page. In that case `effective_to_ms` and `checkpoint_next_ms` can appear with zero output bytes. A retry can add a previously absent opening without duplicating a confirmed candle. The worker commits output every eight completed REST pages if more pages remain. After a pause, failure or restart, the worker resumes at the first uncommitted page. It checks exchange retention for the remaining range, so a saved prefix can outlive the venue's rolling history. A retry after an empty result starts from the beginning with the saved cutoff. Empty pages advance the time range and leave their missing openings unfilled.

| Archive conversion | API value | When conversion starts | Temporary input space |
| --- | --- | --- | --- |
| One file at a time | `sequential` (default) | Convert each file before fetching the next. | One file |
| After all downloads | `after_download` | Fetch archive periods newest first, then convert them in chronological order into one file. | All compressed files |
| While downloading | `parallel` | Overlap conversion with the download of the next file. Output stays in file order. | Up to two files |

`after_download` accepts up to 64 physical files per export. Every Bitget part counts separately. If you hit this limit (HTTP 413 on a direct request), split the range or use `sequential`. For `recent` and `samples`, leave `conversion` at its default. For recent data the exchange can replace its latest page before the request runs. If you omit `to_ms`, keep `from_ms` within 24 hours of execution, including when resuming or retrying.

Use the [administrator helper](#use-the-api) and `jq` to queue two days of Binance open interest. HTTP 202 returns the job ID. Poll the job until `state` is `ready` before downloading.

```sh
JOB=$(tickache_api --json '{
  "exchange": "binance", "market": "futures", "symbol": "SOLUSDT",
  "feed": "open_interest", "source": "archive",
  "from_ms": 1746403200000, "to_ms": 1746576000000,
  "priority": "low", "conversion": "sequential"
}' "$API/history/jobs" | jq -er '.id')
tickache_api "$API/history/jobs"
tickache_api "$API/history/jobs/$JOB"
```

Tickache can reuse a queued, running or ready background archive export with the same exchange, market, pair, feed, schema version, time range and conversion mode. It can also reuse an identical queued or running Kline export when the candle interval and eligible closing boundary match. If another candle has closed within the requested range, submit a fresh job to include it. A new background job is visible only after its queue entry has been saved. Concurrent matching requests wait for this step. A match returns `reused: true` and the existing job ID, even if the requested priority differs. Changes to this job affect every client sharing it. A completed Kline job never supplies a new request. Other `recent` and `samples` requests query the exchange separately.

| Job state | Action | Administrator command |
| --- | --- | --- |
| `queued` or `paused` | Raise priority | `tickache_api --json '{"priority":"high"}' "$API/history/jobs/$JOB/priority"` |
| `queued` or `running` | Pause a background export | `tickache_api --request POST "$API/history/jobs/$JOB/pause"` |
| `paused` | Rejoin the queue | `tickache_api --request POST "$API/history/jobs/$JOB/resume"` |
| `failed` | Inspect `error`, fix the cause and retry | `tickache_api --request POST "$API/history/jobs/$JOB/retry"` |
| Any | Cancel work or remove a retained result | `tickache_api --request DELETE "$API/history/jobs/$JOB"` |

The dashboard estimates the remaining transfer time from recent download speed when the input size is known. Conversion can continue after the download finishes.

- Compare `downloaded` and `converted` with `files_total`. The total can grow as the worker discovers more parts. `checkpoint_files` counts complete archive periods saved for restart. For a partial Kline checkpoint, `checkpoint_next_ms` identifies the first candle opening still to process.
- `downloaded_bytes` counts network input and `cached_bytes` counts compressed **source** bytes reused from disk. `input_bytes_total` can be null if a file size is unknown.
- `reused_periods`, `reused_files` and `reused_bytes` count periods, physical source files and compressed **output** bytes reused from ready exports. The files already count toward both progress counters. Copying a ready member requires no source download or conversion.

A job with `state: running` and `finalizing: true` has synced its output and is waiting for a durable queue index. It can no longer be paused. A failed index write leaves the result private and triggers a retry. The service publishes `ready` only after the index containing the final length and digests is durable. Either role can then download the file. Sequential archive and checkpointed Kline exports can contain several gzip members. Use `gzip -dc` or a decoder that reads every member. Tickache allows two concurrent prepared downloads and two new direct exports. A direct converter blocked on its output channel for 100 ms yields its execution slot and reports `waiting_for_reader: true` until it can continue. Retry later on HTTP 429. If a client stops consuming output for 60 seconds, the service can terminate the transfer. Discard incomplete files.

**Queue changes.** Pausing, changing priority or deleting a background job first requires a successful index write. On HTTP 500 the change has not been applied to the running queue. Check storage and refresh the job before retrying. A worker may have progressed in the meantime.

**Check a prepared export.** Tickache verifies stored SHA-256 digests while delivering new ready files, including results reused for direct downloads. If verification fails, the transfer can break after HTTP 200. Discard the partial file. A digest mismatch or unexpected end of file marks the affected result as failed and removes it from reuse. Inspect `history.quarantine-*` next to the `history` directory in the data root. An administrator can retry the job to rebuild it from the source. If saving a resume or retry fails, the previous job state remains in effect. Older results without stored digests or a member index lack this integrity check.

```sh
FILE=binance-futures-SOLUSDT-open_interest-2025-05-05-06.ndjson.gz
tickache_api --remove-on-error --output "$FILE.part" "$API/history/jobs/$JOB/download" &&
  gzip -t "$FILE.part" &&
  mv "$FILE.part" "$FILE"
```

**History startup.** Tickache opens its job index in the background so a storage outage does not block live capture or the source catalog. While `/status` reports `history_ready: false`, job requests, server export requests (including part reads) and direct History exports receive HTTP 503 with `Retry-After`. Wait for that delay before retrying. Temporary I/O errors preserve the index and trigger retries with a delay of up to 60 seconds. Invalid worker settings fail startup.

On restart, Tickache restores background jobs and ready results from the `history/` directory under `TICKACHE_DATA_DIR`. Ready results keep their original `schema_version` and expiry. This includes an open-ended `recent` export even after `from_ms` ages past 24 hours. If the schema changes, unfinished exports discard incompatible checkpoints and start from the first period. Before appending to a checkpoint after a pause or restart, the worker verifies the committed output against saved SHA-256 hashes under the History output rate limit. If the bytes are missing or changed, even at the same length, the job fails with `error_status=409`. Retry to rebuild from the first page. Retrying an empty archive result rechecks the source from the beginning.

When you pause a job near completion, the recorder keeps uncommitted output charged to the disk budget until it truncates the file or removes it. While `state: paused` includes `pausing: true`, the worker is still releasing its resources. Wait for the flag to disappear before resuming or changing priority. Background retries of failed index writes, file truncations and deletions back off individually from one second to a maximum of 60 seconds. An explicit resume can retry the required cleanup immediately and proceeds only after it succeeds. Retrying an empty archive export refreshes all source parts and bypasses reusable normalized members, including Bitget parts discovered after the first download.

The server keeps up to 16 finished temporary jobs for 30 minutes, evicting the oldest first. [Server export parts](#save-history-on-the-server) have no automatic expiry. Save results before `expires_ms`. If the queue index is malformed, Tickache preserves the directory under `history.quarantine-*` and starts an empty queue. A single invalid job can also be isolated with its metadata and available bytes. Inspect the logs and quarantined files separately. Old unfinished checkpoints without integrity data can restart from the beginning. Direct exports last only for the original HTTP request and do not support pause or resume. HTTP 409 means the action is unavailable in the current state. A running job may still be winding down immediately after you pause it. Refresh the job before retrying.

**Disk space after removal.** Deleted, cancelled and expired outputs count toward `limits.used_bytes` until the file is removed and the last reader closes. Check `limits.pending_removals` for outstanding cleanup. Failed deletions are retried without rewriting an unchanged queue index. Regular orphan files that cannot be deleted at startup stay charged and are checked again every 10 seconds. At 29 pending removals the server returns HTTP 507 for new background jobs. Check permissions and free space in the History directory. Direct exports still use the normal disk budget.

#### History resource limits

Open **History → Export queue → Resource limits** with an admin token. Choose **Save limits** to apply changes to all users, including work already in progress. These settings leave the [request range](#history-range-settings), number of queue slots, result lifetime and live recording reserve unchanged. The recorder still reduces rates under [load](#protect-live-recording-during-exports).

| Setting | JSON field | Standard default | Purpose |
| --- | --- | ---: | --- |
| Temporary disk | `scratch_bytes` | 1 GiB | Shared space for temporary inputs, cached files, checkpoints and temporary outputs. Server exports charge only inputs and their cache to this limit. |
| Archive cache | `raw_cache_limit` | 256 MiB | Portion of temporary disk space for source reuse. Set to zero to disable. Maximum one quarter of the requested disk budget. |
| From exchanges | `download_bytes_per_second` | 4 MiB/s | Archive input rate. |
| To clients | `output_bps` | 8 MiB/s | Shared rate for direct exports, ready downloads and copies of normalized periods. |
| Conversion CPU | `cpu_percent` | 40% | Conversion target on one logical CPU core. A delegated Linux worker group can impose a lower ceiling. |

Use `GET /history/jobs` to read the configured `resource_limits` and this recorder's `resource_minima`, `resource_maxima` and `resource_defaults`. The `limits` object reports actual usage and effective rates under load. Send all five settings as integers in bytes, bytes per second and percent. For example, to double the current disk budget while preserving the other settings, first check available space on the server, then run the following with the [admin helper](#use-the-api) and `jq`.

```sh
SETTINGS=$(tickache_api "$API/history/jobs" | jq -ec '.resource_limits | .scratch_bytes *= 2') &&
  tickache_api --json "$SETTINGS" "$API/history/resources" | jq '.resource_limits'
```

The recorder saves these settings in `TICKACHE_DATA_DIR/history-resources.json`. Startup [environment variables](#deploy-on-linux) provide the defaults. If the saved file is invalid, the recorder logs a warning and uses those defaults. An invalid update returns HTTP 400. Lowering the scratch budget below current use returns HTTP 409. Check `limits.used_bytes` before reducing it. Reservations made before the change takes effect still count, including writes admitted while saving.

**If a queued export runs out of space**, inspect `error` and `error_status`. HTTP 507 can mean a full scratch budget or insufficient free space above the disk reserve. Check both before increasing the budget. For a sequential archive export, choose **Retry** on the same failed job before it expires. The recorder verifies the saved output and resumes at the first unfinished period. If you need time to adjust the budget while the job is still running, choose **Pause**, then **Resume** when ready.

#### Protect live recording during exports

On a small host, start with **Low** priority. Use **One file at a time** for archive exports. Compare live admission latency and writer backlog with and without conversion. See the [export comparison procedure](docs/performance.md#history-exports-during-live-recording) and the [mixed workload checklist](docs/soak.md#include-history-in-a-mixed-workload).

Read `limits` from `GET /history/jobs`. When `limits.throttled` is true, the service has reduced History work to protect live recording. The table shows default rates at each pressure level. `effective_download_bps`, `effective_cpu_percent` and `output_bps` report the current values for your [configuration](#deploy-on-linux).

| `pressure` | Archive input | Conversion target, one core | Shared output for direct and prepared downloads |
| --- | ---: | ---: | ---: |
| `normal` | 4 MiB/s | 40% | 8 MiB/s |
| `moderate` | 2 MiB/s | 20% | 4 MiB/s |
| `high` | 512 KiB/s | 10% | 2 MiB/s |
| `critical` | Paused | Paused | 256 KiB/s |

A single busy stream can raise the pressure level. Tickache uses the worst signal across enabled writers, the shared writer byte budget, the host and available Linux cgroup v2 quotas. The local p99.9 check uses new arrivals between probes roughly 500 ms apart. The pressure timer runs independently of History file cleanup and index writes. Check `limits.pressure_age_ms` for the age of the latest probe. At 3,000 ms the service applies critical limits until sampling resumes and sustained relief permits recovery. Host samples refresh every two seconds. On Linux the monitor checks the recorder's group and each visible ancestor up to the cgroup v2 mount. It compares usage with the quota at each level and takes the highest CPU and memory percentages separately. Limits hidden outside a container's namespace cannot be measured.

| Signal | Moderate | High | Critical |
| --- | ---: | ---: | ---: |
| Local p99.9 admission delay | 0.5 ms | 1 ms | 1.5 ms |
| Writer queue usage by stream or shared byte budget | 25% | 50% | 75% |
| Recent peak data rows as a share of queue capacity | 25% | 50% | 75% |
| Recent maximum row wait, including the oldest waiting row | 25 ms | 100 ms | 500 ms |
| Writer tick duration | 25 ms | 100 ms | 500 ms |
| Time since writer heartbeat | 1.25 s | 1.5 s | 2 s |
| CPU usage | 75% | 90% | 98% |
| Memory usage | 85% | 93% | 98% |

Tickache raises pressure immediately on detection and steps down one level after two seconds of relief. Archive export availability checks, new archive input, public History pages and conversion wait during critical pressure and continue automatically. Export requests check pressure before and after acquiring a host permit, including alternate URLs, retries, resumed transfers and checksums. Interactive archive listings stay available. Waiting for pressure to ease does not use the archive preflight budget. Encoders hash output in chunks of up to 64 KiB under CPU pacing. A job saves the digest only when the completed member ends at the synchronized file offset. Only a manually paused job requires **Resume**. Conversion CPU percentages are pacing targets. Check [live latency](#interpreting-live-delay) and [writer metrics](#interpreting-write-metrics) on the intended host.

**Disk budget.** Compare `used_bytes` with `scratch_bytes` and allow another 64 MiB above the [disk reserve](#storage-limits). A sequential temporary job stages one input file at a time and accumulates its whole compressed output inside the scratch budget. [Server exports](#save-history-on-the-server) keep at least 2 GiB free on the same volume. Exchange file sizes alone cannot predict the size of the normalized result. If the effective budget at startup is smaller than previously saved results and checkpoints, those files keep their disk reservations. `used_bytes` can exceed the new budget. Further growth requires sufficient space. Adjust the [resource limits](#history-resource-limits), remove unneeded jobs, shorten the range or use a direct sequential archive download.

History also checks free space before each write. Source downloads, compressed output, reused periods and Kline exports draw from the same disk reading. Pending writes stay charged across readings. A missing reading or one at least six seconds old blocks new History writes. Other applications and live recording can still consume space between probes.

**Archive requests.** Availability, checksum and file transfers share up to three simultaneous requests per host. A server cooldown also applies to other requests to that host. An inconclusive metadata check keeps alternate Bitget and OKX layouts eligible for download. An unknown result does not guarantee that the archive exists. To prevent a stalled source holding the queue indefinitely, each archive body and checksum starts with 60 seconds of active network time. Each 64 KiB received replenishes one second, up to that ceiling. A resumed body retains its remaining budget. Local throttling, disk writes and conversion consume none of that time.

**Source reuse.** Tickache caches up to 16 verified source files on disk for 15 minutes from retrieval or until restart. It evicts the least recently used files first. Expired input files are detached under the cache lock. Blocking workers close them outside that lock and release the space reservation after closing each file. `raw_cache_bytes` is part of `used_bytes`. Check `raw_cache_limit` for the budget and `raw_cache_hits` for the number of files reused since startup. Requests for different intervals in the same file can avoid another transfer but still require decoding. To process many slices of one day, download the full day once and filter downstream.

**Normalized output reuse.** Sequential background archive exports index the gzip members in the finished file. For example, after exporting May 5–6 UTC, a May 5–7 export can copy the first two days and convert only May 7. The source job must still be ready. Members are eligible for 30 minutes from original conversion, including after a restart. No second cache file is needed. Copies into a new result use the normal scratch budget and share the paced output bandwidth. Critical pressure pauses these copies.

Matching requires the same venue, market, symbol, feed, schema version, archive dates and effective time filter. A partial day with different boundaries is decoded again. For books and records crossing a nominal file boundary, the comparison includes the accepted one-hour margin on both sides. Reused members retain their original `received_ms`. Tickache checks each copied member against its SHA-256 digest before committing the checkpoint. Older jobs without this index are still downloadable.

**Worker isolation.** With `TICKACHE_HISTORY_WORKER=process` on Unix, the child decodes and compresses each exchange file and performs any Bitget part scans. The recorder joins compressed blocks and checksums into a single gzip member for each direct export or queued sequential period. It handles network transfers, source checksums, result writes and delivery. The [optional Linux cgroup v2 profile](docs/history-limits.md) places hard CPU, memory and optional block I/O limits on archive workers. Public API samples and recent trades run in the recorder.

**Interrupted input.** The worker can make up to two attempts to resume a partial source transfer with HTTP Range. It requires a known length and a strong ETag, then checks for HTTP 206, the matching ETag and the exact remaining range. If a download from Tickache to your computer fails, fetch the ready result again in full. Range recovery only applies to transfers from the exchange to Tickache.

### Follow live records

Use the `tickache_api` shell helper above with a saved stream ID. The default starts at the live edge. This example stops after five records. Omit `limit` to keep reading. A quiet feed can take time to produce five records.

```sh
tickache_api --no-buffer "$API/subscriptions/$ID/live?limit=5"
```

Choose delivery according to how your consumer reconciles data.

| Query | When the consumer sees a row | Reconciliation |
| --- | --- | --- |
| `delivery=written` (default) | After the writer accepts it, possibly before disk sync | A seal notification precedes the first row in the next window. Reconcile later repairs. |
| `delivery=admitted` | After validation and reservation of queue space and bytes, before storage filtering | Each record has `provisional: true`. A new window can begin before the previous seal notice. Deduplicate by native identity, keep windows separate and reconcile each with its archive. |

For a low-latency consumer, start a separate connection with its own cursor.

```sh
tickache_api --no-buffer "$API/subscriptions/$ID/live?delivery=admitted&limit=5"
```

The admitted handshake includes `delivery: "admitted"`. This mode can include duplicates and late rows that storage subsequently rejects. A full queue still applies backpressure. Neither mode acknowledges a durable commit. For a restart, use the same delivery mode with the last processed cursor. A cursor from the other mode returns HTTP 409. After a reset or interrupted capture, reconcile against retained windows before committing derived bars.

Use `GET` for the live stream. Authenticated `HEAD` requests return HTTP 405 without opening a reader. Read `application/x-ndjson` one complete UTF-8 line at a time. A single HTTP chunk can contain several events or only part of a line. Preserve integer IDs with a 64-bit decoder. Disable response buffering in any reverse proxy on this route.

| Event `type` | How to handle it |
| --- | --- |
| `ready` | Check the stream `id` and row `schema_version`. Save the starting `cursor` on a new connection. On resume it matches `after`. For L2, check [`awaiting_snapshot` and `replay_through`](#replay-l2-in-a-consumer). |
| `record` | Apply `data` provisionally to `window_start_ms`. It has the same row schema as a downloaded record. Use the delivery rules above. |
| `snapshot` | Refresh the manifest for `start_ms`. The `change` is `sealed` for a new file, `revised` after a repair or metadata update, or `withdrawn` when integrity checks remove a damaged file. Exclude withdrawn data from analysis until you have reconciled the gap. |
| `interrupted` | Mark coverage uncertain and check the stream's state and [recovery mode](#automatic-trade-recovery). |
| `heartbeat` | The HTTP connection is open. During idle periods expect one about every 15 seconds. Check `/readiness` for exchange freshness. |
| `reset` | A reader fell behind (`lagged`) or the cache was cleared (`cleared`). Discard the cursor, reconnect at the live edge and reconcile retained snapshots. |

Persist each cursor **after** processing its event. A cursor belongs to one stream generation. Treat it as opaque and keep it separate from exchange IDs. After a disconnect, set `CURSOR` to the last committed value and resume **after** it.

```sh
tickache_api --no-buffer --get --data-urlencode "after=$CURSOR" \
  "$API/subscriptions/$ID/live"
```

Replay starts with the first live reader. The default limits are 512 events and 256 KiB per stream and delivery mode. Without a burst reserve, the first limit reached triggers eviction. After 60 seconds with no connected readers, Tickache frees the buffer and invalidates its cursors. A busy stream can evict an individual cursor sooner. A reader that stops consuming the response for 60 seconds can lose its connection and reader slot. Resume with the last processed cursor. Pausing or suspending capture leaves the connection open. Token rotation, shutdown or forgetting the stream ends delivery.

On HTTP 409, check the stream state. If the writer is clearing its cache or restoring the journal, wait for it to finish. An evicted cursor, a cursor ahead of the stream or a different generation also returns 409. After a cache clear, restart or cursor expiry, recover as for `reset`. HTTP 400 indicates an invalid cursor or a `limit` outside 1–1,000. At most 32 readers can follow live streams concurrently. Back off on HTTP 429.

A terminal `reset` and a cursor-specific HTTP 409 carry a `recovery` object. Paths are relative to the same `/api/v1` base. A 409 without this object indicates a stream state conflict. Wait for the writer to become available and try the saved cursor again.

1. Connect to `recovery.live_path` without the old cursor and buffer arrivals. The path preserves the requested delivery mode. For L2, discard stale levels and wait for a record containing a full snapshot.
2. For Binance trades, append `?after_id=` and the last processed native ID to `replay_path`. Never substitute the opaque live cursor. Check continuity before advancing the checkpoint.
3. Use `open_path` for a current prefix when offered, `snapshots_path` for closed files and `bootstrap_path` to plan a longer trade catch-up. Reconcile overlaps. A recovery path does not imply that data exists for the entire gap.

### Check a period on any stream

Select **API → Period coverage** or use the [reader helper](#read-only-access) with a saved subscription ID. This request inspects in-memory metadata. It neither starts a download nor queues a repair.

```sh
END_MS=$(($(date +%s) * 1000))
START_MS=$((END_MS - 86400000))
tickache_read --get --data-urlencode "id=$ID" \
  --data-urlencode "from_ms=$START_MS" --data-urlencode "to_ms=$END_MS" \
  "$API/coverage"
```

Use up to 30 days in UTC milliseconds, inclusive start and exclusive end. Omitting both bounds selects the last 30 days. Pass `manifest_version` to pin the sealed files across checks and downloads. On HTTP 409, refresh the manifest. This pin does not freeze the open journal, the clock or live readiness.

| Field | What it tells a consumer |
| --- | --- |
| `live_ready` | Whether this stream is ready now. A paused stream may still have complete historical files. |
| `receipt` | Ranges of verified, missing and uncertain sealed receipt windows, including known recovery limits. An open or empty window can appear missing. Opaque trade IDs and observation feeds cannot prove receipt continuity. |
| `snapshot_count`, `partial_windows`, `skipped_ids`, `pending_checks` | Totals for whole sealed files overlapping the receipt period. Zero known skips cannot establish completeness. |
| `sealed_complete` | True for verified sequential trade receipts or a nonempty selection of Kline openings with all finals in sealed files. False when completeness cannot be established. Check bytes and exchange-time joins separately. |
| `candles` | Kline only. Select by `open_ms` across **all** retained files, including later files containing delayed finals. Download using `time_basis=source_ms` and filter by opening time. |

Each of the `expected` candle openings belongs to one category. A final is `sealed` when downloadable from a closed file or `unsealed` when present only in the open journal. Without a final, an opening is `pending` until 30 seconds after the closing boundary, then `overdue`. The matching `*_ranges` use candle opening time. `retry_candidates` lists overdue slots within the enabled poller's horizon, bounded by the start of tracking, retention and 60 intervals. A written final updates open-window coverage before written live readers receive it. Some venues omit inactive periods. This check cannot guarantee a repair.

### Cold and warm start

For a 30-day trade analysis with a 48-hour cache, use History for older exchange data, sealed windows for recorded trades and the open window for the most recent trades. The live connection covers new arrivals during the import. Use the same exchange, market, symbol and feed throughout. A plan describes possible sources and cannot guarantee a complete 30 days.

Choose **API → Cold / warm start** in the dashboard or use the [read-only helper](#read-only-access) with the ID of a saved `trades` or `agg_trades` subscription. Planning reads leave the recorder and the History queue unchanged.

1. Open `/live` **first**. Wait for `ready`, then keep draining events into a durable buffer while preparing the initial dataset. A busy stream can outrun the live replay buffer quickly.
2. Fetch `/open`. HTTP 200 returns a fixed prefix of the active window as uncompressed NDJSON, one trade per line without live envelopes. Save `X-Window-Start-Ms` and check the line count against `X-Window-Rows`. Discard a failed or truncated response. HTTP 204 means no active rows. Treat this copy as provisional.
3. Request `/bootstrap` and follow its `snapshots_path` relative to the API base. The path pins `coverage.manifest_version`. On HTTP 409, request a fresh plan and restart pagination while buffering live events. Fetch closed files **after** reading the open window to include any rotation during that read. A sealed window supersedes every provisional copy for the same stream and start. Reconcile buffered events, including late `revised` notifications.
4. Review `coverage.missing_ranges` and `coverage.warning_ranges` in receipt time. For exchange downloads use `history_ranges` in `trade_ms`. Tickache extends joins by at least `overlap_ms` (5,000 ms) where the request allows, includes nearby observed trade times and clips the result to your range. A warning in an earlier or later receipt window can still add a History range if its exchange times overlap the request. Receipt-window counts stay inside the original bounds. This margin cannot bound future delays. Check archive availability for each proposed `history[]` request before submitting it to [History](#queue-historical-exports). If an archive is unpublished, try the matching `recent_fallbacks` requests in order. For cursor-capable Binance aggregates the planner separates disjoint ranges, skipping the largest already covered spans. Each request-sized slice produces at most eight proposals. Latest-only sources and single archive files retain one request per slice. The legacy `recent_fallback` is a single overlapping alternative or null. Do not submit both. A recent page may cover only part of that range. Track unresolved periods and retry unpublished archives later.
5. Filter by `trade_ms` and follow the [merge strategy](#trade-format-and-deduplication) for each source. Persist the cursor only with the processed events. Keep reading live during every retry.

**OKX trades.** When the next file has yet to close, the plan can defer the final hour of the previous UTC+8 day (15:00–16:00 UTC). Keep the live records and recheck `deferred_archive_ranges` after publication, even if a recent request overlaps them.

If the preceding receipt window has expired or is unreliable, the bootstrap plan can include the start of an otherwise covered period through the first retained source timestamp, inclusive. An exchange clock ahead of the recorder can put in-range trades in that earlier file. Deduplicate the overlap by native trade ID. Receipt coverage alone does not account for this case.

In a separate terminal from the live reader, use the same API base and stream ID. The default interval is the last 30 days. The three trade routes under `$STREAM` (`/coverage`, `/continuity` and `/bootstrap`) accept optional UTC milliseconds `from_ms` and `to_ms` for up to 30 days, ending no later than now.

```sh
STREAM="$API/subscriptions/$ID"
tickache_read --dump-header - --output "$ID-open.ndjson" "$STREAM/open"
tickache_read "$STREAM/coverage"
tickache_read "$STREAM/bootstrap" | jq '{coverage, snapshots_path, overlap_ms, history_ranges, history, recent_fallbacks, recent_limits, merge_strategy, deferred_archive_ranges, note}'
```

Coverage measures the presence of **sealed receipt windows**. Missing ranges can include empty, open or expired intervals. Warning ranges overlap covered ranges and can include incomplete, repaired or unindexed windows. Counts include whole intersecting windows. Exchange timestamps can fall outside receipt windows, especially after recovery. Check source-time boundaries and overlaps independently.

For a **warm start**, try the last committed live cursor first. After a reset or cursor expiry, reconnect at the live edge and buffer new arrivals. For Binance trades and aggregate trades, set `LAST_ID` to the last durably processed numeric `id` in that exact stream. For aggregate trades this is the aggregate ID, separate from the underlying `first_id` and `last_id`.

Adjacent Binance Futures aggregates can have consecutive `id` values with a gap between their underlying fill ranges. Check aggregate continuity using `id`. If you need individual executions, record and reconcile the `trades` feed separately. Filling an apparent range gap with individual trades would mix two different series.

```sh
tickache_read "$STREAM/replay?after_id=$LAST_ID&limit=1000"
```

Each record contains `window_start_ms`, `provisional` and `data`. The first ID is strictly greater than the checkpoint by one. Commit a page before passing `next_after_id` as `after_id`. Continue while `has_more` is true. At the latest known ID the result is empty. The default limit is 1,000 and the maximum is 4,000. HTTP 409 indicates an unverifiable sequence, stale or future checkpoint, empty cache or unavailable writer. Refresh the manifest on 410. Use History and sealed files for bulk catch-up or unresolved gaps. Exchanges with opaque IDs require overlap reconciliation. Open and replay share two read slots. A paged replay with `limit` at most 100 can use one additional slot while both are busy. Back off with jitter on HTTP 429. If sealed windows contain the entire page and a following row, replay can verify the page without queuing an open-journal read behind pending writes.

For open trade journals, consecutive pages can resume from a verified decoder position. A bounded cache retains progress for up to two writer generations. By default, a change to the file triggers verification of the saved prefix. A seek, eviction or restart can require a new scan. A detected change to the saved prefix fails the read. The disk format is unchanged.

For sequential pages, Tickache can reuse decoded rows from a verified sealed file. Two shared read-ahead blocks each hold up to 2,048 trades or 512 KiB of source lines. One stream can use both blocks. Interleaved readers can reuse separate blocks. Reuse requires a matching checkpoint and revision. After a complete scan verifies consecutive IDs for that revision, sequential pages beyond the buffer can resume gzip decoding. The decoder retains no open file between requests. By default each page reads and verifies the complete compressed member when a digest is available. For long uninterrupted ranges prefer `/replay/stream` or `/download`.

**Optional block verification.** Use `/replay?after_id=…&limit=100&verify=blocks` for repeated short reads on Unix. After a full scan, the reader can retain SHA-256 hashes of 64 KiB blocks in memory, up to 4,096 hashes (256 MiB of data) per file or member.

- For contiguous sealed members larger than 64 KiB, the reader checks file identity, revision and relevant compressed blocks on reuse.
- For a growing open journal, it rechecks the previous final block, hashes appended bytes and verifies blocks used by the page. Changes outside those blocks can go undetected until a full check.

The default is `verify=full`. Cache misses and ineligible files use full verification. Bulk replay is unchanged.

### Stream sealed trades

For a large Binance catch-up, read consecutive IDs from sealed windows in one pass. Keep consuming Live while processing this response. Use the same `STREAM` and `LAST_ID` as above. The lower bound is exclusive. Add `through_id` to stop at an inclusive upper bound, or omit it for the last sealed ID in this manifest.

```sh
VERSION=$(tickache_read "$STREAM/coverage" | jq -er '.manifest_version')
tickache_read --remove-on-error --dump-header - --output "$ID-after-$LAST_ID.ndjson" \
  "$STREAM/replay/stream?after_id=$LAST_ID&manifest_version=$VERSION"
```

The optional manifest pin protects the start of the request. Compare the returned `X-Manifest-Version` with your plan. On HTTP 409, refresh the plan and check retention and gaps. This endpoint shares two read slots with `/open` and paged `/replay`. Only small replay pages have access to the extra slot.

1. Stage each provisional `record.data` without committing it yet.
2. On a `checkpoint`, the recorder has verified the archive member and the selected IDs. Commit that window's staged rows and `next_after_id` atomically.
3. Require a terminal `complete` event and a clean end of response. A transfer can fail after HTTP 200. Discard the unverified tail and resume from the last committed ID.
4. Reconcile the current open window and buffered Live records by ID. Stream replay ends at sealed data.

### Compare sealed trades with an exchange archive

In **Streams → Manage → Compare with exchange archive**, open the panel to read the last check. Choose a UTC interval, confirm the History request and select **Refresh check** to see progress. Both administrators and readers can inspect the result. Only administrators can start a check. The dashboard does not start a download when the panel opens.

Use the shell helpers from the API section. The empty object selects the preceding UTC day. For a smaller check, send both `from_ms` and `to_ms` as integers. The endpoint accepts up to 24 hours of closed data, with an exclusive upper bound. The exchange may still require downloading a complete day or adjacent files.

```sh
ID=binance-futures-SOLUSDT-trades
CHECK="$API/subscriptions/$ID/archive-check"
tickache_api --json '{}' "$CHECK"
tickache_api "$CHECK" | jq '{state, from_ms, to_ms, counts, job_id, error}'
```

The recorder queues a low-priority sequential History export or reuses an identical compatible job. The latest report is scoped to the stream and the execution-time interval. It inspects sealed files, including overlapping later receipt windows, and excludes the open journal. Matching native IDs are available for Binance trades and aggregate trades and for OKX individual trades on USDT pairs. The checker validates the market, symbol and feed against the History source before queuing an export. Other sources currently lack comparable archive IDs or a compatible public archive. The checker never infers an ID from time, price and quantity.

| State | Interpretation |
| --- | --- |
| `unchecked` | No result for the current process. |
| `queued`, `checking` | History is preparing the data, or comparison is running. |
| `verified` | All native IDs and compared values agree with the retrieved archive. |
| `repaired` | All compared rows agree and the local period already contains rows marked as recovered. |
| `incomplete` | See `counts.missing` for rows absent locally, `extra` for rows only in the cache, and `changed` for different fields on the same ID. This can include a period outside local retention or before the subscription started. |
| `unverifiable` | No compatible archive or repeated IDs prevent a unique comparison. |
| `failed` | History failed, was paused or removed, data was invalid, or a resource limit was reached. Check the job and logs. |
| `stale` | The selection of sealed data changed. Run another check before using the result. |

The verifier checks local compressed digests and History blocks, then compares sorted fingerprints of native IDs and trade fields. It uses separate 128-bit SHA-256 prefixes for identity and values. Values include execution time in milliseconds, price, quantity, quantity unit, maker side and the first and last underlying trade IDs when present. Decimal text is normalized without floating point. Receipt time, event delivery time and optional exchange-specific fields are outside this comparison. A match describes the retrieved archive only.

The check **does not rewrite the cache**. If there are discrepancies, inspect the normalized export under **History → Jobs** while the job is retained. A downstream builder can replace the entire selected execution-time interval with that export after reviewing it. The recorder's existing reconnect repair operates independently. The latest check for each stream is kept in memory (up to 64 reports). Restart clears these reports, while History retains its own durable jobs and expiry policy.

To opt in to daily checks, set `TICKACHE_ARCHIVE_AUDIT=1`. Every minute, the scheduler considers enabled, compatible streams whose retention still covers the start of the preceding UTC day and whose sealed receipt windows span both ends of that day. Gaps inside that span remain eligible for comparison. It skips busy or pressured periods, runs one check at a time and checks retention again after the export. If the day has expired, the report becomes stale.

A completed full-day comparison, including a manual one, prevents another automatic check of that stream until the next UTC day. Transient failures wait 30 minutes before retrying the same day. A comparison that exceeds a fixed row, archive or scratch limit is skipped until the next UTC day. The scheduler keeps these decisions in memory. A missing or unpublished archive can leave a day unchecked. For shorter retention, request a manual check of a retained range.

Comparison uses the recorder's blocking pool and shared History CPU budget, including when archive conversion uses a separate process. Each side keeps up to 65,536 fingerprints in memory per run. It partitions the run in place and checks pressure and cancellation between partitions. Final sort batches use up to 16,384 keys under normal load, 8,192 at elevated pressure or 4,096 at high pressure. Critical pressure pauses comparison. Removing the linked export also cancels a paused comparison. Larger inputs spill to anonymous files charged to the History scratch budget and disk reserve. Each spilled trade uses 32 bytes. The merge uses up to 1 MiB of read buffers per side for up to 1,024 runs (67,108,864 trades per side). The scratch budget can impose a smaller limit. If fully indexed local windows alone exceed a limit, the recorder returns HTTP 409 before queuing the job. Select a shorter interval if a full day is too large. A confirmed truncated export or block digest mismatch removes the affected file from ready results. Retry its History job to rebuild it. Concurrent manual checks return HTTP 409. Existing History queue and rate limits apply.

### Check trade continuity

Use `GET /subscriptions/{id}/continuity` to check a specific receipt interval before importing sealed trades. This example selects the most recent full UTC hour. It uses the `STREAM` variable from [Cold and warm start](#cold-and-warm-start).

```sh
END_MS=$(($(date +%s) / 3600 * 3600000))
START_MS=$((END_MS - 3600000))
BOUNDS="from_ms=$START_MS&to_ms=$END_MS"
REPORT=$(tickache_read "$STREAM/continuity?$BOUNDS") &&
  printf '%s\n' "$REPORT" | jq '{complete, verified_ranges, missing_ranges, uncertain_ranges}' &&
  VERSION=$(printf '%s\n' "$REPORT" | jq -er .manifest_version) &&
  tickache_read "$STREAM/snapshots?$BOUNDS&manifest_version=$VERSION"
```

A `complete` result requires sealed, non-partial windows with source metadata, no known gaps and consecutive IDs across adjacent windows. The check uses in-memory metadata for each overlapping window, including its join with the preceding retained window when adjacent. A window marked partial stays uncertain even after all known IDs are restored. This metadata check cannot prove that the exchange sent every trade or that the files on disk are intact. Verify downloads independently. If the manifest changes and the list returns HTTP 409, repeat the check.

- `verified_ranges`, `missing_ranges` and `uncertain_ranges` partition the requested receipt interval. Missing spans have no sealed file. A sealed span with opaque IDs remains uncertain even when no gap was detected. Check `sequential_ids` to see whether the stream supports ID verification.
- `verified_from_ms` and `verified_to_ms` delimit the longest verified span, with the end excluded. Both are null when none qualifies.
- `recoverable_ranges` lists possible repairs for detected gaps or pending checks. `pending_recovery` indicates that candidates exist. Check the stream's `recovery.state` for worker activity. `unrecoverable_ranges` includes failed reconciliations and `expired_ranges`. The latter flags Binance USD-M individual trade gaps known to precede the oldest accessible recent trade. These gaps alone do not keep recovery pending. Pausing or suspending a stream preserves its known expired ranges. Clearing the cache resets them. A new recovery worker rechecks the retained windows when capture resumes. The two recovery lists can overlap when different interruptions affect one window. Some uncertain spans remain unclassified.

### Build longer histories

1. Store each downloaded window by stream ID and `start_ms`. Check the byte count and available SHA-256 digest before committing. For non-trade feeds keep buffering live until the first window seals. Repeated observations can have identical IDs and values.
2. Re-list periodically and after reconnecting. Compare `revision` for the same window. This opaque field covers the archive digest and coverage metadata. Refresh metadata even if the bytes stayed the same. Use `sha256` for file verification and `If-Match`. Copy windows before expiry.
3. Group records by `trade_ms` for trades or `source_ms` for timestamped observations. Report missing timestamps separately. Individual and aggregate trade IDs belong to separate streams.
4. For candles, order by exchange time with a reliable native sequence as the tie breaker. Recompute affected buckets after repairs. For dollar volume bars, checkpoint the unfinished bar and cumulative notional with the input position. A revised trade can shift **all subsequent bar boundaries**. Replay from a checkpoint before that trade. Preserve exact decimal amounts, account for quantity units and contract multipliers, and convert the quote currency to USD when required.

For example, list candidate files for the last hour of exchange time. This includes newly published windows that contain older fills. Repeat the query after open windows close and after repairs.

```sh
TO_MS=$(($(date +%s) * 1000))
FROM_MS=$((TO_MS - 3600000))
tickache_api "$API/subscriptions/$ID/snapshots?time_basis=source_ms&from_ms=$FROM_MS&to_ms=$TO_MS"
```

### Snapshot contract for consumers

Both list and bulk download accept optional UTC millisecond bounds `from_ms` and `to_ms` for the half-open period `[from_ms, to_ms)`. A list with no matches is empty. An empty download returns 404.

The service limits manifest processing to two concurrent requests across snapshot lists, period selection, coverage, continuity and bootstrap. Large scans and JSON encoding run outside the exchange connection threads. Range downloads reserve a transfer slot before building their member list.

**Page through the manifest.** `GET /subscriptions/{id}/snapshots` accepts `limit` from 1 to 10,000 (default 10,000). Results are ordered by receipt `start_ms` even with `time_basis=source_ms`. Use `order=desc&limit=20&summary=true` to fetch the latest 20 windows first, as the dashboard does. With `order=desc` the exclusive cursor selects older windows. The default `order=asc` selects newer ones. `total_count` and the optional `summary` cover all matching windows before the cursor and page limit are applied. The summary includes rows, compressed bytes, first and last receipt boundaries, earliest known source timestamp, recovery counts, partial windows and book freshness warnings. Counts refer to entire files, including edge files that overlap the query. Source-time pagination can reuse matching window positions and totals for the same manifest version and time bounds in either direction. The server caches up to eight selections of at most 10,000 positions each. This does not pin files against expiry.

For a consistent list across pages, follow these steps.

1. Request the first page and save its `manifest_version` string.
2. While `next_after_start_ms` is present, pass its value as the exclusive `after_start_ms` and send the original `manifest_version` with the same filters. A version is specific to one stream.
3. On HTTP 409, discard the partial list and restart at the first page without either parameter. Wait for any cache clear or journal recovery to finish first. Omitting the version allows the manifest to change between pages.

**Pin a period download.** Send the same filters and `manifest_version` to `/download`. The response includes `X-Manifest-Version`. On HTTP 409 refresh the manifest before retrying. The server checks each available compressed SHA-256 during delivery. Legacy files without a digest get a length check. A damaged or replaced file can interrupt HTTP 200. Discard any partial output. A blocked receiver can lose its slot after 60 seconds.

```sh
STREAM="$API/subscriptions/$ID"
BOUNDS="time_basis=source_ms&from_ms=$FROM_MS&to_ms=$TO_MS"
VERSION=$(tickache_read "$STREAM/snapshots?$BOUNDS&limit=1" | jq -er '.manifest_version') &&
  tickache_read --remove-on-error --output "$ID.part" "$STREAM/download?$BOUNDS&manifest_version=$VERSION" &&
  gzip -t "$ID.part" && mv "$ID.part" "$ID.ndjson.gz"
```

**Poll for changes.** Save the manifest response's `ETag` for the exact stream and query. Send it in `If-None-Match` on a repeat request. HTTP 304 has no body and lets you reuse your previous page. A change anywhere in the stream's manifest can invalidate the tag. A stale `manifest_version` returns 409 even with `If-None-Match`. Compare each window's `revision` to identify changes.

| Query `time_basis` | Which whole windows qualify |
| --- | --- |
| `received_ms` (default) | Receipt window overlaps the requested period. |
| `source_ms` | Exchange-time bounds overlap the period. A window with `source_max_ms == from_ms` qualifies. The service also includes windows with missing metadata or any unknown timestamps. |

The manifest's `time_basis` remains `received_ms` because storage boundaries stay fixed. Its `selection_basis` records the query choice. `source_rows` counts rows with a known exchange timestamp. `source_min_ms` and `source_max_ms` are the inclusive extremes of those timestamps. Bounds alone cannot prove continuous coverage. For an exact result, filter each decoded row with `from_ms <= timestamp < to_ms`.

For books, L2 and best quotes, `book_freshness` records [receipt-time quality](#stream-readiness) independently of `partial`. Starting at `observed_from_ms`, `stale_ms` measures time with a delayed update and `idle_ms` measures silence beyond the idle limit. These durations do not overlap. Up to 32 intervals give UTC `from_ms`, exclusive `to_ms` and reason (`stale_source` or `idle`). If `truncated` is true the totals still cover the full observation.

Adjacent files on an uninterrupted connection carry the last receipt and its delay state across the UTC boundary. Each file counts only its own portion of an interval. For example, with receipts at 12:14:55 and 12:15:35 UTC and a 30-second idle limit, the file starting at 12:15:00 records 10 seconds of idle time from 12:15:25 to 12:15:35.

After a pause, disconnect, L2 reset, cache clear, restart or empty window, the next file starts measuring at its first receipt. Treat time before `observed_from_ms` and older files without this field as unknown. Check `partial` separately for interruptions within the file.

For one snapshot, `sha256` covers the exact **compressed bytes**. The corresponding `ETag` is the quoted digest. Older windows can lack this digest and source metadata. The dashboard sends `If-Match` on single-file downloads when the digest is available. Browsers without streaming file saves limit downloads to 128 MiB. Use curl for larger files. To pin a download to a manifest entry, set `START_MS` and `SHA256` from that entry. The following uses `shasum` to verify the file. Refresh the list on HTTP 412 (version changed), 404 (entry missing) or 410 (file gone).

```sh
FILE="$ID-$START_MS.ndjson.gz"
tickache_api --remove-on-error --header "If-Match: \"$SHA256\"" --output "$FILE.part" \
  "$API/subscriptions/$ID/snapshots/$START_MS" &&
  printf '%s  %s\n' "$SHA256" "$FILE.part" | shasum -a 256 -c - &&
  gzip -t "$FILE.part" &&
  mv "$FILE.part" "$FILE"
```

- Live rows use **local receipt time in UTC**. A trade received at 12:14:59.999 belongs to the 12:00–12:15 window. At 12:15:00.000 the next one begins. Publication follows compression finalization and a filesystem sync. A timer closes idle windows. Empty windows produce no file.
- Retention is rolling. A window expires when its end is at or before the cutoff. At 48 hours and 15 minutes this gives up to 192 sealed windows plus the current one. Subscribing starts collection now and does not fetch 48 hours of history. When many windows expire together, the live writer withdraws them from the manifest and deletes up to 16 directories per maintenance pass. A checksummed `.expiring` marker protects pending removals across restarts. Pending bytes still count against the storage budget.
- Rows are UTF-8 JSON Lines in gzip. Binance trade rows follow increasing trade IDs, including later repairs. Other live records retain capture order. Historical fills are inserted before the first observed trade after an interruption. Bulk downloads concatenate gzip members. Use a multi-member decoder such as `gzip -dc`, Python's `gzip.open`, or Rust's `MultiGzDecoder`. There is no HTTP content encoding.
- The rotation timer defers closure during decoding and writer backpressure. If a receipt still reaches the writer after its window closed, `late_rows` increases. A retained archive is marked `partial` and a change to that flag emits a `revised` notification. Its gzip bytes and SHA-256 stay unchanged. Re-read coverage metadata even when a digest matches.
- Treat `partial` as a coverage warning for a mid-window start, interruption, recovery or detected gap. Only Binance trade feeds track skipped numeric IDs in `gaps`. On restore and repair, a claimed leading gap cannot overlap the preceding retained window’s last ID. These may include exchange exclusions. For other exchanges the counter stays at zero and sequence coverage is unknown. Empty intervals can also mean no activity. Inspect the time grid independently. A clean flag alone cannot establish completeness.
- For a Binance Vision merge, match exchange, market, symbol and feed. Normalize units, deduplicate by trade ID and filter by `trade_ms` after decoding. A trade may arrive after its exchange-time window has closed. Include later receive windows, especially after reconnects, and reconcile with the official archive when available. Keep raw and aggregate IDs separate.

### Market record format

Trade prices and quantities must be strictly positive decimal values. This check also applies to recovery and History imports. Zero quantities remain valid for deleting book levels, and a candle may have zero volume.

Trade manifests retain `schema_version: 1` with a `trades` preview array. Other manifests use `schema_version: 2` and a `records` preview array. Each new row includes `feed`, `id`, `source_ms`, `event_ms`, and `received_ms`. Unknown IDs and timestamps are null. The source time is the venue's data timestamp or the message timestamp when that is the only time supplied. Bybit REST tickers use the response timestamp. Binance Spot partial books and Hyperliquid asset contexts provide no source time. Separate publication time appears in `event_ms` when available.

- [`kline`](#record-and-download-kline-candles) stores OHLCV updates with a stable opening time and a `closed` flag.
- `book_ticker` stores `best_bid`, `best_ask`, `best_bid_qty`, `best_ask_qty` and `quantity_unit`. Binance Spot omits source time on this channel.
- `order_book_l2` adds the projected sides, `depth` and `kind` to those quote fields. See [replay instructions](#replay-l2-in-a-consumer).
- `order_book` has `bids` and `asks` arrays of decimal-string pairs `[price, quantity]`, best first. Native update IDs can repeat or jump. A repeated snapshot is a new observation.
- `liquidations` uses `side` for the liquidation order direction. The adapter inverts the closed-position side on Bybit and Bitget. The `price_type` is `order` for Binance and Gate.io, `bankruptcy` for Bybit and HTX, `liquidation_mark` for OKX and `liquidation` for Bitget. Binance preserves original `quantity`, optional `average_price` and `filled_quantity`. Bybit reports the executed quantity.
- `open_interest` contains the exchange's decimal-string position size. Gate.io preserves the ticker's `total_size` across both sides. BingX supplies no unit, so the record carries `quantity_unit: "unspecified"`.
- `mark_price` can include `index_price`, `funding_rate` as a decimal fraction and the future `next_funding_ms` where supplied. Hyperliquid uses its oracle price for `index_price`.

Read `quantity_unit` before comparing books, liquidation reports or open interest. Spot books use `base`. OKX, Gate.io, HTX, KuCoin and MEXC Futures use `contracts`, which can be fractional on Gate.io. Bitget liquidation amounts use `quote` (USDT) on the live WebSocket and `base` in historical REST reports. Other sizes use `base` unless marked `unspecified`. Use the instrument's contract multiplier for conversions.

### Automatic trade recovery

Open **Streams → Manage** for progress and **Snapshots → Coverage** for each closed window. Recovery always uses the same exchange, market, symbol and feed as the original stream. The stream field `recovery_mode` describes how a gap can be detected and repaired.

| Feed | Mode | Source and limits |
| --- | --- | --- |
| Binance trades and aggregates | `sequential` | Gaps between increasing IDs. Spot trades and aggregates on both markets support lookup by ID. USDⓈ-M individual trades have a recent tail of up to 1,000 public fills. |
| OKX, Bitget and Gate.io individual trades | `paged` | Up to 4,000 fills across 41 overlapping pages per attempt via OKX [trade history](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-get-trades-history), Bitget `fills-history` or Gate.io `trades`. Each page must repeat the exact native key at the cursor to establish continuity. |
| Bybit individual trades | `recent` | [Recent executions](https://bybit-exchange.github.io/docs/v5/market/recent-trade) up to 60 Spot or 1,000 linear fills. |
| Hyperliquid individual trades | `recent` | [Recent trades](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint) and the initial WebSocket replay, joined on matching fills when they overlap. |
| HTX individual trades | `recent` | Up to 100 recent batches (4,000 fills maximum) plus any matching WebSocket replay. |
| KuCoin individual trades and MEXC Futures trades | `recent` | Up to 100 recent fills per market and symbol. |
| BingX trades | `none` | REST and WebSocket records can disagree on Spot price or quantity precision and Futures execution time. |
| MEXC Spot trades | `none` | REST history lacks the matching WebSocket trade ID. |
| OKX aggregates and all observation feeds | `none` | Public individual fills cannot reconstruct the original groups or observations. |

**Binance** checks skipped IDs during collection and on startup. A new gap wakes the recovery worker immediately. It can prefetch up to 4,000 missing rows per active window. The writer syncs the journal containing the gap and atomically publishes a checksummed LZ4 recovery file. After a restart the worker validates that file against its stream and window, then merges only IDs still missing. For individual USD-M Futures trades, the worker prioritizes newer IDs and checks each recent page for earlier gaps as well. It merges and deduplicates matching IDs before staging them. A successful lookup of a newer ID does not by itself establish that an older gap has expired. When a smaller polling page lacks overlap, the recorder keeps it while requesting up to 1,000 fills. It merges by native ID and delivers the retained page even if the larger request fails. If older IDs arrive in the retry, a merged row can carry the later receipt required for ordered delivery across UTC windows. Once IDs fall outside the public tail, the worker stops retrying those IDs and keeps the gap visible. For closed windows, one worker at a time can combine up to 16 sequential pages of up to 1,000 IDs per merge. Other workers keep the four-page limit. No extra parallel exchange calls are issued. The worker scans up to 128 gaps at a time and continues to later ranges even if the venue returns no rows. Reusing unrequested ranges requires the same window, scan cursor and archive digest. The worker retries transient failures with backoff while the stream remains enabled and the archive is retained. Exchange exclusions and rate limits can leave gaps.

The sequential recovery worker indexes windows with missing IDs and wakes on new work or a retry deadline. It prioritizes the open window, then newer sealed windows. During a market-wide REST cooldown it can still publish previously staged fills to sealed files. The worker restores the staged file index at startup and validates each file before merging.

**Temporary disk use.** History and recovery share a free-space budget. Recovery reserves the old compressed size before writing a replacement and claims extra bytes before the file grows. Staged recovery rows use the same guard. The recorder keeps the configured free-space reserve plus 64 MiB for live operations. If space is insufficient or the disk sample is stale, recovery defers the write and keeps the published revision intact. External processes can still consume space. On startup, a sealed window no longer keeps temporary History files for completed interruptions. Files needed by pending checks remain available.

**Duplicate protection on restart.** For opaque trade IDs the recorder keeps two rotating sets of up to 2,048 recent trade keys each. Each key identifies its owning receipt window so expiry and quarantine can drop obsolete entries. The live filter cannot catch every duplicate outside these two sets. The disposable `.recent-trades.lz4` index is tied to the latest sealed window and verified before journal replay. A missing, damaged or outdated index triggers a scan of the latest retained archive. This fallback can slow startup and does not recover keys from earlier files. Downstream consumers still need to deduplicate overlapping downloads.

**Paged and recent recovery** use the last accepted trade before a disconnect or service restart and the first new trade after it. The recovery worker checks history immediately and saves a checksummed response next to the journal until the window closes. If validation fails, the worker tries to isolate the damaged copy and fetch the history again. It compares native `(trade_ms, id)` keys against the preceding and affected archives, overlapping later windows and the active journal. The worker checks for racing arrivals before publishing a repair and preserves the original order of simultaneous fills. A deliberate pause starts a new capture period for these streams. If an opaque-ID history page is empty or trails the live boundary, bounded retries allow the venue to catch up. The seven waits total 30.7 seconds before request time and venue throttling. Each check retains at most 4,000 distinct candidates across recent and replay data. A missing anchor or a truncated interval cannot certify coverage. If verification withdraws the last window, the next check uses the remaining tail when available. Up to eight ready checks for one window can share an archive revision. Deferred checks keep their individual retry times. Pending checks survive rotation and restart. An initial subscription has no earlier boundary and never downloads pre-subscription history.

**HTX and Hyperliquid reconnects.** Each interrupted interval keeps its own initial WebSocket replay while REST catches up. The recorder retains up to 16 packets and 1 MiB per stream, with an 8 MiB process limit. Pending packets and packets still in use count toward the byte limits. If a new packet would exceed a limit, the recorder logs a warning and checks that interval using REST alone. A temporary storage suspension keeps packets already assigned to a repair. Closing the last affected window or expiring it releases the associated memory once no retry needs it. A restart can recover saved history pages, but replay packets that have not reached disk are lost.

**Recovery files.** Active and sealed windows use stable `.history-v1-<digest>.json` names based on both native trade keys. At startup the recorder identifies legacy files by their contents, checks the saved page against the pending interruption, and migrates matching pages before cleaning up obsolete files. A saved page with an invalid checksum or a mismatched window is isolated as `.invalid` when possible.

- `pending_checks` counts interruptions awaiting publication. The field is absent when there are none. Numeric `gaps` remains zero on exchanges without a contiguous ID sequence.
- `reconciliation` describes the worst completed check in a window or across retained windows. **Verified** means both boundaries were covered with no missing rows. **Recovered** means the interval was covered and rows were restored. **Partial** means some trades were restored from incomplete history. **Unrecoverable** means history was incomplete and yielded no new trades. Without a completed check, coverage is **Unknown**. These results apply only to detected interruptions. An unnoticed loss in a connected stream cannot be ruled out.
- Every added row has `recovered: true`. It goes into the window containing the first live trade after the gap. Its `trade_ms` is the exchange execution time. Its `received_ms` is the actual history or replay receipt time, which can be outside the window. Missing publication times remain null. History never contributes to live latency or throughput measurements.
- The writer publishes a new archive revision atomically after validating the original gzip file. Re-list windows with `gaps` or `pending_checks` and replace your copy if `sha256` changes or `recovered` increases. A check with zero new trades changes metadata only. Refresh the list and retry after HTTP 410, HTTP 412 or an interrupted bulk transfer. The original `partial` flag remains set even after a successful repair.

### Trade format and deduplication

To inspect real records, choose **Snapshots → Preview** on any closed window. API clients can obtain the same first ten rows using `GET /api/v1/subscriptions/{id}/snapshots/{start_ms}/preview`.

Prices and quantities retain decimal strings. OKX, Gate.io, HTX, KuCoin and MEXC Futures trades include `quantity_unit: "contracts"`. Trade quantities without a unit are in the base asset. For volume bars, convert contracts using the instrument specification valid at execution time. Price times contract count alone does not establish quote turnover. The optional `quote_quantity` and `is_rpi_trade` fields reflect upstream data. `trade_ms` is the exchange execution time, `event_ms` the publication time when available, and `received_ms` the local capture time. The aggregate fields `first_id` and `last_id` identify the underlying fill range when available. OKX aggregates include `trade_count` and identify the last fill in `id`. Binance uses a separate aggregate ID.

- In live streams and cached snapshots, trade `id` is a JSON integer for Binance and Hyperliquid and a string for every other exchange. Preserve strings exactly, including numeric-looking IDs, and use a 64-bit integer decoder for numeric IDs. HTX Spot uses `tradeId` and Bitget uses the execution ID `i`. Bybit Spot archive exports and some MEXC Spot REST exports use null.
- For Binance, the service tracks increasing IDs. For the other exchanges the writer checks a bounded history of up to 4,096 recent keys per stream using the pair `(trade_ms, id)`. After restart, it restores recent keys from the sealed cache or latest archive and then replays the open journal. Long replays can exceed this protection. Hyperliquid IDs are hashes and can decrease from one trade to the next.
- Snapshot metadata includes the UTC boundaries, compressed bytes, row count, IDs of the first and last stored rows, remaining gaps, recovered row count and partial flag.

**Combining sources.** Match the exchange, market, symbol, feed and any stream parameters first. Read `merge_strategy` on the selected option in `/history/sources`. For trade plans, `/bootstrap` gives `merge_strategy.archive` and `merge_strategy.recent` for supported sources.

| Strategy | How to handle the overlap |
| --- | --- |
| `native_id` | Deduplicate by trade ID within this stream. |
| `trade_ms_and_id` | Match both execution time in milliseconds and native ID. |
| `candle_open_ms` | Match `open_ms` within the same candle interval. Keep the [final version](#record-and-download-kline-candles). |
| `single_source` | If either side requires this strategy, select one source for the overlap and flag it for review. |

**Building bars from trades.** Some archives, including HTX Futures, can contain decreasing `trade_ms` values. When a bar depends on execution time, reconcile overlap first and use a stable sort by `trade_ms` across the selected trades. Keep the original order for ties. For a live tail, retain a late-arrival buffer or allow bar revisions. Replay L2 separately in its original sequence.

## Deploy on Linux

| Variable | Default | Purpose |
| --- | --- | --- |
| `TICKACHE_BIND` | `127.0.0.1:8787` | HTTP listener |
| `TICKACHE_DATA_DIR` | `./data` | Token, subscriptions, process lock, journals, snapshots, export queue and [saved History parts](#save-history-on-the-server) |
| `TICKACHE_LIVE_BUFFER_EVENTS` | `512` | Replay events per stream per mode, from 16 to 4096. |
| `TICKACHE_LIVE_BUFFER_BYTES` | `262144` | Serialized replay payload per stream per mode, from 256 KiB to 1 MiB in bytes. Across 32 streams with both modes active this allows 16 MiB by default or up to 64 MiB, excluding metadata and in-flight readers. |
| `TICKACHE_LIVE_BURST_BYTES` | `0` | Optional extra payload reserve shared across both delivery modes and all streams. Use a multiple of 262144 up to 64 MiB. |
| `TICKACHE_LIVE_TARGET_MS` | `250` or `1000` | Desired replay duration in milliseconds, 0–60000. Defaults to 250 without a reserve and 1000 with a positive burst reserve. Zero disables expansion and short-span warnings. |
| `TICKACHE_LIVE_BUFFER_OVERRIDES` | `{}` | JSON object keyed by subscription ID. Each entry can override `events`, `bytes` and `target_ms` independently. See [live buffer sizing](#live-buffer-sizing). |
| `TICKACHE_WRITER_QUEUE_BYTES` | `33554432` (32 MiB) | Shared writer admission budget for live rows and initial replay batches. Set 1 MiB to 1 GiB in bytes. |
| `TICKACHE_WRITER_THREADS` | `0` | One dedicated disk thread per subscription. Set to `1`–`32` to share a fixed number of writer threads across subscriptions. |
| `TICKACHE_ORIGINS` | Empty for the standalone binary | Additional exact browser origins separated by commas, without paths or trailing slashes. The supplied systemd unit includes `https://apex.tickache.defencore.com`. |
| `TICKACHE_MAX_CACHE_BYTES` | `4294967296` (4 GiB) | Suspend capture when the combined cache reaches this many bytes. Set to `0` to disable. |
| `TICKACHE_MIN_FREE_BYTES` | `1073741824` (1 GiB) | Suspend capture when free bytes on the data volume reach or fall below this reserve, or cannot be measured. Set to `0` to disable. |
| `TICKACHE_HISTORY_SCRATCH_BYTES` | `1073741824` (1 GiB) | Positive byte limit shared by staged files, cached inputs, checkpoints and [temporary results](#queue-historical-exports). Saved server output is exempt. |
| `TICKACHE_HISTORY_RAW_CACHE_BYTES` | `268435456` (256 MiB) | Cached source file budget, capped at one quarter of the scratch limit. Set to `0` to disable source caching. |
| `TICKACHE_HISTORY_DOWNLOAD_BPS` | `4194304` (4 MiB/s) | Positive archive input rate in bytes per second. |
| `TICKACHE_HISTORY_OUTPUT_BPS` | `8388608` (8 MiB/s) | Shared output rate for direct exports, prepared downloads and normalized copies in bytes per second. Minimum `16384`. |
| `TICKACHE_HISTORY_CPU_PERCENT` | `40` | Target conversion duty cycle as a percentage of one core, from 1 to 100. |
| `TICKACHE_ARCHIVE_AUDIT` | `0` | Use `1` for automatic [daily archive checks](#compare-sealed-trades-with-an-exchange-archive). Manual checks work without this setting. |
| `TICKACHE_HISTORY_WORKER` | `thread` | Set to `process` on Unix to decode and compress each archive in a separate child process. |
| `TICKACHE_HISTORY_CGROUP` | `0` | Enable only with [Linux delegation and worker limits](docs/history-limits.md). |

In `process` mode a short-lived worker decodes and validates one physical archive at a time. The recorder manages the network, disk budget, CPU pacing and gzip output. The child runs under the same user account and uses a lower scheduling priority when `/usr/bin/nice` is available. Allow for its memory and CPU in host sizing. The process figures in `GET /status` cover the recorder itself.

Use an executable built for the VPS operating system and architecture. The included unit gives the process a private state directory, automatic recovery on failures and a 30-second systemd watchdog. It enables compact snapshots, indexed gzip journals and two shared writer threads. Override these choices in `/etc/apex-tickache.env` if your disk or CPU requires a different profile. Review [storage limits](#storage-limits) before upgrading an existing recorder. A cache already over either threshold can start suspended.

```sh
sudo install -m 0755 target/release/apex-tickache /usr/local/bin/apex-tickache
sudo install -m 0644 deploy/apex-tickache.service /etc/systemd/system/apex-tickache.service
sudo systemctl daemon-reload
sudo systemctl enable --now apex-tickache
sudo cat /var/lib/apex-tickache/token
sudo journalctl -u apex-tickache -f
```

The unit reads optional overrides from `/etc/apex-tickache.env`. Restart the unit after changing environment variables. An API restart reloads the files using the existing executable and environment. After installing a new binary, restart the process on the host to load the new version. An intentional stop leaves the service stopped. Start again with `sudo systemctl start apex-tickache`.

Keep the listener on loopback when using a reverse proxy or SSH tunnel. For remote access use an HTTPS reverse proxy with a trusted certificate, for example [deploy/Caddyfile](deploy/Caddyfile) with your hostname, or an SSH tunnel to the local listener. A remote IP works with a certificate valid for that IP. For a private Tailscale connection, follow the [operator guide](docs/operator-guide.md). Protect access to the full-control token. For a downstream service that only reads snapshots, restrict its network path to the required GET routes or use a separate proxy credential.

### GitHub Pages

GitHub Pages hosts the static dashboard at [apex.tickache.defencore.com](https://apex.tickache.defencore.com/). Run the Rust API on your VPS or local computer. The browser sends requests directly to the selected API. Keep the token, cache and server configuration private.

#### Publish the dashboard

Before pushing, review `git diff --cached --stat` and run `git ls-files --cached --ignored --exclude-per-directory=.gitignore`. The second command should print nothing. CI rejects tracked files covered by the repository's ignore rules. Keep recorder data, exports, local reports and credentials outside the public tree.

1. In [repository Pages settings](https://github.com/defencore/apex-tickache/settings/pages), select **GitHub Actions** under **Build and deployment**. Set **Custom domain** to `apex.tickache.defencore.com` and save. The workflow checks this setting against [web/CNAME](web/CNAME). GitHub Actions deployments require the domain to be configured in Pages settings.
2. Verify the [custom domain](https://docs.github.com/en/pages/configuring-a-custom-domain-for-your-github-pages-site/managing-a-custom-domain-for-your-github-pages-site) and its DNS record. In the `defencore.com` zone the CNAME named `apex.tickache` should point directly to `defencore.github.io`. Enable **Enforce HTTPS** when the certificate is ready.
3. Push to `main` or use **Actions → Deploy dashboard → Run workflow**. The [workflow](.github/workflows/pages.yml) runs on changes to `web/`, `docs/*.drawio.png`, the [packaging script](deploy/prepare-pages.sh) or the workflow itself. It publishes the dashboard, both schema catalogs, four editable diagrams and the domain file. Publishing requires no application token or exchange credentials. The local dashboard is embedded in the Rust binary. Rebuild and restart the recorder to update that copy.
4. Check the deployment in **Actions**, then open the HTTPS dashboard. To inspect the same package locally, run the following commands from the repository root.

```sh
preview="$(mktemp -d)/dashboard"
bash deploy/prepare-pages.sh "$preview"
ls -l "$preview"
```

The embedded dashboard loads diagram images on demand. Its public assets use content-based ETags. On a reload the browser can revalidate an unchanged file with HTTP 304 and reuse its local copy. Authenticated API responses keep `Cache-Control: no-store`. Static hosting controls its own cache policy.

#### Connect the API

The [systemd unit](deploy/apex-tickache.service) allows the exact HTTPS dashboard origin. If you already have an installation, set `TICKACHE_ORIGINS=https://apex.tickache.defencore.com` in `/etc/apex-tickache.env` and run `sudo systemctl restart apex-tickache`. A comma-separated value can retain other trusted origins. An empty value disables additional origins.

For a standalone local API, start the executable with the same setting.

```sh
TICKACHE_ORIGINS=https://apex.tickache.defencore.com ./target/release/apex-tickache
```

Choose **Use localhost** for `http://127.0.0.1:8787` on the computer running the browser, or enter the separate HTTPS address of your VPS API. Paste the service token into the dashboard. The dashboard rejects its own Pages hostname as an API destination. Allow local network access if prompted. If the browser blocks loopback requests, open the [embedded dashboard](http://127.0.0.1:8787/) on that computer.

To check browser access from the API host without a token, run the following command. The response should include `access-control-allow-origin: https://apex.tickache.defencore.com` and allow the authorization header.

```sh
curl -i -X OPTIONS http://127.0.0.1:8787/api/v1/status \
  -H 'Origin: https://apex.tickache.defencore.com' \
  -H 'Access-Control-Request-Method: GET' \
  -H 'Access-Control-Request-Headers: authorization' \
  -H 'Access-Control-Request-Private-Network: true'
```

## Operations and performance

Before sizing a VPS, run the [capacity test](docs/performance.md#test-a-release-build) and compare [journal codecs](docs/storage-comparison.md) on your own storage. Use the [soak test](docs/soak.md) to measure sustained latency and resource use with the intended workload.

The network runtime uses two worker threads. Each saved subscription has a single writer and a bounded FIFO queue. It holds 2,048 messages by default, 128 at depths 20–99 and 32 at depths of 100 or more. Status exposes `queue_capacity` and `queue_depth`. A full queue slows the producer. Process CPU counts 100% per occupied logical core. Host CPU is measured across cores.

**Shared WebSocket queues.** In `GET /api/v1/status`, `shared_socket_queue` reports an 8 MiB budget for queued payloads and payloads held by readers. A raw message counts once across listeners, even for a slice. Decoded liquidation batches count per owned copy. This estimate excludes allocator overhead and dedicated sockets. If a payload cannot fit, the affected listeners disconnect for recovery. A full per-reader queue disconnects that reader alone. Check `rejected_payloads` and `full_readers` for these events since startup. Check coverage after reconnects.

**Writer queue budget.** In `GET /api/v1/status`, compare `writer_queue.used_bytes` with `writer_queue.limit_bytes`. The budget estimates command size and owned payload capacities for live rows and initial replay batches across all streams. A single oversized entry can occupy the full budget. `writer_queue.waits` counts admissions that had to wait for byte capacity. Use `memory_bytes` to measure process memory.

Dedicated threads isolate writers from one another. The systemd unit uses `TICKACHE_WRITER_THREADS=2` to reduce the thread count on small hosts. Set it to `0` for dedicated threads. The pool runs separately from network and HTTP tasks. Each writer processes one stream in order and waits for its own disk operation before publishing the next row.

Shared writers prepare normalized rows in memory. For indexed gzip, a maintenance tick checks the selected batch target before reserving disk work. During the last second of a UTC window it can flush pending bytes early. The publication boundary and sync policy stay unchanged. A successful background integrity check updates the writer’s counters without taking another disk slot. Quarantine still requires disk access. Full batches, large records, recovery markers, journal reads and maintenance that can write files move through the blocking pool in stream order.

Shared writers can run four ordinary blocking jobs at a time. Incoming rows that need disk work and timer operations serving active `delivery=admitted` readers can use two extra slots. If a data row queues behind a waiting timer, that timer keeps its place in the ordinary queue and can also claim a recording slot. `queue_activity.timer_promotions` counts how often this happens. Row and timer operations serving `delivery=written` readers can bypass both queues. When no written reader is connected, a rotation waiting for a recording slot can borrow one of the two idle written-reader slots. A new written reader stops further borrowing. Work already submitted runs to completion. Ordinary flushes and background jobs remain ineligible. The pool still has a hard limit of eight blocking threads. Cache clearing and retention changes use ordinary slots and report progress to the watchdog. Disk contention and simultaneous rotations can still delay a writer. Compare queue depth, seal time and publication lag across several rotations before choosing a pool size.

For a single slow window, inspect `timing.disk_rotations.worst`. It contains the permit wait, dispatch, work, durability calls and publication lag of the same operation. `latest` shows the most recent measured seal. Both remain null on dedicated writers. See the [rotation benchmark](docs/performance.md#diagnose-simultaneous-window-rotations) for an isolated comparison.

The dashboard takes a short view of the stream registry and releases it before building the report. Histogram aggregation and response encoding run outside the network runtime. `/status`, `/subscriptions` and `/subscriptions/{id}` share one report slot. The per-stream endpoint selects the worker before computing metrics. The `instance_id` from `/status` changes whenever the recorder starts, including an in-process restart. Compare it across polls to detect restarts even when uptime has increased. Prometheus has a separate slot, and `/readiness` can run independently.

Binance groups up to eight compatible aggregate trade, partial depth, mark price or liquidation streams on one WebSocket. Spot, USD-M public and USD-M market connections are separate. Native best quotes and individual Spot trades use dedicated sockets to absorb bursts independently. Up to four aggregate trade sockets across both markets also bypass the shared delivery queue. Additional aggregate streams use the combined connection without waiting for a dedicated slot. Every dial still uses the same connection rate limit. L2 also keeps a dedicated socket for its REST join and sequence checks. Local admission timing starts on the socket read and includes routing. Each combined reader buffers up to 32 partial books or 512 smaller frames. An overflowing reader reconnects independently. A socket failure interrupts the entire group. Normal [trade recovery](#automatic-trade-recovery) applies where available.

OKX public five-level books, mark prices and open interest share compatible connections. Bybit linear liquidation topics also share sockets. Each group has at most eight readers, with a separate 32-frame queue per reader. The socket task yields after eight data frames so decoders can process a burst. OKX routes the data section directly to the decoder after reading the envelope. A rejected instrument subscription with a matching command ID or topic disconnects only the affected readers. Ambiguous replies, connection-wide errors and transport failures still trigger a full reconnect. Trades, L2 and best quotes on these venues retain their own connections.

OKX and Bitget each publish a market-wide liquidation channel. Tickache shares one connection per group of up to 128 subscriptions on each venue. It decodes each frame once, routes rows by exact native instrument ID and preserves wire order and receipt time. Each reader has a queue of 32 matching batches. A slow reader reconnects independently on overflow. A lost socket interrupts its group. Shared dispatch timing includes the reader queue.

For compressed REST samples such as HTX open interest, the receipt clock starts when the final response bytes arrive. Local decompression and parsing contribute to processing latency. Public History pages also retain that original response time. Concurrent instrument queries share one catalog refresh and a two-second failure backoff, or the exchange cooldown when rate limited.

On Bitget, Gate.io, MEXC and Bybit, Mark Price and Open Interest on the same instrument share a ticker source. The first reader starts the connection or polling loop and the last reader releases it. Each subscriber receives the original timestamps and has an independent 32-update buffer. A reader that falls behind reconnects and reports the interruption. Pausing one stream leaves the other running.

Each adapter checks socket or HTTP timeouts. The supervisor reconnects with exponential backoff and jitter up to about a minute. An exchange outage appears as `retrying` in status. Local health checks monitor the runtime, control plane, writer heartbeats, archive verifier, disk-pressure monitor and stream-reopen task. During shutdown the watchdog tracks completed drain stages, a decreasing job count and individual writer completions. After 15 seconds without progress the process withholds heartbeats. The manager applies its own watchdog timeout. A replacement engine cannot start until the previous writers and pending replay have finished. Under systemd, a local stall or failed writer withholds watchdog notifications so the manager can restart the process. Investigate repeated failures, especially disk exhaustion, before restarting again.

The pressure task must advance within 30 seconds. Each archive verifier and the background restore loop have separate 120-second deadlines. Reading another archive chunk or replaying a batch refreshes the corresponding clock. An unrelated busy stream cannot hide a stall.

### Stream readiness

Use `GET /healthz` for local process and writer health. To decide whether to consume a live feed, query `GET /api/v1/readiness` with a reader or administrator token. The API tab offers **Stream readiness** with a copyable curl command. The [shell helper](#use-the-api) keeps the JSON body on HTTP 503.

```sh
tickache_api "$API/readiness"
```

HTTP 200 means every enabled stream is ready and storage permits capture. An empty set also passes this check. HTTP 503 means at least one stream is unready or storage has suspended capture. Read `streams` in both responses. Look up every required `id` and check its `ready` flag. Paused streams are absent.

Each entry reports `reason`, `receive_age_ms`, `source_age_ms` and `watchdog_reconnects`. The same fields appear under `freshness` on each subscription in `/status` and `/subscriptions`. Open **Performance and data quality** to see readiness and the watchdog count. Missing timestamps produce null ages.

- A stream needs a healthy writer, a live connection and its first record. L2 also requires a synchronized book. A stale L2 book has `book_sync.sync_state` set to `stale`. Wait for a fresh synchronized book before using it.
- Kline needs a valid poll containing the current candle within the last 30 seconds. An unchanged candle advances `quality.last_poll_ms` without adding a row. The panel shows **Last successful poll (UTC)** separately from **Last candle change (UTC)**. A response containing only older closes cannot keep the stream fresh. Check [`kline_coverage`](#record-and-download-kline-candles) for missing closes.
- For books, L2 and best quotes, compare receipt time with exchange time **at arrival**. A difference of at least `source_limit_ms` means `stale_source`. The limit is eight update intervals with a 3,000 ms minimum, or 5,000 ms when cadence is unknown. Silence reaching `idle_limit_ms` (30,000 ms) means `idle`. Read both limits in the freshness report.
- Trades use the current age of receipt and source. A receipt age of 30 seconds or more is `idle`. A more recent receipt with a source age of at least 30 seconds is `stale_source`. Mark price and open interest use 120 seconds for both checks. For any live stream, a receipt or source more than one second ahead of the server triggers `clock_skew`.
- `receipt_only` means the receipt is recent and the exchange timestamp is unavailable. A healthy, connected liquidation feed remains ready with `waiting` during quiet periods, including before the first event.

The book watchdog checks order books, L2 and best quotes every two seconds. A local backlog in socket dispatch or the writer resets the grace period. The watchdog starts timing again once the recorder catches up. When delayed updates keep arriving, it can reconnect after five seconds of `stale_source` with a one-minute cooldown. Silence, an isolated delayed update, `waiting` or `syncing` use a 15-second grace period and five-minute cooldown. Quiet trade and liquidation feeds do not trigger the book watchdog.

**Mark price and open interest.** Every five seconds the watchdog checks each live WebSocket subscription independently. It allows 120 seconds of silence and another 15 seconds of grace. For OKX mark price and open interest, Binance mark price and HTX mark price, this timer also covers waiting for the first update. For shared Bitget, Gate.io and MEXC tickers the watchdog also covers the first tick. A timeout retires the stalled socket for all listeners so they can reconnect together. After an initial update, change-only channels must show two distinct receipts on separate checks less than 120 seconds apart before a silence triggers reconnection. A single snapshot on a quiet ticker cannot arm the watchdog. Pending messages and writer backpressure defer reconnects. The cooldown is five minutes. REST polls are excluded. Arriving updates with old timestamps still report `stale_source` without triggering a silence reconnect.

**Trade watchdog.** After 30 seconds of silence, the recorder can check recent REST trades for the same pair, even when other pairs on a shared connection are active. A reconnect requires evidence of new trades and another 15 seconds without socket progress. Pending messages and writer backpressure defer intervention. The cooldown is five minutes. Check `freshness.watchdog_reconnects` for interventions. Probe records never enter the journal.

The same eligible sockets can also keep delivering trades that were already at least 30 seconds old at receipt. The watchdog checks two advancing REST heads, each no more than five seconds old. During the 15-second grace period it requires a new delayed receipt that still trails the first REST head. Writer backlog, active recovery or a clock jump can suppress a reconnect. Both checks share the cooldown.

| WebSocket feed | Evidence required |
| --- | --- |
| Binance Spot trades and Spot or USD-M aggregate trades | A newer sequential REST ID. Before the first socket receipt, two REST checks must show advancing IDs. |
| Individual trades on Bybit, OKX, Bitget, Gate.io, Hyperliquid and KuCoin in both markets, plus HTX Spot and MEXC Futures | Two REST checks during the same silence must show distinct IDs and increasing `trade_ms`. The newer trade must be less than 30 seconds old and later than the last socket trade, if any. |

The second group shares one probe slot across the recorder. Probes use the adapter's REST limits, yield to active recovery and remote retries, and time out after 10 seconds. Waiting for a local repair retry or window seal alone leaves probes enabled. Starts are spaced by at least two seconds per exchange, or 15 seconds for Hyperliquid. BingX, HTX Futures, MEXC Spot, non-Binance aggregate trades and polled feeds skip this check. Silence alone can mark a trade stream idle without forcing a reconnect.

Readiness describes the current feed. Check the snapshot manifest, partial flags and [integrity](#integrity-and-quarantine) separately when reconciling historical data.

### Writes and recovery

The recorder staggers ordinary one-second flush checks by subscription and schedules a separate check 50 ms after each UTC window boundary. This keeps quiet markets on the same file boundaries.

Each writer starts with an 8 KiB batch. On every tick it selects a target between 8 and 64 KiB based on the previous tick's input, aiming for about four batches per busy second. Larger records form their own batch. The writer syncs files and publishes a directory atomically at each UTC boundary, then removes the journal. Shared writers send blocking seal, repair, staging and sync work to a bounded pool and await each operation in stream order. Admitted readers can continue while space remains in the writer queue. Each download remains a single gzip member containing JSON Lines. Bulk responses concatenate the selected members.

The default recovery journal in `current/trades.atj` contains independent LZ4 or Zstandard blocks with lengths and checksums. The writer flushes partial batches roughly once a second and stores the original bytes when compression would expand them. An optional [indexed gzip mode](#indexed-gzip) reuses the compressed archive data.

A graceful stop syncs the journal. A crash can lose queued or unsynced records. On restart the writer replays complete blocks and trims an incomplete final block. A corrupt complete block or record triggers [journal quarantine](#integrity-and-quarantine). Existing `current/trades.jsonl` journals keep their original format until the window closes.

| Environment variable | Standalone default | Effect |
| --- | --- | --- |
| `TICKACHE_JOURNAL_SYNC_MS` | `5000` | Sync dirty journals on writer ticks after this interval. Accepts 1000–3600000 ms, or 0 to disable periodic sync. Publication, staging and shutdown still force sync. |
| `TICKACHE_JOURNAL_CODEC` | `lz4` | Choose `lz4`, `zstd` (level 1) or `gzip` (single compression with binary checkpoints, selected by the systemd unit). |
| `TICKACHE_BATCH_BYTES` | `0` | Adaptive by default. Use `8192`, `16384`, `32768` or `65536` for a fixed target. |
| `TICKACHE_COMPACT_SNAPSHOTS` | `0` | Set to `1` to pack eligible new windows into one file and save small-file allocation overhead. The systemd unit selects `1`. |

Writer ticks run roughly once per second, with an additional check 50 ms after each UTC minute so a window change takes effect on the same worker. Periodic sync uses a monotonic deadline planned before disk dispatch, with 25 ms of timer tolerance and no catch-up loop after a long stall. The first periodic sync in a window can run early to spread disk work across streams. Later ticks skip unchanged journals. The sync interval is a target. A stalled disk or a backlog can delay it. A live event remains provisional until its window is published and reconciled.

A compact `snapshot.atc` contains the original gzip member followed by a bounded JSON index, a CRC32 of that index, its length and the `ATC1` signature. Windows with missing IDs or pending history checks keep separate archives and metadata for atomic revisions. The service reads both layouts automatically. Existing closed archives keep their layout. Public download lengths, SHA-256 values and ETags cover the gzip member alone. Use the API to export data. A raw `.atc` file includes internal metadata after the member.

### Indexed gzip

Set `TICKACHE_JOURNAL_CODEC=gzip` to compress each batch once and use its archive bytes for recovery. Each ATJ3 binary index entry stores the compressed and raw lengths, checksums and any trade resume key. The archive holds the original public rows. The writer can combine small batches until the next sync. It syncs the archive and its directory entries before writing the corresponding index entries. It also forces a sync when the index buffer reaches 8 KiB, including when periodic sync is off. On Linux, file data and lengths use `fdatasync` and directory changes use `fsync`.

**Recovery trade-off.** A process crash can lose everything since the last committed checkpoint, including gzip bytes already visible on disk. Keep periodic sync enabled. For a shorter exposure try `TICKACHE_JOURNAL_SYNC_MS=1000` and measure disk latency. A single streaming pass validates each indexed range, replays its rows and rebuilds an independent Zstd journal. The recorder groups small checkpoints into blocks up to 64 KiB. It keeps a larger row intact. The original index remains authoritative until a synced replacement takes its place. Allow temporary disk space for the rebuilt journal and gzip archive. The recorder quarantines invalid complete checkpoints and nonempty payloads without a trusted first checkpoint. After a valid checkpoint, it ignores an incomplete trailing index entry and unreferenced archive tail.

If the directory sync fails after a successful rename, the recorder reports the error and follows the visible subscription or snapshot revision in memory. Durability after a crash remains uncertain. Inspect storage before retrying a settings change or a repair.

When switching codecs, an existing open window can continue with a standalone journal until rotation. Check `storage.journal_format` for the active format and `storage.journal_codec` for the configured preference. Closed archives retain their original format and digest.

**Before downgrading**, export needed data, pause streams and let all open windows close. A build without ATJ3 support cannot replay an open indexed gzip journal. Older builds may also lack compact archives or Zstandard support. Keep a backup and wait for incompatible closed archives and staged recovery files to expire.

### Integrity and quarantine

Kline restore checks the archived candle step against the subscription. The first scan of an unindexed retained window validates each row, the receipt bounds and the gzip member. For windows with a published digest and at least 256 rows or 64 KiB of compressed data, the recorder caches a small checksummed `.kline-index` beside the original file. If this cache is missing, stale or invalid, the recorder rebuilds it from the archive. Small or unhashed legacy windows are scanned on each restart. The original compressed data stays unchanged. After quarantine or rejection of a late candle, the live poller refreshes its set of closed openings from the writer in FIFO order. It can request missing closes within retention and the most recent 60 intervals. Use History for older gaps or unavailable exchange rows.

New standalone `snapshot.json` files include a CRC32 over their serialized metadata. The reader checks the size before allocating memory. Standalone metadata is limited to 8 MiB and packed metadata to 16 KiB. Oversized metadata triggers quarantine during recovery. Packed indexes already have their own checksum. Legacy trade tails without protected metadata require an archive check before the recorder trusts the restart cursor. This can increase the first startup time. The public gzip member and download schema are unchanged.

The writer validates the index and file size of each closed window at startup. A background task checks SHA-256 or the gzip CRC for older archives without a digest. It checks retained windows from newest to oldest and gives newly sealed or revised windows a turn between regular checks. Each stream waits at least 250 ms between checks and retries after five seconds when idle or under writer pressure. Regular passes start at least a minute apart.

All streams share a budget of 64 read chunks per second and roughly 16 MiB/s. Each chunk covers up to 1 MiB of compressed data for SHA-256 or decoded data for legacy gzip. The verifier releases its disk slot before waiting for the next chunk. `integrity.verified_bytes` counts compressed bytes across successful checks, including repeats. `last_verified_at_ms` records the time of the last success. `pending_revisions` counts queued priority checks, up to 64 per stream. If the queue fills, `deferred_revisions` counts keys left for the regular sweep. Consumers should verify each download before committing it because checks are asynchronous.

When the service finds a damaged closed window, it withdraws that window and isolates the folder under `streams/<id>/.quarantine/`. Check `integrity.quarantined_windows`, `last_quarantined_start_ms`, `last_reason`, `verified_windows`, `last_verified_start_ms` and `check_errors` for each stream. A failed check due to a temporary I/O error is retried on a later pass. Live readers get a `snapshot` event with `change: "withdrawn"`. Reconcile saved copies and coverage against the new manifest. Numeric gap counts alone cannot establish complete history.

If verification removes the newest sealed Binance trade window while no journal is active, the writer resumes ID checks from the last retained ID. The next trade can expose a recoverable gap. Without a retained ID, the writer drops the stale cursor and marks the next window partial. This does not recreate the missing file or override the venue's history limits.

During startup, a corrupt active journal is isolated in the same directory. Kline journal checks include the configured candle interval and the permitted receipt-time range. The writer discards the entire untrusted window from replay, restores the last published cursor and marks the next window partial. A failure to preserve the journal still stops recovery. `integrity.quarantined_journals` is included in `quarantined_windows`. If `last_reason` is `journal`, `last_quarantined_start_ms` can be null when the start could not be decoded.

**Quarantined files survive retention and cache clears.** Keep the evidence until you have inspected the damage and recovered any required copies. Monitor free disk space, especially on a small volume.

### Startup and recovery

After validating the saved subscriptions, the recorder scans up to two manifests concurrently, starting with enabled subscriptions. Recovery writes respect the disk reserve. Check `cache_accounting` for each subscription. `manifest` indicates normal accounting, `estimated` counts known cache files when the index is unavailable, and `incomplete` means the count can be stale or missing files. The `storage_forecast.estimated_streams` and `incomplete_streams` totals include paused streams.

A stream that cannot open its storage at startup no longer prevents other streams from recording. Enabled streams with this error report a failed writer and retry independently. Paused subscriptions remain paused. The recorder checks for exited writers every two seconds. A failed writer reopens independently with a 10–120 second backoff after unsuccessful attempts. You can pause a subscription during recovery or manage other streams while its journal replays. Shutdown drains healthy writers and waits for the recovering writer to release its files. An unavailable writer or a stream in `reconfiguring` can return HTTP 409. Check the stream state and error before retrying. A requested restart logs drain failures and continues once writers exit. A normal stop still reports a drain failure.

Before journal replay, the recorder reclaims expired windows and keeps the latest published cursor until replay completes. With a disk reserve enabled, Tickache checks for 4 MiB above the reserve before replaying a retained window and roughly every 1 MiB of decoded data. If it cannot confirm enough space, recovery waits. A full disk or an exhausted quota can also defer recovery with the reserve disabled.

The API stays available. Affected enabled streams report `suspended` and fail readiness. Paused streams stay paused. Check `last_error` for journal recovery details. Data reads, configuration changes, cache clears and attempts to forget an affected stream return HTTP 409 until recovery finishes. A bulk clear checks all streams before deleting any data.

Tickache retries deferred journals one stream at a time. The delay between attempts starts at 10 seconds and doubles up to 120 seconds. Free space outside the data directory and keep each active journal with its matching gzip file. Other streams remain subject to [storage limits](#storage-limits).

The supplied systemd unit allows 120 seconds for startup. While restoration advances, the service can request more time every ten seconds. Progress comes from processing stored windows or replaying data. A stalled restore stops requesting extensions. An in-process API restart uses watchdog heartbeats for progress because the unit is already running. Once startup completes, check `/api/v1/readiness` for actual feed freshness.

### Storage limits

The default limits are 4 GiB for the combined logical cache and a 1 GiB free-space reserve on the data volume. Set each limit as whole bytes in the [service environment](#deploy-on-linux). Zero disables that limit independently. The service checks before starting capture and roughly every two seconds afterward. On Unix each check reads the filesystem that currently backs the data directory. If a probe fails, the next check retries it. Allow room for rebuilding open archives at startup, queued writes, temporary files and repairs. Usage can exceed the thresholds between checks.

When a limit trips, enabled streams enter `suspended`. The service drains their queues and syncs their journals without holding the global subscription registry lock. Status and readiness remain queryable during the drain. Snapshot downloads and normal retention continue. New history exports can fail if temporary space is insufficient. New and resumed subscriptions return HTTP 409. Existing enabled streams resume automatically once cache usage is at most 95% of the configured maximum and free space is at least 105% of the configured reserve, considering only enabled limits. Manually paused streams stay paused. A suspension can leave gaps beyond the available [trade recovery](#automatic-trade-recovery).

Check **Service → Storage** or `GET /api/v1/status`. The `storage_pressure.reason` field distinguishes a full cache (`cache_limit`), low free space (`disk_reserve`) and an unavailable disk reading (`disk_unavailable`). For a full cache, wait for expiry or download needed snapshots before clearing data. For low free space, check `disk_free_bytes` on the data volume.

### Per-stream recording limits

The subscription form estimates retained archive size from recent complete windows before submission. It shows the sampled stream and warns about capacity. A missing estimate means there is no comparable observation yet. The status and History list responses include `server_ms` so the dashboard can compare deadlines against the recorder clock.

On `POST /api/v1/subscriptions`, omit `cache_policy` to keep the saved settings. A supplied object replaces the policy. An empty object restores the defaults. For example, add this field to an existing subscription request to set a 256 MiB budget and protect the stream ahead of lower priorities.

```json
{"cache_policy":{"max_bytes":268435456,"priority":"high","auto_trim":false}}
```

- `max_bytes` defaults to zero (unlimited). When the logical cache reaches this threshold, the stream suspends until usage falls to 95% or below. Like global limits, this is a sampled threshold. Allow for queued rows, the largest active journal and a sealed recovery checkpoint.
- `priority` defaults to `normal`. The recorder reserves 5% of the global cache limit per step below the highest eligible priority (`low`, `normal`, `high`). The same margin above the free-space reserve applies to the disk. Resumption requires another 5% of headroom. Equal priorities share the ordinary global limits. Before starting or resuming a source, the recorder checks current cache usage and the latest free-space sample against these limits. A suspended source waits for the monitor to confirm sufficient space.
- `auto_trim` defaults to false. **Enabling it permits permanent deletion before retention expires.** It requires a positive stream limit. At 98% usage the writer starts retiring up to 16 oldest archives per maintenance tick. Once started, trimming continues across ticks until usage is at or below 95% or no more archives can be retired. It keeps the open journal and newest sealed checkpoint. When these alone exceed the budget the stream can still suspend. Paused streams retain the ordinary age-based expiry policy.
- Read `storage.budget_pressure` on a stream for `stream_limit` or `priority_reserve`. Global limits still suspend every stream. Monitor readiness and coverage when a source resumes.

The dashboard uses `If-None-Match: *` to create a new subscription and `If-Match: "<config_version>"` to change or resume a saved one. Read the version from the stream in `GET /api/v1/subscriptions`. A stale request returns HTTP 412. Reload the saved settings before submitting another edit. Both headers are optional for existing clients and mutually exclusive.

For pause, removal or a single cache clear, send `If-Match: "<mutation_version>"` from that stream. For `DELETE /api/v1/cache`, use the top-level `cache_version` from `GET /api/v1/status`. A guard covers the settings, worker identity, sealed archive revision and whether the open window contains rows. Further rows in the same nonempty journal do not invalidate it. The recorder checks the version again after the affected writers process earlier queued records. A full writer queue can return HTTP 409. A version mismatch returns HTTP 412 before any stream is stopped or cleared. Refresh and review the current state before confirming again. Clients that omit both the validator and the operation ID still perform an unconditional operation.

**Track a cache clear.** The dashboard passes a `clear_id` when the recorder supports tracking. A lost response does not stop an accepted clear. The dashboard checks status without repeating the deletion. A storage failure can leave a partially cleared cache. Review its current contents before retrying.

For API clients, send `If-Match` and append `?clear_id=<instance_id>-<nonce>` to the DELETE path. Use the current `instance_id` from status and a fresh 32-character lowercase hexadecimal nonce for each intended action. Admin status returns `cache_clears` with the stream ID (null for all streams), operation ID, and `running`, `completed` or `failed` state. The recorder keeps up to 16 tracked requests in memory. Running requests cannot be evicted. Within that history the same target, version and ID return the stored outcome or HTTP 409 while running. Conflicting reuse or an ID from a previous instance returns HTTP 409. A missing receipt leaves the outcome unknown. Never infer success from an empty window or repeat a deletion solely because the HTTP connection timed out.

### Estimate cache size

Open **Service → Storage** or inspect `storage_forecast` in `GET /api/v1/status`. Use **Streams → Manage** for individual streams. The estimate is advisory. Only measured cache usage and disk availability can suspend recording.

| Signal | Interpretation |
| --- | --- |
| `sampled_streams` / `enabled_streams` | A smaller numerator means the estimate is incomplete. Wait for a full window after starting or resuming a stream. |
| `projected_cache_bytes` | Current logical usage plus estimated growth up to each stream’s retention target or byte limit, whichever comes first. Paused, suspended and unsampled streams contribute only current usage. |
| `cache_limit_eta_ms`, `disk_reserve_eta_ms` | Estimated milliseconds until each configured threshold is reached. The recorder uses observed write rates until each stream reaches its retention target or byte limit. Zero means already reached. Null means the limit is disabled, the forecast cannot reach it, or reliable samples are unavailable. Other writers and transient space are excluded. |
| `cache_limit_exceeded` | The projection meets or exceeds the configured nonzero cache limit. |
| `disk_reserve_at_risk` | Projected growth could use all free space above the reserve. A null value means the free-space reading is unavailable. |

For each enabled stream, the recorder inspects at most the 60 most recent retained archives. It excludes partial windows, known gaps and pending history checks. It multiplies the mean compressed size by the number of whole intervals needed for retention. With 15-minute windows and 48-hour retention, that is 192 intervals. The estimate assumes activity in each interval and can overstate sparse feeds such as liquidations. Traffic spikes, in-progress journals, repair files, metadata and filesystem allocation can increase actual disk use. Leave room for replay before increasing the limit.

### Interpreting write metrics

`cache_bytes` estimates space in use per stream. It sums closed archives, including expired files awaiting removal, the open journal, pending uncompressed rows and gzip output for the open window. The service compares the sum across all streams against the cache limit.

Open **Streams → Manage → Performance and data quality** or inspect each stream's `storage` object in `GET /api/v1/status` or `GET /api/v1/subscriptions`. Counters start when the writer opens. They exclude metadata, repairs and filesystem overhead.

| Field | Meaning |
| --- | --- |
| `input_bytes` | Uncompressed JSON Lines accepted from live capture |
| `journal_bytes`, `archive_bytes` | Journal and gzip bytes produced. Archive writes include replay on restart |
| `write_bytes_per_second` | Recent combined journal and archive output, sampled about once per second |
| `compression_ratio` | Total uncompressed bytes divided by gzip bytes for windows sealed since the writer opened |
| `last_flush_ms` | Latest batch write duration |
| `last_seal_ms`, `peak_seal_ms` | Latest and longest time spent by the writer finalizing and publishing a snapshot |
| `last_seal_sync_ms`, `peak_seal_sync_ms` | Time spent inside file and directory sync calls during the last seal and the maximum across seals. Included in seal duration. |
| `last_publication_lag_ms`, `peak_publication_lag_ms` | Latest and largest delay from the UTC window boundary to durable publication, including scheduling and queue waits. Excludes windows already overdue at startup and negative clock differences. Null until the first qualifying publication. |
| `peak_queue_depth` | Largest queue depth observed by the writer |
| `journal_format` | Active write format, one of `lz4`, `zstd`, `gzip`, `legacy` or null without an open window |
| `journal_sync_ms`, `journal_codec`, `compact_snapshots` | Current writer settings |
| `batch_bytes`, `adaptive_batching` | Current batch size target and whether it changes with the input rate |
| `forecast_windows`, `projected_archive_bytes` | Eligible windows sampled and estimated gzip bytes at configured retention, before applying any stream limit. Zero samples give a null estimate. |
| `journal_synced_bytes` | Bytes written and synced in the active journal since opening it. Excludes replayed bytes and resets on rotation. With indexed gzip it counts checkpoint bytes in the index. |
| `allocated_bytes`, `quarantine_bytes` | Filesystem allocation of stream files on Unix, including metadata and staging. The quarantine amount is part of the total. Directory blocks are excluded. |
| `allocation_sample_ms` | UTC completion time of the last background size scan. Values can be null while unavailable. Scans run about once a minute. The recorder rechecks active files and quarantine on each pass, reuses counts for unchanged sealed windows and performs a full scan every 30 passes. Allocation is approximate during file changes. |

The cache limit continues to use logical bytes. Set `TICKACHE_MIN_FREE_BYTES` for a volume-level reserve that also accounts for quarantine, other files and filesystem overhead.

### Interpreting live delay

Open **Streams → Manage → Performance and data quality**. The panel requests `GET /api/v1/subscriptions/{id}` every two seconds while visible. On servers without this route it falls back to the full list. Each stream in `GET /api/v1/status` and `GET /api/v1/subscriptions` exposes the same `quality` report. It covers the latest 2,048 live records received in the last 60 seconds, excluding all backfills. Each stage reports the latest measurement and p50, p95, p99 and p99.9. With fewer than 1,000 samples, p99.9 equals the maximum.

| Measurement | Meaning |
| --- | --- |
| Trade to event | Exchange publication time minus execution time, when both are supplied |
| Event to receipt | Server receipt minus publication time, including transport and clock differences |
| Trade to receipt | Server receipt minus execution time, including batching or polling |
| Receipt to queue | Local processing from a complete message or REST body to admission into the writer queue |
| Trade age now | Server time at measurement minus the most recently received trade's execution time |
| Since receipt | Time since that trade reached the server, including any quiet period |

**Healthy** requires at least 20 trades or 5 other market updates, a receipt in the last 30 seconds (120 seconds for mark price and open interest), source-to-receipt p95 at most 500 ms on WebSockets or 2,000 ms for REST polling, and local p99.9 below 2 ms. These are operational defaults. Use your own maximum acceptable trade age when deciding whether a feed fits a strategy. **Idle** can also mean a quiet market. Negative differences trigger **Clock skew**. Keep the server clock synchronized. Timestamps alone cannot isolate one-way network latency.

When `quality.clock_skew` is true, inspect `clock_skew_details` for counts and signed minima. A record can have several negative differences. The cumulative `clock_skew_rows_total` counts it once at ingestion, including backward receipt times. A future receipt or Kline poll detected only when the report runs can raise a warning without incrementing this counter. Prometheus exposes `tickache_stream_clock_skew` and `tickache_stream_clock_skew_rows_total`.

For market records, the API uses `last_source_ms`, `since_source_ms`, `source_age_ms` and `source_age_p999_ms` in place of their trade equivalents. **No timestamp** means only local receipt and queue measurements are available. Source age can reflect exchange publication cadence and snapshot age even on a fast connection.

The `receipt_interval_ms` distribution and `max_receipt_interval_ms` show the spacing of consecutive receipts, including batches with zero spacing. A long interval can reflect a quiet market. For order books, `quality.order_book` counts unordered levels, locked or crossed best prices, missing sides, repeated source timestamps and source time regressions. The recorder checks the source order before sorting independent snapshots best first. L2 and best quote checks use the resulting best prices. Sequence diagnostics are reported separately in `book_sync`. An unordered, crossed or one-sided update sets the book status to `anomalous`. Three consecutive such updates within the rolling minute set it to `persistent` and fail readiness with `book_anomaly`. A valid update clears the streak. Locked prices alone do not trigger it.

The `queue_activity` object tracks admitted data rows until processing begins. Unlike `queue_depth`, this count excludes control messages and reservations. Compare `pending_rows` and `oldest_ms` (null when empty) with `recent_peak_rows` and `recent_max_wait_ms`. Recent figures cover the current one-second bucket and the previous two, including any backlog still waiting. `high_total_ms` accumulates time at or above 75% row capacity since the writer started. History uses recent row pressure even if the FIFO drains between polls.

Each stream's `timing` object separates the stages below. Values are p99.9 durations in milliseconds since the writer started, or null before the first sample. Percentiles can come from different records, so adding them would give a misleading total. For individual delays of at least 2 ms, `timing.receive_outliers` counts affected rows and preserves the stage timings of the slowest and most recent ones. The [per-row breakdown](docs/performance.md#investigate-a-slow-admission) separates shared dispatch or gzip expansion from subsequent decoding when measured.

| Stage | Measured duration |
| --- | --- |
| `shared_dispatch_p999_ms` | Receipt to delivery by a shared socket or ticker reader, over `shared_frames`. This overlaps input time. Direct feeds have no samples. |
| `input_p999_ms` | Receipt to recorder input, including exchange decoding, shared routing and earlier rows from the same batch |
| `normalize_p999_ms` | Recorder input to admission preparation, including L2 projection and validation where applicable |
| `prepare_p999_ms` | Complete message or response to normalized row ready for admission |
| `admission_p999_ms` | Wait for byte capacity and space in the FIFO queue |
| `queue_p999_ms` | Queue admission to the start of writer processing |
| `append_p999_ms` | Ordinary appends over `append_samples`. Durable sync can follow later. |
| `disk_permit_p999_ms`, `disk_dispatch_p999_ms` | Shared writer wait for admission and delay before worker execution. Both use `disk_wait_samples`. |
| `disk_work_p999_ms` | Elapsed time inside each pooled row or timer operation after dispatch. |
| `disk_encode_p999_ms`, `disk_write_p999_ms`, `disk_sync_p999_ms` | Codec work including inline hashing, buffered payload writes and flushes, and timed durability calls. Each metric sums the corresponding work within one barrier, with its own sample count. The percentiles cannot be added. |
| `disk_wait_p999_ms` | Time from submitting a row or timer barrier to the start of work on a shared disk thread, over `disk_wait_samples`. Dedicated writers have no such wait. |
| `barrier_append_p999_ms` | Appends involving window creation, rotation, a separate index checkpoint or a late row, including disk scheduling, over `barrier_append_samples` |
| `receive_to_append_p999_ms` | Receipt through storage acceptance, including queue wait |
| `seal_p999_ms` | Time spent finalizing and publishing an archive, over `seal_samples`. Publication lag also includes scheduling and queue waits. |
| `receive_to_admitted_p999_ms` | Receipt through publication to the provisional buffer, over `admitted_samples` |
| `receive_to_live_p999_ms` | Receipt through publication to the active server replay buffer, measured over `live_samples` |
| `max_trade_batch`, `multifill_frames`, `multifill_p999_ms` | Largest instrumented Bybit trade frame, number of multi-fill frames and elapsed time from frame receipt through the last fill |
| `depth_busy_p999_ms` | Binance depth receipt through frame processing and optional refill, just before the next socket read |
| `refill_attempts`, `refill_p999_ms` | Local Binance and MEXC reserve join attempts and duration, including rejected joins. The background REST wait is excluded. |
| `oldest_to_sync_p999_ms` | Age of the oldest pending timed receipt per completed sync, measured over `sync_samples` |

`timing.receive_windows` reports `samples`, `p99_ms` and `p999_ms` for `1m`, `5m` and `15m`. The windows include the current five-second slice and expire whole slices, even when a feed goes idle. They use monotonic time and histogram bucket ceilings. Below 1,000 observations p99.9 represents the highest observed bucket. The separate data quality view uses its own bounded sample history. See the [per-stream and per-exchange latency checks](docs/soak.md#latency-checks).

For measurements on an existing recorder, `GET /api/v1/status?receive_histogram=true` also returns cumulative bucket counts per stream and for the process. The [soak monitor](docs/soak.md#measure-an-existing-recorder) subtracts the first reading in `--receive-window total` mode to exclude earlier traffic.

### Live buffer sizing

A small host can keep the defaults and increase the reserve only when consumers evict useful cursors. The base limits apply separately to written and admitted delivery. At 32 subscriptions with both modes populated, the default base payload allowance totals 16 MiB. Process memory also covers indexes, queues, consumers and allocator overhead.

```sh
export TICKACHE_LIVE_BURST_BYTES=2097152
export TICKACHE_LIVE_TARGET_MS=1000
export TICKACHE_LIVE_BUFFER_OVERRIDES='{"binance-futures-SOLUSDT-agg_trades":{"events":512,"bytes":262144,"target_ms":500}}'
```

This example shares eight 256 KiB grants. Both modes aim to retain one second of replay, except for the named subscription which targets 500 ms. The writer can borrow a grant before an eviction that would shorten the span below target or displace the next unread event of an attached HTTP reader. It never waits for a grant. Each ring can borrow up to three grants. Each grant doubles its event limit and adds up to 256 KiB, capped at 4,096 events and 1 MiB per ring. When traffic eases, the recorder can trim surplus history older than twice the target after readers advance.

After the last reader leaves, the buffer can keep and borrow grants for the target duration, up to five seconds. Then the timer returns excess grants in bounded steps. The base buffer remains active for the rest of the 60-second reconnect grace. Setting the target alone does not enable the reserve. Explicit per-stream settings take precedence. Hard limits and pool exhaustion can force earlier eviction. An HTTP cursor tracks delivery to the socket, so an application that has fallen behind socket buffers still needs a catch-up strategy.

Compare `live_burst.reserved_bytes` with `live_burst.limit_bytes`. A ring reports `base_events` and `base_bytes` alongside its current limits. `short_span` signals that the buffer has hit capacity and currently covers less than `target_ms`. `burst_denials` counts failed reserve requests. `trimmed_events` counts reclaimed history. The target is best effort. A consumer must still handle cursor expiry.

For each mode, `live_delivery` or `admitted_delivery` reports the number of connected `readers`, the largest outstanding server-side backlog in `max_pending_events` (including control events) and observed `lag_resets`. Measure processing delay inside the consuming application separately.

Compare `retained_events` and `retained_bytes` with `limit_events` and `limit_bytes`. `retained_ms` spans local publication of the oldest and newest buffered events. It is zero with fewer than two events and does not predict how long a cursor will survive. `evicted_events` counts capacity evictions. `evicted_by_bytes` counts the subset where bytes exceeded the limit, including when both limits were reached. The difference is the number caused solely by the event limit. Use these counts to choose which buffer setting to test before increasing memory use. `expired_cursors` counts attempts to resume from an evicted position in the current generation. For durable consumers, commit your cursor only after processing and reconcile with retained snapshots on a reset.

### Prometheus monitoring

Scrape `GET /api/v1/metrics` with a reader or administrator bearer token. The response uses Prometheus text format 0.0.4 and labels each stream with its ID. Only one scrape runs at a time. Back off on HTTP 429. Unavailable measurements are omitted. A reported zero is a measured value.

The `tickache_shared_socket_queue_` metrics report `used_bytes`, `limit_bytes`, `rejected_payloads_total` and `full_readers_total`.

At service level, check `tickache_history_ready`, `tickache_live_burst_reserved_bytes` and `tickache_live_burst_limit_bytes`. When a configured threshold has an estimated arrival time, `tickache_cache_limit_eta_milliseconds` and `tickache_disk_reserve_eta_milliseconds` report the remaining time. An absent estimate cannot establish sufficient headroom.

Every name in this table uses the `tickache_stream_` prefix.

| Signal | Metric suffixes |
| --- | --- |
| Availability and timing | `ready`, `suspended`, `watchdog_reconnects_total`, `clock_skew`, `clock_skew_rows_total` |
| Trade and candle coverage | `gaps`, `pending_checks`, `late_rows_total`, `missing_candles`, `pending_candles`, `overdue_candles` |
| L2 continuity | `book_reserve_refills_total`, `book_sequence_gaps_total`, `book_resyncs_total`, `book_checksum_errors_total` |
| Receive latency | `receive_p999_milliseconds`, `receive_outlier_rows_total`, `receive_worst_outlier_milliseconds` |
| Writer pressure | `prepare_p999_milliseconds`, `admission_p999_milliseconds`, `queue_p999_milliseconds`, `append_p999_milliseconds`, `timer_promotions_total` |
| Publication | `seal_sync_milliseconds` for the last seal, `sync_samples_total`, `live_samples_total` |
| Archive verification | `verified_windows_total`, `verified_bytes_total`, `pending_revisions`, `deferred_revisions`, `check_errors_total` |
| Quarantine | `quarantined_windows`, `quarantined_journals` |

Both delivery modes report short spans, denied burst reservations and trimmed events. Use `GET /api/v1/status` for rolling latency windows, full retention forecasts and the [individual stages of slow admissions](docs/performance.md#investigate-a-slow-admission). Scrapes skip sorting rolling distributions.

**The 2 ms p99.9 target measures local admission latency.** Timing begins when a complete WebSocket message or REST response body is available and ends when the decoded row enters the writer queue, including any queue wait. A REST page shares one starting timestamp. `receive_p999_ms` covers live admission samples since startup, in milliseconds with up to three decimal places. `trade_age_p999_ms` estimates receipt time minus exchange trade time and includes polling, network delay and clock skew. Keep the server clock synchronized. Neither metric measures durable publication time.

For Kline, `received`, `last_received_ms` and timing samples count responses with a changed **current** candle, at most once per response. Final and recovered candles contribute to `current_rows`, sealed file counts and `kline_coverage` without adding latency samples. Use `quality.last_poll_ms` to check the most recent valid poll.

### Run verification checks

The dashboard check starts a temporary recorder and a headless Chrome browser. Set `CHROME_BIN` to override the browser executable.

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
node --check web/app.js
node --check web/api.js
node --check web/calendar.js
node --check web/history.js
node --check web/saved.js
node --check web/schemas.js
python3 tests/check_diagrams.py
python3 -B -m unittest discover -s tests -p 'test_soak.py'
ruby tests/check_contract.rb
node tests/check_dashboard.mjs target/debug/apex-tickache
```

Run the following opt-in checks separately on a host with public exchange access. The History checks can use substantial bandwidth and disk space.

```sh
# Live integration checks for Bitget, BingX, Gate.io, HTX, KuCoin and MEXC
cargo test --release --locked --test service live_public_ -- --ignored --test-threads=6

# Rebuild L2 across UTC windows and check quotes on both markets of all ten venues
cargo test --release --locked --test service live_depth_ -- --ignored --test-threads=5

# Live exchange checks, including UTC rotation, previews and gzip downloads
cargo test --release --locked --test service -- --include-ignored --test-threads=3

# Check Binance Spot and USD-M against a second seed during live delivery
cargo test --locked --bin apex-tickache live_binance_refill_preserves_visible_depth -- --ignored --nocapture

# History checks against real trades, derivative samples, L2 and file exports
cargo test --locked --bin apex-tickache -- --ignored --test-threads=1 live_recent_exports live_observation_history live_htx_l2_replays live_historical_export

# Download 731 daily Binance Futures SOLUSDT candles, reopen storage and
# verify all 24 compressed parts through the reader API, including checksums.
cargo test --locked --bin apex-tickache live_history_series_two_years_via_reader_after_restart -- --ignored --nocapture

# Check 13 monthly Gate.io Spot trade archives for YFIUSDT via the same reader.
cargo test --locked --bin apex-tickache live_history_series_thirteen_months_of_trades -- --ignored --nocapture

# Verify the export queue across midnight and download a sample of each public History option
cargo test --release --locked --bin apex-tickache api::tests::history_ -- --ignored --nocapture --test-threads=1

# Live API lifecycle checks and venue-specific history checks
cargo test --release --locked --bin apex-tickache live_ -- --ignored --test-threads=1

# Concurrent publication of 12 windows using recorded trades
cargo test --release --locked --bin apex-tickache simultaneous_window_seals -- --ignored --nocapture
```

Offline tests use small samples from public exchange feeds. Network tests use temporary data directories and need access to the public endpoints. The service tests also bind private loopback listeners. The `live_public_` checks exercise standard feeds on both markets. The `live_depth_` checks cover selectable snapshots, L2 and best quotes, including a private recorder restart. Liquidation archives are checked only when events arrive. Replace `live_public_` with a single test name such as `live_public_gate` to isolate one exchange.

`live_history_matrix` reads the server's source catalog and requests a real sample for each exchange, market, source and feed. It checks decoded records, timestamps, quantity units and L2 replay. It can download large exchange files even for a short sample. Run it separately from production capture. Passing this check confirms only the sampled pairs and intervals.

To recheck individual failures without downloading unrelated files, supply a comma-separated list of exact `exchange/market/source/feed` keys for this invocation. Unknown keys fail the test. The result counts only the selected requests. Omit the variable for a complete run.

```sh
TICKACHE_HISTORY_CASES=bitget/spot/samples/kline,gate/futures/samples/open_interest \
  cargo test --locked --bin apex-tickache live_history_matrix -- --ignored --nocapture --test-threads=1
```

The optional `live_large_gap_commits_ten_pages_in_one_revision` test records two Binance Spot SOLUSDT aggregate trades in a temporary archive, repairs 10,000 intervening IDs and checks the full sequence. It uses the normal disk monitor. Run it separately from latency measurements.

Run the [capacity test](docs/performance.md#test-a-release-build) on the intended VPS with up to 32 public subscriptions, four live readers and four download workers. Include full snapshot rotations. A brief check cannot establish a sustained production percentile.

### Add an exchange

Implement `model::Exchange` in `src/exchange/` and register it in `exchange::adapters` in `src/exchange/mod.rs`. Return canonical symbols from `pairs`, retaining the mapping to exchange-specific symbols inside the adapter. The shared `common` module provides bounded HTTP requests, catalog caching, socket transport and connection pacing. In `stream`, validate the subscription, call `Sink::connected`, then pass normalized trades to `Sink::push` or other market records to `Sink::observe` with the original local receive instant. Return errors to trigger supervision.

Declare feed capabilities with `feeds`. Implement `polls` for REST sources. The default `supports` method applies the market restrictions in `Feed::available_on`. Use `exchange_limit` for shared connection budgets and `stream_limit` for per-market, per-feed limits. The default ID policy treats IDs as opaque. Opt into `IdPolicy::Sequential` only for contiguous, increasing numeric IDs. For opaque IDs, implement `history_mode(market, feed)` and `history` only where the venue can return the same native trades in newest-first order.

Use `common::Pairs` to exclude ambiguous names, `common::decimal` to expand scientific notation losslessly and `common::epoch_ms` or `common::deserialize_ms` on every exchange timestamp. Add exchange labels and market-specific notes in `web/app.js`, then add a production feed check in `tests/service.rs`. Update the live coverage diagram and provide a field mapping and a matching pair of real public data examples for each new market feed in `web/schemas.json`. Remove participant identifiers and credentials. For each new History source, add a matching capture and mapping to `web/history-schemas.json` keyed by `exchange.market.feed.source`. The schema reference tests compare the examples against the active adapter catalogs and the Rust record types.

Keep the draw.io cell IDs when editing the matrices. In [History sources](docs/history-coverage.drawio.png), each cell uses `exchange.market.feed` and displays `File`, `API`, `Both` or `–`. Run [the diagram check](tests/check_diagrams.py) with Python 3 to verify the embedded diagrams and compare their coverage with both catalogs. Reopen the PNGs in draw.io and check the rendered labels at dashboard width.
