# APEX Tickache

A Rust service for caching trades, order books, best quotes, liquidation reports, open interest and mark prices from [ten exchanges](#exchanges-and-feeds) on a small VPS. One binary serves a REST API, live NDJSON streams and a browser dashboard. The [hosted dashboard](https://apex.tickache.defencore.com/) connects directly to the API address you select. Market data comes from public exchange feeds and [historical data sources](#download-historical-data). No exchange credentials are needed.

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
| Retrieve historical data | [History](#download-historical-data) | Export normalized exchange data or previously recorded windows. |
| Reconcile a gap | [Trade recovery](#automatic-trade-recovery) and [L2 replay](#replay-l2-in-a-consumer) | Recheck revised windows even when the digest is unchanged. After an L2 interruption, wait for a fresh book snapshot. |

For a **15-minute SOLUSDT stream**, a record received at 12:14:59.999 UTC belongs to the 12:00–12:15 window. At 12:15:00 the next window starts. The writer finishes and syncs the previous archive before publishing it. With 48-hour retention, clients can retrieve up to 192 closed windows.

- **Recovery.** The stream supervisor reconnects interrupted feeds. Background workers request missing Binance IDs and check interrupted trade streams against compatible public history where available. The writer can [publish a repaired snapshot](#automatic-trade-recovery) after the window closes.
- **Monitoring.** The [timing report](#interpreting-live-delay) separates exchange data age from local queue delay. On Linux, the optional systemd watchdog can restart the service if the runtime or a writer stalls.

## Run locally

Build with Rust 1.90 or later and a C toolchain on Linux or macOS. Compile on a machine with enough RAM for the Rust toolchain, then copy the release binary to a compatible VPS.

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

When starting several streams at once, allow for the minimum interval between WebSocket connection attempts on each exchange. This is 250 ms for Gate.io, 350 ms for BingX and HTX, 500 ms for KuCoin and MEXC, and 1,100 ms for Bitget.

A WebSocket reconnect can miss trades. The service marks known interruptions and never invents missing fills. An aggregate may contain multiple executions. Choose `trades` for an archive of individual executions.

Exchange references include [Binance Spot](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md), [Binance Futures](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data), [Bybit public trades](https://bybit-exchange.github.io/docs/v5/websocket/public/trade), [OKX market data](https://www.okx.com/docs-v5/en/), [Hyperliquid subscriptions](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions) and [Hyperliquid rate limits](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/rate-limits-and-user-limits).

### Record other market data

Select **Streams → New stream → Feed**. Add a separate subscription for each pair and feed. Every stream has independent UTC windows and retention. A 15-minute window groups all samples received in that period into one file. The sampling cadence depends on the feed.

Order books cover both Spot and Futures. Liquidations, open interest and mark prices are Futures only. Sources use WebSockets unless marked REST.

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

- **Order book** (`order_book`) records independent, best-first snapshots. Existing subscriptions keep five levels per side and their stream IDs.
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

- Binance and MEXC join a 1,000-level REST seed with WebSocket update ranges. Binance checks the previous update ID on USDⓈ-M. During a cold start Binance allows two simultaneous joins per market and shares the REST request budget with trade recovery.
- Bybit uses the channel update ID. OKX links previous sequence IDs. Bitget also checks previous sequence IDs with an initial overlap allowance.
- Gate.io and KuCoin seed the book on the socket and check update ranges. HTX Spot links the previous sequence number. HTX Futures checks increasing versions. BingX Spot starts with the full book and checks consecutive updates.
- Hyperliquid applies indexed removals against the previous book before inserting or replacing prices. The public [L2 channel](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions) has no sequence IDs. Structural and time checks cannot detect every missing update.

On a failed check the recorder discards the untrusted state and reconnects. The first accepted replacement book has `gap: true` and the affected window is partial. In `snapshot_diff` mode the recorder compares successive complete samples. It cannot observe changes between samples. A `derived` quote uses the best prices and sizes in the same kind of sample. A `native` quote uses a dedicated exchange channel.

#### Replay L2 in a consumer

1. Read files in window order and records in file order. Preserve decimal strings and use exact decimal price keys. The first row of each nonempty file is a post-update `kind: "snapshot"`. Replace both sides entirely on every snapshot.
2. For a `kind: "delta"`, set each listed price to its **absolute** quantity. Zero deletes that price. Leave unlisted prices unchanged. Process the entire row before reading the result. The recorder includes removals for prices leaving the selected depth and inserts newly visible levels. An empty side means no changes on that side.
3. Check the highest bid and lowest ask against `best_bid`, `best_ask`, `best_bid_qty` and `best_ask_qty`. Read `quantity_unit` before interpreting size. Native IDs may repeat or jump. The recorder keeps the venue's last update ID where available.
4. On `interrupted`, loss of a live cursor or `gap: true`, discard previous state. A new snapshot restores the current book. **Changes during the outage remain unknown.** No levels are generated for intervals with no source data.

Snapshot reasons are `sync` for initialization, `resync` for a restart or reconnect with previous data, `reset` for a new upstream snapshot, `window` for rotation and `checkpoint` for a periodic or reader-requested snapshot. A running book gets a checkpoint on the next update after 60 seconds. Connecting to `/live` without `after` requests an earlier checkpoint and waits for a snapshot as the first L2 record. Requests coalesce, with a one-second minimum between reader-triggered checkpoints. Resume with `after` only when you also have the matching book state. The live envelope `type: "snapshot"` announces a file. Only a `type: "record"` envelope contains book levels.

Use `book_sync.sync_state`, `sequence_gaps`, `resync_count` and `checksum_errors` to monitor L2. Checksum verification applies only to feeds supplying a usable checksum. Trade ID gap counts and trade backfills are separate.

### Browse data schemas

Open [Data schemas](https://apex.tickache.defencore.com/#schemas) or the [local reference](http://127.0.0.1:8787/#schemas) without signing in. The same tab is available after connecting. Choose a stream type, exchange and market. The exchange message and unified record appear side by side on a wide screen and stack on a phone. In **Field mapping**, search for a source key, stored field or conversion rule. **Captured value** shows the value in this example. An absent field is distinct from an explicit `null`. **View JSON Schema** shows a copyable schema for one stored row of the selected type across all exchanges.

Choose **Live streams** to inspect a live adapter. Choose **History** or open the [local History schema reference](http://127.0.0.1:8787/#schemas/history) to browse historical formats without connecting. From the **History** export form, select **Data schemas** to carry over the exchange, market, data type and source. Selecting **History** in the top navigation returns to the export form. The example pair and time identify a public capture. Changing the trading pair in the form does not fetch another example.

The [History reference](web/history-schemas.json) covers 85 exchange options across 10 venues. The 91 examples pair an original CSV row, archived JSON line or REST item with a normalized export record and field mapping. **Source** distinguishes 43 archive options, 23 recent trade options and 19 exchange sample options. **Recorder** uses the live schema for the selected closed windows. The 6 archived L2 feeds include an **Initial snapshot** and its **Next delta**. The first selected event can be an exchange update because the decoder replays earlier messages before producing the initial snapshot.

Historical trade IDs can be null, including Bybit Spot archive trades and MEXC Spot REST results. Historical observations require an exchange `source_ms`. `received_ms` records retrieval time and stays unchanged on cache hits. **View JSON Schema** describes one normalized record across exchanges. The original item retains its exchange format and precision. All reference examples are static and need no API token or new subscription.

For programmatic validation, use the [OpenAPI components](docs/openapi.yaml) below for each decoded line. Read the feed and schema version from the source option or the snapshot manifest.

| Row | Exchange export | Recorder window | Exchange time |
| --- | --- | --- | --- |
| v1 trades and aggregates | `HistoricalTrade` | `Trade` | `trade_ms` |
| v2 observations | `HistoricalMarketRecord` | `MarketRecord` | `source_ms`, which can be null for a recording |

The [live reference captures](web/schemas.json) cover all 110 supported combinations. They were recorded from public production feeds on 2026-12-19 UTC. Each example shows its actual receipt time. Sampled L2 and derived quote examples use recorded snapshots. Native L2 delta examples show the resulting quotes after applying the message to a synchronized book. The recorder writes one JSON object per line, using schema v1 for trades and aggregates and v2 for other observations. The viewer adds indentation for readability. It keeps original timestamp precision on the exchange side and shows normalized UTC milliseconds on the stored side.

For **Binance combined WebSockets**, `stream` names the channel and `data` contains the exchange payload. **Original payload** shows that inner object. The mapping uses `$` for the payload root. For example, a liquidation’s `$.E` reads `data.E`, while `p` under `o` reads `data.o.p`. This applies to Spot and Futures aggregate trades and partial books, plus Futures liquidations and mark prices. Tickache’s [live event envelope](#follow-live-records) carries a unified record in its own `data` field.

The reference uses decoded messages. MEXC Spot Protobuf frames appear as JSON. Notes identify shortened batches, five-level book excerpts and omitted participant identifiers. Copies preserve numeric text, including nanosecond timestamps larger than a JavaScript safe integer. Browsing the reference never starts a subscription or requests cached user data.

## Use the API

After connecting to the dashboard, open **API** in the top navigation. Expand **How to connect** for the base URL, authentication and the snapshot workflow. Select a request to build its curl command with the current server address. On smaller screens, use the **Request** dropdown.

- **Service status** and **List streams** include a collapsible guide to [storage fields](#interpreting-write-metrics). Compare the configured journal with the active window and distinguish queue admission time from snapshot publication lag.
- **Send request** runs a read-only request against the connected server and shows the HTTP status, elapsed time and response. The live preview reads a limited sample of events. Elapsed time includes the browser round trip. The local queue latency is available separately as `receive_p999_ms` in **Service status**.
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
| `GET /history/archives` | Check archive availability and get public links to the original files |
| `GET /history/download` | Export [historical data](#download-historical-data) by exchange time as NDJSON.gz |
| `GET /history/jobs` | Inspect the [export queue](#queue-historical-exports), progress and resource limits |
| `POST /history/jobs` | Submit a background export or reuse a matching archive job |
| `GET /history/jobs/{id}` | Check a job's state and result expiry |
| `POST /history/jobs/{id}/priority` | Change a queued or paused job's priority |
| `POST /history/jobs/{id}/pause` | Pause a queued or running background job |
| `POST /history/jobs/{id}/resume` | Return a paused job to the queue |
| `POST /history/jobs/{id}/retry` | Retry a failed job |
| `GET /history/jobs/{id}/download` | Download a ready NDJSON.gz result |
| `DELETE /history/jobs/{id}` | Cancel an export or remove a retained job and its files |
| `GET /status` | Read CPU, RAM, disk space, [storage limits](#storage-limits), latency and per-stream state |
| `GET /readiness` | Check [stream readiness](#stream-readiness) by ID. Paused streams are excluded. |
| `GET /subscriptions` | List all streams, including paused and suspended ones, with timing and write metrics |
| `POST /subscriptions` | Create or resume a stream, or update a paused stream |
| `DELETE /subscriptions/{id}` | Pause collection and retain the cache |
| `DELETE /subscriptions/{id}?forget=true` | Remove the configuration of a paused, empty stream |
| `GET /subscriptions/{id}/live` | Stream accepted records and snapshot events as newline-delimited JSON |
| `GET /subscriptions/{id}/snapshots` | List closed snapshots in ascending order, including any repairs |
| `GET /subscriptions/{id}/snapshots/{start_ms}/preview` | Decode the first ten rows at most |
| `GET /subscriptions/{id}/snapshots/{start_ms}` | Download a single gzip file |
| `GET /subscriptions/{id}/download` | Stream matching snapshots as successive gzip members |
| `DELETE /cache/{id}` or `DELETE /cache` | Delete current and sealed data for one or all streams. Enabled streams resume when storage limits allow |
| `POST /token` | Rotate the administrator token and close its live readers |
| `POST /reader-token` | Create or rotate one read-only token for downstream tools |
| `DELETE /reader-token` | Revoke the reader token and close its live readers |
| `POST /service/restart` | Drain, reload persistent state and recreate the server runtime in the same process |
| `POST /service/stop` | Flush and exit successfully. Start the process externally to bring it back |

Use a positive interval in whole minutes dividing 1,440, and a retention of 1–720 whole hours covering at least one window. The service caps the requested history at 10,000 snapshots per stream and 32 saved streams. An identical active subscription is idempotent. Pause to change retention. Clear stored data before changing the interval. Lowering retention can immediately expire data.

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

Use `tickache_read` for the data retrieval examples below. A reader can read all streams, service metrics and live data, inspect the export queue and download prepared files. For direct exports, readers can select low or normal priority. High priority and all changes to the queue require an administrator token. Insufficient permissions return HTTP 403. Missing, invalid or revoked credentials return HTTP 401. Check `role` and `reader_token_enabled` in `GET /status`.

The reader credential is optional and disabled on first start. A second POST replaces it for **every** reader. To revoke it, use `tickache_api --request DELETE "$API/reader-token"`. Rotating either credential closes live connections authenticated with that credential. The other role keeps its current token. Keep both files private and send the reader credential to consumers through a secret manager.

### Time units

All stored timestamps and API time bounds are **integer Unix milliseconds in UTC**, across Spot, Futures, WebSocket messages, REST responses and recovered data. The adapters convert seconds, milliseconds, microseconds and nanoseconds before sorting, filtering or comparing timestamps. Conversion truncates sub-millisecond fractions. Invalid timestamp scales and dates outside 2009–2099 are rejected. Missing source timestamps remain null. Execution, publication and local receipt times describe different events and can differ after normalization.

Local latency is a duration in milliseconds with up to three decimal places. API clients should read `receive_p999_ms`, `quality.local_queue_ms`, `quality.thresholds.local_queue_p999_ms`, `quality.window_ms` and `uptime_ms`. These replace the earlier microsecond latency and second duration fields. The subscription settings `interval_minutes` and `retention_hours` retain their existing units.

### Download historical data

Open **History** and choose an exchange, market, pair, data type, source and UTC interval. Type a delisted pair directly if it is missing from the suggestions. The choices come from the connected server. Each source explains its limits. Both reader and administrator tokens work. Public exports run independently of the rolling cache. They do not start subscriptions or feed historical rows into live latency statistics. For large downloads, [queue an export](#queue-historical-exports) and collect the result later.

![Exchange exports filter records by exchange time and use the export queue. Recorder downloads include overlapping closed windows without converting them again. Both produce NDJSON.gz.](docs/history-flow.drawio.png)

**Choose the interval carefully.** Exchange exports include the start and exclude the end. Recorder downloads keep each matching window intact. When combining them, trim individual trades downstream by exchange time. For L2, replay the checkpoint and all earlier deltas in order before reading the book at the requested start.

| Source | How to download | Coverage |
| --- | --- | --- |
| Exchange archive | **Check availability** and then **Download NDJSON.gz**. Select an individual period if some files are missing. **Original** opens the exchange file in its native format. | Published hours, days or months, depending on the feed |
| Recent trades | **Download NDJSON.gz** | A bounded set of public trades filtered to the requested interval. Some venues only return the latest page. |
| Exchange samples | **Download NDJSON.gz** | Futures observations at the exchange's available frequency, including individual liquidation reports where supported |
| Recorder | **Find recordings** and then **Download NDJSON.gz** | [Whole closed windows](#snapshot-contract-for-consumers) that overlap the requested exchange times. Select the recording by depth and cadence when several exist. Includes L2 checkpoints. |

![Public History coverage for Spot and Futures. File means a published archive, API means recent trades or samples, and Both means both sources are integrated.](docs/history-coverage.drawio.png)

The matrix shows integrated public sources. Availability still depends on the pair and date. A dash means you need a saved recording for that feed if live capture is supported. All ten exchanges support recent Spot and Futures trades. Binance also supports recent aggregates on both markets and MEXC on Spot.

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

Use **Copy curl** for a terminal command. Browsers without streaming file saves limit downloads to 128 MiB. Send your Tickache token only to the recorder. The **API → History** group builds the same public-source requests. For example, download Binance USD-M SOLUSDT aggregate trades on 5 May 2025 UTC with the [reader helper](#read-only-access).

```sh
QUERY='exchange=binance&market=futures&symbol=SOLUSDT&feed=agg_trades&source=archive&from_ms=1746403200000&to_ms=1746489600000'
FILE=binance-futures-SOLUSDT-agg_trades-2025-05-05.ndjson.gz
tickache_read "$API/history/sources"
tickache_read "$API/history/archives?$QUERY"
tickache_read --remove-on-error --output "$FILE.part" "$API/history/download?$QUERY&priority=low&conversion=sequential" &&
  gzip -t "$FILE.part" &&
  mv "$FILE.part" "$FILE"
```

- **Discover sources.** Read `sources[].options[]` for each market, including the supported feed, source, schema, quote restrictions, period and calendar offset. Supply `exchange`, `market`, `symbol`, `feed`, `from_ms` and `to_ms` for an exact interval. Set `source` explicitly to `archive`, `recent` or `samples`. Omitting it selects the first matching option, preferring files. A missing file never triggers a fallback to shorter public history. Recorder downloads use the existing snapshot routes with `time_basis=source_ms`.
- **Time range.** Supply UTC milliseconds from 1 January 2017 onward with `from_ms < to_ms <= now`. The upper bound is exclusive. Only `source=recent` with `feed=trades` allows you to leave **To** blank or omit `to_ms` for trades through retrieval time. This keeps a short latest page usable while you choose a file location. One archive request can touch up to 24 hourly, 31 daily or 3 monthly periods. Split longer requests at file boundaries. Bitget, HTX and OKX trade files use UTC+8. HTX books and mark files also use UTC+8. OKX books and the other integrated file series use UTC. Older OKX trades may cross a nominal boundary. Include adjacent files and filter again when reconciling those dates.
- **Archive availability.** Only `archive` supports `/history/archives`. Each entry lists a nominal interval, public URL, checksum URL and byte count when known. `available` means the file answered a metadata request, `missing` can mean unpublished or still open, and `unknown` means the check was inconclusive. Bitget links and sizes describe the first part. The normalized download follows subsequent parts. The availability list checks every period. An export can stop checking as soon as a required file is known to be missing or too large.
- **Public API limits.** Use `recent` or `samples` for at most 24 hours per request. These exports return at most 4,000 trades or 10,000 observations, often much less. On direct downloads the headers `X-History-Rows`, `X-History-First-Ms` and `X-History-Last-Ms` describe the actual result. Even a successful response can contain gaps. Check the source notes and timestamps before merging.
- **Normalized records.** NDJSON.gz uses the same [trade fields](#trade-format-and-deduplication) (v1, filtered by `trade_ms`) and observations (v2, filtered by `source_ms`) as the recorder. Preserve decimal strings and quantity units. For public downloads `received_ms` records the original retrieval time. Reusing a cached source file preserves that timestamp. File exports preserve native row order except for sorting unordered Binance open interest and HTX mark samples. Sort independent events downstream if required. Keep L2 records in replay order.
- **Merging with live data.** A missing native ID remains null, including Bybit Spot archive IDs and some MEXC Spot REST trades. HTX archive IDs may repeat. BingX REST trades can differ from live trades in Spot quantity or Futures timestamps. Use non-overlapping imports when reliable execution IDs are unavailable. Check [quantity units](#market-record-format) before combining Bitget liquidation reports.
- **Books and samples.** For Bybit, OKX and HTX the decoder applies earlier changes before emitting the first selected L2 update as a complete checkpoint. A new source file starts a fresh replay. Snapshots contain up to 200 levels per side. Best quotes come from the reconstructed book. Gate.io uses independently sampled books. Mark candles contribute only their completed close at the last millisecond of the minute. Open interest samples are five minutes apart where available. No fills, deltas or reports are interpolated.
- **Archive limits.** Two archive lists can run concurrently. Even a short interval can require reading a whole file. Each file can be up to 512 MiB compressed and 4 GiB expanded. Tickache checks ZIP or gzip integrity and verifies the published SHA-256 for Binance and HTX.
- **Failed transfers.** For direct exports, HTTP 404 indicates an unavailable file or no matching rows, 413 an oversized file, 429 a full queue or busy slots, 502 a source or conversion failure, 504 a public API timeout and 507 insufficient temporary space. A later failure can interrupt an HTTP 200 response. Discard the partial download on any transfer or gzip error and retry smaller periods separately.

### Queue historical exports

On a small VPS, start with **Low** priority and **One file at a time**. Use **Add to queue** as an administrator to let the server finish the export after you close the browser. **Download NDJSON.gz** keeps the request open while it waits and streams the result directly. Direct requests can reuse a matching single-member ready archive. A sequential request for one period can also stream a matching member of a larger ready result. Otherwise, direct requests appear in **Export queue** with `direct: true` and disappear when finished. Saved recorder windows and original exchange links bypass conversion.

The queue has one execution slot and 12 waiting slots. Paused jobs and direct requests count toward this limit. Tickache chooses the highest effective priority, breaking ties by submission order. Priority defaults to `normal`. Each minute since submission raises a waiting job’s effective priority by one level up to `high`. All priorities share the same resource limits.

For a multi-day import, queue a single export in `sequential` mode. Tickache saves a checkpoint after each complete archive period, including every part of a multipart file. At a checkpoint the job can yield to a higher-priority request. If interrupted, it resumes at the first unfinished period. Other conversion modes start over when resumed.

| Archive conversion | API value | When conversion starts | Temporary input space |
| --- | --- | --- | --- |
| One file at a time | `sequential` (default) | Convert each file before fetching the next. | One file |
| After all downloads | `after_download` | Download all parts before converting the first file. | All compressed files |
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

Tickache can reuse a queued, running or ready background archive export with the same exchange, market, pair, feed, interval and conversion mode. A matching submission returns `reused: true` and the existing job ID, even if the requested priority differs. Changes to this job affect every client sharing it. For `recent` and `samples`, each submission queries the exchange again.

| Job state | Action | Administrator command |
| --- | --- | --- |
| `queued` or `paused` | Raise priority | `tickache_api --json '{"priority":"high"}' "$API/history/jobs/$JOB/priority"` |
| `queued` or `running` | Pause a background export | `tickache_api --request POST "$API/history/jobs/$JOB/pause"` |
| `paused` | Rejoin the queue | `tickache_api --request POST "$API/history/jobs/$JOB/resume"` |
| `failed` | Inspect `error`, fix the cause and retry | `tickache_api --request POST "$API/history/jobs/$JOB/retry"` |
| Any | Cancel work or remove a retained result | `tickache_api --request DELETE "$API/history/jobs/$JOB"` |

In **Export queue**, a job at position 1 runs next. The dashboard estimates the remaining transfer time from recent download speed when the input size is known. Conversion can continue after the download finishes.

- Compare `downloaded` and `converted` with `files_total`. The total can grow as the worker discovers more parts. `checkpoint_files` counts complete periods saved for restart.
- `downloaded_bytes` counts network input and `cached_bytes` counts compressed **source** bytes reused from disk. `input_bytes_total` can be null if a file size is unknown.
- `reused_periods`, `reused_files` and `reused_bytes` count periods, physical source files and compressed **output** bytes reused from ready exports. The files already count toward both progress counters. Copying a ready member requires no source download or conversion.

When a job is `ready`, either role can download the file. Multi-period sequential exports can contain several gzip members. Use `gzip -dc` or a decoder that reads every member. Two prepared downloads can run concurrently. If a third returns HTTP 429, retry later.

```sh
FILE=binance-futures-SOLUSDT-open_interest-2025-05-05-06.ndjson.gz
tickache_api --remove-on-error --output "$FILE.part" "$API/history/jobs/$JOB/download" &&
  gzip -t "$FILE.part" &&
  mv "$FILE.part" "$FILE"
```

On restart, Tickache restores background jobs and ready results from the `history/` directory under `TICKACHE_DATA_DIR`. If the queue index is malformed, the recorder preserves the history directory under `history.quarantine-*` and starts an empty queue. Inspect quarantined files separately. The server keeps up to 16 finished jobs for 30 minutes, evicting the oldest first. Save results before `expires_ms`. Direct exports last only for the original HTTP request and do not support pause or resume. HTTP 409 means the action is unavailable in the current state. A running job may still be winding down immediately after you pause it. Refresh the job before retrying.

#### Protect live recording during exports

On a small host, start with **Low** priority and **One file at a time**. Compare live admission latency and writer backlog with and without conversion. See the [measured example](docs/performance.md#history-exports-during-live-recording) and the [mixed workload checklist](docs/soak.md#include-history-in-a-mixed-workload).

Read `limits` from `GET /history/jobs`. When `limits.throttled` is true, the service has reduced History work to protect live recording. The table shows default rates at each pressure level. `effective_download_bps`, `effective_cpu_percent` and `output_bps` report the current values for your [configuration](#deploy-on-linux).

| `pressure` | Archive input | Conversion target, one core | Shared output for direct and prepared downloads |
| --- | ---: | ---: | ---: |
| `normal` | 4 MiB/s | 40% | 8 MiB/s |
| `moderate` | 2 MiB/s | 20% | 4 MiB/s |
| `high` | 512 KiB/s | 10% | 2 MiB/s |
| `critical` | Paused | Paused | 256 KiB/s |

A single busy stream can raise the pressure level. Tickache uses the worst signal across enabled writers, the host and available Linux cgroup v2 quotas. The local p99.9 check uses new arrivals between probes roughly 500 ms apart. Host samples refresh every two seconds.

| Signal | Moderate | High | Critical |
| --- | ---: | ---: | ---: |
| Local p99.9 admission delay | 0.5 ms | 1 ms | 1.5 ms |
| Writer queue usage | 25% | 50% | 75% |
| Writer tick duration | 25 ms | 100 ms | 500 ms |
| Time since writer heartbeat | 1.25 s | 1.5 s | 2 s |
| CPU usage | 75% | 90% | 98% |
| Memory usage | 85% | 93% | 98% |

Tickache raises pressure immediately on detection and steps down one level after two seconds of relief. New archive input and conversion wait during critical pressure and continue automatically. Only a manually paused job requires **Resume**. Conversion CPU percentages are pacing targets. Check [live latency](#interpreting-live-delay) and [writer metrics](#interpreting-write-metrics) on the intended host.

**Disk budget.** The default 1 GiB limit includes compressed source files, checkpoints and ready results. Compare `used_bytes` with `scratch_bytes` and allow another 64 MiB above the [disk reserve](#storage-limits). If space runs low, remove unneeded jobs, shorten the range or use a direct sequential download.

**Source reuse.** Tickache caches up to 16 verified source files on disk for 15 minutes from retrieval or until restart. It evicts the least recently used files first. `raw_cache_bytes` is part of `used_bytes`. Check `raw_cache_limit` for the budget and `raw_cache_hits` for the number of files reused since startup. Requests for different intervals in the same file can avoid another transfer but still require decoding. To process many slices of one day, download the full day once and filter downstream.

**Normalized output reuse.** Sequential background exports index the gzip members in the finished file. For example, after exporting May 5–6 UTC, a May 5–7 export can copy the first two days and convert only May 7. The source job must still be ready. Members are eligible for 30 minutes from original conversion, including after a restart. No second cache file is needed. Copies into a new result use the normal scratch budget and share the paced output bandwidth. Critical pressure pauses these copies.

Matching requires the same venue, market, symbol, feed, schema version, archive dates and effective time filter. A partial day with different boundaries is decoded again. For books and records crossing a nominal file boundary, the comparison includes the accepted one-hour margin on both sides. Reused members retain their original `received_ms`. Tickache checks each copied member against its SHA-256 digest before committing the checkpoint. Older jobs without this index are still downloadable.

**Worker isolation.** With `TICKACHE_HISTORY_WORKER=process` on Unix, the child decodes and compresses each exchange file and performs any Bitget part scans. The recorder joins compressed blocks and checksums into a single gzip member for each direct export or queued sequential period. It handles network transfers, source checksums, result writes and delivery. The [optional Linux cgroup v2 profile](docs/history-limits.md) places hard CPU, memory and optional block I/O limits on archive workers. Public API samples and recent trades run in the recorder.

**Interrupted input.** The worker can make up to two attempts to resume a partial source transfer with HTTP Range. It requires a known length and a strong ETag, then checks for HTTP 206, the matching ETag and the exact remaining range. If a download from Tickache to your computer fails, fetch the ready result again in full. Range recovery only applies to transfers from the exchange to Tickache.

### Follow live records

Use the `tickache_api` shell helper above with a saved stream ID. The default starts at the live edge. This example stops after five records. Omit `limit` to keep reading. A quiet feed can take time to produce five records.

```sh
tickache_api --no-buffer "$API/subscriptions/$ID/live?limit=5"
```

Read `application/x-ndjson` one complete UTF-8 line at a time. A single HTTP chunk can contain several events or only part of a line. Preserve integer IDs with a 64-bit decoder. Disable response buffering in any reverse proxy on this route.

| Event `type` | How to handle it |
| --- | --- |
| `ready` | Check the stream `id` and row `schema_version`. Save the starting `cursor` on a new connection. On resume it matches `after`. |
| `record` | Apply `data` provisionally to `window_start_ms`. It has the same row schema as a downloaded record. The writer has accepted it and may still have it in memory. |
| `snapshot` | Refresh the manifest for `start_ms`. The `change` is `sealed` for a new window or `revised` after a repair or metadata update. Recovered rows arrive through snapshots. |
| `interrupted` | Mark coverage uncertain and check the stream's state and [recovery mode](#automatic-trade-recovery). |
| `heartbeat` | The HTTP connection is open. During idle periods expect one about every 15 seconds. Check `/readiness` for exchange freshness. |
| `reset` | A reader fell behind (`lagged`) or the cache was cleared (`cleared`). Discard the cursor, reconnect at the live edge and reconcile retained snapshots. |

Persist each cursor **after** processing its event. A cursor belongs to one stream generation. Treat it as opaque and keep it separate from exchange IDs. After a disconnect, set `CURSOR` to the last committed value and resume **after** it.

```sh
tickache_api --no-buffer --get --data-urlencode "after=$CURSOR" \
  "$API/subscriptions/$ID/live"
```

Replay starts with the first live reader and holds up to 512 events or 256 KiB per stream, whichever fills first. Pausing or suspending capture leaves the connection open. Token rotation, shutdown or forgetting the stream ends delivery.

HTTP 409 means the writer is unavailable or the cursor is outside the replay buffer, ahead of the stream or from a different generation. A restart or cache clear changes the generation. Once the writer is available, recover as for `reset`. HTTP 400 indicates an invalid cursor or a `limit` outside 1–1,000. At most 32 readers can follow live streams concurrently. Back off on HTTP 429.

### Cold and warm start

For a 30-day trade analysis with a 48-hour cache, use History for older exchange data, sealed windows for recorded trades and the open window for the most recent trades. The live connection covers new arrivals during the import. Use the same exchange, market, symbol and feed throughout. A plan describes possible sources and cannot guarantee a complete 30 days.

Choose **API → Cold / warm start** in the dashboard or use the [read-only helper](#read-only-access) with the ID of a saved `trades` or `agg_trades` subscription. All four requests are read-only. They leave the recorder and the History queue unchanged.

1. Open `/live` **first**. Wait for `ready`, then keep draining events into a durable buffer while preparing the initial dataset. A busy stream can outrun the live replay buffer quickly.
2. Fetch `/open`. HTTP 200 returns a fixed prefix of the active window as uncompressed NDJSON, one trade per line without live envelopes. Save `X-Window-Start-Ms` and check the line count against `X-Window-Rows`. Discard a failed or truncated response. HTTP 204 means no active rows. Treat this copy as provisional.
3. Request `/bootstrap` and follow its `snapshots_path` relative to the API base. Fetch closed files **after** reading the open window to include any rotation during that read. A sealed window supersedes every provisional copy for the same stream and start. Reconcile buffered events, including late `revised` notifications.
4. Review `coverage.missing_ranges` and `coverage.warning_ranges`. Inspect each proposed `history[]` request, check archive availability and submit the desired requests to [History](#queue-historical-exports). A recent page can cover only part of the missing tail. Track unresolved periods and retry unpublished files later.
5. Filter by `trade_ms` and [deduplicate](#trade-format-and-deduplication) the overlap with live and archived trades. Persist the cursor only with the processed events. Keep reading live during every retry.

In a separate terminal from the live reader, use the same API base and stream ID. The default interval is the last 30 days. Both planning endpoints accept optional UTC milliseconds `from_ms` and `to_ms` for up to 30 days, ending no later than now.

```sh
STREAM="$API/subscriptions/$ID"
tickache_read --dump-header - --output "$ID-open.ndjson" "$STREAM/open"
tickache_read "$STREAM/coverage"
tickache_read "$STREAM/bootstrap" | jq '{coverage, snapshots_path, history, note}'
```

Coverage measures the presence of **sealed receipt windows**. Missing ranges can include empty, open or expired intervals. Warning ranges overlap covered ranges and can include incomplete, repaired or unindexed windows. Counts include whole intersecting windows. Exchange timestamps can fall outside receipt windows, especially after recovery. Check source-time boundaries and overlaps independently.

For a **warm start**, try the last committed live cursor first. After a reset or cursor expiry, reconnect at the live edge and buffer new arrivals. For Binance trades and aggregate trades, set `LAST_ID` to the last durably processed numeric `id` in that exact stream. For aggregate trades this is the aggregate ID, separate from the underlying `first_id` and `last_id`.

```sh
tickache_read "$STREAM/replay?after_id=$LAST_ID&limit=1000"
```

Each record contains `window_start_ms`, `provisional` and `data`. The first ID is strictly greater than the checkpoint by one. Commit a page before passing `next_after_id` as `after_id`. Continue while `has_more` is true. At the latest known ID the result is empty. The default limit is 1,000 and the maximum is 4,000. HTTP 409 indicates an unverifiable sequence, stale or future checkpoint, empty cache or unavailable writer. Refresh the manifest on 410. Use History and sealed files for bulk catch-up or unresolved gaps. Exchanges with opaque IDs require overlap reconciliation. The open and replay endpoints share two read slots, so back off on 429.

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

| Query `time_basis` | Which whole windows qualify |
| --- | --- |
| `received_ms` (default) | Receipt window overlaps the requested period. |
| `source_ms` | Exchange-time bounds overlap the period. A window with `source_max_ms == from_ms` qualifies. The service also includes windows with missing metadata or any unknown timestamps. |

The manifest's `time_basis` remains `received_ms` because storage boundaries stay fixed. Its `selection_basis` records the query choice. `source_rows` counts rows with a known exchange timestamp. `source_min_ms` and `source_max_ms` are the inclusive extremes of those timestamps. Bounds alone cannot prove continuous coverage. For an exact result, filter each decoded row with `from_ms <= timestamp < to_ms`.

For one snapshot, `sha256` covers the exact **compressed bytes**. The corresponding `ETag` is the quoted digest. Older windows can lack this digest and source metadata. To pin a download to a manifest entry, set `START_MS` and `SHA256` from that entry. The following uses `shasum` to verify the file. Refresh the list on HTTP 412 (version changed), 404 (entry missing) or 410 (file gone).

```sh
FILE="$ID-$START_MS.ndjson.gz"
tickache_api --header "If-Match: \"$SHA256\"" --output "$FILE.part" \
  "$API/subscriptions/$ID/snapshots/$START_MS" &&
  printf '%s  %s\n' "$SHA256" "$FILE.part" | shasum -a 256 -c - &&
  gzip -t "$FILE.part" &&
  mv "$FILE.part" "$FILE"
```

- Live rows use **local receipt time in UTC**. A trade received at 12:14:59.999 belongs to the 12:00–12:15 window. At 12:15:00.000 the next one begins. Publication follows compression finalization and a filesystem sync. A timer closes idle windows. Empty windows produce no file.
- Retention is rolling. A window expires when its end is at or before the cutoff. At 48 hours and 15 minutes this gives up to 192 sealed windows plus the current one. Subscribing starts collection now and does not fetch 48 hours of history.
- Rows are UTF-8 JSON Lines in gzip. Binance trade rows follow increasing trade IDs, including later repairs. Other live records retain capture order. Historical fills are inserted before the first observed trade after an interruption. Bulk downloads concatenate gzip members. Use a multi-member decoder such as `gzip -dc`, Python's `gzip.open`, or Rust's `MultiGzDecoder`. There is no HTTP content encoding.
- The rotation timer defers closure during decoding and writer backpressure. If a receipt still reaches the writer after its window closed, `late_rows` increases. A retained archive is marked `partial` and a change to that flag emits a `revised` notification. Its gzip bytes and SHA-256 stay unchanged. Re-read coverage metadata even when a digest matches.
- Treat `partial` as a coverage warning for a mid-window start, interruption, recovery or detected gap. Only Binance trade feeds track skipped numeric IDs in `gaps`. These may include exchange exclusions. For other exchanges the counter stays at zero and sequence coverage is unknown. Empty intervals can also mean no activity. Inspect the time grid independently. A clean flag alone cannot establish completeness.
- For a Binance Vision merge, match exchange, market, symbol and feed. Normalize units, deduplicate by trade ID and filter by `trade_ms` after decoding. A trade may arrive after its exchange-time window has closed. Include later receive windows, especially after reconnects, and reconcile with the official archive when available. Keep raw and aggregate IDs separate.

### Market record format

Trade manifests retain `schema_version: 1` with a `trades` preview array. Other manifests use `schema_version: 2` and a `records` preview array. Each new row includes `feed`, `id`, `source_ms`, `event_ms`, and `received_ms`. Unknown IDs and timestamps are null. The source time is the venue's data timestamp or the message timestamp when that is the only time supplied. Bybit REST tickers use the response timestamp. Binance Spot partial books and Hyperliquid asset contexts provide no source time. Separate publication time appears in `event_ms` when available.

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
| OKX, Bitget and Gate.io individual trades | `paged` | Up to 40 pages of 100 older fills per check via OKX [trade history](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-get-trades-history), Bitget `fills-history` or Gate.io `trades`. Gate.io also checks the cursor ID on each page. |
| Bybit individual trades | `recent` | [Recent executions](https://bybit-exchange.github.io/docs/v5/market/recent-trade) up to 60 Spot or 1,000 linear fills. |
| Hyperliquid individual trades | `recent` | [Recent trades](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint) and the initial WebSocket replay, joined on matching fills when they overlap. |
| HTX individual trades | `recent` | Up to 100 recent batches (4,000 fills maximum) plus any matching WebSocket replay. |
| KuCoin individual trades and MEXC Futures trades | `recent` | Up to 100 recent fills per market and symbol. |
| BingX trades | `none` | REST and WebSocket records can disagree on Spot price or quantity precision and Futures execution time. |
| MEXC Spot trades | `none` | REST history lacks the matching WebSocket trade ID. |
| OKX aggregates and all observation feeds | `none` | Public individual fills cannot reconstruct the original groups or observations. |

**Binance** checks skipped IDs during collection and on startup. A new gap wakes the recovery worker immediately. It can prefetch up to 4,000 missing rows per active window. The writer syncs the journal containing the gap and atomically publishes a checksummed LZ4 recovery file. After a restart the worker validates that file against its stream and window, then merges only IDs still missing. The public history for individual USD-M Futures trades is short, so a fetch can still arrive too late. Closed archives are checked and repaired in bounded batches. The worker retries unavailable ranges with backoff while the stream remains enabled and the archive is retained. Exchange exclusions and rate limits can leave gaps.

**Paged and recent recovery** use the last accepted trade before a disconnect or service restart and the first new trade after it. The recovery worker checks history immediately and saves the response next to the journal until the window closes. It compares native `(trade_ms, id)` keys in the affected and preceding archives and preserves the original order of simultaneous fills. A deliberate pause starts a new capture period for these streams. An initial subscription has no earlier boundary and never downloads pre-subscription history.

- `pending_checks` counts interruptions awaiting publication. The field is absent when there are none. Numeric `gaps` remains zero on exchanges without a contiguous ID sequence.
- `reconciliation` describes the worst completed check in a window or across retained windows. **Verified** means both boundaries were covered with no missing rows. **Recovered** means the interval was covered and rows were restored. **Partial** means some trades were restored from incomplete history. **Unrecoverable** means history was incomplete and yielded no new trades. Without a completed check, coverage is **Unknown**. These results apply only to detected interruptions. An unnoticed loss in a connected stream cannot be ruled out.
- Every added row has `recovered: true`. It goes into the window containing the first live trade after the gap. Its `trade_ms` is the exchange execution time. Its `received_ms` is the actual history or replay receipt time, which can be outside the window. Missing publication times remain null. History never contributes to live latency or throughput measurements.
- The writer publishes a new archive revision atomically after validating the original gzip file. Re-list windows with `gaps` or `pending_checks` and replace your copy if `sha256` changes or `recovered` increases. A check with zero new trades changes metadata only. Refresh the list and retry after HTTP 410, HTTP 412 or an interrupted bulk transfer. The original `partial` flag remains set even after a successful repair.

### Trade format and deduplication

To inspect real records, choose **Snapshots → Preview** on any closed window. API clients can obtain the same first ten rows using `GET /api/v1/subscriptions/{id}/snapshots/{start_ms}/preview`.

Prices and quantities retain decimal strings. OKX, Gate.io, HTX, KuCoin and MEXC Futures trades include `quantity_unit: "contracts"`. Trade quantities without a unit are in the base asset. The optional `quote_quantity` and `is_rpi_trade` fields reflect upstream data. `trade_ms` is the exchange execution time, `event_ms` the publication time when available, and `received_ms` the local capture time. The aggregate fields `first_id` and `last_id` identify the underlying fill range when available. OKX aggregates include `trade_count` and identify the last fill in `id`. Binance uses a separate aggregate ID.

- In live streams and cached snapshots, trade `id` is a JSON integer for Binance and Hyperliquid and a string for every other exchange. Preserve strings exactly, including numeric-looking IDs, and use a 64-bit integer decoder for numeric IDs. HTX Spot uses `tradeId` and Bitget uses the execution ID `i`. Bybit Spot archive exports and some MEXC Spot REST exports use null.
- For Binance, the service tracks increasing IDs. For the other exchanges the writer checks a bounded history of up to 4,096 recent keys per stream using the pair `(trade_ms, id)`. It rebuilds that history from the open journal after a restart. Long replays or a restart after sealing can exceed this protection. Deduplicate across downloads using the stream identity, timestamp and native ID. Hyperliquid IDs are hashes and can decrease from one trade to the next.
- Snapshot metadata includes the UTC boundaries, compressed bytes, row count, IDs of the first and last stored rows, remaining gaps, recovered row count and partial flag.

## Deploy on Linux

| Variable | Default | Purpose |
| --- | --- | --- |
| `TICKACHE_BIND` | `127.0.0.1:8787` | HTTP listener |
| `TICKACHE_DATA_DIR` | `./data` | Token, subscriptions, process lock, journals, snapshots and export queue |
| `TICKACHE_WRITER_THREADS` | `0` | One dedicated disk thread per subscription. Set to `1`–`32` to share a fixed number of writer threads across subscriptions. |
| `TICKACHE_ORIGINS` | Empty for the standalone binary | Additional exact browser origins separated by commas, without paths or trailing slashes. The supplied systemd unit includes `https://apex.tickache.defencore.com`. |
| `TICKACHE_MAX_CACHE_BYTES` | `4294967296` (4 GiB) | Suspend capture when the combined cache reaches this many bytes. Set to `0` to disable. |
| `TICKACHE_MIN_FREE_BYTES` | `1073741824` (1 GiB) | Suspend capture when free bytes on the data volume reach or fall below this reserve, or cannot be measured. Set to `0` to disable. |
| `TICKACHE_HISTORY_SCRATCH_BYTES` | `1073741824` (1 GiB) | Positive byte limit shared by staged files, cached inputs, checkpoints and [history results](#queue-historical-exports). |
| `TICKACHE_HISTORY_RAW_CACHE_BYTES` | `268435456` (256 MiB) | Cached source file budget, capped at one quarter of the scratch limit. Set to `0` to disable source caching. |
| `TICKACHE_HISTORY_DOWNLOAD_BPS` | `4194304` (4 MiB/s) | Positive archive input rate in bytes per second. |
| `TICKACHE_HISTORY_OUTPUT_BPS` | `8388608` (8 MiB/s) | Shared output rate for direct exports, prepared downloads and normalized copies in bytes per second. Minimum `16384`. |
| `TICKACHE_HISTORY_CPU_PERCENT` | `40` | Target conversion duty cycle as a percentage of one core, from 1 to 100. |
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

Keep the listener on loopback. For remote access use an HTTPS reverse proxy with a trusted certificate, for example [deploy/Caddyfile](deploy/Caddyfile) with your hostname, or an SSH tunnel to the local listener. A remote IP works with a certificate valid for that IP. Protect access to the full-control token. For a downstream service that only reads snapshots, restrict its network path to the required GET routes or use a separate proxy credential.

### GitHub Pages

GitHub Pages hosts the static dashboard at [apex.tickache.defencore.com](https://apex.tickache.defencore.com/). Run the Rust API on your VPS or local computer. The browser sends requests directly to the selected API. Keep the token, cache and server configuration private.

#### Publish the dashboard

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

Before sizing a VPS, follow the [soak test procedure](docs/soak.md). Compare the [recorder measurements](docs/performance.md) and [journal compression results](docs/storage-comparison.md) with your workload.

The network runtime uses two worker threads. Each saved subscription has a single writer and a bounded FIFO queue. It holds 2,048 messages by default, 128 at depths 20–99 and 32 at depths of 100 or more. Status exposes `queue_capacity` and `queue_depth`. A full queue slows the producer. Process CPU counts 100% per occupied logical core. Host CPU is measured across cores.

Dedicated threads isolate writers from one another. The systemd unit uses `TICKACHE_WRITER_THREADS=2` to reduce the thread count on small hosts. Set it to `0` for dedicated threads. The pool runs separately from network and HTTP tasks. Each writer still processes one stream in order. A slow disk operation can delay other writers in the pool, especially when many windows close together. Compare peak queue depth and publication lag across several rotations before choosing a pool size.

Binance groups up to eight compatible aggregate trade, partial depth, mark price or liquidation streams on one WebSocket. Spot, USD-M public and USD-M market connections are separate. Native best quotes and individual Spot trades use dedicated sockets to absorb bursts independently. L2 also keeps a dedicated socket for its REST join and sequence checks. Local admission timing starts on the socket read and includes routing. Each combined reader buffers up to 32 partial books or 512 smaller frames. An overflowing reader reconnects independently. A socket failure interrupts the entire group. Normal [trade recovery](#automatic-trade-recovery) applies where available.

OKX public five-level books, mark prices, open interest and liquidation reports also share compatible connections. Subscriptions to the same OKX liquidation channel filter the native instrument ID before recording. Bybit linear liquidation topics share sockets. Each group has at most eight readers, with a separate 32-frame queue per reader. Trades, L2 and best quotes on these venues retain their own connections.

On Bitget, Gate.io, MEXC and Bybit, Mark Price and Open Interest on the same instrument share a ticker source. The first reader starts the connection or polling loop and the last reader releases it. Each subscriber receives the original timestamps and has an independent 32-update buffer. A reader that falls behind reconnects and reports the interruption. Pausing one stream leaves the other running.

Each adapter checks socket or HTTP timeouts. The supervisor reconnects with exponential backoff and jitter up to about a minute. An exchange outage appears as `retrying` in status. Local health checks monitor the runtime, control plane and writer heartbeats. Under systemd, a local stall or failed writer withholds watchdog notifications so the manager can restart the process. Investigate repeated failures, especially disk exhaustion, before restarting again.

### Stream readiness

Use `GET /healthz` for local process and writer health. To decide whether to consume a live feed, query `GET /api/v1/readiness` with a reader or administrator token. The API tab offers **Stream readiness** with a copyable curl command. The [shell helper](#use-the-api) keeps the JSON body on HTTP 503.

```sh
tickache_api "$API/readiness"
```

HTTP 200 means every enabled stream is ready and storage permits capture. An empty set also passes this check. HTTP 503 means at least one stream is unready or storage has suspended capture. Read `streams` in both responses. Look up every required `id` and check its `ready` flag. Paused streams are absent.

Each entry reports `reason`, `receive_age_ms`, `source_age_ms` and `watchdog_reconnects`. The same fields appear under `freshness` on each subscription in `/status` and `/subscriptions`. Open **Performance and data quality** to see readiness and the watchdog count. Missing timestamps produce null ages.

- A stream needs a healthy writer, a live connection and its first record. L2 also requires a synchronized book. A stale L2 book has `book_sync.sync_state` set to `stale`. Wait for a fresh synchronized book before using it.
- A receipt age of 30 seconds or more is `idle`. A recent receipt with an exchange timestamp at least 30 seconds old is `stale_source`. Mark price and open interest use 120 seconds for both checks. Either timestamp more than one second ahead of the server triggers `clock_skew`.
- `receipt_only` means the receipt is recent and the exchange timestamp is unavailable. A healthy, connected liquidation feed remains ready with `waiting` during quiet periods, including before the first event.

The book watchdog checks order books, L2 and best quotes every two seconds. After at least 15 continuous seconds of `idle`, `stale_source`, `waiting` or `syncing`, it can reconnect the stream. It allows one such reconnect per stream every five minutes. Quiet trade and liquidation feeds do not trigger this watchdog.

Readiness describes the current feed. Check the snapshot manifest, partial flags and [integrity](#integrity-and-quarantine) separately when reconciling historical data.

### Writes and recovery

Each writer starts with an 8 KiB batch. On every tick it selects a target between 8 and 64 KiB based on the previous tick's input, aiming for about four batches per busy second. Larger records form their own batch. The writer syncs files and publishes a directory atomically at each UTC boundary, then removes the journal. Each download remains a single gzip member containing JSON Lines. Bulk responses concatenate the selected members.

The default recovery journal in `current/trades.atj` contains independent LZ4 or Zstandard blocks with lengths and checksums. The writer flushes partial batches roughly once a second and stores the original bytes when compression would expand them. An optional [indexed gzip mode](#indexed-gzip) reuses the compressed archive data.

In a local release build, replaying 8,829 recorded Binance Futures SOLUSDT aggregate trades across five 15-minute windows reduced journal output from 1,723,937 to 459,330 bytes. The gzip files were byte-identical at 250,699 bytes total. Combined journal and archive output fell 64%. These are logical file sizes for one capture. Physical disk writes depend on the filesystem, and savings vary with feed type and activity.

A graceful stop syncs the journal. A crash can lose queued or unsynced records. On restart the writer replays complete blocks and trims an incomplete final block. A corrupt complete block or record triggers [journal quarantine](#integrity-and-quarantine). Existing `current/trades.jsonl` journals keep their original format until the window closes.

| Environment variable | Standalone default | Effect |
| --- | --- | --- |
| `TICKACHE_JOURNAL_SYNC_MS` | `5000` | Sync dirty journals on writer ticks after this interval. Accepts 1000–3600000 ms, or 0 to disable periodic sync. Publication, staging and shutdown still force sync. |
| `TICKACHE_JOURNAL_CODEC` | `lz4` | Choose `lz4`, `zstd` (level 1) or `gzip` (single compression with binary checkpoints, selected by the systemd unit). |
| `TICKACHE_BATCH_BYTES` | `0` | Adaptive by default. Use `8192`, `16384`, `32768` or `65536` for a fixed target. |
| `TICKACHE_COMPACT_SNAPSHOTS` | `0` | Set to `1` to pack eligible new windows into one file and save small-file allocation overhead. The systemd unit selects `1`. |

Writer ticks run roughly once per second. The first periodic sync in a window can run early to spread disk work across streams. Later ticks skip unchanged journals. The sync interval is a target. A stalled disk or a backlog can delay it. A live event remains provisional until its window is published and reconciled.

A compact `snapshot.atc` contains the original gzip member followed by a bounded JSON index, a CRC32 of that index, its length and the `ATC1` signature. Windows with missing IDs or pending history checks keep separate archives and metadata for atomic revisions. The service reads both layouts automatically. Existing closed archives keep their layout. Public download lengths, SHA-256 values and ETags cover the gzip member alone. Use the API to export data. A raw `.atc` file includes internal metadata after the member.

In one Mac comparison, the same 3,507 real SOLUSDT aggregate trades filled 30 one-minute windows. Standard storage used 60 files and 288 KiB of file allocation. Compact storage used 30 files and 168 KiB, a 41.7% saving on that volume. All 30 gzip downloads were byte-identical. Logical file sizes increased by 12 bytes per packed window. Filesystem block size, feed intensity and window length affect the result.

### Indexed gzip

Set `TICKACHE_JOURNAL_CODEC=gzip` to compress each batch once and use its archive bytes for recovery. Each ATJ3 binary index entry stores the compressed and raw lengths, checksums and any trade resume key. The archive holds the original public rows. The writer can combine small batches until the next sync. It syncs the archive and its directory entries before writing the corresponding index entries. It also forces a sync when the index buffer reaches 8 KiB, including when periodic sync is off. On Linux, file data and lengths use `fdatasync` and directory changes use `fsync`.

**Recovery trade-off.** A process crash can lose everything since the last committed checkpoint, including gzip bytes already visible on disk. Keep periodic sync enabled. For a shorter exposure try `TICKACHE_JOURNAL_SYNC_MS=1000` and measure disk latency. A single streaming pass validates each indexed range, replays its rows and rebuilds an independent Zstd journal. The recorder groups small checkpoints into blocks up to 64 KiB. It keeps a larger row intact. The original index remains authoritative until a synced replacement takes its place. Allow temporary disk space for the rebuilt journal and gzip archive. Any invalid complete checkpoint is quarantined. An incomplete last index entry and unreferenced archive tail are ignored.

When switching codecs, an existing open window can continue with a standalone journal until rotation. Check `storage.journal_format` for the active format and `storage.journal_codec` for the configured preference. Closed archives retain their original format and digest.

**Before downgrading**, export needed data, pause streams and let all open windows close. A build without ATJ3 support cannot replay an open indexed gzip journal. Older builds may also lack compact archives or Zstandard support. Keep a backup and wait for incompatible closed archives and staged recovery files to expire.

### Integrity and quarantine

The writer validates the index and file size of each closed window at startup. A background task checks SHA-256 or the gzip CRC for older archives without a digest. It begins with the newest window and sweeps backwards, checking one window per stream about every five seconds. Checks share a read budget of roughly 16 MiB/s across all streams. Consumers should verify each download before committing it because checks are asynchronous.

When the service finds a damaged closed window, it withdraws that window and isolates the folder under `streams/<id>/.quarantine/`. Check `integrity.quarantined_windows`, `last_quarantined_start_ms`, `last_reason`, `verified_windows`, `last_verified_start_ms` and `check_errors` for each stream. A failed check due to a temporary I/O error is retried on a later pass. A window can disappear from the manifest, so consumers should reconcile their saved copies and coverage. Numeric gap counts alone cannot establish complete history.

During startup, a corrupt active journal is isolated in the same directory. The writer discards the entire untrusted window from replay, restores the last published cursor and marks the next window partial. A failure to preserve the journal still stops recovery. `integrity.quarantined_journals` is included in `quarantined_windows`. If `last_reason` is `journal`, `last_quarantined_start_ms` can be null when the start could not be decoded.

**Quarantined files survive retention and cache clears.** Keep the evidence until you have inspected the damage and recovered any required copies. Monitor free disk space, especially on a small volume.

### Startup and recovery

Before replaying a stream, the recorder reclaims expired windows and keeps the latest published cursor until replay completes. It samples free space again after restoration, before starting feeds when disk protection is enabled. Recovery itself still needs working space. If the volume fills during replay, free space outside the data directory before restarting. Keep the active journal and its matching gzip file together.

The supplied systemd unit allows 120 seconds for startup. While restoration advances, the service can request more time every ten seconds. Progress comes from processing stored windows or replaying data. A stalled restore stops requesting extensions. An in-process API restart uses watchdog heartbeats for progress because the unit is already running. Once startup completes, check `/api/v1/readiness` for actual feed freshness.

### Storage limits

The default limits are 4 GiB for the combined logical cache and a 1 GiB free-space reserve on the data volume. Set each limit as whole bytes in the [service environment](#deploy-on-linux). Zero disables that limit independently. The service checks before starting capture and roughly every two seconds afterward. Allow room for rebuilding open archives at startup, queued writes, temporary files and repairs. Usage can exceed the thresholds between checks.

When a limit trips, enabled streams enter `suspended`. The service drains their queues and syncs their journals. Snapshot downloads and normal retention continue. New history exports can fail if temporary space is insufficient. New and resumed subscriptions return HTTP 409. Existing enabled streams resume automatically once cache usage is at most 95% of the configured maximum and free space is at least 105% of the configured reserve, considering only enabled limits. Manually paused streams stay paused. A suspension can leave gaps beyond the available [trade recovery](#automatic-trade-recovery).

Check **Service → Storage** or `GET /api/v1/status`. The `storage_pressure.reason` field distinguishes a full cache (`cache_limit`), low free space (`disk_reserve`) and an unavailable disk reading (`disk_unavailable`). For a full cache, wait for expiry or download needed snapshots before clearing data. For low free space, check `disk_free_bytes` on the data volume.

### Estimate cache size

Open **Service → Storage** or inspect `storage_forecast` in `GET /api/v1/status`. Use **Streams → Manage** for individual streams. The estimate is advisory. Only measured cache usage and disk availability can suspend recording.

| Signal | Interpretation |
| --- | --- |
| `sampled_streams` / `enabled_streams` | A smaller numerator means the estimate is incomplete. Wait for a full window after starting or resuming a stream. |
| `projected_cache_bytes` | Sum of the larger of current logical usage and estimated retained archive bytes for each stream. Paused and unsampled streams contribute their current usage. |
| `cache_limit_exceeded` | The projection meets or exceeds the configured nonzero cache limit. |
| `disk_reserve_at_risk` | Projected growth could use all free space above the reserve. A null value means the free-space reading is unavailable. |

For each enabled stream, the recorder inspects at most the 60 most recent retained archives. It excludes partial windows, known gaps and pending history checks. It multiplies the mean compressed size by the number of whole intervals needed for retention. With 15-minute windows and 48-hour retention, that is 192 intervals. The estimate assumes activity in each interval and can overstate sparse feeds such as liquidations. Traffic spikes, in-progress journals, repair files, metadata and filesystem allocation can increase actual disk use. Leave room for replay before increasing the limit.

### Interpreting write metrics

`cache_bytes` estimates space in use per stream. It sums closed archives, the open journal, pending uncompressed rows and gzip output for the open window. The service compares the sum across all streams against the cache limit.

Open **Streams → Manage → Performance and data quality** or inspect each stream's `storage` object in `GET /api/v1/status` or `GET /api/v1/subscriptions`. Counters start when the writer opens. They exclude metadata, repairs and filesystem overhead.

| Field | Meaning |
| --- | --- |
| `input_bytes` | Uncompressed JSON Lines accepted from live capture |
| `journal_bytes`, `archive_bytes` | Journal and gzip bytes produced. Archive writes include replay on restart |
| `write_bytes_per_second` | Recent combined journal and archive output, sampled about once per second |
| `compression_ratio` | Total uncompressed bytes divided by gzip bytes for windows sealed since the writer opened |
| `last_flush_ms` | Latest batch write duration |
| `last_seal_ms`, `peak_seal_ms` | Latest and longest time spent by the writer finalizing and publishing a snapshot |
| `last_publication_lag_ms`, `peak_publication_lag_ms` | Latest and largest delay from the UTC window boundary to durable publication, including scheduling and queue waits. Excludes windows already overdue at startup and negative clock differences. Null until the first qualifying publication. |
| `peak_queue_depth` | Largest queue depth observed by the writer |
| `journal_format` | Active write format, one of `lz4`, `zstd`, `gzip`, `legacy` or null without an open window |
| `journal_sync_ms`, `journal_codec`, `compact_snapshots` | Current writer settings |
| `batch_bytes`, `adaptive_batching` | Current batch size target and whether it changes with the input rate |
| `forecast_windows`, `projected_archive_bytes` | Eligible windows sampled and estimated gzip bytes at configured retention. Zero samples give a null estimate. |
| `journal_synced_bytes` | Bytes written and synced in the active journal since opening it. Excludes replayed bytes and resets on rotation. With indexed gzip it counts checkpoint bytes in the index. |
| `allocated_bytes`, `quarantine_bytes` | Filesystem allocation of stream files on Unix, including metadata and staging. The quarantine amount is part of the total. Directory blocks are excluded. |
| `allocation_sample_ms` | UTC completion time of the last background size scan. Values can be null while unavailable. Scans run about once a minute. |

The cache limit continues to use logical bytes. Set `TICKACHE_MIN_FREE_BYTES` for a volume-level reserve that also accounts for quarantine, other files and filesystem overhead.

### Interpreting live delay

Open **Streams → Manage → Performance and data quality**. The panel refreshes every two seconds while visible. Each stream in `GET /api/v1/status` and `GET /api/v1/subscriptions` exposes the same `quality` report. It covers the latest 2,048 live records received in the last 60 seconds, excluding all backfills. Each stage reports the latest measurement and p50, p95, p99 and p99.9. With fewer than 1,000 samples, p99.9 equals the maximum.

| Measurement | Meaning |
| --- | --- |
| Trade to event | Exchange publication time minus execution time, when both are supplied |
| Event to receipt | Server receipt minus publication time, including transport and clock differences |
| Trade to receipt | Server receipt minus execution time, including batching or polling |
| Receipt to queue | Local processing from a complete message or REST body to admission into the writer queue |
| Trade age now | Server time at measurement minus the most recently received trade's execution time |
| Since receipt | Time since that trade reached the server, including any quiet period |

**Healthy** requires at least 20 trades or 5 other market updates, a receipt in the last 30 seconds, source-to-receipt p95 at most 500 ms on WebSockets or 2,000 ms for REST polling, and local p99.9 below 2 ms. These are operational defaults. Use your own maximum acceptable trade age when deciding whether a feed fits a strategy. **Idle** can also mean a quiet market. Negative differences trigger **Clock skew**. Keep the server clock synchronized. Timestamps alone cannot isolate one-way network latency.

For market records, the API uses `last_source_ms`, `since_source_ms`, `source_age_ms` and `source_age_p999_ms` in place of their trade equivalents. **No timestamp** means only local receipt and queue measurements are available. Source age can reflect exchange publication cadence and snapshot age even on a fast connection.

The `receipt_interval_ms` distribution and `max_receipt_interval_ms` show the spacing of consecutive receipts, including batches with zero spacing. A long interval can reflect a quiet market. For order books, `quality.order_book` counts unordered levels, locked or crossed best prices, missing sides, repeated source timestamps and source time regressions. Independent snapshots preserve the received levels. L2 and best quote checks use the resulting best prices. Sequence diagnostics are reported separately in `book_sync`.

**The 2 ms p99.9 target measures local admission latency.** Timing begins when a complete WebSocket message or REST response body is available and ends when the decoded row enters the writer queue, including any queue wait. A REST page shares one starting timestamp. `receive_p999_ms` covers accepted rows since startup, in milliseconds with up to three decimal places. `trade_age_p999_ms` estimates receipt time minus exchange trade time and includes polling, network delay and clock skew. Keep the server clock synchronized. Neither metric measures durable publication time.

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
node --check web/app.js
node --check web/api.js
node --check web/history.js
node --check web/schemas.js
python3 tests/check_diagrams.py

# Live integration checks for Bitget, BingX, Gate.io, HTX, KuCoin and MEXC
cargo test --release --locked --test service live_public_ -- --ignored --test-threads=6

# Rebuild L2 across UTC windows and check quotes on both markets of all ten venues
cargo test --release --locked --test service live_depth_ -- --ignored --test-threads=5

# Live exchange checks, including UTC rotation, previews and gzip downloads
cargo test --release --locked --test service -- --include-ignored --test-threads=3

# History checks against real trades, derivative samples, L2 and file exports
cargo test --locked --bin apex-tickache -- --ignored --test-threads=1 live_recent_exports live_observation_history live_htx_l2_replays live_historical_export

# Verify the export queue across midnight and download a sample of each public History option
cargo test --release --locked --bin apex-tickache api::tests::history_ -- --ignored --nocapture --test-threads=1

# Live API lifecycle checks and venue-specific history checks
cargo test --release --locked --bin apex-tickache live_ -- --ignored --test-threads=1

# Concurrent publication of 12 windows using recorded trades
cargo test --release --locked --bin apex-tickache simultaneous_window_seals -- --ignored --nocapture
```

Offline tests use [recorded production data](tests/data/README.md). Network tests use temporary data directories and need access to the public endpoints. The service tests also bind private loopback listeners. The `live_public_` checks exercise standard feeds on both markets. The `live_depth_` checks cover selectable snapshots, L2 and best quotes, including a private recorder restart. Liquidation archives are checked only when events arrive. Replace `live_public_` with a single test name such as `live_public_gate` to isolate one exchange.

`live_history_matrix` reads the server's source catalog and requests a real sample for each exchange, market, source and feed. It checks decoded records, timestamps, quantity units and L2 replay. It can download large exchange files even for a short sample. Run it separately from production capture. Passing this check confirms only the sampled pairs and intervals.

A separate 78-second macOS arm64 check used a single release process with Zstd, compact snapshots and the default disk limits. The 12 subscriptions covered Binance, Bybit, Gate.io, HTX, KuCoin and MEXC, including L2 projections up to 500 levels. Across 43,315 records, local p99.9 was 0.330 ms overall and up to 1.257 ms per stream. Peak sampled process memory was 33.8 MiB and CPU was 4.03% of one logical core. All 39 readiness checks passed. Twelve closed downloads passed SHA-256 and row-count checks. This short run does not establish sustained VPS performance or exchange delivery latency.

A 62-second release check on macOS used 12 BTCUSDT streams across Binance and Bybit, four live readers and 12 verified archive downloads. With compact snapshots and LZ4 journals, 3,811 records reached the queues at a local p99.9 of 0.068 ms. Peak sampled process memory was 29.3 MiB and the largest observed queue depth was 73 out of 2,048. This run measured local admission under that particular workload.

Use the [capacity test](docs/performance.md#test-a-release-build) to run an isolated recorder with up to 32 public subscriptions, four live readers and four download workers.

Benchmark on the intended VPS with representative subscriptions, concurrent downloads and full snapshot rotations. A brief local check cannot establish a production percentile.

### Add an exchange

Implement `model::Exchange` in `src/exchange/` and register it in `exchange::adapters` in `src/exchange/mod.rs`. Return canonical symbols from `pairs`, retaining the mapping to exchange-specific symbols inside the adapter. The shared `common` module provides bounded HTTP requests, catalog caching, socket transport and connection pacing. In `stream`, validate the subscription, call `Sink::connected`, then pass normalized trades to `Sink::push` or other market records to `Sink::observe` with the original local receive instant. Return errors to trigger supervision.

Declare feed capabilities with `feeds`. Implement `polls` for REST sources. The default `supports` method applies the market restrictions in `Feed::available_on`. Use `exchange_limit` for shared connection budgets and `stream_limit` for per-market, per-feed limits. The default ID policy treats IDs as opaque. Opt into `IdPolicy::Sequential` only for contiguous, increasing numeric IDs. For opaque IDs, implement `history_mode(market, feed)` and `history` only where the venue can return the same native trades in newest-first order.

Use `common::Pairs` to exclude ambiguous names, `common::decimal` to expand scientific notation losslessly and `common::epoch_ms` or `common::deserialize_ms` on every exchange timestamp. Add exchange labels and market-specific notes in `web/app.js`, then add a production feed check in `tests/service.rs`. Update the live coverage diagram and provide a field mapping and a matching pair of real public data examples for each new market feed in `web/schemas.json`. Remove participant identifiers and credentials. For each new History source, add a matching capture and mapping to `web/history-schemas.json` keyed by `exchange.market.feed.source`. The schema reference tests compare the examples against the active adapter catalogs and the Rust record types.

Keep the draw.io cell IDs when editing the matrices. In [History sources](docs/history-coverage.drawio.png), each cell uses `exchange.market.feed` and displays `File`, `API`, `Both` or `–`. Run [the diagram check](tests/check_diagrams.py) with Python 3 to verify the embedded diagrams and compare their coverage with both catalogs. Reopen the PNGs in draw.io and check the rendered labels at dashboard width.
