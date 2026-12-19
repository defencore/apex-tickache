# Production data used by tests

These small captures are test inputs only. The running service reads market data exclusively from each exchange's production endpoints. No fallback dataset is compiled into the release binary.

- `binance.json` contains real Binance SOLUSDT WebSocket messages and selected instrument records from the two public catalogs. Each entry records its source and local receipt time.
- `futures-trades.json` contains two Binance USD-M SOLUSDT recent-trade responses, including the request URLs and local receipt times.
- `venue-trades.json` contains the first six normalized rows from each of three live snapshots opened in the local dashboard. All three snapshots cover 2026-12-19 11:29–11:30 UTC. The files were decompressed, the first six rows were selected, and the original fields and timestamps were retained. The stream and UTC window start identify the source of each group.

| Stream | Public WebSocket | Subscription |
| --- | --- | --- |
| `bybit-futures-BTCUSDT-trades` | `wss://stream.bybit.com/v5/public/linear` | `publicTrade.BTCUSDT` |
| `hyperliquid-futures-BTCUSD-trades` | `wss://api.hyperliquid.xyz/ws` | `trades` for `BTC` |
| `okx-futures-BTCUSDT-agg_trades` | `wss://ws.okx.com/ws/v5/public` | `trades` for `BTC-USDT-SWAP` |

Storage tests advance the window clock, replay captured rows to exercise deduplication and truncate journal files to exercise crash recovery. To test changes against fresh data, use the opt-in network checks in the project README.

`market-records.json` contains normalized rows copied from the first nonempty one-minute production snapshots for the listed streams on 2026-12-19 UTC. It includes Binance Spot and USDⓈ-M books, Binance ETHUSDT forced orders, Bybit BTCUSDT mark prices and SOLUSDT liquidation reports, OKX BTC-USDT-SWAP open interest and ETH-USDT-SWAP liquidations, and Hyperliquid BTC mark prices. Source fields and local receipt timestamps are unchanged. The storage test uses these rows to verify schema v2 and journal recovery.
