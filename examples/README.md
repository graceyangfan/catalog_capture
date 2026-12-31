# Examples

TOML configs for `catalog-capture-cli` only (not cargo examples).
Run from the **repository root**. Catalog roots use `file://./data/…` (gitignored).

The directory contains three deliberate classes:

- long-running operator profiles (`capture.*` rows marked production below);
- focused protocol/reference profiles used by one adapter or data family;
- finite smoke fixtures referenced by `tests/probe_*.py`.

Do not copy a finite smoke duration or a hard-coded instrument into an
unattended deployment. Use dynamic universe profiles for expiring options.

## Rotation convention

- Profiles without an explicit seal override use the production default:
  **daily at 06:00 UTC**.
- High-rate native L2 profiles use **hourly UTC segments** with a managed
  snapshot at each boundary so each hour can be replayed independently.
- `capture.multi-venue-mainnet.toml` explicitly uses hourly UTC segments for
  HIP-4, Binance, and Deribit; daily HIP-4 instrument rotation remains independent.
- Predict rolling products seal each selector when its successor's first valid
  snapshot confirms the handover at/after the window boundary;
  a combined Predict/Binance profile therefore has independent 5m/15m native
  partitions and hourly native segments.
- `*-smoke.toml` and finite `capture_seconds` profiles are validation assets,
  not unattended production defaults.

Layout is Nautilus Rust `ParquetDataCatalog` only — see
[docs/concepts/catalog_layout.md](../docs/concepts/catalog_layout.md).

## Recommended production profiles

```bash
make build-release-capture

./bin/catalog-capture-cli validate \
  --config examples/capture.multi-venue-mainnet.toml

./scripts/run-mainnet-capture.sh
```

| Config | Required features | Content |
|--------|-------------------|---------|
| **`capture.multi-venue-mainnet.toml`** | standard `make build-release-capture` set | Public multi-venue instruments, quotes, trades, L2 and BookSummary |
| [`capture.btc-eth-updown-5m-15m.toml`](capture.btc-eth-updown-5m-15m.toml) | `venue-lighter-ext,venue-predict,venue-binance` | BTC/ETH 5m and 15m on Predict.fun and Lighter, Chainlink via Lighter, Spot SBE trades |
| **`capture.predict-crypto-updown.toml`** | `venue-binance,venue-predict` | BTC/ETH/BNB 5m/15m Predict YES depth/trades plus matching hourly Spot SBE L2/trades; separate from HIP4, no Futures |
| **`capture.binance-lighter-btc-sol-perp-books.toml`** | `venue-binance,venue-lighter` | High-rate BTC/SOL L2 and trades; replayable hourly segments |
| **`capture.binance-spot-sbe-btc.toml`** | `venue-binance` | Binance Spot SBE BTC/USDT full L2 + trades; credentials required |
| **`capture.binance-lighter-extended-btc-sol-perp-books.toml`** | `venue-binance,venue-lighter,venue-extended` | Binance/Lighter/Extended L2, trades and price/funding data |
| **`capture.lighter-xemm-openai-anthropic.toml`** | `venue-lighter` | Lighter + Robinhood Chain XEMM research feeds |
| **`capture.extended-btc-perp.toml`** | `venue-extended` | Extended RPC v2 BTC perpetual public data |
| `capture.hyperliquid-hip4-btc-daily.toml` | `venue-binance,venue-hyperliquid` | BTC rolling daily binary universe plus hourly BTC USD-M perpetual L2 (`depth=50`, `@depth@0ms`)/trades; no Spot SBE |
| `capture.deribit-btc-book-summary.toml` | `venue-deribit` | Deribit BookSummary request stream |

For a nonstandard profile, build the same binary with an explicit feature set:

```bash
CAPTURE_FEATURES=venue-binance,venue-predict make build-release-capture
```

## Focused reference profiles

Binance USD-M Futures trade capture uses the raw `<symbol>@trade` stream by
default, preserving each venue trade ID in a Native `TradeTick`. COIN-M retains
`<symbol>@aggTrade`; Spot SBE already records raw trades. Select the USD-M source
in its venue configuration:

```toml
[[venues]]
id = "binance_futures_main"
kind = "binance_futures"
product_type = "usd_m"
use_usdm_raw_trades = true # Default: @trade. Set false for @aggTrade.
```

`use_usdm_raw_trades = true` is supported only for USD-M Futures.
Use a new catalog root
when upgrading a USD-M recording from aggregate trades so the two source
granularities and ID namespaces do not mix.

| Intent | Config |
|--------|--------|
| Bullet BTC hourly settled funding plus separate five-second estimates (`venue-bullet`) | [`capture.bullet-btc-funding.toml`](capture.bullet-btc-funding.toml) |
| Bullet BTC public top-20 L2/trades/mark/index/settled and estimated funding (`venue-bullet`) | [`capture.bullet-btc-perp.toml`](capture.bullet-btc-perp.toml) |
| Minimal validate | `capture.toml` |
| Deribit DVOL (subscribe custom) | `capture.deribit-dvol.toml` |
| Binance perp WS | `capture.binance-perp.ws.toml` |
| Hyperliquid OI | `capture.hyperliquid-open-interest.toml` |
| HIP-4 BTC/ETH 15m + Binance USD-M reference feeds | [`capture.hyperliquid-hip4-15m.toml`](capture.hyperliquid-hip4-15m.toml); see [rotation and file boundaries](../docs/how_to/hip4_capture.md#btceth-15-minute-rolling-capture) |
| Minimal Predict BTC 5m depth/trades | `capture.predict-native.toml` |
| Matched Predict / Polymarket sports and esports winners | [`capture.matched-sports.toml`](capture.matched-sports.toml); see [operation and limits](../docs/how_to/matched-sports-capture.md) |
| Operator / unattended option universe | `operator/*.toml` |

Finite Binance/Hyperliquid bar, trade, custom-data, and HIP-4 smoke profiles
remain at the top level because the corresponding `tests/probe_*.py` programs
load them directly. They are regression assets, not additional product entrypoints.

## Current open interest

`capture.binance-futures-open-interest.toml` (`venue-binance`) is a finite BTC/ETH
current-OI reference profile using Native REST requests and CustomData Parquet.
It records instrument definitions automatically and adds no trade/book streams.
See [current OI](../docs/concepts/custom_data.md#binance-current-open-interest).

## Option universe (Deribit / Bybit / OKX)

| Intent | Naming |
|--------|--------|
| Rolling | `*-universe-autorefresh.toml` |
| Research | `*-universe-research.toml` / `*-universe.toml` |
| OI-ranked | `*-oi-ranked*.toml` |
| Full chain | `*-universe-all.toml` |

## Offline layout proof

```bash
./scripts/cargo.sh test -p catalog-capture-core --lib catalog_layout
```

## Cleanup

```bash
./scripts/cleanup-tmp-captures.sh          # ./data
./scripts/cleanup-tmp-captures.sh /tmp     # smoke leftovers
```
