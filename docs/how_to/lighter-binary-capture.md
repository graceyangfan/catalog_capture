# Record Lighter binary options

`nautilus-lighter-ext` is an independent, unofficial extension of the
NautilusTrader Lighter adapter. It directly depends on and re-exports
`nautilus-lighter` as `upstream`; it does not copy the upstream adapter.

The current integration records public mainnet Up/Down markets. It provides
fixed-market recording and automatic discovery of 5-minute and 15-minute markets.
It has no execution client, authenticated account requests, or candle output.

## Build and run

Follow the [dependency setup](../getting_started/installation.md) first.
The recording extension requires the Nautilus 0.72.0 binary option APIs.

```sh
./scripts/cargo.sh build -p catalog-capture-cli --no-default-features --features venue-lighter-ext
./target/debug/catalog-capture-cli run --config examples/capture.lighter-updown-15m.toml
```

### BTC and ETH 5m and 15m across venues

The [BTC and ETH profile](../../examples/capture.btc-eth-updown-5m-15m.toml)
records four rolling series per prediction venue. The configuration groups
selectors by data source.

| Source | Recorded data | Rotation |
| --- | --- | --- |
| Lighter | Up book, trades, OI and Chainlink BTC/USD or ETH/USD observations at 1s resolution | 120s prefetch |
| Predict.fun | Both definitions, native YES depth and trades | Independent round discovery via `PredictCryptoUpDown` |
| Binance Spot SBE | BTCUSDT and ETHUSDT definitions and trades | One continuous stream per symbol shared by both periods |

Set up the [Predict.fun and Binance Spot SBE credentials](credentials.md#binance-spot-sbe-exception)
before starting the recorder. Predict control snapshots are not persisted.

```sh
./scripts/cargo.sh build --locked -p catalog-capture-cli --no-default-features --features venue-lighter-ext,venue-predict,venue-binance
./target/debug/catalog-capture-cli validate --config examples/capture.btc-eth-updown-5m-15m.toml
./target/debug/catalog-capture-cli run --config examples/capture.btc-eth-updown-5m-15m.toml
```

Lighter supplies the reference prices under each binary instrument ID.
At replay time use the first local receipt time for each feed and observation
timestamp. Overlapping instrument subscriptions and connection snapshots
can repeat observations. The profile omits Polymarket and settlement
requests. Reconcile official results separately by venue and market ID.

Check the adapter logs for sequence loss and reconnects. Exclude
intervals between a sequence loss and the next valid book snapshot from
execution simulations. Local writer counters only cover data admitted to the
recorder. They cannot detect upstream gaps.

### Selecting series

The [automatic recording profile](../../examples/capture.lighter-updown-15m.toml)
records BTC and ETH without instrument IDs. It runs until Ctrl+C or SIGTERM and
uses segment mode. Select series with `tag` only:

```toml
[[capture.lighter_updown]]
tag = "btc-updown-15m"

[[capture.lighter_updown]]
tag = "eth-updown-15m"
```

Each entry automatically records all five data families below. No
`capture.instruments`, `capture.trades`, `capture.book_deltas`,
`capture.index_prices` or OI `capture.custom_data` entries are needed.
Remove either selector to record just BTC or ETH.

Selectors accept `-updown-5m` and `-updown-15m` series. The recorder schedules
the next discovery from the current expiry and `prefetch_secs` (default 30).
The BTC and ETH profile subscribes successors 120 seconds ahead of each
series boundary. The local expiry timer seals old partitions and releases
runtime state even during a REST cooldown.

The client queries one paginated calendar across the selected series, from
15 minutes in the past to 45 minutes ahead. Future rows stay in memory until
the prefetch window. A discovery refreshes the calendar after 15 minutes or
when coverage is missing. `refresh_secs` (default 10) controls local retries
for missing windows. Calendar refreshes start at least 10 seconds apart.
Pages within one refresh share the upstream REST quota.
HTTP 429 and 405 pause both REST endpoints for 65, 130, 260, then 520 seconds
or longer if requested by a numeric `Retry-After` header. A successful calendar
load resets the backoff. Existing subscriptions and cached windows remain
usable during the pause. A cold start needs a successful calendar response.

Use `kind = "lighter_binary"`, `id = "LIGHTER"`, `environment = "mainnet"`.
The original `lighter` client and `lighter_binary` cannot share one node because
they share venue routing. Other dynamic option/HIP-4 universes cannot currently
be combined with the rolling selector. At most four distinct series and eight
current/prefetched markets are accepted; excess subscriptions fail explicitly.

## Recorded data

| Family | Representation | Source and meaning |
| --- | --- | --- |
| Instrument | `BinaryOption`, ID `<market_id>-BINARY.LIGHTER` | One Up-priced contract per market; full venue symbol in `raw_symbol` |
| Trades | `TradeTick` | Public `trade` channel; stable ID deduplication; settlement payouts excluded |
| Book | Full L2 `OrderBookDeltas` | `order_book` snapshot and sequenced updates; no finite-depth selector |
| Open interest | `LighterOpenInterest` CustomData | `bo_market_stats.open_interest`, exact Decimal source value, including zero |
| Oracle | `IndexPriceUpdate` | Underlying USD oracle from the 1s `up_down_candle` close, fixed at 16 decimal places |

OI has no matching native Nautilus numeric data family. Its canonical `DataType`
is `LighterOpenInterest`, with the decimal market ID as identifier and no
metadata. Missing OI is not converted to zero.

New definitions preserve the event book's maximum fees in
`info.fees.maker_percent` and `info.fees.taker_percent` as decimal strings.
For example, `"1.0000"` means 1%. The corresponding `is_maker_fee_enabled`
and `is_taker_fee_enabled` flags can be null when the venue omits them.
These are market settings. Apply account discounts separately in research.

Oracle precision is independent of the binary contract's trading precision.
Conversion uses Decimal rounding to nearest with ties to even, without `f64`.
The instrument's `info.oracle` records symbol, duration, provider, feed, unit,
resolution and precision. The oracle is an underlying USD reference price;
the contract book/trades are USDC prices per share.

`info.start_price` is the exact oracle close at `event.start_at`, rounded to 16
places. It is a decimal string. Fixed mode fails when this observation is missing
or has the wrong timestamp or source. Rolling mode first publishes a provisional
instrument without `start_price`, then writes a new definition when the exact
boundary observation becomes available. Readers should choose the latest
`ts_init` definition. Rolling mode checks the subscribed oracle stream around
one second after the boundary. Only a matching source and exact timestamp
qualify. If the observation is still missing at least two seconds after the
start, the recorder can make up to three REST repairs per market. A missing
open leaves the definition provisional and allows book recording to continue.

`activation_ns` is the venue trading start; `info.observation_start_ms` is the
separate observation start. Up/Down outcomes share a single public Up-priced
book; the adapter does not invent separate YES/NO token streams.

## What the upstream adapter handles

The recording profile still uses `lighter_binary` and `venue-lighter-ext`.
Existing selectors and catalog partitions stay valid. NautilusTrader 0.72.0
provides binary options support in the standard Lighter client. The two
clients differ in what they publish and how they identify a contract.

| Concern | Upstream Lighter | Recording extension |
| --- | --- | --- |
| Discovery | `LighterEventsQuery`, `LighterEvents` and typed event books | Shares one REST quota with boundary candles. Checks tag, window, page completeness, uniqueness and prefetch limits. |
| Definition | `parse_binary_option_events_instruments` checks assets, payout, precision, increments, trading times and notional limits | Requires a valid book for the selected market, matches book expiry to event end, then adds observation and oracle metadata. |
| Identity | Uppercase `<symbol>-<market_id>-BO.LIGHTER` with YES pricing | Stores that ID in `info.upstream_instrument_id`. Retains `<market_id>-BINARY.LIGHTER`, raw symbol and Up outcome on all five families. |
| Book and trades | Channel and request types, wire models, delta and trade conversion. The native handler also recovers books and filters settlement trades. | The combined socket uses the public parsers. It must gate snapshots and check nonces, exclude settlement prints and deduplicate public trades. |
| Status and close | Binary lifecycle subscriptions use `bo_market_stats` and settlement refreshes | Records exact OI as custom data. Missing OI produces no row. Status and close are outside this profile. |
| Index | Native index subscriptions accept perpetual and spot instruments | Validates the Up/Down provider and feed, fetches the exact boundary and fans out a shared 1s oracle stream. |
| Rotation | Provides instrument definitions and market lifecycle notifications | Capture owns prefetch, subscription ownership, definition flush, file sealing, expiry and cache cleanup. |

New definitions use the upstream tradable price bounds. For a 0.01 tick and a
1 USDC payout, the quoted range is 0.01 through 0.99. The 0 and 1 settlement
values remain distinct from tradable prices. Old definitions stay on disk.
Use the latest definition by `ts_init` and use the upstream ID for joins only.
For older rows without this field, derive the ID with the upstream
`format_binary_option_instrument_id(raw_symbol, market_id)` helper.

Upstream bulk parsing skips unsupported books. Capture treats a skipped
selected book as a discovery error so the existing subscriptions survive and
the actor can retry. A positive signed 64-bit market ID is required. The
extension uses a short-lived market registry for each definition and retains
only the selected catalog metadata.

Rust callers that imported `models::BinaryEvent` or `models::BinaryMarket`
should use `upstream::http::models::LighterEvent` and its
`order_books[i].order_book` field. Decode the event's JSON metadata as
`BinaryMetadata` only after selecting an Up/Down market. `BinaryStats.status`
now uses `LighterMarketStatus`. These changes affect Rust callers only.

### Where behavior still overlaps

The comparison below uses NautilusTrader `20ecc36cb`. Source paths are
relative to `crates/adapters/lighter/src` unless indicated.

| Shared behavior | Why Capture still has local code | What would allow removal |
| --- | --- | --- |
| Event requests and pagination | `http/client.rs` offers `get_events` and `request_events`. The latter keeps the first duplicate event and can return a partial list on a repeated cursor. Capture rejects an ambiguous or incomplete rolling result. Both events and boundary candles use the same HTTP quota. | Add strict pagination and the Up/Down boundary endpoint to the same upstream HTTP client. |
| Book synchronization | `book/sync.rs` keeps the full book and checks `begin_nonce` internally. The tracker is private. Capture stores only the last nonce, rejects regressions, advances through empty updates and requests a fresh snapshot on reconnect. | Route the public streams through the native socket once it can also supply the required oracle and OI semantics, or expose the sequence check independently. |
| Trade filtering | `websocket/handler.rs` filters `MarketSettlement` before producing public trades. Calling the standalone tick converter bypasses that handler. Capture also checks each print's market and retains a bounded set of native trade IDs across reconnects. | Expose filtered, market-validated batch conversion or consume the native trade stream. Keep replay deduplication until proven equivalent. |
| OI | `LighterWebSocketClient::subscribe_binary_option_market_stats` already delivers typed stats. `http/models.rs` requires an `open_interest` decimal. The recorder also accepts partial stats and distinguishes an omitted value from an observed zero. | Expose optional OI through the data client. Keep the existing custom Parquet identity or migrate readers together. |
| File sealing | The upstream Parquet streaming writer stages Feather files for promotion. Capture writes Parquet segments directly and seals only the removed partitions while successor files stay open. | Keep this recording policy in Capture. Standard market streams share the HIP-4 partition sealing implementation. OI uses the custom data key. |

### When the extension can shrink further

A consumer that needs only new books, trades and contract lifecycle events
can use the standard Lighter adapter with native IDs. A recorder that must
append to existing partitions also needs a consistent ID mapping for
definitions, deltas, trades, OI and oracle prices. Running both clients under
the same venue in one node would make subscription routing ambiguous.

A native replacement needs a public way to consume binary OI updates with
missing-value semantics and a source-verified Up/Down oracle including the
boundary query. At that point a single client could own socket recovery and
lifecycle subscriptions. Test a fixed market, shared-source rollover and a
reconnect through catalog readback before switching. Map every data family and
the OI partition key together to avoid splitting existing histories. File
rotation and retention policy remain in Capture. Inventory commissions affect
execution reports and positions only. Public trades retain gross size.

## Rotation and file boundaries

Discovery uses standard `RequestInstruments`/`InstrumentsResponse`. Venue HTTP
runs in the data client's TaskGroup with cancellation and an overall timeout;
capture owns recording selection and the expiry timer. Trade/book wire models,
parsers and rate limits are reused from upstream. Transport uses Nautilus
WebSocket epochs, SocketControl and heartbeat handling. A nonce gap, queue
overflow or invalid stream requires reconnect and a new book snapshot.

Each market has independent trade, book, OI and oracle partitions. Preloading
opens the successor's files before its observation window; there is no single
combined file created at each window boundary. At `expiration_ns`, capture:

1. Removes its subscriptions and stops accepting old-market data.
2. Drains and seals the market's partitions without closing successor files.
3. Checks other owners after Native processes queued unsubscribe commands.
4. Purges unused instrument/cache state; the adapter releases expired context,
   nonce, trade deduplication and oracle deduplication state.

Static capture owners and other subscribers are respected. Retirement does not
wait for settlement, zero OI or an empty book. Historical parquet files remain.
Late HTTP responses cannot restore expired markets or reopen retired files.
The shared oracle channel stays subscribed while a successor owns it.

A source point can arrive after the instrument expires. It then belongs to the
remaining oracle subscribers, including a preloaded successor. One-second
resolution does not guarantee one point every second: missing source seconds
are not filled or synthesized. A complete underlying oracle timeline may
therefore span adjacent market partitions.

Instrument definitions are flushed before market-data subscriptions. A
prefetched market normally has two definition files: provisional metadata and
the start-price update. Order-book segments contain a snapshot and can be
validated with the existing Nautilus catalog replay path. Graceful shutdown
seals `.parquet.part` files.

## Tests and validation

Offline tests require no keys or network access:

```sh
./scripts/cargo.sh test -p nautilus-lighter-ext --locked
./scripts/cargo.sh test -p catalog-capture-runtime-adapter --lib --locked
```

Fixtures cover five-family catalog round trips, Decimal precision, missing/zero
OI, duplicate trades, settlement filtering, shared oracle owners, nonce gaps,
reconnect/epoch fencing, reset, exact start boundaries, pagination limits and
expiry cleanup despite non-zero OI. Accelerated rotation tests use the real
LiveNode, capture actor and Parquet catalog. The successor receives an empty
trade snapshot, then its first trade twice after the boundary. Readback requires
one copy and replays both books. A stale HTTP response crosses expiry while
the successor continues writing and the old files seal.

An opt-in mainnet smoke test selects a current ETH market, records for 20
seconds, then reads the catalog and replays the book. It removes its temporary
catalog on success. Set `LIGHTER_TEST_CATALOG` to a new directory to retain it:

```sh
./scripts/cargo.sh test -p nautilus-lighter-ext --test live_capture mainnet_fixed_market_catalog_readback -- --ignored --nocapture
```

For a same-process two-boundary run, use the rolling CLI profile, stop gracefully
after the second rotation, and read back the three generations of BTC/ETH:

```sh
LIGHTER_TEST_CATALOG=/absolute/path/to/catalog \
LIGHTER_TEST_GENERATIONS=3 \
./scripts/cargo.sh test -p nautilus-lighter-ext --test live_capture rolling_catalog_readback -- --ignored --nocapture
```

For a single boundary, use `LIGHTER_TEST_GENERATIONS=2`. Start before the
prefetch interval and stop after the next start price and live updates arrive.
Set `LIGHTER_TEST_ACTIVE=1` to check sealed markets while the successor files
are still open. Unset it for the final check after graceful shutdown.

Readback checks contiguous windows separately for BTC and ETH, successor
prefetch and boundary updates, native ID mapping, expiry and cache purge order,
five-family presence, canonical OI identity, trade deduplication, 16-place
oracle updates after the start, book replay and unfinished files.

For each market the latest receipt (`ts_init`) of each stream must fall within
the observation window. During recording the test checks that expired markets
have no open partitions. After shutdown it checks every market and partition.
The strict check reports markets without trades after replaying all books.
Short runs can end before the first trade. Compare public trades and minute
volumes for the same interval before diagnosing a missing subscription.
A short smoke or two-boundary run does not establish multi-hour stability or
forced-disconnect recovery. Keep raw operational recordings outside versioned docs.

## Fixed-market diagnostics

Explicit instrument selectors remain supported for targeted diagnostics. The
[static-selector test fixture](../../crates/catalog-capture-cli/test_data/lighter_binary_fixed.toml)
contains historical IDs solely for configuration regression tests; it is not an
operator recording profile. A diagnostic run requires replacing every ID with a
currently observing market from `/api/v1/events` whose exact start-price
observation is available. Fixed-market mode does not automatically replace IDs.
Use the automatic profile above for continuous recording.

## Protocol references

- [Official binary market data documentation](https://apidocs.lighter.xyz/docs/binary-options-websocket)
- [Official positions and settlement documentation](https://apidocs.lighter.xyz/docs/binary-options-positions-and-settlement)
- [Official Python SDK EventApi](https://github.com/elliottech/lighter-python/blob/56b3537cd311117a5a665d74db4c2cce7da155de/docs/EventApi.md)
- [Official Python SDK UpdownApi](https://github.com/elliottech/lighter-python/blob/56b3537cd311117a5a665d74db4c2cce7da155de/docs/UpdownApi.md)

The SDK serves as a protocol reference. Recording uses the Rust adapter directly.
