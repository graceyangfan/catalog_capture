# Installation

## Layout

Path dependencies expect a sibling Nautilus Trader tree:

```text
~/work/nautilus_trader_quantity_commission   # adapters + persistence
~/work/catalog_capture   # this repo
```

## Bootstrap

```bash
make bootstrap-deps          # resolve the sibling and check out the CI pin
# make bootstrap-deps-local  # keep the current sibling revision
```

1. Uses `NAUTILUS_TRADER_PATH` if set, else existing `../nautilus_trader_quantity_commission`.
2. If missing, clones `graceyangfan/nautilus_trader` into `../nautilus_trader_quantity_commission`.
3. `make bootstrap-deps` checks out the **CI-pinned** revision (`--pin-ci`).
4. Runs a workspace check.

Use the pinned revision for reproducible builds. Use `make bootstrap-deps-local`
when developing against a different Nautilus checkout.

### Pinned Nautilus Trader revision (CI)

| Catalog Capture | Nautilus Trader ref |
|-----------------|---------------------|
| Current source | `2530053650268d33c79ce120bbdf426a03ecac22` |

Fork repository: [graceyangfan/nautilus_trader](https://github.com/graceyangfan/nautilus_trader),
branch `codex/quantity-commission-develop-32da20f64`. CI checks out the immutable commit above.

## Dependency contract

The current source requires the quantity-commission fork merged with official develop
`20ecc36cb35d66f6f050144cfe7310a36c601dd5` (NautilusTrader 0.72.0).
`NAUTILUS_TRADER_REF` in `.github/workflows/ci.yml` and
`CI_PIN_DEFAULT` in `scripts/bootstrap-deps.sh` pin the same fork commit.
Predict uses inventory-unit commissions, exact gross execution quantities and
opt-in retention of unresolved commands directly. The fork also negotiates
WebSocket per-message compression. Execution report reconciliation,
pending-order closure, Hyperliquid metadata refreshes and Binance book replay
ordering follow official develop.

See [quantity commissions](../reference/quantity-commission.md) for supported
account/fee semantics and [validation](../reference/predict-validation.md) for checks.

Arrow and Parquet use 60.2.0; Native catalog queries use DataFusion 56.0.0.
The current source API is required. Catalog queries use named builders in Rust
and `query_quotes` / `query_trades` in Python; old API aliases are not provided.
Runtime shutdown uses `timeout_disconnection_secs` and `delay_post_stop_secs`;
the removed `shutdown_timeout_secs` field is rejected.
Crypto option definitions must include separate strike, premium and settlement
currencies. Use current-schema instrument definitions.

## Toolchain

Rust **1.101.0** (`rust-toolchain.toml`):

```bash
rustup toolchain install 1.101.0
rustup component add rustfmt clippy llvm-tools --toolchain 1.101.0
```

## Project Cargo

This project uses **huacnlee/cargo**, pinned with release checksums in
`scripts/cargo.sh`. All Make targets, build/service scripts, hooks, and CI use
this entry point. From the repository root, run direct commands as
`./scripts/cargo.sh <command>`. When invoked by its absolute path from elsewhere,
the wrapper still operates from the workspace root.

```bash
make install-cargo
./scripts/cargo.sh --version
```

Bootstrap also installs it. The binary lives under `.tools/cargo/`; automatic
updates are disabled. Cache policy is in `.cargo/config.toml`. rustup supplies
the compiler, rustfmt, and Clippy; its system installation can remain available
to other repositories.

## Build

```bash
# Standard public profile (Binance + Deribit + Hyperliquid + Lighter)
make build-release-capture
# Deployable binary: ./bin/catalog-capture-cli (target/ is only build cache)

# Optional: create a self-contained cloud deployment archive
./scripts/package-cloud.sh --config examples/capture.multi-venue-mainnet.toml

# All venues
make build-release

# Single venue (debug)
make build-slim FEATURES=venue-deribit

# Smaller binary (slower compile)
make build-release-small
```

Venue features: `venue-binance`, `venue-bybit`, `venue-deribit`, `venue-okx`,
`venue-hyperliquid`, `venue-lighter`, `venue-lighter-ext`, `venue-extended`, `venue-predict`, or
`all-venues`. A slim binary must include every venue referenced by its TOML:

```bash
CAPTURE_FEATURES=venue-binance,venue-predict make build-release-capture
```

`examples/*.toml` are CLI configs, not cargo examples.

### Disk / clean

Build intermediates live in `~/.cargo/targets`; binaries remain in `target/`.
See [cache management](../how_to/build_size.md).

```bash
make cache-size            # local target + all central caches
make clean                 # this project's local and central build cache
```

## Python (optional)

Catalog readback probes under `tests/` use the Python extension from the same
quantity-commission checkout. Build it with uv 0.14 and Python 3.15 in the
project environment, then run probes with that environment's interpreter:

```bash
(cd ../nautilus_trader_quantity_commission/python && \
  uv sync --locked --python 3.15 --all-groups --all-extras --no-install-project && \
  uv run --no-sync maturin develop --locked --profile nextest)
../nautilus_trader_quantity_commission/python/.venv/bin/python \
  tests/python_catalog_probe.py <catalog-dir> <instrument-id>
```

The shared import helper selects `../nautilus_trader_quantity_commission/python`.
`NAUTILUS_TRADER_ROOT` can explicitly select another checkout or its `python/`
directory. Rebuild the extension after updating the fork; changing the Python
sources alone does not update compiled APIs. Rust capture does not require Python.
