# Installation

## Layout

Path dependencies expect a sibling Nautilus Trader tree:

```text
~/work/nautilus_trader_quantity_commission   # adapters + persistence
~/work/catalog_capture   # this repo
```

## Bootstrap

```bash
make bootstrap-deps          # recommended: resolve sibling + checkout CI pin
# make bootstrap-deps-local  # resolve sibling only (no pin checkout)
```

1. Uses `NAUTILUS_TRADER_PATH` if set, else existing `../nautilus_trader_quantity_commission`.
2. If missing, clones `graceyangfan/nautilus_trader` into `../nautilus_trader_quantity_commission`.
3. `make bootstrap-deps` checks out the **CI-pinned** revision (`--pin-ci`).
4. Runs a workspace check.

First-time / reproducible builds should use the pin. Use `bootstrap-deps-local` only
when you intentionally develop against a different Nautilus checkout.

### Pinned Nautilus Trader revision (CI)

| Catalog Capture | Nautilus Trader ref |
|-----------------|---------------------|
| Current source | `eecbf04a94484de8fab97c87d3c7d63ec418c60c` |

Fork repository: [graceyangfan/nautilus_trader](https://github.com/graceyangfan/nautilus_trader),
branch `codex/quantity-commission-live`. CI checks out the immutable commit above.

## Dependency contract

`NAUTILUS_TRADER_REF` in `.github/workflows/ci.yml` and `scripts/bootstrap-deps.sh`
select the same immutable project-fork commit. It merges official develop with
inventory-unit commissions, exact gross execution quantities and opt-in
unresolved command retention. Predict uses the fork APIs directly. Execution
report reconciliation and pending-order closure use the official develop flow.
The current pin includes official develop `234e8ebb14d989a14d64e2db9e138519d5269c75`
(NautilusTrader 0.71.0).
Hyperliquid instrument-request completion and partial metadata refreshes use the
official implementation; the fork no longer carries separate patches for them.
Binance book replay timestamp ordering also follows official develop.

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

Rust **1.100.1** (`rust-toolchain.toml`):

```bash
rustup toolchain install 1.100.1
rustup component add rustfmt clippy llvm-tools --toolchain 1.100.1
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
pinned quantity-commission checkout. Build it with the fork's Python 3.13+ project
environment, then run probes with that environment's interpreter:

```bash
(cd ../nautilus_trader_quantity_commission && \
  PYO3_PYTHON="$PWD/python/.venv/bin/python" make build-debug)
../nautilus_trader_quantity_commission/python/.venv/bin/python \
  tests/python_catalog_probe.py <catalog-dir> <instrument-id>
```

The shared import helper selects `../nautilus_trader_quantity_commission/python`.
`NAUTILUS_TRADER_ROOT` can explicitly select another checkout or its `python/`
directory. Rebuild the extension after updating the fork; changing the Python
sources alone does not update compiled APIs. Rust capture does not require Python.
