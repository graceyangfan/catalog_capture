# Roadmap

Catalog Capture records live market data into Rust-native Nautilus Parquet
catalogs. Current behavior and supported venues are documented in the
[operator guides](docs/index.md); implementation history remains in Git.

## Planned work

- Scheduled live smoke checks against the pinned Nautilus revision.
- A separate HIP-4 feature for slimmer deployment graphs.
- Per-family flush overrides where operational measurements justify them.
- An explicit configuration schema version for the next incompatible TOML change.

## Dependency updates

Use the sibling `../nautilus_trader_quantity_commission` fork. Keep the immutable
revision in `.github/workflows/ci.yml`, `scripts/bootstrap-deps.sh` and
[installation](docs/getting_started/installation.md) synchronized. Push the fork
revision before using it in CI, and validate affected Rust feature combinations.

### Retiring the Nautilus fork

The migration targets official `develop` at `32da20f64`. Use the upstream
Binance book sync, Hyperliquid and Polymarket instrument requests, session
lifecycle and fee model API directly. During reconnects, check transport health
separately from session establishment.

Before switching the workspace and CI to the official checkout, verify these
Predict behaviors against the candidate revision.

- Preserve gross order fills and VWAP while a BUY fee in shares reduces binary
  inventory. For example, buying 8 shares at 0.50 with a 0.2 share fee fills
  all 8, holds 7.8 and expenses 0.10. Selling 7.8 at 0.60 without fees must
  close flat with 0.68 realized profit. Check Arrow round trips, duplicate
  replay and mixed-scale partial fills during pending amendments.
- Retain pending cancel and modify commands when retries run out. Emit the
  diagnostic once and allow later venue evidence to resolve the command.
  Upstream's submission retention policy can reject the command on timeout.
- Require negotiated WebSocket compression on the official public and wallet
  streams at every upgrade, including reconnects. Test the default live build
  separately from private execution.
