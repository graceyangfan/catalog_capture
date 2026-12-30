# Changelog

## Unreleased

### Compatibility

- Require Rust 1.101.0 and the Nautilus 0.72.0 quantity-commission fork
  described in [installation](docs/getting_started/installation.md).
  Use Python 3.15 for native catalog probes.
- Use Nautilus order builders and propagate the originating Predict command ID
  through submission, preflight denial and asynchronous rejection.
- Use official develop for Hyperliquid instrument-request completion, partial
  metadata refreshes and Binance book replay timestamp ordering.
- Remove Binance Prophet (`nautilus-binance-prediction`, `venue-prophet`),
  including its configuration, custom data type and examples.
- Require explicit HIP-4 rolling stream selectors with `hip4_rolling = true`.
- Import Predict rules from `nautilus_predict::common`, data clients from
  `nautilus_predict::data`, HTTP models from `nautilus_predict::http::models`,
  and use `PredictEnvironment` for signer/transport configuration.

### Capture behavior

- Validate [Lighter binary contracts](docs/how_to/lighter-binary-capture.md)
  with the upstream parser. Preserve existing catalog IDs, record the native
  ID in instrument metadata and use tradable price bounds for new definitions.
- Preserve source observations through bounded recording queues, independent
  flush/sync deadlines and sealed Native Parquet segments.
- Record continuity gaps and managed-book initialization prefixes for independent
  replay windows. Release expired market state after its last owner retires.
- Resolve Predict rolling windows using UTC category epochs and New York clock
  rules, with bounded successor discovery.

## 0.1.0

Single Rust CLI with TOML configuration, optional venue adapters, Native
`ParquetDataCatalog` output, custom subscriptions/requests, capture metadata,
metrics and unattended service tooling. Python legacy catalog mirroring and
additional product binaries are unsupported. See [documentation](docs/index.md)
for current operation and [Git history](https://github.com/graceyangfan/catalog_capture/commits/main/)
for implementation changes.
