# Venue credentials

General venue adapters use two modes:

| Mode | When | Data client |
|------|------|-------------|
| **Public** (default) | No env keys, or incomplete pair | `api_key` / `api_secret` = `None` |
| **Authenticated** | Full pair in environment | key + secret injected |

General venue configuration never contains secrets. Binance Spot SBE and
Predict are credential-required data feeds; they use dedicated ignored,
permission-checked TOML files described below.

## Public (usual case)

Do nothing. Leave API env vars unset.

```bash
./scripts/cargo.sh run -p catalog-capture-cli -- run --config examples/capture.deribit-dvol.toml
```

## Authenticated

Set **both** key and secret (OKX also needs passphrase):

```bash
export DERIBIT_API_KEY='...'
export DERIBIT_API_SECRET='...'
```

| Venue | Env vars |
|-------|----------|
| Binance (non-SBE) | `BINANCE_API_KEY` + `BINANCE_API_SECRET` |
| Deribit | `DERIBIT_API_KEY` + `DERIBIT_API_SECRET` |
| Bybit | `BYBIT_API_KEY` + `BYBIT_API_SECRET` |
| OKX | `OKX_API_KEY` + `OKX_API_SECRET` + `OKX_API_PASSPHRASE` |
| Hyperliquid | `HYPERLIQUID_PRIVATE_KEY` |

Optional per-`[[venues]].id` override:

```bash
export CAPTURE_VENUE_DERIBIT_MAIN_API_KEY='...'
export CAPTURE_VENUE_DERIBIT_MAIN_API_SECRET='...'
```

Only a **complete** pair is used. Key without secret (or the reverse) → public.

## Binance Spot SBE exception

For `kind = "binance_spot"`, use the API key issued by Binance for an Ed25519
key pair. The [Spot SBE handshake](https://github.com/binance/binance-spot-api-docs/blob/master/sbe-market-data-streams.md)
uses only `X-MBX-APIKEY`. Keep the signing key off the recorder. No trading
permissions are needed. Any IP allowlist must include the recorder.

The recorder checks `BINANCE_SBE_CREDENTIALS_FILE`, then the default
`env/binance-spot-sbe.toml` when no path is configured. Set file permissions
to 600. A configured file must exist and contain a nonempty `api_key`.
Older files may include `private_key`, which is ignored. Other fields,
including `api_secret`, are rejected.

Without a file, set `CAPTURE_VENUE_<ID>_API_KEY` or `BINANCE_API_KEY`.
The venue-specific value takes precedence. Missing keys stop startup.
The recorder always uses SBE for this venue.

For the Predict + Binance recorder, create the two ignored files:

```bash
mkdir -p env
cp examples/predictfun.credentials.toml.example env/predictfun.toml
cp examples/binance-spot-sbe.credentials.toml.example env/binance-spot-sbe.toml
chmod 600 env/predictfun.toml env/binance-spot-sbe.toml
```

Set `api_key` in `env/predictfun.toml`. In `env/binance-spot-sbe.toml` use only

```toml
api_key = "the-api-key-id-returned-by-binance"
```

Build the single product CLI with the two required adapters, then validate and run the
canonical 5m/15m profile. Credential paths are passed explicitly; they are not placed in
the capture profile or shell history as values.

```bash
./scripts/cargo.sh +1.101.0 build --release -p catalog-capture-cli \
  --no-default-features --features venue-binance,venue-predict

PREDICT_CREDENTIALS_FILE="$PWD/env/predictfun.toml" \
BINANCE_SBE_CREDENTIALS_FILE="$PWD/env/binance-spot-sbe.toml" \
  ./target/release/catalog-capture-cli validate \
  --config examples/capture.predict-crypto-updown.toml

PREDICT_CREDENTIALS_FILE="$PWD/env/predictfun.toml" \
BINANCE_SBE_CREDENTIALS_FILE="$PWD/env/binance-spot-sbe.toml" \
  ./target/release/catalog-capture-cli run \
  --config examples/capture.predict-crypto-updown.toml
```
