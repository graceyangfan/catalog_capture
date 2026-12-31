// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2026 yfclark and contributors. All rights reserved.
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! General venue credentials use complete key/secret pairs where required.
//! Predict and Binance Spot SBE use only API keys from dedicated, ignored
//! TOML files or the environment. Capture profiles never contain secrets.

use std::{env, fs, path::Path};

use anyhow::{Context, Result};
use serde::Deserialize;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ApiKeySecret {
    pub api_key: Option<String>,
    pub api_secret: Option<String>,
}

#[cfg(feature = "venue-okx")]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OkxCredentials {
    pub api_key: Option<String>,
    pub api_secret: Option<String>,
    pub api_passphrase: Option<String>,
}

fn env_nonempty(name: &str) -> Option<String> {
    env::var(name).ok().and_then(|v| {
        let t = v.trim();
        if t.is_empty() {
            None
        } else {
            Some(t.to_string())
        }
    })
}

/// Venue-id scoped name, e.g. `deribit_main` + `API_KEY` → `CAPTURE_VENUE_DERIBIT_MAIN_API_KEY`.
fn scoped(venue_id: &str, suffix: &str) -> String {
    let id = venue_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect::<String>();
    format!("CAPTURE_VENUE_{id}_{suffix}")
}

fn read_pair(venue_id: &str, kind: &str) -> ApiKeySecret {
    let kind = kind.to_ascii_uppercase();
    let key = env_nonempty(&scoped(venue_id, "API_KEY"))
        .or_else(|| env_nonempty(&format!("{kind}_API_KEY")));
    let value = env_nonempty(&scoped(venue_id, "API_SECRET"))
        .or_else(|| env_nonempty(&format!("{kind}_API_SECRET")));
    match (key, value) {
        (Some(api_key), Some(api_secret)) => ApiKeySecret {
            api_key: Some(api_key),
            api_secret: Some(api_secret),
        },
        _ => ApiKeySecret::default(), // public
    }
}

pub fn binance_credentials(venue_id: &str) -> ApiKeySecret {
    read_pair(venue_id, "BINANCE")
}

/// Spot SBE authenticates the WebSocket handshake with the API key alone.
#[cfg(feature = "venue-binance")]
pub fn binance_spot_sbe_api_key(venue_id: &str) -> Result<String> {
    if let Some(path) = env_nonempty("BINANCE_SBE_CREDENTIALS_FILE") {
        return read_binance_spot_sbe_api_key(Path::new(&path));
    }
    let default_path = Path::new("env/binance-spot-sbe.toml");
    if default_path.try_exists()? {
        return read_binance_spot_sbe_api_key(default_path);
    }
    binance_spot_sbe_env_api_key(venue_id)
}

#[cfg(feature = "venue-binance")]
fn binance_spot_sbe_env_api_key(venue_id: &str) -> Result<String> {
    let scoped_key = scoped(venue_id, "API_KEY");
    env_nonempty(&scoped_key)
        .or_else(|| env_nonempty("BINANCE_API_KEY"))
        .with_context(|| format!(
            "Binance Spot SBE venue `{venue_id}` requires an Ed25519 API key in env/binance-spot-sbe.toml, {scoped_key} or BINANCE_API_KEY"
        ))
}

#[cfg(any(feature = "venue-deribit", test))]
pub fn deribit_credentials(venue_id: &str) -> ApiKeySecret {
    read_pair(venue_id, "DERIBIT")
}

#[cfg(feature = "venue-bybit")]
pub fn bybit_credentials(venue_id: &str) -> ApiKeySecret {
    read_pair(venue_id, "BYBIT")
}

#[cfg(feature = "venue-okx")]
pub fn okx_credentials(venue_id: &str) -> OkxCredentials {
    let key = env_nonempty(&scoped(venue_id, "API_KEY")).or_else(|| env_nonempty("OKX_API_KEY"));
    let secret =
        env_nonempty(&scoped(venue_id, "API_SECRET")).or_else(|| env_nonempty("OKX_API_SECRET"));
    let passphrase = env_nonempty(&scoped(venue_id, "API_PASSPHRASE"))
        .or_else(|| env_nonempty("OKX_API_PASSPHRASE"))
        .or_else(|| env_nonempty("OKX_PASSPHRASE"));
    match (key, secret, passphrase) {
        (Some(api_key), Some(api_secret), Some(api_passphrase)) => OkxCredentials {
            api_key: Some(api_key),
            api_secret: Some(api_secret),
            api_passphrase: Some(api_passphrase),
        },
        _ => OkxCredentials::default(), // public
    }
}

#[cfg(any(feature = "venue-hyperliquid", test))]
pub fn hyperliquid_private_key(venue_id: &str) -> Option<String> {
    env_nonempty(&scoped(venue_id, "PRIVATE_KEY"))
        .or_else(|| env_nonempty("HYPERLIQUID_PRIVATE_KEY"))
        .or_else(|| env_nonempty("HL_PRIVATE_KEY"))
}

/// Predict REST market metadata uses one API key, not an API key/secret pair.
#[cfg(feature = "venue-predict")]
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PredictCredentialFile {
    api_key: String,
}

#[cfg(feature = "venue-binance")]
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BinanceSpotSbeCredentialFile {
    api_key: String,
    // Older deployments included a signing key. Discard it during deserialization.
    #[serde(default, rename = "private_key")]
    _legacy_private_key: serde::de::IgnoredAny,
}

#[cfg(feature = "venue-binance")]
fn read_binance_spot_sbe_api_key(path: &Path) -> Result<String> {
    let label = "Binance Spot SBE";
    let metadata = fs::metadata(path)
        .with_context(|| format!("failed to stat {label} credential file {}", path.display()))?;
    anyhow::ensure!(
        metadata.is_file(),
        "{label} credential path {} is not a regular file",
        path.display()
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        anyhow::ensure!(
            metadata.permissions().mode() & 0o077 == 0,
            "{label} credential file {} must not be group/world readable (chmod 600)",
            path.display()
        );
    }
    let content = fs::read_to_string(path)
        .with_context(|| format!("failed to read {label} credential file {}", path.display()))?;
    // TOML parse diagnostics can echo the credential line.
    let credentials: BinanceSpotSbeCredentialFile = toml::from_str(&content).map_err(|_| {
        anyhow::anyhow!(
            "invalid {label} credential file {} (expected api_key)",
            path.display()
        )
    })?;
    let api_key = credentials.api_key.trim();
    anyhow::ensure!(
        !api_key.is_empty(),
        "{label} credential api_key must be non-empty"
    );
    Ok(api_key.to_owned())
}

/// Reads a Predict API key from the local ignored TOML file.
///
/// `env/predictfun.toml` is the default. `PREDICT_CREDENTIALS_FILE` can point to another local
/// file. Environment credentials remain an operator fallback for container deployments.
#[cfg(feature = "venue-predict")]
pub fn predict_api_key(venue_id: &str) -> Result<String> {
    let configured_path = env_nonempty("PREDICT_CREDENTIALS_FILE");
    let default_path = Path::new("env/predictfun.toml");
    let legacy_path = Path::new("env/predictfun.env");
    let credentials_file = configured_path
        .as_deref()
        .map(Path::new)
        .filter(|path| path.exists())
        .or_else(|| default_path.exists().then_some(default_path));
    let Some(credentials_file) = credentials_file else {
        if legacy_path.exists() {
            return read_legacy_predict_api_key(legacy_path);
        }
        return env_nonempty(&scoped(venue_id, "API_KEY"))
            .or_else(|| env_nonempty("PREDICT_API_KEY"))
            .context("Predict API key is not configured (create env/predictfun.toml or set PREDICT_CREDENTIALS_FILE)");
    };
    let metadata = fs::metadata(credentials_file).with_context(|| {
        format!(
            "failed to stat Predict credential file {}",
            credentials_file.display()
        )
    })?;
    anyhow::ensure!(
        metadata.is_file(),
        "Predict credential path {} is not a regular file",
        credentials_file.display()
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        anyhow::ensure!(
            metadata.permissions().mode() & 0o077 == 0,
            "Predict credential file {} must not be group/world readable (chmod 600)",
            credentials_file.display()
        );
    }
    let content = fs::read_to_string(credentials_file).with_context(|| {
        format!(
            "failed to read Predict credential file {}",
            credentials_file.display()
        )
    })?;
    let credentials: PredictCredentialFile = toml::from_str(&content).with_context(|| {
        format!(
            "failed to parse Predict credential file {}",
            credentials_file.display()
        )
    })?;
    let api_key = credentials.api_key.trim();
    anyhow::ensure!(
        !api_key.is_empty(),
        "Predict credential api_key must be non-empty"
    );
    Ok(api_key.to_string())
}

#[cfg(feature = "venue-predict")]
fn read_legacy_predict_api_key(path: &Path) -> Result<String> {
    let metadata = fs::metadata(path)
        .with_context(|| format!("failed to stat legacy Predict key file {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        anyhow::ensure!(
            metadata.permissions().mode() & 0o077 == 0,
            "legacy Predict key file {} must not be group/world readable (chmod 600)",
            path.display()
        );
    }
    let key = fs::read_to_string(path)
        .with_context(|| format!("failed to read legacy Predict key file {}", path.display()))?;
    let key = key.trim();
    anyhow::ensure!(
        !key.is_empty(),
        "legacy Predict key file {} is empty",
        path.display()
    );
    Ok(key.to_string())
}

pub fn api_key_secret_present(creds: &ApiKeySecret) -> bool {
    creds.api_key.is_some() && creds.api_secret.is_some()
}

#[cfg(test)]
mod tests {
    use std::{fs, sync::Mutex};

    use super::*;

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    fn clear() {
        for k in [
            "BINANCE_API_KEY",
            "BINANCE_API_SECRET",
            "BINANCE_PRIVATE_KEY",
            "DERIBIT_API_KEY",
            "DERIBIT_API_SECRET",
            "BYBIT_API_KEY",
            "BYBIT_API_SECRET",
            "OKX_API_KEY",
            "OKX_API_SECRET",
            "OKX_API_PASSPHRASE",
            "HYPERLIQUID_PRIVATE_KEY",
            "CAPTURE_VENUE_DERIBIT_MAIN_API_KEY",
            "CAPTURE_VENUE_DERIBIT_MAIN_API_SECRET",
            "CAPTURE_VENUE_BINANCE_SPOT_SBE_API_KEY",
            "CAPTURE_VENUE_BINANCE_SPOT_SBE_PRIVATE_KEY",
        ] {
            // Tests serialize environment access with `ENV_LOCK`.
            unsafe { env::remove_var(k) };
        }
    }

    fn set(key: &str, value: &str) {
        // Tests serialize environment access with `ENV_LOCK`.
        unsafe { env::set_var(key, value) };
    }

    #[test]
    fn no_env_is_public() {
        let _g = ENV_LOCK.lock().unwrap();
        clear();
        assert_eq!(binance_credentials("x"), ApiKeySecret::default());
        assert!(!api_key_secret_present(&deribit_credentials(
            "deribit_main"
        )));
    }

    #[test]
    fn only_key_is_public() {
        let _g = ENV_LOCK.lock().unwrap();
        clear();
        set("DERIBIT_API_KEY", "only-key");
        assert_eq!(deribit_credentials("deribit_main"), ApiKeySecret::default());
        clear();
    }

    #[test]
    fn both_key_and_secret_is_authenticated() {
        let _g = ENV_LOCK.lock().unwrap();
        clear();
        set("DERIBIT_API_KEY", "k");
        set("DERIBIT_API_SECRET", "s");
        let c = deribit_credentials("deribit_main");
        assert_eq!(c.api_key.as_deref(), Some("k"));
        assert_eq!(c.api_secret.as_deref(), Some("s"));
        assert!(api_key_secret_present(&c));
        clear();
    }

    #[test]
    fn scoped_overrides_global() {
        let _g = ENV_LOCK.lock().unwrap();
        clear();
        set("DERIBIT_API_KEY", "global-k");
        set("DERIBIT_API_SECRET", "global-s");
        set("CAPTURE_VENUE_DERIBIT_MAIN_API_KEY", "scoped-k");
        set("CAPTURE_VENUE_DERIBIT_MAIN_API_SECRET", "scoped-s");
        let c = deribit_credentials("deribit_main");
        assert_eq!(c.api_key.as_deref(), Some("scoped-k"));
        assert_eq!(c.api_secret.as_deref(), Some("scoped-s"));
        clear();
    }

    #[cfg(feature = "venue-binance")]
    #[test]
    fn binance_spot_sbe_key_only_and_legacy_files() {
        let path = std::env::temp_dir().join(format!(
            "catalog-capture-binance-sbe-credentials-{}.toml",
            std::process::id()
        ));
        fs::write(&path, "api_key = \" test-key \"\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
            assert!(read_binance_spot_sbe_api_key(&path).is_err());
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        }
        assert_eq!(read_binance_spot_sbe_api_key(&path).unwrap(), "test-key");
        fs::write(&path, "api_key = \"test-key\"\nprivate_key = \"unused\"\n").unwrap();
        assert_eq!(read_binance_spot_sbe_api_key(&path).unwrap(), "test-key");
        for invalid in [
            "api_key = \"  \"",
            "private_key = \"unused\"",
            "api_key = \"test-key\"\napi_secret = \"unused\"",
            "api_key = \"test-key",
        ] {
            fs::write(&path, invalid).unwrap();
            let error = format!("{:#}", read_binance_spot_sbe_api_key(&path).unwrap_err());
            assert!(!error.contains("test-key"));
            assert!(!error.contains("unused"));
        }
        fs::remove_file(path).unwrap();
    }

    #[cfg(feature = "venue-binance")]
    #[test]
    fn binance_spot_sbe_env_needs_only_an_api_key() {
        let _g = ENV_LOCK.lock().unwrap();
        clear();
        let read = || binance_spot_sbe_env_api_key("binance_spot_sbe");
        assert!(read().is_err());
        set("BINANCE_API_KEY", "global-key");
        assert_eq!(read().unwrap(), "global-key");
        set("BINANCE_PRIVATE_KEY", "unused");
        set("BINANCE_API_SECRET", "unused");
        set("CAPTURE_VENUE_BINANCE_SPOT_SBE_API_KEY", "scoped-key");
        assert_eq!(read().unwrap(), "scoped-key");
        clear();
    }
}
