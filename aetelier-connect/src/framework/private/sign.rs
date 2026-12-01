use std::fmt;

use base64::Engine;
use ed25519_dalek::pkcs8::DecodePrivateKey;
use ed25519_dalek::{Signer as _, SigningKey};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use zeroize::Zeroizing;

use crate::errors::ExchangeError;

const PEM_HEADER: &str = "-----BEGIN";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyKind {
    Hmac,
    Ed25519,
}

#[derive(Clone, PartialEq, Eq)]
pub struct ApiKey(String);

impl ApiKey {
    pub fn new(value: String) -> Self {
        Self(value)
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ApiKey(..)")
    }
}

pub struct HmacSigner {
    secret: Zeroizing<Vec<u8>>,
}

impl HmacSigner {
    pub fn new(secret: impl Into<Vec<u8>>) -> Self {
        Self {
            secret: Zeroizing::new(secret.into()),
        }
    }

    pub fn sign(&self, payload: &[u8]) -> String {
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.secret)
            .expect("hmac accepts a key of any length");
        mac.update(payload);
        hex(mac.finalize().into_bytes())
    }
}

impl fmt::Debug for HmacSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HmacSigner(..)")
    }
}

pub struct Ed25519Signer {
    key: SigningKey,
}

impl Ed25519Signer {
    pub fn from_seed(seed: &[u8; 32]) -> Self {
        Self {
            key: SigningKey::from_bytes(seed),
        }
    }

    pub fn from_pkcs8_pem(pem: &str) -> Result<Self, ExchangeError> {
        let key = SigningKey::from_pkcs8_pem(pem).map_err(|_| {
            ExchangeError::IoError(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "ed25519 private key: not a PKCS#8 PEM key",
            ))
        })?;
        Ok(Self { key })
    }

    pub fn public_key_bytes(&self) -> [u8; 32] {
        self.key.verifying_key().to_bytes()
    }

    pub fn sign(&self, payload: &[u8]) -> String {
        let signature = self.key.sign(payload);
        base64::engine::general_purpose::STANDARD.encode(signature.to_bytes())
    }
}

impl fmt::Debug for Ed25519Signer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Ed25519Signer(..)")
    }
}

#[derive(Debug)]
pub enum Signer {
    Hmac(HmacSigner),
    Ed25519(Ed25519Signer),
}

impl Signer {
    pub fn kind(&self) -> KeyKind {
        match self {
            Self::Hmac(_) => KeyKind::Hmac,
            Self::Ed25519(_) => KeyKind::Ed25519,
        }
    }

    pub fn sign(&self, payload: &[u8]) -> String {
        match self {
            Self::Hmac(s) => s.sign(payload),
            Self::Ed25519(s) => s.sign(payload),
        }
    }
}

#[derive(Debug)]
pub struct KeyMaterial {
    pub api_key: ApiKey,
    pub signer: Signer,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyEnv {
    pub api_key_env: String,
    pub hmac_secret_env: Option<String>,
    pub ed25519_key_env: Option<String>,
}

impl KeyMaterial {
    pub fn from_env(
        env: &KeyEnv,
        lookup: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, ExchangeError> {
        let api_key = lookup(&env.api_key_env)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| missing(&env.api_key_env))?;
        let signer = match (&env.hmac_secret_env, &env.ed25519_key_env) {
            (Some(_), Some(_)) | (None, None) => {
                return Err(ExchangeError::IoError(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "key material: name exactly one of the hmac secret variable and the ed25519 key variable",
                )));
            }
            (Some(secret_env), None) => {
                let secret = lookup(secret_env)
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| missing(secret_env))?;
                Signer::Hmac(HmacSigner::new(secret.into_bytes()))
            }
            (None, Some(key_env)) => {
                let value = lookup(key_env)
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| missing(key_env))?;
                let pem = if value.trim_start().starts_with(PEM_HEADER) {
                    Zeroizing::new(value)
                } else {
                    Zeroizing::new(std::fs::read_to_string(value.trim()).map_err(|_| {
                        ExchangeError::IoError(std::io::Error::new(
                            std::io::ErrorKind::NotFound,
                            format!("key material: the file named by {key_env} is unreadable"),
                        ))
                    })?)
                };
                Signer::Ed25519(Ed25519Signer::from_pkcs8_pem(&pem)?)
            }
        };
        Ok(Self {
            api_key: ApiKey::new(api_key),
            signer,
        })
    }
}

fn missing(name: &str) -> ExchangeError {
    ExchangeError::IoError(std::io::Error::new(
        std::io::ErrorKind::NotFound,
        format!("key material: environment variable {name} is missing or empty"),
    ))
}

pub fn canonical_ws_payload(
    params: &serde_json::Map<String, serde_json::Value>,
) -> String {
    let mut keys: Vec<&String> = params
        .keys()
        .filter(|k| k.as_str() != "signature")
        .collect();
    keys.sort();
    keys.iter()
        .map(|k| {
            let value = params.get(k.as_str()).map(scalar_text).unwrap_or_default();
            format!("{k}={value}")
        })
        .collect::<Vec<_>>()
        .join("&")
}

pub fn rest_payload(query: &str, body: &str) -> String {
    format!("{query}{body}")
}

fn scalar_text(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::Bool(b) => b.to_string(),
        other => canonical_json(other),
    }
}

pub fn canonical_json(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::Object(map) => {
            let mut entries: Vec<(&String, &serde_json::Value)> = map.iter().collect();
            entries.sort_by(|a, b| a.0.cmp(b.0));
            let body: Vec<String> = entries
                .into_iter()
                .map(|(key, item)| {
                    format!(
                        "{}:{}",
                        serde_json::Value::String(key.clone()),
                        canonical_json(item)
                    )
                })
                .collect();
            format!("{{{}}}", body.join(","))
        }
        serde_json::Value::Array(items) => {
            let body: Vec<String> = items.iter().map(canonical_json).collect();
            format!("[{}]", body.join(","))
        }
        other => other.to_string(),
    }
}

fn hex(bytes: impl AsRef<[u8]>) -> String {
    bytes.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE_SECRET: &str =
        "NhqPtmdSJYdKjVHjA7PZj4Mge3R5YNiP1e3UZjInClVN65XAbvqqM6A7H5fATj0j";
    const RFC8032_SEED: [u8; 32] = [
        0x9d, 0x61, 0xb1, 0x9d, 0xef, 0xfd, 0x5a, 0x60, 0xba, 0x84, 0x4a, 0xf4, 0x92,
        0xec, 0x2c, 0xc4, 0x44, 0x49, 0xc5, 0x69, 0x7b, 0x32, 0x69, 0x19, 0x70, 0x3b,
        0xac, 0x03, 0x1c, 0xae, 0x7f, 0x60,
    ];
    const RFC8032_PUBLIC: &str =
        "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a";
    const RFC8032_SIGNATURE: &str = "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b";

    #[test]
    fn hmac_sha256_reproduces_the_reference_vector() {
        let signer = HmacSigner::new(b"key".to_vec());
        assert_eq!(
            signer.sign(b"The quick brown fox jumps over the lazy dog"),
            "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"
        );
    }

    #[test]
    fn hmac_reproduces_the_venue_rest_example() {
        let signer = HmacSigner::new(EXAMPLE_SECRET.as_bytes().to_vec());
        let payload = rest_payload(
            "symbol=LTCBTC&side=BUY&type=LIMIT&timeInForce=GTC&quantity=1&price=0.1&recvWindow=5000&timestamp=1499827319559",
            "",
        );
        assert_eq!(
            signer.sign(payload.as_bytes()),
            "c8db56825ae71d6d79447849e617115f4a920fa2acdcab2b053c4b2838bd6b71"
        );
    }

    #[test]
    fn the_ws_payload_sorts_params_and_drops_the_signature_slot() {
        let params = serde_json::json!({
            "symbol": "BTCUSDT",
            "side": "SELL",
            "type": "LIMIT",
            "timeInForce": "GTC",
            "quantity": "0.01000000",
            "price": "52000.00",
            "recvWindow": 100,
            "timestamp": 1645423376532u64,
            "apiKey": "YOUR_API_KEY",
            "signature": "------ FILL ME ------"
        });
        let payload = canonical_ws_payload(params.as_object().unwrap());
        assert_eq!(
            payload,
            "apiKey=YOUR_API_KEY&price=52000.00&quantity=0.01000000&recvWindow=100&side=SELL&symbol=BTCUSDT&timeInForce=GTC&timestamp=1645423376532&type=LIMIT"
        );
    }

    #[test]
    fn non_ascii_ws_values_are_signed_verbatim() {
        let params = serde_json::json!({
            "symbol": "１２３４５６",
            "side": "BUY",
            "recvWindow": 5000
        });
        assert_eq!(
            canonical_ws_payload(params.as_object().unwrap()),
            "recvWindow=5000&side=BUY&symbol=１２３４５６"
        );
    }

    #[test]
    fn ed25519_reproduces_the_rfc_8032_vector() {
        let signer = Ed25519Signer::from_seed(&RFC8032_SEED);
        assert_eq!(hex(signer.public_key_bytes()), RFC8032_PUBLIC);
        let signature = base64::engine::general_purpose::STANDARD
            .decode(signer.sign(b""))
            .unwrap();
        assert_eq!(hex(signature), RFC8032_SIGNATURE);
    }

    fn rfc_seed_pem() -> String {
        let mut der = vec![
            0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04,
            0x22, 0x04, 0x20,
        ];
        der.extend_from_slice(&RFC8032_SEED);
        let body = base64::engine::general_purpose::STANDARD.encode(der);
        format!("-----BEGIN PRIVATE KEY-----\n{body}\n-----END PRIVATE KEY-----\n")
    }

    #[test]
    fn a_pkcs8_pem_key_loads_and_matches_its_seed() {
        let signer = Ed25519Signer::from_pkcs8_pem(&rfc_seed_pem()).unwrap();
        assert_eq!(hex(signer.public_key_bytes()), RFC8032_PUBLIC);
        assert!(Ed25519Signer::from_pkcs8_pem("not a key").is_err());
    }

    #[test]
    fn key_material_comes_from_named_variables_only() {
        let env = KeyEnv {
            api_key_env: "T_API".into(),
            hmac_secret_env: Some("T_SECRET".into()),
            ed25519_key_env: None,
        };
        let lookup = |name: &str| match name {
            "T_API" => Some("public-id".to_string()),
            "T_SECRET" => Some(EXAMPLE_SECRET.to_string()),
            _ => None,
        };
        let material = KeyMaterial::from_env(&env, lookup).unwrap();
        assert_eq!(material.api_key.expose(), "public-id");
        assert_eq!(material.signer.kind(), KeyKind::Hmac);
        let shown = format!("{material:?}");
        assert!(!shown.contains(EXAMPLE_SECRET) && !shown.contains("public-id"));

        let missing = KeyMaterial::from_env(&env, |_| None)
            .unwrap_err()
            .to_string();
        assert!(missing.contains("T_API") && !missing.contains(EXAMPLE_SECRET));
    }

    #[test]
    fn an_ed25519_variable_takes_pem_text_or_a_path() {
        let pem = rfc_seed_pem();
        let env = KeyEnv {
            api_key_env: "T_API".into(),
            hmac_secret_env: None,
            ed25519_key_env: Some("T_PEM".into()),
        };
        let inline = KeyMaterial::from_env(&env, |name| match name {
            "T_API" => Some("public-id".to_string()),
            "T_PEM" => Some(pem.clone()),
            _ => None,
        })
        .unwrap();
        assert_eq!(inline.signer.kind(), KeyKind::Ed25519);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("key.pem");
        std::fs::write(&path, &pem).unwrap();
        let from_file = KeyMaterial::from_env(&env, |name| match name {
            "T_API" => Some("public-id".to_string()),
            "T_PEM" => Some(path.to_string_lossy().into_owned()),
            _ => None,
        })
        .unwrap();
        assert_eq!(from_file.signer.kind(), KeyKind::Ed25519);

        let both = KeyEnv {
            hmac_secret_env: Some("T_SECRET".into()),
            ..env.clone()
        };
        assert!(KeyMaterial::from_env(&both, |_| Some("x".into())).is_err());
    }

    #[test]
    fn a_nested_value_is_signed_with_sorted_keys_and_no_whitespace() {
        let filter = serde_json::json!({
            "s": ["BTCUSDT", "ETHUSDT"],
            "e": ["executionReport"],
            "nested": {"b": 1, "a": {"z": true, "y": null}}
        });
        assert_eq!(
            canonical_json(&filter),
            r#"{"e":["executionReport"],"nested":{"a":{"y":null,"z":true},"b":1},"s":["BTCUSDT","ETHUSDT"]}"#
        );
        let mut params = serde_json::Map::new();
        params.insert("timestamp".into(), serde_json::json!(1770736694138u64));
        params.insert("apiKey".into(), serde_json::json!("k"));
        params.insert(
            "filter".into(),
            serde_json::json!({"x": ["TRADE"], "e": ["executionReport"]}),
        );
        assert_eq!(
            canonical_ws_payload(&params),
            r#"apiKey=k&filter={"e":["executionReport"],"x":["TRADE"]}&timestamp=1770736694138"#
        );
    }
}
