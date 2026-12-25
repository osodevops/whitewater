//! Envelope key management (KMS / KEK) for encrypted Feeds.
//!
//! When a `KeyWrapProvider` is configured, Control Plane catalog state and
//! Raft logs NEVER hold plaintext Feed DEKs (`dek_hex` stays empty); only
//! AEAD-wrapped `WrappedDek` envelopes (`kek_id` + `ciphertext_b64`) are
//! replicated. Supports multi-KEK local keyrings (zero-downtime KEK rotation)
//! and pluggable remote HTTP KMS / Vault Transit endpoints.

use std::{
    collections::{BTreeMap, HashMap},
    path::Path,
    sync::RwLock,
    time::Duration,
};

use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use chacha20poly1305::{
    aead::{Aead, KeyInit, Payload},
    ChaCha20Poly1305, Nonce,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

const MAX_KEYRING_FILE_BYTES: u64 = 64 * 1024;
const MAX_UNWRAP_CACHE_ENTRIES: usize = 4_096;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct WrappedDek {
    pub kek_id: String,
    pub ciphertext_b64: String,
}

#[derive(Debug, Error)]
pub enum KmsError {
    #[error("invalid KMS configuration: {0}")]
    InvalidConfig(String),
    #[error("unknown KEK id {0:?}")]
    UnknownKek(String),
    #[error("DEK wrap failed: {0}")]
    WrapFailed(String),
    #[error("DEK unwrap failed: {0}")]
    UnwrapFailed(String),
    #[error("KMS I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("KMS HTTP error: {0}")]
    Http(#[from] reqwest::Error),
}

#[async_trait]
pub trait KeyWrapProvider: Send + Sync {
    fn active_kek_id(&self) -> &str;
    async fn generate_and_wrap_dek(
        &self,
        feed_id: Uuid,
        request_id: Uuid,
    ) -> Result<WrappedDek, KmsError>;
    async fn wrap_dek(
        &self,
        feed_id: Uuid,
        dek: &[u8; 32],
        request_id: Uuid,
    ) -> Result<WrappedDek, KmsError>;
    async fn unwrap_dek(&self, feed_id: Uuid, wrapped: &WrappedDek) -> Result<[u8; 32], KmsError>;
    fn evict_cached(&self, _feed_id: Uuid) {}
}

pub struct LocalKeyringProvider {
    active_kek_id: String,
    keys: BTreeMap<String, [u8; 32]>,
}

impl Drop for LocalKeyringProvider {
    fn drop(&mut self) {
        for key in self.keys.values_mut() {
            for byte in key.iter_mut() {
                unsafe { std::ptr::write_volatile(byte, 0) };
            }
        }
    }
}

impl LocalKeyringProvider {
    pub fn from_entries(entries: Vec<(String, [u8; 32])>) -> Result<Self, KmsError> {
        if entries.is_empty() {
            return Err(KmsError::InvalidConfig(
                "KMS keyring requires at least one KEK".to_owned(),
            ));
        }
        let mut active_kek_id = None;
        let mut keys = BTreeMap::new();
        for (id, bytes) in entries {
            let id = id.trim().to_owned();
            if id.is_empty() || id.len() > 128 || id.chars().any(char::is_whitespace) {
                return Err(KmsError::InvalidConfig(format!("invalid KEK id {id:?}")));
            }
            if bytes.iter().all(|b| *b == 0) {
                return Err(KmsError::InvalidConfig(format!(
                    "KEK {id:?} must not be all zeroes"
                )));
            }
            if active_kek_id.is_none() {
                active_kek_id = Some(id.clone());
            }
            if keys.insert(id.clone(), bytes).is_some() {
                return Err(KmsError::InvalidConfig(format!(
                    "duplicate KEK id {id:?} in keyring"
                )));
            }
        }
        Ok(Self {
            active_kek_id: active_kek_id.expect("entries non-empty"),
            keys,
        })
    }

    pub fn parse_keyring_spec(spec: &str) -> Result<Self, KmsError> {
        let mut entries = Vec::new();
        for line in spec.lines() {
            let line = line.split('#').next().unwrap_or("").trim();
            if line.is_empty() {
                continue;
            }
            for item in line.split(',') {
                let item = item.trim();
                if item.is_empty() {
                    continue;
                }
                let (id, hex) = item.split_once(':').ok_or_else(|| {
                    KmsError::InvalidConfig(format!(
                        "expected `kek_id:<64-hex>` entry, got {item:?}"
                    ))
                })?;
                let bytes = decode_hex_32(hex.trim()).ok_or_else(|| {
                    KmsError::InvalidConfig(format!(
                        "KEK {:?} must be exactly 64 hex characters (32 bytes)",
                        id.trim()
                    ))
                })?;
                entries.push((id.trim().to_owned(), bytes));
            }
        }
        Self::from_entries(entries)
    }

    pub fn from_file(path: &Path) -> Result<Self, KmsError> {
        let meta = std::fs::metadata(path)?;
        if meta.len() > MAX_KEYRING_FILE_BYTES {
            return Err(KmsError::InvalidConfig(format!(
                "KMS keyring file exceeds {MAX_KEYRING_FILE_BYTES} bytes"
            )));
        }
        let raw = std::fs::read_to_string(path)?;
        Self::parse_keyring_spec(&raw)
    }

    fn aad(feed_id: Uuid, kek_id: &str) -> Vec<u8> {
        let mut out = Vec::with_capacity(22 + 16 + kek_id.len());
        out.extend_from_slice(b"whitewater-dek-wrap-v1");
        out.extend_from_slice(feed_id.as_bytes());
        out.extend_from_slice(kek_id.as_bytes());
        out
    }

    fn wrap_sync(
        &self,
        feed_id: Uuid,
        dek: &[u8; 32],
        request_id: Uuid,
    ) -> Result<WrappedDek, KmsError> {
        let kek = self
            .keys
            .get(&self.active_kek_id)
            .ok_or_else(|| KmsError::UnknownKek(self.active_kek_id.clone()))?;
        let mut nonce_hasher = blake3::Hasher::new_keyed(kek);
        nonce_hasher.update(b"whitewater-dek-wrap-nonce-v1");
        nonce_hasher.update(request_id.as_bytes());
        nonce_hasher.update(feed_id.as_bytes());
        nonce_hasher.update(self.active_kek_id.as_bytes());
        let nonce_digest = nonce_hasher.finalize();
        let nonce_bytes = &nonce_digest.as_bytes()[..12];
        let cipher = ChaCha20Poly1305::new(kek.into());
        let aad = Self::aad(feed_id, &self.active_kek_id);
        let ciphertext = cipher
            .encrypt(
                Nonce::from_slice(nonce_bytes),
                Payload {
                    msg: dek.as_slice(),
                    aad: &aad,
                },
            )
            .map_err(|e| KmsError::WrapFailed(e.to_string()))?;
        let mut combined = Vec::with_capacity(12 + ciphertext.len());
        combined.extend_from_slice(nonce_bytes);
        combined.extend_from_slice(&ciphertext);
        Ok(WrappedDek {
            kek_id: self.active_kek_id.clone(),
            ciphertext_b64: STANDARD.encode(combined),
        })
    }

    fn unwrap_sync(&self, feed_id: Uuid, wrapped: &WrappedDek) -> Result<[u8; 32], KmsError> {
        let kek = self
            .keys
            .get(&wrapped.kek_id)
            .ok_or_else(|| KmsError::UnknownKek(wrapped.kek_id.clone()))?;
        let combined = STANDARD
            .decode(wrapped.ciphertext_b64.as_bytes())
            .map_err(|e| KmsError::UnwrapFailed(format!("invalid base64: {e}")))?;
        if combined.len() != 12 + 32 + 16 {
            return Err(KmsError::UnwrapFailed(format!(
                "unexpected wrapped DEK length {}",
                combined.len()
            )));
        }
        let cipher = ChaCha20Poly1305::new(kek.into());
        let aad = Self::aad(feed_id, &wrapped.kek_id);
        let plaintext = cipher
            .decrypt(
                Nonce::from_slice(&combined[..12]),
                Payload {
                    msg: &combined[12..],
                    aad: &aad,
                },
            )
            .map_err(|_| KmsError::UnwrapFailed("AEAD authentication failed".to_owned()))?;
        let mut dek = [0_u8; 32];
        dek.copy_from_slice(&plaintext);
        Ok(dek)
    }
}

#[async_trait]
impl KeyWrapProvider for LocalKeyringProvider {
    fn active_kek_id(&self) -> &str {
        &self.active_kek_id
    }

    async fn generate_and_wrap_dek(
        &self,
        feed_id: Uuid,
        request_id: Uuid,
    ) -> Result<WrappedDek, KmsError> {
        let kek = self
            .keys
            .get(&self.active_kek_id)
            .ok_or_else(|| KmsError::UnknownKek(self.active_kek_id.clone()))?;
        let mut hasher = blake3::Hasher::new_keyed(kek);
        hasher.update(b"whitewater-feed-dek-v2");
        hasher.update(request_id.as_bytes());
        hasher.update(feed_id.as_bytes());
        let dek: [u8; 32] = *hasher.finalize().as_bytes();
        self.wrap_sync(feed_id, &dek, request_id)
    }

    async fn wrap_dek(
        &self,
        feed_id: Uuid,
        dek: &[u8; 32],
        request_id: Uuid,
    ) -> Result<WrappedDek, KmsError> {
        self.wrap_sync(feed_id, dek, request_id)
    }

    async fn unwrap_dek(&self, feed_id: Uuid, wrapped: &WrappedDek) -> Result<[u8; 32], KmsError> {
        self.unwrap_sync(feed_id, wrapped)
    }
}

#[derive(Serialize)]
struct HttpWrapRequest<'a> {
    kek_id: &'a str,
    feed_id: Uuid,
    plaintext_b64: String,
}

#[derive(Deserialize)]
struct HttpWrapResponse {
    kek_id: Option<String>,
    ciphertext_b64: String,
}

#[derive(Serialize)]
struct HttpUnwrapRequest<'a> {
    kek_id: &'a str,
    feed_id: Uuid,
    ciphertext_b64: &'a str,
}

#[derive(Deserialize)]
struct HttpUnwrapResponse {
    plaintext_b64: String,
}

pub struct HttpKmsProvider {
    endpoint: String,
    active_kek_id: String,
    bearer_token: Option<String>,
    http: reqwest::Client,
    cache: RwLock<HashMap<(Uuid, String, String), [u8; 32]>>,
}

impl HttpKmsProvider {
    pub fn new(
        endpoint: impl Into<String>,
        active_kek_id: impl Into<String>,
        bearer_token: Option<String>,
        ca_pem: Option<&[u8]>,
    ) -> Result<Self, KmsError> {
        let endpoint = endpoint.into().trim().trim_end_matches('/').to_owned();
        let active_kek_id = active_kek_id.into().trim().to_owned();
        if endpoint.is_empty() || active_kek_id.is_empty() {
            return Err(KmsError::InvalidConfig(
                "HTTP KMS requires non-empty endpoint and active_kek_id".to_owned(),
            ));
        }
        let mut builder = reqwest::Client::builder().timeout(Duration::from_secs(10));
        if let Some(pem) = ca_pem {
            let cert = reqwest::Certificate::from_pem(pem)
                .map_err(|e| KmsError::InvalidConfig(format!("invalid KMS CA PEM: {e}")))?;
            builder = builder.add_root_certificate(cert);
        }
        let http = builder.build()?;
        Ok(Self {
            endpoint,
            active_kek_id,
            bearer_token: bearer_token.filter(|t| !t.trim().is_empty()),
            http,
            cache: RwLock::new(HashMap::new()),
        })
    }
}

#[async_trait]
impl KeyWrapProvider for HttpKmsProvider {
    fn active_kek_id(&self) -> &str {
        &self.active_kek_id
    }

    async fn generate_and_wrap_dek(
        &self,
        feed_id: Uuid,
        request_id: Uuid,
    ) -> Result<WrappedDek, KmsError> {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"whitewater-http-kms-dek-v1");
        hasher.update(Uuid::new_v4().as_bytes());
        hasher.update(Uuid::new_v4().as_bytes());
        hasher.update(request_id.as_bytes());
        hasher.update(feed_id.as_bytes());
        let dek: [u8; 32] = *hasher.finalize().as_bytes();
        self.wrap_dek(feed_id, &dek, request_id).await
    }

    async fn wrap_dek(
        &self,
        feed_id: Uuid,
        dek: &[u8; 32],
        _request_id: Uuid,
    ) -> Result<WrappedDek, KmsError> {
        let mut req = self
            .http
            .post(format!("{}/wrap", self.endpoint))
            .json(&HttpWrapRequest {
                kek_id: &self.active_kek_id,
                feed_id,
                plaintext_b64: STANDARD.encode(dek),
            });
        if let Some(token) = &self.bearer_token {
            req = req.bearer_auth(token);
        }
        let resp = req.send().await?;
        if !resp.status().is_success() {
            return Err(KmsError::WrapFailed(format!(
                "KMS /wrap returned HTTP {}",
                resp.status()
            )));
        }
        let body: HttpWrapResponse = resp.json().await?;
        let wrapped = WrappedDek {
            kek_id: body.kek_id.unwrap_or_else(|| self.active_kek_id.clone()),
            ciphertext_b64: body.ciphertext_b64,
        };
        if let Ok(mut cache) = self.cache.write() {
            if cache.len() >= MAX_UNWRAP_CACHE_ENTRIES {
                cache.clear();
            }
            cache.insert(
                (
                    feed_id,
                    wrapped.kek_id.clone(),
                    wrapped.ciphertext_b64.clone(),
                ),
                *dek,
            );
        }
        Ok(wrapped)
    }

    async fn unwrap_dek(&self, feed_id: Uuid, wrapped: &WrappedDek) -> Result<[u8; 32], KmsError> {
        let cache_key = (
            feed_id,
            wrapped.kek_id.clone(),
            wrapped.ciphertext_b64.clone(),
        );
        if let Ok(cache) = self.cache.read() {
            if let Some(dek) = cache.get(&cache_key) {
                return Ok(*dek);
            }
        }
        let mut req =
            self.http
                .post(format!("{}/unwrap", self.endpoint))
                .json(&HttpUnwrapRequest {
                    kek_id: &wrapped.kek_id,
                    feed_id,
                    ciphertext_b64: &wrapped.ciphertext_b64,
                });
        if let Some(token) = &self.bearer_token {
            req = req.bearer_auth(token);
        }
        let resp = req.send().await?;
        if !resp.status().is_success() {
            return Err(KmsError::UnwrapFailed(format!(
                "KMS /unwrap returned HTTP {}",
                resp.status()
            )));
        }
        let body: HttpUnwrapResponse = resp.json().await?;
        let raw = STANDARD
            .decode(body.plaintext_b64.as_bytes())
            .map_err(|e| KmsError::UnwrapFailed(format!("invalid plaintext_b64: {e}")))?;
        if raw.len() != 32 {
            return Err(KmsError::UnwrapFailed(format!(
                "expected 32-byte DEK, got {} bytes",
                raw.len()
            )));
        }
        let mut dek = [0_u8; 32];
        dek.copy_from_slice(&raw);
        if let Ok(mut cache) = self.cache.write() {
            if cache.len() >= MAX_UNWRAP_CACHE_ENTRIES {
                cache.clear();
            }
            cache.insert(cache_key, dek);
        }
        Ok(dek)
    }

    fn evict_cached(&self, feed_id: Uuid) {
        if let Ok(mut cache) = self.cache.write() {
            cache.retain(|(cached_feed, _, _), _| *cached_feed != feed_id);
        }
    }
}

pub fn decode_hex_32(hex: &str) -> Option<[u8; 32]> {
    if hex.len() != 64 {
        return None;
    }
    let mut out = [0_u8; 32];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(hex.get(i * 2..i * 2 + 2)?, 16).ok()?;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn local_keyring_wraps_unwraps_binds_aad_and_rotates_keks() {
        let kek1 = "11".repeat(32);
        let kek2 = "22".repeat(32);
        let v1 = LocalKeyringProvider::parse_keyring_spec(&format!("kek-v1:{kek1}")).unwrap();
        let feed_id = Uuid::new_v4();
        let other_feed = Uuid::new_v4();
        let req_id = Uuid::new_v4();

        let wrapped_v1 = v1.generate_and_wrap_dek(feed_id, req_id).await.unwrap();
        assert_eq!(wrapped_v1.kek_id, "kek-v1");
        let dek = v1.unwrap_dek(feed_id, &wrapped_v1).await.unwrap();
        assert!(v1.unwrap_dek(other_feed, &wrapped_v1).await.is_err());
        let mut tampered = wrapped_v1.clone();
        let mut raw = STANDARD.decode(&tampered.ciphertext_b64).unwrap();
        raw[20] ^= 0xff;
        tampered.ciphertext_b64 = STANDARD.encode(raw);
        assert!(v1.unwrap_dek(feed_id, &tampered).await.is_err());

        let v2_both =
            LocalKeyringProvider::parse_keyring_spec(&format!("kek-v2:{kek2},kek-v1:{kek1}"))
                .unwrap();
        let unwrapped_old = v2_both.unwrap_dek(feed_id, &wrapped_v1).await.unwrap();
        assert_eq!(unwrapped_old, dek);
        let wrapped_v2 = v2_both
            .wrap_dek(feed_id, &unwrapped_old, Uuid::new_v4())
            .await
            .unwrap();
        assert_eq!(wrapped_v2.kek_id, "kek-v2");

        let v2_only = LocalKeyringProvider::parse_keyring_spec(&format!("kek-v2:{kek2}")).unwrap();
        assert_eq!(v2_only.unwrap_dek(feed_id, &wrapped_v2).await.unwrap(), dek);
        assert!(matches!(
            v2_only.unwrap_dek(feed_id, &wrapped_v1).await,
            Err(KmsError::UnknownKek(_))
        ));
    }

    #[tokio::test]
    async fn http_kms_provider_wraps_unwraps_caches_and_evicts() {
        use axum::{routing::post, Json, Router};
        use std::sync::Arc;

        let backing = Arc::new(
            LocalKeyringProvider::parse_keyring_spec(&format!("remote-v1:{}", "ab".repeat(32)))
                .unwrap(),
        );
        let b1 = backing.clone();
        let b2 = backing.clone();
        let app = Router::new()
            .route(
                "/wrap",
                post(move |Json(req): Json<serde_json::Value>| {
                    let b = b1.clone();
                    async move {
                        let feed_id: Uuid = serde_json::from_value(req["feed_id"].clone()).unwrap();
                        let raw = STANDARD
                            .decode(req["plaintext_b64"].as_str().unwrap())
                            .unwrap();
                        let mut dek = [0_u8; 32];
                        dek.copy_from_slice(&raw);
                        let wrapped = b.wrap_dek(feed_id, &dek, Uuid::new_v4()).await.unwrap();
                        Json(serde_json::json!({
                            "kek_id": wrapped.kek_id,
                            "ciphertext_b64": wrapped.ciphertext_b64,
                        }))
                    }
                }),
            )
            .route(
                "/unwrap",
                post(move |Json(req): Json<serde_json::Value>| {
                    let b = b2.clone();
                    async move {
                        let feed_id: Uuid = serde_json::from_value(req["feed_id"].clone()).unwrap();
                        let wrapped = WrappedDek {
                            kek_id: req["kek_id"].as_str().unwrap().to_owned(),
                            ciphertext_b64: req["ciphertext_b64"].as_str().unwrap().to_owned(),
                        };
                        let dek = b.unwrap_dek(feed_id, &wrapped).await.unwrap();
                        Json(serde_json::json!({ "plaintext_b64": STANDARD.encode(dek) }))
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let provider = HttpKmsProvider::new(
            format!("http://127.0.0.1:{}", addr.port()),
            "remote-v1",
            None,
            None,
        )
        .unwrap();
        let feed_id = Uuid::new_v4();
        let wrapped = provider
            .generate_and_wrap_dek(feed_id, Uuid::new_v4())
            .await
            .unwrap();
        let dek1 = provider.unwrap_dek(feed_id, &wrapped).await.unwrap();
        provider.evict_cached(feed_id);
        let dek2 = provider.unwrap_dek(feed_id, &wrapped).await.unwrap();
        assert_eq!(dek1, dek2);
        handle.abort();
    }
}
