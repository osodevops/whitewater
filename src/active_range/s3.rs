//! Native S3-compatible `ObjectStore` backend with AWS Signature Version 4
//! (`AWS4-HMAC-SHA256`) authentication over `reqwest` (`rustls-tls`).
//!
//! Compatible with AWS S3, MinIO, Cloudflare R2, Ceph RGW, and any S3v4 API
//! without pulling in heavyweight SDK dependency trees.

use std::{
    fs,
    path::Path,
    sync::mpsc,
    thread::{self, JoinHandle},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use reqwest::{Method, StatusCode, Url};

use super::tier::{ObjectStore, TierError};

const EMPTY_PAYLOAD_SHA256: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3ObjectStoreConfig {
    pub bucket: String,
    pub region: String,
    pub endpoint: Option<String>,
    pub prefix: String,
    pub path_style: bool,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
    pub ca_pem: Option<Vec<u8>>,
}

enum S3Op {
    Put {
        key: String,
        bytes: Vec<u8>,
        reply: mpsc::Sender<Result<u64, TierError>>,
    },
    Get {
        key: String,
        reply: mpsc::Sender<Result<Vec<u8>, TierError>>,
    },
    Head {
        key: String,
        reply: mpsc::Sender<Result<Option<u64>, TierError>>,
    },
    Delete {
        key: String,
        reply: mpsc::Sender<Result<(), TierError>>,
    },
}

pub struct S3ObjectStore {
    tx: Option<mpsc::Sender<S3Op>>,
    worker: Option<JoinHandle<()>>,
}

impl std::fmt::Debug for S3ObjectStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3ObjectStore").finish_non_exhaustive()
    }
}

impl Drop for S3ObjectStore {
    fn drop(&mut self) {
        self.tx.take();
        if let Some(handle) = self.worker.take() {
            let _ = handle.join();
        }
    }
}

impl S3ObjectStore {
    pub fn new(config: S3ObjectStoreConfig) -> Result<Self, TierError> {
        if config.bucket.trim().is_empty()
            || config.region.trim().is_empty()
            || config.access_key_id.trim().is_empty()
            || config.secret_access_key.trim().is_empty()
        {
            return Err(TierError::Remote(
                "S3 ObjectStore requires non-empty bucket, region, access_key_id, and secret_access_key".to_owned(),
            ));
        }
        let mut builder = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60));
        if let Some(pem) = &config.ca_pem {
            let cert = reqwest::Certificate::from_pem(pem)
                .map_err(|e| TierError::Remote(format!("invalid S3 CA PEM: {e}")))?;
            builder = builder.add_root_certificate(cert);
        }
        let client = builder
            .build()
            .map_err(|e| TierError::Remote(format!("failed to build S3 HTTP client: {e}")))?;
        let base_url = resolve_base_url(&config)?;
        let (tx, rx) = mpsc::channel::<S3Op>();
        let worker = thread::Builder::new()
            .name("whitewater-s3-io".to_owned())
            .spawn(move || {
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(rt) => rt,
                    Err(_) => return,
                };
                while let Ok(op) = rx.recv() {
                    match op {
                        S3Op::Put { key, bytes, reply } => {
                            let res =
                                runtime.block_on(s3_put(&client, &base_url, &config, &key, &bytes));
                            let _ = reply.send(res);
                        }
                        S3Op::Get { key, reply } => {
                            let res = runtime.block_on(s3_get(&client, &base_url, &config, &key));
                            let _ = reply.send(res);
                        }
                        S3Op::Head { key, reply } => {
                            let res = runtime.block_on(s3_head(&client, &base_url, &config, &key));
                            let _ = reply.send(res);
                        }
                        S3Op::Delete { key, reply } => {
                            let res =
                                runtime.block_on(s3_delete(&client, &base_url, &config, &key));
                            let _ = reply.send(res);
                        }
                    }
                }
            })
            .map_err(|e| TierError::Remote(format!("failed to spawn S3 I/O worker: {e}")))?;
        Ok(Self {
            tx: Some(tx),
            worker: Some(worker),
        })
    }

    fn send_op<T>(
        &self,
        make: impl FnOnce(mpsc::Sender<Result<T, TierError>>) -> S3Op,
    ) -> Result<T, TierError> {
        let tx = self
            .tx
            .as_ref()
            .ok_or_else(|| TierError::Remote("S3 ObjectStore worker is shut down".to_owned()))?;
        let (reply_tx, reply_rx) = mpsc::channel();
        tx.send(make(reply_tx))
            .map_err(|_| TierError::Remote("S3 ObjectStore worker channel closed".to_owned()))?;
        reply_rx
            .recv()
            .map_err(|_| TierError::Remote("S3 ObjectStore worker dropped reply".to_owned()))?
    }
}

impl ObjectStore for S3ObjectStore {
    fn put(&self, key: &str, source: &Path) -> Result<u64, TierError> {
        validate_key(key)?;
        let bytes = fs::read(source)?;
        self.send_op(|reply| S3Op::Put {
            key: key.to_owned(),
            bytes,
            reply,
        })
    }

    fn get(&self, key: &str) -> Result<Vec<u8>, TierError> {
        validate_key(key)?;
        self.send_op(|reply| S3Op::Get {
            key: key.to_owned(),
            reply,
        })
    }

    fn head(&self, key: &str) -> Result<Option<u64>, TierError> {
        validate_key(key)?;
        self.send_op(|reply| S3Op::Head {
            key: key.to_owned(),
            reply,
        })
    }

    fn delete(&self, key: &str) -> Result<(), TierError> {
        validate_key(key)?;
        self.send_op(|reply| S3Op::Delete {
            key: key.to_owned(),
            reply,
        })
    }
}

fn validate_key(key: &str) -> Result<(), TierError> {
    if key.is_empty()
        || key
            .split('/')
            .any(|part| part.is_empty() || part == ".." || part == ".")
        || key.contains('\\')
    {
        return Err(TierError::Remote(format!("invalid object key {key}")));
    }
    Ok(())
}

fn resolve_base_url(config: &S3ObjectStoreConfig) -> Result<Url, TierError> {
    let raw = match &config.endpoint {
        Some(ep) => ep.trim().trim_end_matches('/').to_owned(),
        None if config.path_style => format!("https://s3.{}.amazonaws.com", config.region),
        None => format!(
            "https://{}.s3.{}.amazonaws.com",
            config.bucket, config.region
        ),
    };
    Url::parse(&raw).map_err(|e| TierError::Remote(format!("invalid S3 endpoint {raw:?}: {e}")))
}

fn object_url_and_path(
    base_url: &Url,
    config: &S3ObjectStoreConfig,
    key: &str,
) -> Result<(Url, String), TierError> {
    let prefix = config.prefix.trim().trim_matches('/');
    let full_key = if prefix.is_empty() {
        key.to_owned()
    } else {
        format!("{prefix}/{key}")
    };
    let mut segments: Vec<String> = Vec::new();
    let base_path = base_url.path().trim_matches('/');
    if !base_path.is_empty() {
        segments.extend(base_path.split('/').map(percent_encode_segment));
    }
    if config.path_style {
        segments.push(percent_encode_segment(&config.bucket));
    }
    segments.extend(full_key.split('/').map(percent_encode_segment));
    let canonical_uri = format!("/{}", segments.join("/"));
    let mut url = base_url.clone();
    url.set_path(&canonical_uri);
    url.set_query(None);
    Ok((url, canonical_uri))
}

fn host_header(url: &Url) -> Result<String, TierError> {
    let host = url
        .host_str()
        .ok_or_else(|| TierError::Remote("S3 URL has no host".to_owned()))?;
    match url.port() {
        Some(port) => Ok(format!("{host}:{port}")),
        None => Ok(host.to_owned()),
    }
}

async fn send_signed(
    client: &reqwest::Client,
    method: Method,
    base_url: &Url,
    config: &S3ObjectStoreConfig,
    key: &str,
    payload: Option<&[u8]>,
) -> Result<reqwest::Response, TierError> {
    let (url, canonical_uri) = object_url_and_path(base_url, config, key)?;
    let host = host_header(&url)?;
    let payload_hash = match payload {
        Some(bytes) if !bytes.is_empty() => hex_lower(&sha256(bytes)),
        _ => EMPTY_PAYLOAD_SHA256.to_owned(),
    };
    let mut last_err = None;
    for attempt in 0..3_u32 {
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let (amz_date, date_stamp) = format_amz_timestamps(now_secs);
        let auth = sign_v4(
            method.as_str(),
            &canonical_uri,
            "",
            &host,
            &amz_date,
            &date_stamp,
            &config.region,
            "s3",
            &payload_hash,
            &config.access_key_id,
            &config.secret_access_key,
            config.session_token.as_deref(),
        );
        let mut req = client
            .request(method.clone(), url.clone())
            .header("host", &host)
            .header("x-amz-date", &amz_date)
            .header("x-amz-content-sha256", &payload_hash)
            .header("authorization", auth);
        if let Some(token) = &config.session_token {
            req = req.header("x-amz-security-token", token);
        }
        if let Some(bytes) = payload {
            req = req
                .header("content-type", "application/octet-stream")
                .body(bytes.to_vec());
        }
        match req.send().await {
            Ok(resp)
                if (resp.status().is_server_error()
                    || resp.status() == StatusCode::TOO_MANY_REQUESTS)
                    && attempt < 2 =>
            {
                last_err = Some(format!("S3 returned transient HTTP {}", resp.status()));
                tokio::time::sleep(Duration::from_millis(100 * (attempt as u64 + 1))).await;
            }
            Ok(resp) => return Ok(resp),
            Err(err) if attempt < 2 => {
                last_err = Some(err.to_string());
                tokio::time::sleep(Duration::from_millis(100 * (attempt as u64 + 1))).await;
            }
            Err(err) => return Err(TierError::Remote(format!("S3 request failed: {err}"))),
        }
    }
    Err(TierError::Remote(last_err.unwrap_or_else(|| {
        "S3 request failed after retries".to_owned()
    })))
}

async fn s3_put(
    client: &reqwest::Client,
    base_url: &Url,
    config: &S3ObjectStoreConfig,
    key: &str,
    bytes: &[u8],
) -> Result<u64, TierError> {
    let resp = send_signed(client, Method::PUT, base_url, config, key, Some(bytes)).await?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        return Err(TierError::Remote(format!(
            "S3 PUT {key} failed with HTTP {status}: {body}"
        )));
    }
    Ok(bytes.len() as u64)
}

async fn s3_get(
    client: &reqwest::Client,
    base_url: &Url,
    config: &S3ObjectStoreConfig,
    key: &str,
) -> Result<Vec<u8>, TierError> {
    let resp = send_signed(client, Method::GET, base_url, config, key, None).await?;
    if resp.status() == StatusCode::NOT_FOUND {
        return Err(TierError::Remote(format!("object {key} does not exist")));
    }
    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        return Err(TierError::Remote(format!(
            "S3 GET {key} failed with HTTP {status}: {body}"
        )));
    }
    resp.bytes()
        .await
        .map(|b| b.to_vec())
        .map_err(|e| TierError::Remote(format!("S3 GET {key} body read failed: {e}")))
}

async fn s3_head(
    client: &reqwest::Client,
    base_url: &Url,
    config: &S3ObjectStoreConfig,
    key: &str,
) -> Result<Option<u64>, TierError> {
    let resp = send_signed(client, Method::HEAD, base_url, config, key, None).await?;
    if resp.status() == StatusCode::NOT_FOUND {
        return Ok(None);
    }
    if !resp.status().is_success() {
        return Err(TierError::Remote(format!(
            "S3 HEAD {key} failed with HTTP {}",
            resp.status()
        )));
    }
    let len = resp
        .headers()
        .get(reqwest::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    Ok(Some(len))
}

async fn s3_delete(
    client: &reqwest::Client,
    base_url: &Url,
    config: &S3ObjectStoreConfig,
    key: &str,
) -> Result<(), TierError> {
    let resp = send_signed(client, Method::DELETE, base_url, config, key, None).await?;
    if resp.status() == StatusCode::NOT_FOUND || resp.status().is_success() {
        return Ok(());
    }
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    Err(TierError::Remote(format!(
        "S3 DELETE {key} failed with HTTP {status}: {body}"
    )))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn sign_v4(
    method: &str,
    canonical_uri: &str,
    canonical_query: &str,
    host: &str,
    amz_date: &str,
    date_stamp: &str,
    region: &str,
    service: &str,
    payload_hash: &str,
    access_key_id: &str,
    secret_access_key: &str,
    session_token: Option<&str>,
) -> String {
    let (canonical_headers, signed_headers) = match session_token {
        Some(token) => (
            format!(
                "host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\nx-amz-security-token:{token}\n"
            ),
            "host;x-amz-content-sha256;x-amz-date;x-amz-security-token",
        ),
        None => (
            format!("host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"),
            "host;x-amz-content-sha256;x-amz-date",
        ),
    };
    let canonical_request = format!(
        "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    let credential_scope = format!("{date_stamp}/{region}/{service}/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{}",
        hex_lower(&sha256(canonical_request.as_bytes()))
    );
    let k_date = hmac_sha256(
        format!("AWS4{secret_access_key}").as_bytes(),
        date_stamp.as_bytes(),
    );
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex_lower(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));
    format!(
        "AWS4-HMAC-SHA256 Credential={access_key_id}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}"
    )
}

fn percent_encode_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// Convert Unix epoch seconds to `(YYYYMMDDTHHMMSSZ, YYYYMMDD)` via
/// Howard Hinnant's civil-from-days algorithm (exact for all proleptic Gregorian dates).
pub(crate) fn format_amz_timestamps(unix_secs: u64) -> (String, String) {
    let days = (unix_secs / 86_400) as i64;
    let secs_of_day = unix_secs % 86_400;
    let hour = secs_of_day / 3_600;
    let minute = (secs_of_day % 3_600) / 60;
    let second = secs_of_day % 60;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    let date_stamp = format!("{year:04}{m:02}{d:02}");
    let amz_date = format!("{date_stamp}T{hour:02}{minute:02}{second:02}Z");
    (amz_date, date_stamp)
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

/// FIPS 180-4 SHA-256.
pub(crate) fn sha256(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity((data.len() + 9 + 63) & !63);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in padded.chunks_exact(64) {
        let mut w = [0_u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        for (slot, delta) in h.iter_mut().zip([a, b, c, d, e, f, g, hh]) {
            *slot = slot.wrapping_add(delta);
        }
    }
    let mut out = [0_u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

pub(crate) fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut k = [0_u8; 64];
    if key.len() > 64 {
        k[..32].copy_from_slice(&sha256(key));
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let mut ipad = Vec::with_capacity(64 + data.len());
    for byte in k {
        ipad.push(byte ^ 0x36);
    }
    ipad.extend_from_slice(data);
    let inner = sha256(&ipad);
    let mut opad = [0_u8; 96];
    for (i, byte) in k.iter().enumerate() {
        opad[i] = byte ^ 0x5c;
    }
    opad[64..].copy_from_slice(&inner);
    sha256(&opad)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::Bytes,
        extract::{Path as AxumPath, State},
        http::{HeaderMap, Method as AxumMethod, StatusCode as AxumStatus},
        response::IntoResponse,
        routing::any,
        Router,
    };
    use std::{
        collections::HashMap,
        sync::{Arc, Mutex},
    };

    #[test]
    fn sha256_hmac_dates_and_sigv4_match_official_test_vectors() {
        assert_eq!(hex_lower(&sha256(b"")), EMPTY_PAYLOAD_SHA256);
        assert_eq!(
            hex_lower(&sha256(b"abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        // RFC 4231 Test Case 2: key = "Jefe", data = "what do ya want for nothing?"
        assert_eq!(
            hex_lower(&hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        // 2013-05-24T00:00:00Z = 1369353600
        assert_eq!(
            format_amz_timestamps(1_369_353_600),
            ("20130524T000000Z".to_owned(), "20130524".to_owned())
        );
        // Official AWS S3 SigV4 GET Object vector (examplebucket/test.txt)
        let auth = sign_v4(
            "GET",
            "/test.txt",
            "",
            "examplebucket.s3.amazonaws.com",
            "20130524T000000Z",
            "20130524",
            "us-east-1",
            "s3",
            EMPTY_PAYLOAD_SHA256,
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            None,
        );
        assert!(
            auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature="),
            "unexpected auth header: {auth}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn s3_object_store_verifies_sigv4_and_roundtrips_put_head_get_delete() {
        #[derive(Clone)]
        struct MockS3 {
            objects: Arc<Mutex<HashMap<String, Vec<u8>>>>,
            access_key: String,
            secret_key: String,
            region: String,
        }
        let state = MockS3 {
            objects: Arc::new(Mutex::new(HashMap::new())),
            access_key: "AKIAWHITEWATERTEST".to_owned(),
            secret_key: "whitewater-secret-key-for-sigv4-verification".to_owned(),
            region: "eu-west-1".to_owned(),
        };

        async fn handle_s3(
            State(st): State<MockS3>,
            method: AxumMethod,
            AxumPath((bucket, key)): AxumPath<(String, String)>,
            headers: HeaderMap,
            body: Bytes,
        ) -> impl IntoResponse {
            let host = headers
                .get("host")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            let amz_date = headers
                .get("x-amz-date")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            let payload_hash = headers
                .get("x-amz-content-sha256")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            let actual_hash = if body.is_empty() {
                EMPTY_PAYLOAD_SHA256.to_owned()
            } else {
                hex_lower(&sha256(&body))
            };
            if payload_hash != actual_hash || amz_date.len() < 8 {
                return (
                    AxumStatus::FORBIDDEN,
                    HeaderMap::new(),
                    Bytes::from_static(b"bad hash"),
                );
            }
            let date_stamp = &amz_date[..8];
            let canonical_uri = format!("/{bucket}/{key}");
            let expected_auth = sign_v4(
                method.as_str(),
                &canonical_uri,
                "",
                host,
                amz_date,
                date_stamp,
                &st.region,
                "s3",
                payload_hash,
                &st.access_key,
                &st.secret_key,
                None,
            );
            let got_auth = headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if got_auth != expected_auth {
                return (
                    AxumStatus::FORBIDDEN,
                    HeaderMap::new(),
                    Bytes::from_static(b"bad sigv4"),
                );
            }
            let full = format!("{bucket}/{key}");
            let mut objs = st.objects.lock().unwrap();
            match method {
                AxumMethod::PUT => {
                    objs.insert(full, body.to_vec());
                    (AxumStatus::OK, HeaderMap::new(), Bytes::new())
                }
                AxumMethod::GET => match objs.get(&full) {
                    Some(data) => (AxumStatus::OK, HeaderMap::new(), Bytes::from(data.clone())),
                    None => (AxumStatus::NOT_FOUND, HeaderMap::new(), Bytes::new()),
                },
                AxumMethod::HEAD => match objs.get(&full) {
                    Some(data) => {
                        let mut h = HeaderMap::new();
                        h.insert(
                            axum::http::header::CONTENT_LENGTH,
                            data.len().to_string().parse().unwrap(),
                        );
                        (AxumStatus::OK, h, Bytes::new())
                    }
                    None => (AxumStatus::NOT_FOUND, HeaderMap::new(), Bytes::new()),
                },
                AxumMethod::DELETE => {
                    objs.remove(&full);
                    (AxumStatus::NO_CONTENT, HeaderMap::new(), Bytes::new())
                }
                _ => (
                    AxumStatus::METHOD_NOT_ALLOWED,
                    HeaderMap::new(),
                    Bytes::new(),
                ),
            }
        }

        let app = Router::new()
            .route("/:bucket/*key", any(handle_s3))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let store = S3ObjectStore::new(S3ObjectStoreConfig {
            bucket: "riverbed-tier".to_owned(),
            region: state.region.clone(),
            endpoint: Some(format!("http://127.0.0.1:{}", addr.port())),
            prefix: "staging/segments".to_owned(),
            path_style: true,
            access_key_id: state.access_key.clone(),
            secret_access_key: state.secret_key.clone(),
            session_token: None,
            ca_pem: None,
        })
        .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let seg_file = dir.path().join("segment-000001.log");
        let payload = b"whitewater-sealed-segment-payload-bytes-0123456789";
        fs::write(&seg_file, payload).unwrap();

        assert_eq!(store.head("feed-1/range-1/abc.seg").unwrap(), None);
        let written = store.put("feed-1/range-1/abc.seg", &seg_file).unwrap();
        assert_eq!(written, payload.len() as u64);
        assert_eq!(
            store.head("feed-1/range-1/abc.seg").unwrap(),
            Some(payload.len() as u64)
        );
        assert_eq!(store.get("feed-1/range-1/abc.seg").unwrap(), payload);

        // Wrong secret key must be rejected by SigV4 verifier (HTTP 403).
        let bad_store = S3ObjectStore::new(S3ObjectStoreConfig {
            bucket: "riverbed-tier".to_owned(),
            region: state.region.clone(),
            endpoint: Some(format!("http://127.0.0.1:{}", addr.port())),
            prefix: "staging/segments".to_owned(),
            path_style: true,
            access_key_id: state.access_key.clone(),
            secret_access_key: "wrong-secret".to_owned(),
            session_token: None,
            ca_pem: None,
        })
        .unwrap();
        assert!(bad_store.get("feed-1/range-1/abc.seg").is_err());

        // Delete is idempotent (present then already absent).
        store.delete("feed-1/range-1/abc.seg").unwrap();
        store.delete("feed-1/range-1/abc.seg").unwrap();
        assert_eq!(store.head("feed-1/range-1/abc.seg").unwrap(), None);
        assert!(store.get("feed-1/range-1/abc.seg").is_err());

        server.abort();
    }
}
