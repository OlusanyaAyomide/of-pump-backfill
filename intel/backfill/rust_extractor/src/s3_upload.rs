//! Lightweight AWS S3 SigV4 PutObject uploader (identical to live collector).

use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use hmac::{Hmac, Mac};
use reqwest::Client;
use sha2::{Digest, Sha256};
use std::path::Path;
use std::time::Duration;
use tracing::warn;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone)]
pub struct S3Config {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub region: String,
    pub bucket: String,
    pub prefix: String,
}

impl S3Config {
    pub fn from_env() -> Result<Self> {
        let access_key_id =
            std::env::var("AWS_ACCESS_KEY_ID").context("Missing AWS_ACCESS_KEY_ID")?;
        let secret_access_key =
            std::env::var("AWS_SECRET_ACCESS_KEY").context("Missing AWS_SECRET_ACCESS_KEY")?;
        let region = std::env::var("AWS_REGION").unwrap_or_else(|_| "eu-north-1".to_string());
        let bucket = std::env::var("INTEL_S3_BUCKET")
            .or_else(|_| std::env::var("AWS_S3_BUCKET"))
            .context("Missing INTEL_S3_BUCKET or AWS_S3_BUCKET")?;
        let prefix = std::env::var("INTEL_S3_PREFIX")
            .unwrap_or_else(|_| "agreegator-intel".to_string())
            .trim_matches('/')
            .to_string();
        Ok(Self {
            access_key_id,
            secret_access_key,
            region,
            bucket,
            prefix,
        })
    }
}

fn sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hex::encode(hasher.finalize())
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn aws_uri_encode_path(path: &str) -> String {
    let mut out = String::with_capacity(path.len() + 16);
    for b in path.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(b as char);
            }
            _ => out.push_str(&format!("%{:02X}", b)),
        }
    }
    out
}

pub fn build_sigv4_put_headers(
    cfg: &S3Config,
    object_key: &str,
    payload: &[u8],
    amz_date: &str,
    date_stamp: &str,
) -> (String, String, String) {
    let host = format!("{}.s3.{}.amazonaws.com", cfg.bucket, cfg.region);
    let canonical_uri = format!("/{}", aws_uri_encode_path(object_key.trim_start_matches('/')));
    let payload_hash = sha256_hex(payload);

    let canonical_headers = format!(
        "host:{}\nx-amz-content-sha256:{}\nx-amz-date:{}\n",
        host, payload_hash, amz_date
    );
    let signed_headers = "host;x-amz-content-sha256;x-amz-date";

    let canonical_request = format!(
        "PUT\n{}\n\n{}\n{}\n{}",
        canonical_uri, canonical_headers, signed_headers, payload_hash
    );
    let canonical_req_hash = sha256_hex(canonical_request.as_bytes());
    let credential_scope = format!("{}/{}/s3/aws4_request", date_stamp, cfg.region);
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        amz_date, credential_scope, canonical_req_hash
    );

    let k_secret = format!("AWS4{}", cfg.secret_access_key);
    let k_date = hmac_sha256(k_secret.as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, cfg.region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
        cfg.access_key_id, credential_scope, signed_headers, signature
    );
    let url = format!("https://{}{}", host, canonical_uri);
    (url, authorization, payload_hash)
}

pub async fn upload_file_to_s3(
    client: &Client,
    cfg: &S3Config,
    local_path: &Path,
    rel_key: &str,
) -> Result<(String, usize)> {
    let body = tokio::fs::read(local_path)
        .await
        .with_context(|| format!("Failed reading {:?}", local_path))?;
    let bytes_len = body.len();
    let full_key = format!(
        "{}/{}",
        cfg.prefix.trim_matches('/'),
        rel_key.trim_start_matches('/')
    );

    let mut last_err = anyhow!("unknown upload error");
    for attempt in 1..=5u32 {
        let now = Utc::now();
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_stamp = now.format("%Y%m%d").to_string();
        let (url, auth, payload_hash) =
            build_sigv4_put_headers(cfg, &full_key, &body, &amz_date, &date_stamp);

        let resp = client
            .put(&url)
            .header("x-amz-date", &amz_date)
            .header("x-amz-content-sha256", &payload_hash)
            .header("Authorization", &auth)
            .header("Content-Type", "application/octet-stream")
            .body(body.clone())
            .timeout(Duration::from_secs(90))
            .send()
            .await;

        match resp {
            Ok(r) if r.status().is_success() => return Ok((full_key, bytes_len)),
            Ok(r) => {
                let status = r.status();
                let txt = r.text().await.unwrap_or_default();
                last_err = anyhow!("S3 PUT {} HTTP {}: {}", full_key, status, txt);
            }
            Err(e) => last_err = anyhow!("S3 PUT {} transport err: {}", full_key, e),
        }
        warn!("S3 upload attempt {}/5 failed: {}", attempt, last_err);
        tokio::time::sleep(Duration::from_secs(2u64.pow(attempt))).await;
    }

    Err(last_err)
}
