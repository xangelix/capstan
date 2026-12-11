//! The bucket *is* the database:
//!
//! ```text
//! jobs/{instance}/{tenant}/{job_id}/manifest.json   job state (written on every transition)
//! jobs/{instance}/{tenant}/{job_id}/files/{name}    result files (uploaded before the final manifest)
//! jobs/{instance}/{tenant}/{job_id}/job.log         stdout+stderr of the job command
//! keys/{instance}/{tenant}/{sha256(key)}.json        Idempotency-Key -> job id
//! ```
//!
//! Everything an instance owns sits under its own `{instance}` segment, so
//! several instances can share a bucket without seeing each other's jobs.

use std::path::Path;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::config::Config;
use crate::job::Manifest;
pub use crate::s3::{Error as S3Error, Object};

pub type Result<T> = std::result::Result<T, S3Error>;

const OCTET: &str = "application/octet-stream";
const JSON: &str = "application/json";

/// What an `Idempotency-Key` maps to (`keys/.../{hash}.json`).
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct KeyRecord {
    pub job_id: String,
    /// SHA-256 (hex) of the request's params and input names: a key reused
    /// for a different request is refused rather than silently replayed.
    pub fingerprint: String,
}

#[derive(Clone)]
pub struct Store {
    s3: Arc<crate::s3::Client>,
    instance: String,
}

impl Store {
    pub fn new(cfg: &Config) -> std::result::Result<Self, String> {
        let s3 = crate::s3::Client::new(
            &cfg.s3_endpoint,
            &cfg.s3_public_endpoint,
            &cfg.s3_bucket,
            &cfg.s3_region,
            &cfg.s3_access_key,
            &cfg.s3_secret_key,
        )?;
        Ok(Store { s3: Arc::new(s3), instance: cfg.instance.clone() })
    }

    /// `jobs/{instance}/`: every job this instance owns.
    pub fn jobs_root(&self) -> String {
        format!("jobs/{}/", self.instance)
    }
    pub fn job_prefix(&self, tenant: &str, id: &str) -> String {
        format!("jobs/{}/{tenant}/{id}/", self.instance)
    }
    pub fn manifest_key(&self, tenant: &str, id: &str) -> String {
        format!("{}manifest.json", self.job_prefix(tenant, id))
    }
    pub fn file_key(&self, tenant: &str, id: &str, name: &str) -> String {
        format!("{}files/{name}", self.job_prefix(tenant, id))
    }
    pub fn log_key(&self, tenant: &str, id: &str) -> String {
        format!("{}job.log", self.job_prefix(tenant, id))
    }
    fn key_record_key(&self, tenant: &str, key_hash: &str) -> String {
        format!("keys/{}/{tenant}/{key_hash}.json", self.instance)
    }

    /// Check the bucket is reachable, creating it if it doesn't exist.
    pub async fn ensure_bucket(&self) -> Result<()> {
        match self.s3.check_bucket().await {
            Err(S3Error::Status(status, _)) if status == reqwest::StatusCode::NOT_FOUND => {
                tracing::info!("creating the bucket");
                self.s3.create_bucket().await?;
                self.s3.check_bucket().await
            }
            other => other,
        }
    }

    pub async fn put_manifest(&self, m: &Manifest) -> Result<()> {
        let body = serde_json::to_vec(m).expect("manifest serializes");
        self.s3.put_bytes(&self.manifest_key(&m.tenant, &m.id), body, JSON).await
    }

    pub async fn get_manifest(&self, tenant: &str, id: &str) -> Result<Option<Manifest>> {
        self.get_manifest_by_key(&self.manifest_key(tenant, id)).await
    }

    pub async fn get_manifest_by_key(&self, key: &str) -> Result<Option<Manifest>> {
        let Some(bytes) = self.s3.get(key).await? else { return Ok(None) };
        match serde_json::from_slice(&bytes) {
            Ok(m) => Ok(Some(m)),
            Err(e) => {
                tracing::warn!(key, "corrupt manifest: {e}");
                Ok(None)
            }
        }
    }

    pub async fn get_key_record(&self, tenant: &str, key_hash: &str) -> Result<Option<KeyRecord>> {
        let bytes = self.s3.get(&self.key_record_key(tenant, key_hash)).await?;
        Ok(bytes.and_then(|b| serde_json::from_slice(&b).ok()))
    }

    pub async fn put_key_record(&self, tenant: &str, key_hash: &str, record: &KeyRecord) -> Result<()> {
        let body = serde_json::to_vec(record).expect("key record serializes");
        self.s3.put_bytes(&self.key_record_key(tenant, key_hash), body, JSON).await
    }

    /// Drop a key's mapping if it still points at `job_id` (a newer job may
    /// have taken the key over since).
    pub async fn drop_key_record(&self, tenant: &str, key_hash: &str, job_id: &str) -> Result<()> {
        if let Some(record) = self.get_key_record(tenant, key_hash).await?
            && record.job_id == job_id
        {
            self.s3.delete(&self.key_record_key(tenant, key_hash)).await?;
        }
        Ok(())
    }

    pub async fn list(&self, prefix: &str) -> Result<Vec<Object>> {
        self.s3.list(prefix).await
    }

    /// Delete everything under a prefix. Deletes the manifest LAST so a partially
    /// deleted job still has a manifest and is retried by the next janitor sweep.
    pub async fn delete_prefix(&self, prefix: &str) -> Result<()> {
        let mut keys: Vec<String> = self.list(prefix).await?.into_iter().map(|o| o.key).collect();
        keys.sort_by_key(|k| k.ends_with("/manifest.json"));
        for key in keys {
            self.s3.delete(&key).await?;
        }
        Ok(())
    }

    pub fn presign_get(&self, key: &str, secs: u32) -> String {
        self.s3.presign_get(key, secs)
    }

    /// Upload a local file (one PUT, at most 5 GiB).
    pub async fn upload_file(&self, path: &Path, key: &str) -> Result<u64> {
        self.s3.put_file(key, path, OCTET).await
    }
}
