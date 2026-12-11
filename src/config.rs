//! All configuration comes from environment variables. No config files, no database.

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;


#[derive(Clone)]
pub struct Config {
    /// This instance's name. It prefixes every object key and job id, so
    /// several instances can share one bucket and any job id names its owner.
    pub instance: String,
    pub listen: String,
    pub http_workers: usize,
    /// sha256(api_key) -> tenant name. Keys are never stored or compared in plaintext.
    pub api_keys: HashMap<[u8; 32], String>,

    pub s3_endpoint: String,
    /// Endpoint the *client* can reach. Presigned URLs embed (and sign) the host,
    /// so they must be generated against the public address, not `http://rustfs:9000`.
    pub s3_public_endpoint: String,
    pub s3_region: String,
    pub s3_bucket: String,
    pub s3_access_key: String,
    pub s3_secret_key: String,

    pub scratch_dir: PathBuf,
    pub job_command: PathBuf,
    /// One process per job, or long-lived workers that take jobs over stdin.
    pub job_mode: JobMode,
    /// How long a worker may take to say it's ready (model downloads included).
    pub worker_ready_timeout: Duration,
    pub max_concurrent_jobs: usize,
    pub max_queued_jobs: usize,
    pub max_attempts: u32,
    pub job_timeout: Duration,
    pub max_params_bytes: usize,

    /// Inputs per job (`inputs` on submit), each fetched by URL before the job runs.
    pub max_inputs: usize,
    /// Total bytes one job may fetch. 0 = no limit.
    pub max_input_bytes: u64,
    /// Allow input URLs that resolve to loopback, private or link-local
    /// addresses. Off by default: a tenant shouldn't be able to make the
    /// server fetch from its own network (cloud metadata endpoints, ...).
    pub input_allow_private: bool,

    pub result_ttl: Duration,
    pub presign_ttl: Duration,
    pub janitor_interval: Duration,
    pub max_wait: Duration,
}

/// Env vars a job command must never see (the server's own secrets).
pub const SECRET_ENV: &[&str] = &["API_KEYS", "S3_ACCESS_KEY", "S3_SECRET_KEY"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobMode {
    /// `JOB_COMMAND` runs once per job (the default).
    Oneshot,
    /// `MAX_CONCURRENT_JOBS` persistent `JOB_COMMAND` processes (see `worker.rs`).
    Worker,
}

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

fn req(name: &str) -> Result<String, String> {
    var(name).ok_or_else(|| format!("missing required env var {name}"))
}

fn flag(name: &str, default: bool) -> Result<bool, String> {
    match var(name).as_deref().map(str::trim) {
        None => Ok(default),
        Some("1" | "true" | "yes" | "on") => Ok(true),
        Some("0" | "false" | "no" | "off") => Ok(false),
        Some(v) => Err(format!("invalid boolean in {name}: {v:?}")),
    }
}

/// Instance names end up in object keys and job ids (`{instance}.{uuid}`).
fn instance_name(raw: &str) -> Result<String, String> {
    let ok = !raw.is_empty()
        && raw.len() <= 32
        && raw.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if ok { Ok(raw.to_string()) } else { Err(format!("invalid INSTANCE_ID {raw:?} (use [A-Za-z0-9_-], max 32)")) }
}

fn num<T: std::str::FromStr>(name: &str, default: T) -> Result<T, String> {
    match var(name) {
        None => Ok(default),
        Some(v) => v.trim().parse().map_err(|_| format!("invalid number in {name}: {v:?}")),
    }
}

pub fn hash_key(key: &str) -> [u8; 32] {
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, key.as_bytes());
    digest.as_ref().try_into().expect("SHA-256 is 32 bytes")
}

/// `API_KEYS="alice:longrandomkey1,bob:longrandomkey2"`.
/// Tenant names end up in object keys (and therefore in presigned URLs), so they
/// are restricted to a safe charset and must NOT be secret.
fn parse_api_keys(raw: &str) -> Result<HashMap<[u8; 32], String>, String> {
    let mut map = HashMap::new();
    for entry in raw.split([',', '\n']).map(str::trim).filter(|e| !e.is_empty()) {
        let (tenant, key) = entry
            .split_once(':')
            .ok_or_else(|| format!("API_KEYS entry must be tenant:key, got {entry:?}"))?;
        let (tenant, key) = (tenant.trim(), key.trim());
        if tenant.is_empty()
            || tenant.len() > 64
            || !tenant.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err(format!("invalid tenant name {tenant:?} (use [A-Za-z0-9_-], max 64)"));
        }
        if key.len() < 16 {
            return Err(format!("API key for tenant {tenant:?} is shorter than 16 chars"));
        }
        if map.insert(hash_key(key), tenant.to_string()).is_some() {
            return Err(format!("duplicate API key (tenant {tenant:?})"));
        }
    }
    if map.is_empty() {
        return Err("API_KEYS is empty".into());
    }
    Ok(map)
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        let s3_endpoint = req("S3_ENDPOINT")?;
        let result_ttl = Duration::from_secs(num("RESULT_TTL_SECS", 3 * 24 * 3600)?);
        let cfg = Config {
            instance: instance_name(var("INSTANCE_ID").as_deref().unwrap_or("default"))?,
            listen: var("LISTEN_ADDR").unwrap_or_else(|| "0.0.0.0:8080".into()),
            http_workers: num("HTTP_WORKERS", 2)?.max(1),
            api_keys: parse_api_keys(&req("API_KEYS")?)?,
            s3_public_endpoint: var("S3_PUBLIC_ENDPOINT").unwrap_or_else(|| s3_endpoint.clone()),
            s3_endpoint,
            s3_region: var("S3_REGION").unwrap_or_else(|| "us-east-1".into()),
            s3_bucket: var("S3_BUCKET").unwrap_or_else(|| "capstan".into()),
            s3_access_key: req("S3_ACCESS_KEY")?,
            s3_secret_key: req("S3_SECRET_KEY")?,

            scratch_dir: var("SCRATCH_DIR").unwrap_or_else(|| "/scratch".into()).into(),
            job_command: req("JOB_COMMAND")?.into(),
            job_mode: match var("JOB_MODE").as_deref().map(str::trim) {
                None | Some("oneshot") => JobMode::Oneshot,
                Some("worker") => JobMode::Worker,
                Some(other) => return Err(format!("JOB_MODE must be oneshot or worker, got {other:?}")),
            },
            worker_ready_timeout: Duration::from_secs(num("WORKER_READY_TIMEOUT_SECS", 1800)?),
            max_concurrent_jobs: num("MAX_CONCURRENT_JOBS", 2)?.max(1),
            max_queued_jobs: num("MAX_QUEUED_JOBS", 100)?,
            max_attempts: num("MAX_ATTEMPTS", 3)?.max(1),
            job_timeout: Duration::from_secs(num("JOB_TIMEOUT_SECS", 9 * 3600)?),
            max_params_bytes: num("MAX_PARAMS_BYTES", 64 * 1024)?,

            max_inputs: num("MAX_INPUTS", 16)?,
            max_input_bytes: num("MAX_INPUT_BYTES", 64 * 1024 * 1024 * 1024u64)?,
            input_allow_private: flag("INPUT_ALLOW_PRIVATE", false)?,

            result_ttl,
            presign_ttl: Duration::from_secs(num("PRESIGN_TTL_SECS", 3600)?),
            janitor_interval: Duration::from_secs(num("JANITOR_INTERVAL_SECS", 900)?.max(10)),
            max_wait: Duration::from_secs(num("MAX_WAIT_SECS", 60)?),

        };
        if cfg.presign_ttl.as_secs() > 7 * 24 * 3600 {
            return Err("PRESIGN_TTL_SECS cannot exceed 7 days (SigV4 limit)".into());
        }
        Ok(cfg)
    }
}
