use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Queued,
    Running,
    Uploading,
    Succeeded,
    Failed,
    Cancelled,
}

impl JobState {
    pub fn is_terminal(self) -> bool {
        matches!(self, JobState::Succeeded | JobState::Failed | JobState::Cancelled)
    }
}

/// A file the job needs, fetched into `$JOB_INPUT_DIR/{name}` before it runs.
/// The URL (often presigned) is kept in the manifest so a re-queued job can
/// fetch again, but it is never returned by the API.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Input {
    pub name: String,
    pub url: String,
}

/// A result the caller wants somewhere else: when the job succeeds, the
/// file `$JOB_OUTPUT_DIR/{name}` is uploaded with one `PUT` to `url`
/// (typically presigned into the caller's own bucket) instead of being kept
/// in the server's bucket. Like input URLs, it is never returned by the API.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Output {
    pub name: String,
    pub url: String,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct FileEntry {
    pub name: String,
    pub size: u64,
}

/// Persisted at `jobs/{tenant}/{id}/manifest.json`. This is the only job state
/// that survives a restart.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Manifest {
    pub id: String,
    pub tenant: String,
    pub state: JobState,
    pub params: serde_json::Value,
    #[serde(default)]
    pub inputs: Vec<Input>,
    #[serde(default)]
    pub outputs: Vec<Output>,
    /// Outputs uploaded to their URLs (filled in on success).
    #[serde(default)]
    pub delivered: Vec<FileEntry>,
    /// SHA-256 (hex) of the `Idempotency-Key` it was submitted with, so
    /// deleting the job can drop the key's mapping too.
    #[serde(default)]
    pub idempotency_key: Option<String>,
    pub attempts: u32,
    pub created_at: u64,
    #[serde(default)]
    pub started_at: Option<u64>,
    #[serde(default)]
    pub finished_at: Option<u64>,
    /// Set once terminal. After this the job and its files are deleted.
    #[serde(default)]
    pub expires_at: Option<u64>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub files: Vec<FileEntry>,
    #[serde(default)]
    pub has_log: bool,
}

impl Manifest {
    pub fn is_expired(&self, now: u64) -> bool {
        self.expires_at.is_some_and(|t| t <= now)
    }
}

/// What the API returns.
#[derive(Serialize, Debug)]
pub struct JobView {
    pub id: String,
    pub state: JobState,
    pub created_at: u64,
    pub started_at: Option<u64>,
    pub finished_at: Option<u64>,
    pub expires_at: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queue_position: Option<usize>,
    /// While running: the latest JSON the job wrote to `$JOB_PROGRESS`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub progress: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<FileView>,
    /// Declared outputs uploaded to the caller's URLs (no download URL here).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub delivered: Vec<FileEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log_url: Option<String>,
    /// When the presigned URLs above stop working. Poll again for fresh ones.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub urls_expire_at: Option<u64>,
}

#[derive(Serialize, Debug)]
pub struct FileView {
    pub name: String,
    pub size: u64,
    pub url: String,
}

pub fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// What `GET /status` returns: enough for a client to pick the least busy
/// instance from a list.
#[derive(Serialize, Debug)]
pub struct StatusView {
    pub instance: String,
    /// Jobs that can run at once.
    pub slots: usize,
    pub running: usize,
    pub queued: usize,
    /// Queued jobs accepted beyond the running ones before `POST /jobs` says 503.
    pub max_queued: usize,
    /// `JOB_MODE=worker`: workers loaded and waiting for a job.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idle_workers: Option<usize>,
}
