//! Job queue + runner + janitor.
//!
//! The "queue" is just a fair (FIFO) semaphore: every accepted job gets a task
//! that waits for a slot. In-memory state only exists for queued/running jobs on
//! this process; everything else lives in the bucket (see `store.rs`).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::process::Command;
use tracing::Instrument as _;
use tokio::sync::{Semaphore, mpsc, watch};

use crate::config::{Config, JobMode, SECRET_ENV};
use crate::fetch;
use crate::job::{FileEntry, FileView, Input, JobState, JobView, Manifest, Output, StatusView, now};
use crate::store::{KeyRecord, S3Error, Store};
use crate::worker::{self, Worker};

const KILL_GRACE: Duration = Duration::from_secs(15);
/// The most of `$JOB_PROGRESS` / `$JOB_ERROR_FILE` the server reads.
const SIDE_FILE_MAX: u64 = 16 * 1024;

#[derive(Debug)]
pub enum EngineError {
    NotFound,
    QueueFull,
    BadRequest(String),
    /// An `Idempotency-Key` reused for a different request.
    Conflict(String),
    Storage(S3Error),
}

impl From<S3Error> for EngineError {
    fn from(e: S3Error) -> Self {
        EngineError::Storage(e)
    }
}

struct Active {
    tenant: String,
    seq: u64,
    manifest: watch::Sender<Manifest>,
    cancel: watch::Sender<bool>,
    /// Process-group id of the running command (0 = not running).
    pgid: Arc<AtomicU32>,
}

pub struct Engine {
    pub cfg: Config,
    store: Store,
    slots: Arc<Semaphore>,
    active: Mutex<HashMap<String, Active>>,
    seq: AtomicU64,
    shutting_down: AtomicBool,
    /// Fetches job inputs.
    http: reqwest::Client,
    /// Serializes submits that carry an `Idempotency-Key`, so two racing
    /// submits with one key create one job.
    keyed_submits: tokio::sync::Mutex<()>,
    /// `JOB_MODE=worker` only.
    workers: Option<WorkerPool>,
}

/// Where a job's files live on the scratch volume.
struct JobPaths<'a> {
    work_dir: &'a Path,
    params: PathBuf,
    input_dir: PathBuf,
    output_dir: PathBuf,
    progress: PathBuf,
    error_file: PathBuf,
    log: PathBuf,
}

/// The idle persistent workers (`JOB_MODE=worker`). Jobs take one in FIFO
/// order and hand it back when done; a lost worker is replaced in the
/// background, so the pool always heads back to `MAX_CONCURRENT_JOBS`.
struct WorkerPool {
    idle_tx: mpsc::UnboundedSender<Worker>,
    idle_rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<Worker>>,
    ready: Arc<AtomicUsize>,
    command: PathBuf,
    scratch: PathBuf,
    ready_timeout: Duration,
}

impl WorkerPool {
    async fn take(&self) -> Worker {
        let worker = self.idle_rx.lock().await.recv().await.expect("the pool holds a sender");
        self.ready.fetch_sub(1, Ordering::SeqCst);
        worker
    }

    fn put(&self, worker: Worker) {
        self.ready.fetch_add(1, Ordering::SeqCst);
        let _ = self.idle_tx.send(worker);
    }

    /// Start a worker for `slot`, retrying with backoff until one is ready.
    fn spawn(&self, slot: usize, first_delay: Duration) {
        let (tx, ready) = (self.idle_tx.clone(), self.ready.clone());
        let (command, scratch, timeout) = (self.command.clone(), self.scratch.clone(), self.ready_timeout);
        tokio::spawn(async move {
            let mut delay = first_delay;
            loop {
                tokio::time::sleep(delay).await;
                match Worker::start(&command, &scratch, slot, timeout).await {
                    Ok(worker) => {
                        ready.fetch_add(1, Ordering::SeqCst);
                        let _ = tx.send(worker);
                        return;
                    }
                    Err(e) => {
                        tracing::error!("{e}");
                        delay = (delay * 2).clamp(Duration::from_secs(1), Duration::from_secs(60));
                    }
                }
            }
        });
    }

    /// Kill every idle worker (shutdown).
    async fn kill_idle(&self) {
        let mut rx = self.idle_rx.lock().await;
        while let Ok(mut worker) = rx.try_recv() {
            worker.kill().await;
        }
    }
}

/// What `submit` did.
pub struct Submitted {
    pub view: JobView,
    /// An earlier job with the same `Idempotency-Key` was returned.
    pub replayed: bool,
}

enum Outcome {
    Succeeded(Vec<FileEntry>),
    Failed(String),
    Cancelled,
    /// Killed by our own shutdown: leave the manifest alone so it is re-queued.
    Interrupted,
}

pub enum CancelResult {
    /// Job was queued/running; it will be stopped and its data deleted.
    Cancelling,
    /// Job had already finished; its results were deleted.
    Deleted,
}

impl Engine {
    pub async fn start(cfg: Config) -> Result<Arc<Self>, String> {
        let store = Store::new(&cfg)?;

        // RustFS may still be starting; retry the first contact for a bit.
        let mut tries = 0;
        while let Err(e) = store.ensure_bucket().await {
            tries += 1;
            if tries >= 30 {
                return Err(format!("cannot reach object store: {e}"));
            }
            tracing::warn!("object store not ready ({e}), retrying");
            tokio::time::sleep(Duration::from_secs(2)).await;
        }

        // Anything left in scratch belongs to a previous process; it is unrecoverable.
        if let Err(e) = clear_dir(&cfg.scratch_dir).await {
            return Err(format!("scratch dir {}: {e}", cfg.scratch_dir.display()));
        }

        let workers = (cfg.job_mode == JobMode::Worker).then(|| {
            let (idle_tx, idle_rx) = mpsc::unbounded_channel();
            WorkerPool {
                idle_tx,
                idle_rx: tokio::sync::Mutex::new(idle_rx),
                ready: Arc::new(AtomicUsize::new(0)),
                command: cfg.job_command.clone(),
                scratch: cfg.scratch_dir.clone(),
                ready_timeout: cfg.worker_ready_timeout,
            }
        });
        if let Some(pool) = &workers {
            tracing::info!("worker mode: starting {} worker(s)", cfg.max_concurrent_jobs);
            for slot in 0..cfg.max_concurrent_jobs {
                pool.spawn(slot, Duration::ZERO);
            }
        }
        let engine = Arc::new(Engine {
            workers,
            http: fetch::client(cfg.input_allow_private),
            keyed_submits: tokio::sync::Mutex::new(()),
            slots: Arc::new(Semaphore::new(cfg.max_concurrent_jobs)),
            cfg,
            store,
            active: Mutex::new(HashMap::new()),
            seq: AtomicU64::new(0),
            shutting_down: AtomicBool::new(false),
        });
        engine.recover().await.map_err(|e| format!("recovery: {e}"))?;
        tokio::spawn(engine.clone().janitor());
        Ok(engine)
    }

    // ---------------------------------------------------------------- API

    /// Accept a job. With an `Idempotency-Key`, a job already submitted under
    /// the same key is returned instead, unless it failed, was cancelled or
    /// expired (then the key starts a new job). Reusing a key for different
    /// params or input names is a conflict.
    pub async fn submit(
        self: &Arc<Self>,
        tenant: &str,
        params: serde_json::Value,
        inputs: Vec<Input>,
        outputs: Vec<Output>,
        idempotency_key: Option<String>,
    ) -> Result<Submitted, EngineError> {
        let size = serde_json::to_vec(&params).map(|v| v.len()).unwrap_or(usize::MAX);
        if size > self.cfg.max_params_bytes {
            return Err(EngineError::BadRequest(format!(
                "params too large ({size} > {} bytes)",
                self.cfg.max_params_bytes
            )));
        }
        if inputs.len() > self.cfg.max_inputs {
            return Err(EngineError::BadRequest(format!(
                "too many inputs ({} > {})",
                inputs.len(),
                self.cfg.max_inputs
            )));
        }
        if outputs.len() > self.cfg.max_inputs {
            return Err(EngineError::BadRequest(format!(
                "too many outputs ({} > {})",
                outputs.len(),
                self.cfg.max_inputs
            )));
        }
        let mut names = std::collections::HashSet::new();
        for input in &inputs {
            fetch::validate(&input.name, &input.url, self.cfg.input_allow_private)
                .map_err(|e| EngineError::BadRequest(format!("input {e}")))?;
            if !names.insert(input.name.as_str()) {
                return Err(EngineError::BadRequest(format!("duplicate input name {:?}", input.name)));
            }
        }
        let mut names = std::collections::HashSet::new();
        for output in &outputs {
            fetch::validate(&output.name, &output.url, self.cfg.input_allow_private)
                .map_err(|e| EngineError::BadRequest(format!("output {e}")))?;
            if !names.insert(output.name.as_str()) {
                return Err(EngineError::BadRequest(format!("duplicate output name {:?}", output.name)));
            }
        }

        let Some(key) = idempotency_key else {
            let view = self.create(tenant, params, inputs, outputs, None).await?;
            return Ok(Submitted { view, replayed: false });
        };
        if key.is_empty() || key.len() > 255 || key.chars().any(char::is_control) {
            return Err(EngineError::BadRequest("Idempotency-Key must be 1-255 printable characters".into()));
        }
        let key_hash = sha256_hex(key.as_bytes());
        // Presigned URLs change on every resubmit, so only the names count.
        let fingerprint = {
            let ins: Vec<&str> = inputs.iter().map(|i| i.name.as_str()).collect();
            let outs: Vec<&str> = outputs.iter().map(|o| o.name.as_str()).collect();
            let canonical =
                serde_json::to_vec(&serde_json::json!({ "params": params, "inputs": ins, "outputs": outs }))
                    .expect("json serializes");
            sha256_hex(&canonical)
        };

        let _guard = self.keyed_submits.lock().await;
        if let Some(record) = self.store.get_key_record(tenant, &key_hash).await? {
            match self.get(tenant, &record.job_id, Duration::ZERO).await {
                Ok(view) if !matches!(view.state, JobState::Failed | JobState::Cancelled) => {
                    if record.fingerprint != fingerprint {
                        return Err(EngineError::Conflict(
                            "Idempotency-Key was already used for a different request".into(),
                        ));
                    }
                    return Ok(Submitted { view, replayed: true });
                }
                Ok(_) | Err(EngineError::NotFound) => {} // failed or gone: start over
                Err(e) => return Err(e),
            }
        }
        let view = self.create(tenant, params, inputs, outputs, Some(key_hash.clone())).await?;
        let record = KeyRecord { job_id: view.id.clone(), fingerprint };
        self.store.put_key_record(tenant, &key_hash, &record).await?;
        Ok(Submitted { view, replayed: false })
    }

    async fn create(
        self: &Arc<Self>,
        tenant: &str,
        params: serde_json::Value,
        inputs: Vec<Input>,
        outputs: Vec<Output>,
        idempotency_key: Option<String>,
    ) -> Result<JobView, EngineError> {
        let limit = self.cfg.max_queued_jobs + self.cfg.max_concurrent_jobs;
        if self.active.lock().unwrap().len() >= limit {
            return Err(EngineError::QueueFull);
        }
        let m = Manifest {
            // `{instance}.{uuid}`: any job id says which instance owns it.
            id: format!("{}.{}", self.cfg.instance, uuid::Uuid::now_v7()),
            tenant: tenant.to_string(),
            state: JobState::Queued,
            params,
            inputs,
            outputs,
            delivered: vec![],
            idempotency_key,
            attempts: 0,
            created_at: now(),
            started_at: None,
            finished_at: None,
            expires_at: None,
            error: None,
            files: vec![],
            has_log: false,
        };
        // Persist before acknowledging, so an accepted job survives a restart.
        self.store.put_manifest(&m).await?;
        let id = m.id.clone();
        self.enqueue(m);
        self.get(tenant, &id, Duration::ZERO).await
    }

    /// Capacity, for clients choosing between instances.
    pub fn status(&self) -> StatusView {
        let active = self.active.lock().unwrap();
        let running = active
            .values()
            .filter(|a| a.manifest.borrow().state != JobState::Queued)
            .count();
        StatusView {
            instance: self.cfg.instance.clone(),
            slots: self.cfg.max_concurrent_jobs,
            running,
            queued: active.len() - running,
            max_queued: self.cfg.max_queued_jobs,
            idle_workers: self.workers.as_ref().map(|p| p.ready.load(Ordering::SeqCst)),
        }
    }

    /// Delete a finished job's objects and its idempotency-key mapping.
    async fn delete_job(&self, m: &Manifest) -> Result<(), S3Error> {
        self.store.delete_prefix(&self.store.job_prefix(&m.tenant, &m.id)).await?;
        if let Some(key) = &m.idempotency_key {
            self.store.drop_key_record(&m.tenant, key, &m.id).await?;
        }
        Ok(())
    }

    /// Look up a job; if it is still in flight and `wait` > 0, long-poll until
    /// its state changes or `wait` elapses.
    pub async fn get(&self, tenant: &str, id: &str, wait: Duration) -> Result<JobView, EngineError> {
        if let Some(mut rx) = self.subscribe(tenant, id) {
            if !wait.is_zero() && !rx.borrow().state.is_terminal() {
                let _ = tokio::time::timeout(wait, rx.changed()).await;
            }
            let m = rx.borrow().clone();
            return self.view(&m, true).await;
        }
        let m = self.store.get_manifest(tenant, id).await?.ok_or(EngineError::NotFound)?;
        if m.is_expired(now()) {
            // Lazy expiry: never serve expired results even if the janitor hasn't run.
            let (store, prefix) = (self.store.clone(), self.store.job_prefix(tenant, id));
            let key = m.idempotency_key.clone().map(|k| (m.tenant.clone(), k, m.id.clone()));
            tokio::spawn(async move {
                let _ = store.delete_prefix(&prefix).await;
                if let Some((tenant, key, id)) = key {
                    let _ = store.drop_key_record(&tenant, &key, &id).await;
                }
            });
            return Err(EngineError::NotFound);
        }
        self.view(&m, true).await
    }

    pub async fn list(&self, tenant: &str) -> Result<Vec<JobView>, EngineError> {
        let now = now();
        let mut out = Vec::new();
        for obj in self.store.list(&format!("{}{tenant}/", self.store.jobs_root())).await? {
            if !obj.key.ends_with("/manifest.json") {
                continue;
            }
            let Some(m) = self.store.get_manifest_by_key(&obj.key).await? else { continue };
            // Prefer the live in-memory state over the (possibly stale) persisted one.
            let m = match self.subscribe(tenant, &m.id) {
                Some(rx) => rx.borrow().clone(),
                None => m,
            };
            if !m.is_expired(now) {
                out.push(self.view(&m, false).await?);
            }
        }
        out.sort_by_key(|v| std::cmp::Reverse(v.created_at));
        Ok(out)
    }

    pub async fn cancel(&self, tenant: &str, id: &str) -> Result<CancelResult, EngineError> {
        {
            let active = self.active.lock().unwrap();
            if let Some(a) = active.get(id).filter(|a| a.tenant == tenant) {
                a.cancel.send_replace(true);
                return Ok(CancelResult::Cancelling);
            }
        }
        let Some(m) = self.store.get_manifest(tenant, id).await? else {
            return Err(EngineError::NotFound);
        };
        self.delete_job(&m).await?;
        Ok(CancelResult::Deleted)
    }

    /// Called on SIGTERM/SIGINT. Kills running job processes but leaves their
    /// manifests as `running`, so the next start re-queues them.
    pub async fn shutdown(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
        if let Some(pool) = &self.workers {
            pool.kill_idle().await;
        }
        let pgids: Vec<u32> = {
            let active = self.active.lock().unwrap();
            active.values().map(|a| a.pgid.load(Ordering::SeqCst)).filter(|p| *p != 0).collect()
        };
        if pgids.is_empty() {
            return;
        }
        tracing::info!("shutdown: stopping {} running job(s); they will be re-queued on restart", pgids.len());
        for &p in &pgids {
            unsafe { libc::kill(-(p as i32), libc::SIGTERM) };
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
        for &p in &pgids {
            unsafe { libc::kill(-(p as i32), libc::SIGKILL) };
        }
    }

    // ---------------------------------------------------------- internals

    fn subscribe(&self, tenant: &str, id: &str) -> Option<watch::Receiver<Manifest>> {
        let active = self.active.lock().unwrap();
        active.get(id).filter(|a| a.tenant == tenant).map(|a| a.manifest.subscribe())
    }

    fn queue_position(&self, id: &str) -> Option<usize> {
        let active = self.active.lock().unwrap();
        let me = active.get(id)?;
        let ahead = active
            .values()
            .filter(|a| a.seq < me.seq && a.manifest.borrow().state == JobState::Queued)
            .count();
        Some(ahead + 1)
    }

    async fn view(&self, m: &Manifest, with_urls: bool) -> Result<JobView, EngineError> {
        let mut v = JobView {
            id: m.id.clone(),
            state: m.state,
            created_at: m.created_at,
            started_at: m.started_at,
            finished_at: m.finished_at,
            expires_at: m.expires_at,
            queue_position: None,
            progress: None,
            error: m.error.clone(),
            files: vec![],
            delivered: if m.state == JobState::Succeeded { m.delivered.clone() } else { vec![] },
            log_url: None,
            urls_expire_at: None,
        };
        if m.state == JobState::Queued {
            v.queue_position = self.queue_position(&m.id);
        }
        if m.state == JobState::Running {
            v.progress = read_side_file(&self.cfg.scratch_dir.join(&m.id).join("progress.json"))
                .await
                .and_then(|text| serde_json::from_str(&text).ok());
        }
        if !with_urls || !m.state.is_terminal() {
            return Ok(v);
        }
        let now = now();
        // Never hand out a URL that outlives the retention window.
        let ttl = self
            .cfg
            .presign_ttl
            .as_secs()
            .min(m.expires_at.map_or(u64::MAX, |e| e.saturating_sub(now))) as u32;
        if m.state == JobState::Succeeded {
            for f in &m.files {
                let url = self.store.presign_get(&self.store.file_key(&m.tenant, &m.id, &f.name), ttl);
                v.files.push(FileView { name: f.name.clone(), size: f.size, url });
            }
        }
        if m.has_log {
            v.log_url = Some(self.store.presign_get(&self.store.log_key(&m.tenant, &m.id), ttl));
        }
        if !v.files.is_empty() || v.log_url.is_some() {
            v.urls_expire_at = Some(now + ttl as u64);
        }
        Ok(v)
    }

    fn enqueue(self: &Arc<Self>, m: Manifest) {
        let id = m.id.clone();
        let m_tenant = m.tenant.clone();
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let active = Active {
            tenant: m.tenant.clone(),
            seq: self.seq.fetch_add(1, Ordering::Relaxed),
            manifest: watch::channel(m).0,
            cancel: cancel_tx,
            pgid: Arc::new(AtomicU32::new(0)),
        };
        self.active.lock().unwrap().insert(id.clone(), active);
        // Everything a job logs carries its id and tenant.
        let span = tracing::info_span!("job", id = %id, tenant = %m_tenant);
        tokio::spawn(self.clone().run(id, cancel_rx).instrument(span));
    }

    fn snapshot(&self, id: &str) -> Manifest {
        self.active.lock().unwrap()[id].manifest.borrow().clone()
    }

    /// Mutate the in-memory manifest (waking long-pollers) and persist it.
    async fn update(&self, id: &str, f: impl FnOnce(&mut Manifest)) -> Result<(), S3Error> {
        let m = {
            let active = self.active.lock().unwrap();
            let tx = &active[id].manifest;
            tx.send_modify(f);
            tx.borrow().clone()
        };
        self.store.put_manifest(&m).await
    }

    async fn run(self: Arc<Self>, id: String, mut cancel: watch::Receiver<bool>) {
        let permit = tokio::select! {
            p = self.slots.clone().acquire_owned() => p.expect("semaphore is never closed"),
            _ = cancelled(&mut cancel) => return self.finish(&id, Outcome::Cancelled).await,
        };
        let started = self.update(&id, |m| {
            m.state = JobState::Running;
            m.started_at = Some(now());
            m.attempts += 1;
        });
        if let Err(e) = started.await {
            tracing::warn!("persisting running state failed: {e}");
        }

        let workdir = self.cfg.scratch_dir.join(&id);
        let outcome = self.execute(&id, &workdir, &mut cancel).await;
        if let Err(e) = tokio::fs::remove_dir_all(&workdir).await {
            tracing::warn!("cleaning {}: {e}", workdir.display());
        }
        drop(permit);
        if let Outcome::Interrupted = outcome {
            return;
        }
        self.finish(&id, outcome).await;
    }

    async fn execute(&self, id: &str, workdir: &Path, cancel: &mut watch::Receiver<bool>) -> Outcome {
        let m = self.snapshot(id);
        let out_dir = workdir.join("out");
        let in_dir = workdir.join("in");
        let log_path = workdir.join("job.log");
        let progress_path = workdir.join("progress.json");
        let error_path = workdir.join("error.txt");
        // The timeout covers fetching inputs as well as the command.
        let deadline = tokio::time::Instant::now() + self.cfg.job_timeout;

        let prepared = async {
            let _ = tokio::fs::remove_dir_all(workdir).await;
            tokio::fs::create_dir_all(&out_dir).await.map_err(|e| format!("preparing scratch: {e}"))?;
            tokio::fs::create_dir_all(&in_dir).await.map_err(|e| format!("preparing scratch: {e}"))?;
            fetch::fetch_all(&self.http, &m.inputs, &in_dir, self.cfg.max_input_bytes, &progress_path).await
        };
        tokio::select! {
            r = prepared => if let Err(e) = r { return Outcome::Failed(e) },
            _ = tokio::time::sleep_until(deadline) => return self.timed_out(),
            _ = cancelled(cancel) => return Outcome::Cancelled,
        }

        let paths = JobPaths {
            work_dir: workdir,
            params: workdir.join("params.json"),
            input_dir: in_dir,
            output_dir: out_dir.clone(),
            progress: progress_path,
            error_file: error_path,
            log: log_path.clone(),
        };
        if let Err(e) = tokio::fs::write(&paths.params, serde_json::to_vec(&m.params).expect("json")).await {
            return Outcome::Failed(format!("writing params: {e}"));
        }
        let ran = match &self.workers {
            Some(pool) => self.run_on_worker(pool, &m, &paths, deadline, cancel).await,
            None => self.run_process(&m, &paths, deadline, cancel).await,
        };
        if let Err(outcome) = ran {
            return outcome;
        }

        tracing::info!("command finished, uploading results");
        if let Err(e) = self.update(id, |m| m.state = JobState::Uploading).await {
            tracing::warn!("persisting uploading state failed: {e}");
        }
        let upload = async {
            let (mut files, mut delivered) = (Vec::new(), Vec::new());
            for (path, name) in walk_files(&out_dir).await.map_err(|e| format!("listing results: {e}"))? {
                if let Some(output) = m.outputs.iter().find(|o| o.name == name) {
                    let size = fetch::deliver(&self.http, &path, output).await?;
                    tracing::info!("delivered {name} ({size} bytes) to {}", fetch::redact(&output.url));
                    delivered.push(FileEntry { name, size });
                } else {
                    let key = self.store.file_key(&m.tenant, &m.id, &name);
                    let size = self.store.upload_file(&path, &key).await.map_err(|e| format!("uploading {name}: {e}"))?;
                    tracing::info!("uploaded {name} ({size} bytes)");
                    files.push(FileEntry { name, size });
                }
            }
            if let Some(missing) = m.outputs.iter().find(|o| !delivered.iter().any(|d| d.name == o.name)) {
                return Err(format!("the job did not produce its declared output {:?}", missing.name));
            }
            Ok::<_, String>((files, delivered))
        };
        let outcome = tokio::select! {
            r = upload => match r {
                Ok((files, delivered)) => {
                    let set = move |m: &mut Manifest| m.delivered = delivered;
                    self.active.lock().unwrap()[id].manifest.send_modify(set);
                    Outcome::Succeeded(files)
                }
                Err(e) => Outcome::Failed(e),
            },
            _ = cancelled(cancel) => return Outcome::Cancelled,
        };
        self.with_log(id, &log_path, outcome).await
    }

    /// Per-job mode: run `JOB_COMMAND` once for this job. `Err` carries the
    /// job's outcome when the command didn't succeed.
    async fn run_process(
        &self,
        m: &Manifest,
        p: &JobPaths<'_>,
        deadline: tokio::time::Instant,
        cancel: &mut watch::Receiver<bool>,
    ) -> Result<(), Outcome> {
        let id = m.id.as_str();
        let spawned = (|| {
            let log = std::fs::File::create(&p.log)?;
            let mut cmd = Command::new(&self.cfg.job_command);
            cmd.current_dir(p.work_dir)
                .env("JOB_ID", &m.id)
                .env("JOB_TENANT", &m.tenant)
                .env("JOB_ATTEMPT", m.attempts.to_string())
                .env("JOB_PARAMS", &p.params)
                .env("JOB_WORK_DIR", p.work_dir)
                .env("JOB_INPUT_DIR", &p.input_dir)
                .env("JOB_OUTPUT_DIR", &p.output_dir)
                .env("JOB_PROGRESS", &p.progress)
                .env("JOB_ERROR_FILE", &p.error_file)
                .stdin(Stdio::null())
                .stdout(log.try_clone()?)
                .stderr(log)
                // Own process group so we can kill the whole tree on cancel/timeout.
                .process_group(0)
                .kill_on_drop(true);
            for k in SECRET_ENV {
                cmd.env_remove(k);
            }
            cmd.spawn()
        })();
        let mut child = spawned.map_err(|e| Outcome::Failed(format!("failed to start job: {e}")))?;
        let pid = child.id().unwrap_or(0);
        let pgid = self.active.lock().unwrap()[id].pgid.clone();
        pgid.store(pid, Ordering::SeqCst);
        tracing::info!("started (pid {pid})");

        let status = tokio::select! {
            s = child.wait() => { pgid.store(0, Ordering::SeqCst); s }
            _ = tokio::time::sleep_until(deadline) => {
                kill_tree(&mut child).await;
                pgid.store(0, Ordering::SeqCst);
                return Err(self.with_log(id, &p.log, self.timed_out()).await);
            }
            _ = cancelled(cancel) => {
                kill_tree(&mut child).await;
                pgid.store(0, Ordering::SeqCst);
                return Err(Outcome::Cancelled);
            }
        };
        if self.shutting_down.load(Ordering::SeqCst) {
            return Err(Outcome::Interrupted);
        }
        match status {
            Ok(s) if s.success() => Ok(()),
            Ok(s) => {
                let error = self.job_error(&p.error_file, None, &format!("job exited with {s}")).await;
                Err(self.with_log(id, &p.log, Outcome::Failed(error)).await)
            }
            Err(e) => Err(Outcome::Failed(format!("waiting for job: {e}"))),
        }
    }

    /// Worker mode: hand the job to an idle persistent worker.
    async fn run_on_worker(
        &self,
        pool: &WorkerPool,
        m: &Manifest,
        p: &JobPaths<'_>,
        deadline: tokio::time::Instant,
        cancel: &mut watch::Receiver<bool>,
    ) -> Result<(), Outcome> {
        let id = m.id.as_str();
        let mut worker = tokio::select! {
            w = pool.take() => w,
            _ = tokio::time::sleep_until(deadline) => return Err(self.timed_out()),
            _ = cancelled(cancel) => return Err(Outcome::Cancelled),
        };
        let pgid = self.active.lock().unwrap()[id].pgid.clone();
        pgid.store(worker.pid(), Ordering::SeqCst);
        tracing::info!("running on worker {} (pid {})", worker.slot, worker.pid());

        let request = worker::Request {
            id,
            tenant: &m.tenant,
            attempt: m.attempts,
            work_dir: p.work_dir,
            params: &p.params,
            input_dir: &p.input_dir,
            output_dir: &p.output_dir,
            progress: &p.progress,
            error_file: &p.error_file,
        };
        if let Err(e) = worker.send(&request, &p.log).await {
            pgid.store(0, Ordering::SeqCst);
            worker.kill().await;
            self.respawn(worker.slot);
            return Err(Outcome::Failed(e));
        }
        let reply = tokio::select! {
            r = worker.reply() => r,
            _ = tokio::time::sleep_until(deadline) => {
                pgid.store(0, Ordering::SeqCst);
                worker.kill().await;
                self.respawn(worker.slot);
                return Err(self.with_log(id, &p.log, self.timed_out()).await);
            }
            _ = cancelled(cancel) => {
                pgid.store(0, Ordering::SeqCst);
                worker.kill().await;
                self.respawn(worker.slot);
                return Err(Outcome::Cancelled);
            }
        };
        pgid.store(0, Ordering::SeqCst);
        worker.finish();
        if self.shutting_down.load(Ordering::SeqCst) {
            return Err(Outcome::Interrupted);
        }
        match reply {
            worker::Reply::Ok => {
                pool.put(worker);
                Ok(())
            }
            worker::Reply::Failed(error) => {
                pool.put(worker);
                let error = self.job_error(&p.error_file, error, "job failed").await;
                Err(self.with_log(id, &p.log, Outcome::Failed(error)).await)
            }
            worker::Reply::Died(reason) => {
                // A crash mid-job usually means this input crashes it: fail
                // the job rather than retry it, and start a fresh worker.
                tracing::warn!("worker {} died: {reason}", worker.slot);
                self.respawn(worker.slot);
                let error = self.job_error(&p.error_file, None, &reason).await;
                Err(self.with_log(id, &p.log, Outcome::Failed(error)).await)
            }
        }
    }

    fn timed_out(&self) -> Outcome {
        Outcome::Failed(format!("timed out after {}s", self.cfg.job_timeout.as_secs()))
    }

    /// The failure message: the job's own (reply, then `$JOB_ERROR_FILE`),
    /// with `fallback` (e.g. the exit status) appended or used alone.
    async fn job_error(&self, error_file: &Path, reply: Option<String>, fallback: &str) -> String {
        let own = match reply.filter(|e| !e.trim().is_empty()) {
            Some(e) => Some(e),
            None => read_side_file(error_file).await.filter(|e| !e.trim().is_empty()),
        };
        match own {
            Some(msg) => format!("{} ({fallback})", msg.trim()),
            None => fallback.to_string(),
        }
    }

    /// Start a replacement worker for `slot` in the background.
    fn respawn(&self, slot: usize) {
        if self.shutting_down.load(Ordering::SeqCst) {
            return;
        }
        if let Some(pool) = &self.workers {
            pool.spawn(slot, Duration::from_secs(1));
        }
    }

    /// Upload the job log (best effort) and record that it exists.
    async fn with_log(&self, id: &str, log_path: &Path, outcome: Outcome) -> Outcome {
        let m = self.snapshot(id);
        match self.store.upload_file(log_path, &self.store.log_key(&m.tenant, id)).await {
            Ok(_) => {
                let set = |m: &mut Manifest| m.has_log = true;
                self.active.lock().unwrap()[id].manifest.send_modify(set);
            }
            Err(e) => tracing::warn!("uploading log: {e}"),
        }
        outcome
    }

    async fn finish(&self, id: &str, outcome: Outcome) {
        let m = self.snapshot(id);
        if let Outcome::Cancelled = outcome {
            tracing::info!("cancelled, deleting");
            if let Err(e) = self.delete_job(&m).await {
                tracing::warn!("deleting cancelled job: {e} (janitor will retry)");
                // Leave a terminal, already-expired manifest so the janitor cleans up.
                let _ = self.update(id, |m| {
                    m.state = JobState::Cancelled;
                    m.expires_at = Some(now());
                }).await;
            }
            self.active.lock().unwrap().remove(id);
            return;
        }

        let finished = now();
        let expires = finished + self.cfg.result_ttl.as_secs();
        let (state, error, files) = match outcome {
            Outcome::Succeeded(files) => (JobState::Succeeded, None, files),
            Outcome::Failed(e) => (JobState::Failed, Some(e), vec![]),
            Outcome::Cancelled | Outcome::Interrupted => unreachable!(),
        };
        tracing::info!("{state:?}{}", error.as_deref().map(|e| format!(": {e}")).unwrap_or_default());
        let apply = move |m: &mut Manifest| {
            m.state = state;
            m.error = error;
            m.files = files;
            m.finished_at = Some(finished);
            m.expires_at = Some(expires);
        };
        // Persist BEFORE waking long-pollers, so anyone told "succeeded" can
        // immediately fetch it from the store.
        let mut final_m = m;
        apply(&mut final_m);
        for attempt in 1..=5u32 {
            match self.store.put_manifest(&final_m).await {
                Ok(()) => break,
                Err(e) => {
                    tracing::error!("persisting final state (attempt {attempt}): {e}");
                    tokio::time::sleep(Duration::from_secs(5 * attempt as u64)).await;
                }
            }
        }
        if let Some(a) = self.active.lock().unwrap().remove(id) {
            a.manifest.send_replace(final_m);
        }
    }

    /// Re-queue anything that was queued/running when the previous process died.
    async fn recover(self: &Arc<Self>) -> Result<(), S3Error> {
        let mut pending = Vec::new();
        for obj in self.store.list(&self.store.jobs_root()).await? {
            if !obj.key.ends_with("/manifest.json") {
                continue;
            }
            if let Some(m) = self.store.get_manifest_by_key(&obj.key).await?
                && !m.state.is_terminal()
            {
                pending.push(m);
            }
        }
        pending.sort_by_key(|m| m.created_at);
        for mut m in pending {
            if m.attempts >= self.cfg.max_attempts {
                tracing::warn!(job = %m.id, "giving up after {} interrupted attempts", m.attempts);
                let t = now();
                m.state = JobState::Failed;
                m.error = Some(format!("interrupted {} times by server restarts", m.attempts));
                m.finished_at = Some(t);
                m.expires_at = Some(t + self.cfg.result_ttl.as_secs());
                self.store.put_manifest(&m).await?;
                continue;
            }
            tracing::info!(job = %m.id, "re-queueing after restart (attempt {})", m.attempts + 1);
            m.state = JobState::Queued;
            m.started_at = None;
            self.store.put_manifest(&m).await?;
            self.enqueue(m);
        }
        Ok(())
    }

    async fn janitor(self: Arc<Self>) {
        loop {
            tokio::time::sleep(self.cfg.janitor_interval).await;
            match self.sweep().await {
                Ok(0) => {}
                Ok(n) => tracing::info!("janitor: deleted {n} expired job(s)"),
                Err(e) => tracing::warn!("janitor: {e}"),
            }
        }
    }

    async fn sweep(&self) -> Result<usize, S3Error> {
        // Group keys by job prefix: jobs/{instance}/{tenant}/{id}/...
        let root = self.store.jobs_root();
        let mut jobs: HashMap<String, bool> = HashMap::new();
        for obj in self.store.list(&root).await? {
            let Some(rest) = obj.key.strip_prefix(&root) else { continue };
            let mut parts = rest.splitn(3, '/');
            let (Some(tenant), Some(id), Some(_)) = (parts.next(), parts.next(), parts.next()) else {
                continue;
            };
            let has_manifest = jobs.entry(format!("{tenant}/{id}")).or_default();
            *has_manifest |= obj.key.ends_with("/manifest.json");
        }
        let now = now();
        let mut deleted = 0;
        for (job, has_manifest) in jobs {
            let (tenant, id) = job.split_once('/').expect("tenant/id");
            if self.active.lock().unwrap().contains_key(id) {
                continue;
            }
            let manifest = if has_manifest { self.store.get_manifest(tenant, id).await? } else { None };
            match manifest {
                Some(m) if !m.is_expired(now) => continue,
                Some(m) => self.delete_job(&m).await?,
                // Orphaned files (e.g. the lifecycle rule removed the manifest
                // first) or an unreadable manifest.
                None => self.store.delete_prefix(&self.store.job_prefix(tenant, id)).await?,
            }
            deleted += 1;
        }
        Ok(deleted)
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, bytes))
}

/// A small file a job may write beside its work (`$JOB_PROGRESS`,
/// `$JOB_ERROR_FILE`); `None` if missing or too large.
async fn read_side_file(path: &Path) -> Option<String> {
    let meta = tokio::fs::metadata(path).await.ok()?;
    if meta.len() > SIDE_FILE_MAX {
        return None;
    }
    let bytes = tokio::fs::read(path).await.ok()?;
    Some(String::from_utf8_lossy(&bytes).into_owned())
}

/// Resolves once cancellation is requested. (Wrapping `wait_for` drops its
/// non-Send borrow guard, and a dropped sender means "never".)
async fn cancelled(rx: &mut watch::Receiver<bool>) {
    if rx.wait_for(|c| *c).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// SIGTERM the job's process group, then SIGKILL after a grace period.
async fn kill_tree(child: &mut tokio::process::Child) {
    let Some(pid) = child.id() else { return };
    let pgid = -(pid as i32);
    unsafe { libc::kill(pgid, libc::SIGTERM) };
    if tokio::time::timeout(KILL_GRACE, child.wait()).await.is_err() {
        unsafe { libc::kill(pgid, libc::SIGKILL) };
        let _ = child.wait().await;
    } else {
        // Leader exited; make sure stragglers in the group are gone too.
        unsafe { libc::kill(pgid, libc::SIGKILL) };
    }
}

/// Regular files under `root`, recursively, as (path, "relative/name").
/// Symlinks and special files are skipped.
async fn walk_files(root: &Path) -> std::io::Result<Vec<(PathBuf, String)>> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let mut rd = tokio::fs::read_dir(&dir).await?;
        while let Some(entry) = rd.next_entry().await? {
            let ft = entry.file_type().await?;
            let path = entry.path();
            if ft.is_dir() {
                stack.push(path);
            } else if ft.is_file() {
                let rel = path.strip_prefix(root).expect("under root");
                match rel.to_str() {
                    Some(name) => out.push((path.clone(), name.to_string())),
                    None => tracing::warn!("skipping non-UTF-8 output file {}", path.display()),
                }
            }
        }
    }
    out.sort_by(|a, b| a.1.cmp(&b.1));
    Ok(out)
}

async fn clear_dir(dir: &Path) -> std::io::Result<()> {
    tokio::fs::create_dir_all(dir).await?;
    let mut rd = tokio::fs::read_dir(dir).await?;
    while let Some(entry) = rd.next_entry().await? {
        let path = entry.path();
        if entry.file_type().await?.is_dir() {
            tokio::fs::remove_dir_all(&path).await?;
        } else {
            tokio::fs::remove_file(&path).await?;
        }
    }
    Ok(())
}
