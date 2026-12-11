//! Persistent workers (`JOB_MODE=worker`): `MAX_CONCURRENT_JOBS` long-lived
//! processes of `JOB_COMMAND` that load their expensive state once (say, a
//! model into GPU memory) and then run job after job.
//!
//! The protocol is JSON lines:
//!
//! ```text
//! worker -> server  {"ready": true}            once, when it can take jobs
//! server -> worker  {"id": …, "params": "/scratch/…/params.json", …}   one job
//! worker -> server  {"ok": true} | {"ok": false, "error": "why"}       its outcome
//! ```
//!
//! A job request carries the same paths the per-job mode passes as env vars
//! (`params`, `input_dir`, `output_dir`, `progress`, `error_file`, `work_dir`)
//! plus `id`, `tenant` and `attempt`. A worker runs one job at a time.
//!
//! Stdout lines that aren't protocol messages are treated as log output, so a
//! library printing to stdout can't derail the protocol. Stderr is the log:
//! while a job runs, both go to its `job.log`. A worker that is killed
//! (cancel, timeout) or dies is replaced by a fresh one.

use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

use crate::config::SECRET_ENV;


/// Where a worker's log lines go while it runs a job.
type LogSink = Arc<Mutex<Option<File>>>;

pub struct Worker {
    pub slot: usize,
    child: Child,
    stdin: ChildStdin,
    stdout: Lines<BufReader<ChildStdout>>,
    log: LogSink,
}

/// One job, as sent to a worker.
#[derive(Serialize)]
pub struct Request<'a> {
    pub id: &'a str,
    pub tenant: &'a str,
    pub attempt: u32,
    pub work_dir: &'a Path,
    pub params: &'a Path,
    pub input_dir: &'a Path,
    pub output_dir: &'a Path,
    pub progress: &'a Path,
    pub error_file: &'a Path,
}

#[derive(Deserialize)]
struct Message {
    #[serde(default)]
    ready: bool,
    ok: Option<bool>,
    #[serde(default)]
    error: Option<String>,
}

/// How a job on a worker ended.
pub enum Reply {
    Ok,
    Failed(Option<String>),
    /// The worker exited (or its stdout closed) before answering.
    Died(String),
}

impl Worker {
    /// Start a worker and wait until it reports ready (or `timeout`).
    pub async fn start(command: &Path, scratch: &Path, slot: usize, timeout: Duration) -> Result<Worker, String> {
        let mut cmd = Command::new(command);
        cmd.current_dir(scratch)
            .env("JOB_WORKER_SLOT", slot.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            // Own process group, so killing it takes its children too.
            .process_group(0)
            .kill_on_drop(true);
        for k in SECRET_ENV {
            cmd.env_remove(k);
        }
        let mut child = cmd.spawn().map_err(|e| format!("starting {}: {e}", command.display()))?;
        let stdin = child.stdin.take().expect("piped");
        let stdout = BufReader::new(child.stdout.take().expect("piped")).lines();
        let stderr = BufReader::new(child.stderr.take().expect("piped")).lines();
        let log: LogSink = Arc::new(Mutex::new(None));
        tokio::spawn(forward(stderr, slot, log.clone()));
        let mut worker = Worker { slot, child, stdin, stdout, log };

        let ready = async {
            loop {
                match worker.next_message().await {
                    Some(m) if m.ready => return Ok(()),
                    Some(_) => continue,
                    None => return Err(worker.exit_reason().await),
                }
            }
        };
        match tokio::time::timeout(timeout, ready).await {
            Ok(Ok(())) => {
                tracing::info!(worker = slot, pid = worker.pid(), "worker ready");
                Ok(worker)
            }
            Ok(Err(e)) => Err(format!("worker {slot} exited before it was ready: {e}")),
            Err(_) => {
                worker.kill().await;
                Err(format!("worker {slot} was not ready within {}s", timeout.as_secs()))
            }
        }
    }

    pub fn pid(&self) -> u32 {
        self.child.id().unwrap_or(0)
    }

    /// Send a job; its log lines go to `log_path` until [`Worker::finish`].
    pub async fn send(&mut self, request: &Request<'_>, log_path: &Path) -> Result<(), String> {
        let file = File::create(log_path).map_err(|e| format!("creating {}: {e}", log_path.display()))?;
        *self.log.lock().unwrap() = Some(file);
        let mut line = serde_json::to_vec(request).expect("request serializes");
        line.push(b'\n');
        self.stdin.write_all(&line).await.map_err(|e| format!("sending the job to worker {}: {e}", self.slot))?;
        self.stdin.flush().await.map_err(|e| format!("sending the job to worker {}: {e}", self.slot))
    }

    /// Wait for the outcome of the job just sent.
    pub async fn reply(&mut self) -> Reply {
        loop {
            match self.next_message().await {
                Some(Message { ok: Some(true), .. }) => return Reply::Ok,
                Some(Message { ok: Some(false), error, .. }) => return Reply::Failed(error),
                Some(_) => continue,
                None => return Reply::Died(self.exit_reason().await),
            }
        }
    }

    /// Stop routing log lines to the finished job's log.
    pub fn finish(&self) {
        if let Some(mut file) = self.log.lock().unwrap().take() {
            let _ = file.flush();
        }
    }

    /// SIGTERM the worker's process group, SIGKILL after a grace period.
    pub async fn kill(&mut self) {
        if let Some(pid) = self.child.id() {
            let pgid = -(pid as i32);
            unsafe { libc::kill(pgid, libc::SIGTERM) };
            if tokio::time::timeout(Duration::from_secs(10), self.child.wait()).await.is_err() {
                unsafe { libc::kill(pgid, libc::SIGKILL) };
                let _ = self.child.wait().await;
            } else {
                unsafe { libc::kill(pgid, libc::SIGKILL) };
            }
        }
        self.finish();
    }

    /// The next protocol message on stdout; other lines go to the log.
    /// `None` once stdout closes.
    async fn next_message(&mut self) -> Option<Message> {
        loop {
            let line = self.stdout.next_line().await.ok().flatten()?;
            let trimmed = line.trim();
            if trimmed.starts_with('{')
                && let Ok(message) = serde_json::from_str::<Message>(trimmed)
                && (message.ready || message.ok.is_some())
            {
                return Some(message);
            }
            write_log(&self.log, self.slot, &line);
        }
    }

    async fn exit_reason(&mut self) -> String {
        match tokio::time::timeout(Duration::from_secs(5), self.child.wait()).await {
            Ok(Ok(status)) => format!("worker exited with {status}"),
            Ok(Err(e)) => format!("worker lost: {e}"),
            Err(_) => {
                self.kill().await;
                "worker closed its output and was killed".into()
            }
        }
    }
}

async fn forward(mut lines: Lines<BufReader<tokio::process::ChildStderr>>, slot: usize, log: LogSink) {
    while let Ok(Some(line)) = lines.next_line().await {
        write_log(&log, slot, &line);
    }
}

/// Append to the running job's log if there is one, else the server's log.
fn write_log(sink: &LogSink, slot: usize, line: &str) {
    let mut guard = sink.lock().unwrap();
    match guard.as_mut() {
        Some(file) => {
            let _ = writeln!(file, "{line}");
        }
        None => tracing::info!(worker = slot, "{line}"),
    }
}
