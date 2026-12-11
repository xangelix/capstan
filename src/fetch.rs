//! Fetching a job's inputs (`inputs` on submit) into `$JOB_INPUT_DIR` before
//! the job command runs.
//!
//! Input URLs come from tenants, so by default the server refuses to fetch
//! from loopback, private, link-local and similar addresses: a tenant
//! shouldn't be able to point it at the host's own network (a cloud metadata
//! endpoint, an internal admin page). The check covers DNS answers, IP
//! literals and redirects. `INPUT_ALLOW_PRIVATE=true` lifts it, for local
//! setups where inputs live on a private object store.

use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::{StatusCode, Url};
use tokio::io::AsyncWriteExt;

use crate::job::{Input, Output};

/// Longest a download may go without receiving a byte.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);
const ATTEMPTS: u32 = 3;
const MAX_REDIRECTS: usize = 10;

pub fn client(allow_private: bool) -> reqwest::Client {
    let redirects = reqwest::redirect::Policy::custom(move |attempt| {
        if attempt.previous().len() >= MAX_REDIRECTS {
            attempt.error("too many redirects")
        } else if !allow_private && literal_non_public(attempt.url()) {
            attempt.error("redirect to a non-public address")
        } else {
            attempt.follow()
        }
    });
    reqwest::Client::builder()
        .dns_resolver(Arc::new(GuardedResolver { allow_private }))
        .redirect(redirects)
        .connect_timeout(Duration::from_secs(30))
        .user_agent(concat!("capstan/", env!("CARGO_PKG_VERSION")))
        .build()
        .expect("static reqwest config")
}

/// Check a submitted input or output: a safe file name and an http(s) URL.
/// The error names the entry, for the caller to prefix ("input …").
pub fn validate(name: &str, url: &str, allow_private: bool) -> Result<(), String> {
    let name_ok = !name.is_empty()
        && name.len() <= 128
        && !name.starts_with('.')
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if !name_ok {
        return Err(format!("name {name:?} must match [A-Za-z0-9._-]{{1,128}} and not start with '.'"));
    }
    let url = Url::parse(url).map_err(|e| format!("{name}: invalid URL: {e}"))?;
    if !matches!(url.scheme(), "http" | "https") || url.host().is_none() {
        return Err(format!("{name}: URL must be http(s) with a host"));
    }
    if !allow_private && literal_non_public(&url) {
        return Err(format!("{name}: URL points at a non-public address"));
    }
    Ok(())
}

/// The URL without its query string or credentials (presigned URLs carry
/// their signature in the query), for logs and error messages.
pub fn redact(url: &str) -> String {
    match Url::parse(url) {
        Ok(u) => {
            let port = u.port().map(|p| format!(":{p}")).unwrap_or_default();
            format!("{}://{}{port}{}", u.scheme(), u.host_str().unwrap_or("?"), u.path())
        }
        Err(_) => "<invalid url>".into(),
    }
}

/// Download every input into `dir`, writing progress to `progress` (best
/// effort). `limit` caps the total bytes (0 = none).
pub async fn fetch_all(
    client: &reqwest::Client,
    inputs: &[Input],
    dir: &Path,
    limit: u64,
    progress: &Path,
) -> Result<(), String> {
    tokio::fs::create_dir_all(dir).await.map_err(|e| format!("creating {}: {e}", dir.display()))?;
    let mut total = 0u64;
    for (i, input) in inputs.iter().enumerate() {
        let label = format!("fetching input {}/{} ({})", i + 1, inputs.len(), input.name);
        write_progress(progress, &label, None).await;
        let mut attempt = 0;
        let got = loop {
            attempt += 1;
            match fetch_one(client, input, &dir.join(&input.name), limit, total, progress, &label).await {
                Ok(n) => break n,
                Err(Failure::Permanent(e)) => return Err(e),
                Err(Failure::Transient(e)) if attempt >= ATTEMPTS => return Err(e),
                Err(Failure::Transient(e)) => {
                    tracing::warn!("{e} (attempt {attempt}, retrying)");
                    tokio::time::sleep(Duration::from_secs(2u64.pow(attempt))).await;
                }
            }
        };
        total += got;
        tracing::info!("fetched input {} ({got} bytes) from {}", input.name, redact(&input.url));
    }
    Ok(())
}

/// Upload a finished output to its URL: one `PUT`, at most 5 GiB, retried on
/// network errors, `5xx` and `429`. Returns the size.
pub async fn deliver(client: &reqwest::Client, path: &Path, output: &Output) -> Result<u64, String> {
    let what = format!("output {} ({})", output.name, redact(&output.url));
    let mut attempt = 0;
    loop {
        attempt += 1;
        let file = tokio::fs::File::open(path).await.map_err(|e| format!("{what}: {e}"))?;
        let len = file.metadata().await.map_err(|e| format!("{what}: {e}"))?.len();
        if len > crate::s3::MAX_PUT_BYTES {
            return Err(format!("{what} is larger than a single PUT allows (5 GiB)"));
        }
        let sent = client
            .put(&output.url)
            .header("content-length", len)
            .body(reqwest::Body::from(file))
            .send()
            .await;
        let failure = match sent {
            Ok(resp) if resp.status().is_success() => return Ok(len),
            Ok(resp) => {
                let status = resp.status();
                let msg = format!("delivering {what}: HTTP {status}");
                if !(status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS) {
                    return Err(msg);
                }
                msg
            }
            Err(e) => format!("delivering {what}: {}", error_chain(&e.without_url())),
        };
        if attempt >= ATTEMPTS {
            return Err(failure);
        }
        tracing::warn!("{failure} (attempt {attempt}, retrying)");
        tokio::time::sleep(Duration::from_secs(2u64.pow(attempt))).await;
    }
}

enum Failure {
    /// Retrying won't help (a 4xx: expired link, missing object; a limit).
    Permanent(String),
    Transient(String),
}

async fn fetch_one(
    client: &reqwest::Client,
    input: &Input,
    dest: &Path,
    limit: u64,
    already: u64,
    progress: &Path,
    label: &str,
) -> Result<u64, Failure> {
    let what = format!("input {} ({})", input.name, redact(&input.url));
    let resp = client
        .get(&input.url)
        .send()
        .await
        // `without_url`: reqwest's errors embed the full URL, signature and all.
        .map_err(|e| Failure::Transient(format!("fetching {what}: {}", error_chain(&e.without_url()))))?;
    let status = resp.status();
    if !status.is_success() {
        let msg = format!("fetching {what}: HTTP {status}");
        return Err(if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS {
            Failure::Transient(msg)
        } else {
            Failure::Permanent(msg)
        });
    }
    let length = resp.content_length();
    let over = |n: u64| limit > 0 && already + n > limit;
    if length.is_some_and(over) {
        return Err(Failure::Permanent(format!("{what} is larger than MAX_INPUT_BYTES ({limit})")));
    }

    let io = |e: std::io::Error| Failure::Transient(format!("writing {what}: {e}"));
    let mut file = tokio::fs::File::create(dest).await.map_err(io)?;
    let mut stream = resp.bytes_stream();
    let mut got = 0u64;
    let mut reported = Instant::now();
    loop {
        let chunk = match tokio::time::timeout(IDLE_TIMEOUT, stream.next()).await {
            Err(_) => return Err(Failure::Transient(format!("fetching {what}: stalled for {IDLE_TIMEOUT:?}"))),
            Ok(None) => break,
            Ok(Some(Err(e))) => {
                return Err(Failure::Transient(format!("fetching {what}: {}", error_chain(&e.without_url()))));
            }
            Ok(Some(Ok(chunk))) => chunk,
        };
        got += chunk.len() as u64;
        if over(got) {
            return Err(Failure::Permanent(format!("{what} is larger than MAX_INPUT_BYTES ({limit})")));
        }
        file.write_all(&chunk).await.map_err(io)?;
        if reported.elapsed() >= Duration::from_secs(1) {
            reported = Instant::now();
            let fraction = length.filter(|&l| l > 0).map(|l| got as f64 / l as f64);
            write_progress(progress, label, fraction).await;
        }
    }
    file.flush().await.map_err(io)?;
    if length.is_some_and(|l| l != got) {
        return Err(Failure::Transient(format!("fetching {what}: got {got} of {} bytes", length.unwrap_or(0))));
    }
    Ok(got)
}

/// Write `{"message": ..., "fraction": ...}` to the job's progress file,
/// atomically (temp file + rename) so a reader never sees half a file.
pub async fn write_progress(path: &Path, message: &str, fraction: Option<f64>) {
    let body = serde_json::json!({ "message": message, "fraction": fraction });
    let tmp = path.with_extension("tmp");
    let write = async {
        tokio::fs::write(&tmp, serde_json::to_vec(&body)?).await?;
        tokio::fs::rename(&tmp, path).await
    };
    if let Err(e) = write.await {
        tracing::debug!("writing progress {}: {e}", path.display());
    }
}

/// reqwest's top-level errors hide the cause ("error sending request").
fn error_chain(e: &dyn std::error::Error) -> String {
    let mut out = e.to_string();
    let mut source = e.source();
    while let Some(s) = source {
        out.push_str(": ");
        out.push_str(&s.to_string());
        source = s.source();
    }
    out
}

/// Resolves names like the system resolver, minus non-public addresses.
struct GuardedResolver {
    allow_private: bool,
}

impl Resolve for GuardedResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let allow_private = self.allow_private;
        Box::pin(async move {
            let host = name.as_str().to_owned();
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await?
                .filter(|a| allow_private || is_public(a.ip()))
                .collect();
            if addrs.is_empty() {
                return Err(format!(
                    "{host} resolves only to non-public addresses (INPUT_ALLOW_PRIVATE is off)"
                )
                .into());
            }
            Ok(Box::new(addrs.into_iter()) as Addrs)
        })
    }
}

fn literal_non_public(url: &Url) -> bool {
    match url.host() {
        Some(url::Host::Ipv4(ip)) => !is_public(IpAddr::V4(ip)),
        Some(url::Host::Ipv6(ip)) => !is_public(IpAddr::V6(ip)),
        _ => false,
    }
}

/// Globally routable unicast (a stable stand-in for `IpAddr::is_global`).
fn is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let [a, b, ..] = v4.octets();
            !(v4.is_private()
                || v4.is_loopback()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || v4.is_documentation()
                || v4.is_multicast()
                || a == 0
                || (a == 100 && (64..128).contains(&b)) // shared address space (CGNAT)
                || (a == 198 && (b == 18 || b == 19)) // benchmarking
                || a >= 240) // reserved
        }
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_public(IpAddr::V4(v4));
            }
            let first = v6.segments()[0];
            !(v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || (first & 0xfe00) == 0xfc00 // unique local
                || (first & 0xffc0) == 0xfe80 // link local
                || (first == 0x2001 && v6.segments()[1] == 0x0db8)) // documentation
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_addresses() {
        for ip in ["8.8.8.8", "1.1.1.1", "2606:4700:4700::1111"] {
            assert!(is_public(ip.parse().unwrap()), "{ip}");
        }
        for ip in [
            "127.0.0.1", "10.1.2.3", "172.16.0.1", "192.168.1.1", "169.254.169.254", "100.64.0.1",
            "0.0.0.0", "::1", "fd00::1", "fe80::1", "::ffff:127.0.0.1", "::ffff:10.0.0.1",
        ] {
            assert!(!is_public(ip.parse().unwrap()), "{ip}");
        }
    }

    #[test]
    fn input_validation() {
        assert!(validate("audio.flac", "https://example.com/a?X-Amz-Signature=s", false).is_ok());
        assert!(validate("../x", "https://example.com/a", false).is_err());
        assert!(validate(".hidden", "https://example.com/a", false).is_err());
        assert!(validate("a", "file:///etc/passwd", false).is_err());
        assert!(validate("a", "http://169.254.169.254/latest", false).is_err());
        assert!(validate("a", "http://127.0.0.1:9000/b/k", true).is_ok());
    }

    #[test]
    fn redaction_drops_the_query() {
        assert_eq!(
            redact("https://user:pw@r2.example.com/bucket/key.flac?X-Amz-Signature=secret"),
            "https://r2.example.com/bucket/key.flac"
        );
        assert_eq!(redact("http://127.0.0.1:9000/b/k?sig=1"), "http://127.0.0.1:9000/b/k");
    }
}
