//! The little S3 this server needs: put, get, delete and list objects, and
//! presign downloads. Requests are signed with AWS Signature Version 4
//! (aws-lc-rs for SHA-256 and HMAC) and sent path-style (`/{bucket}/{key}`),
//! which RustFS, R2, MinIO and AWS all accept.

use std::fmt;
use std::path::Path;
use std::time::SystemTime;

use aws_lc_rs::{digest, hmac};
use reqwest::{Method, StatusCode, Url};

/// SHA-256 of an empty body, the payload hash of every bodiless request.
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
/// Streamed file uploads are not hashed up front.
const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";
/// The largest object a single PUT may create.
pub const MAX_PUT_BYTES: u64 = 5 * 1024 * 1024 * 1024;

#[derive(Debug)]
pub enum Error {
    /// The store answered with an error status.
    Status(StatusCode, String),
    /// The request didn't get an answer (connection, timeout, ...).
    Transport(String),
    Io(std::io::Error),
    /// A response that isn't what S3 sends.
    Protocol(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Status(status, body) => write!(f, "HTTP {status}: {}", body.trim()),
            Error::Transport(e) => write!(f, "request failed: {e}"),
            Error::Io(e) => write!(f, "{e}"),
            Error::Protocol(e) => write!(f, "unexpected response: {e}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e)
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// One entry of a listing.
pub struct Object {
    pub key: String,
}

pub struct Client {
    http: reqwest::Client,
    /// Where requests go (`http://rustfs:9000`).
    endpoint: Url,
    /// Where clients fetch presigned URLs from; signed into them.
    public_endpoint: Url,
    bucket: String,
    region: String,
    access_key: String,
    secret_key: String,
}

impl Client {
    pub fn new(
        endpoint: &str,
        public_endpoint: &str,
        bucket: &str,
        region: &str,
        access_key: &str,
        secret_key: &str,
    ) -> std::result::Result<Self, String> {
        let parse = |name: &str, raw: &str| -> std::result::Result<Url, String> {
            let url = Url::parse(raw).map_err(|e| format!("{name} {raw:?}: {e}"))?;
            if !matches!(url.scheme(), "http" | "https") || url.host().is_none() {
                return Err(format!("{name} must be an http(s) URL"));
            }
            if url.path() != "/" || url.query().is_some() {
                return Err(format!("{name} must be just scheme://host[:port], got {raw:?}"));
            }
            Ok(url)
        };
        Ok(Client {
            http: reqwest::Client::builder()
                .connect_timeout(std::time::Duration::from_secs(10))
                .build()
                .map_err(|e| format!("http client: {e}"))?,
            endpoint: parse("S3_ENDPOINT", endpoint)?,
            public_endpoint: parse("S3_PUBLIC_ENDPOINT", public_endpoint)?,
            bucket: bucket.to_string(),
            region: region.to_string(),
            access_key: access_key.to_string(),
            secret_key: secret_key.to_string(),
        })
    }

    pub async fn put_bytes(&self, key: &str, body: Vec<u8>, content_type: &str) -> Result<()> {
        let hash = hex(digest::digest(&digest::SHA256, &body).as_ref());
        let len = body.len() as u64;
        self.send(Method::PUT, key, &[], &hash, Some((reqwest::Body::from(body), len, content_type)))
            .await
            .map(drop)
    }

    /// Stream a file into `key`; returns its size. At most [`MAX_PUT_BYTES`].
    pub async fn put_file(&self, key: &str, path: &Path, content_type: &str) -> Result<u64> {
        let file = tokio::fs::File::open(path).await?;
        let len = file.metadata().await?.len();
        if len > MAX_PUT_BYTES {
            return Err(Error::Protocol(format!("{} is larger than a single PUT allows (5 GiB)", path.display())));
        }
        self.send(Method::PUT, key, &[], UNSIGNED_PAYLOAD, Some((reqwest::Body::from(file), len, content_type)))
            .await?;
        Ok(len)
    }

    /// The object's bytes, or `None` if there is no such object.
    pub async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        match self.send(Method::GET, key, &[], EMPTY_SHA256, None).await {
            Ok(resp) => Ok(Some(resp.bytes().await.map_err(|e| Error::Transport(e.to_string()))?.to_vec())),
            Err(Error::Status(StatusCode::NOT_FOUND, _)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Delete `key`; deleting a missing object is not an error.
    pub async fn delete(&self, key: &str) -> Result<()> {
        match self.send(Method::DELETE, key, &[], EMPTY_SHA256, None).await {
            Ok(_) | Err(Error::Status(StatusCode::NOT_FOUND, _)) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Every object under `prefix` (ListObjectsV2, all pages).
    pub async fn list(&self, prefix: &str) -> Result<Vec<Object>> {
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut query = vec![("list-type", "2".to_string()), ("prefix", prefix.to_string())];
            if let Some(t) = &token {
                query.push(("continuation-token", t.clone()));
            }
            let resp = self.send(Method::GET, "", &query, EMPTY_SHA256, None).await?;
            let xml = resp.text().await.map_err(|e| Error::Transport(e.to_string()))?;
            let page = parse_list(&xml)?;
            out.extend(page.objects);
            match page.next {
                Some(next) => token = Some(next),
                None => return Ok(out),
            }
        }
    }

    /// Fails unless the bucket exists and the credentials can list it.
    pub async fn check_bucket(&self) -> Result<()> {
        let query = [("list-type", "2".to_string()), ("max-keys", "1".to_string())];
        self.send(Method::GET, "", &query, EMPTY_SHA256, None).await.map(drop)
    }

    /// Create the bucket (in the endpoint's default region).
    pub async fn create_bucket(&self) -> Result<()> {
        self.send(Method::PUT, "", &[], EMPTY_SHA256, None).await.map(drop)
    }

    /// A URL that lets anyone `GET` `key` for `expires_secs` (max 7 days),
    /// addressed to the public endpoint. Signing is local: no request is made.
    pub fn presign_get(&self, key: &str, expires_secs: u32) -> String {
        let now = AmzTime::now();
        let host = host_header(&self.public_endpoint);
        let path = self.path(key);
        let creds = Credentials { access_key: &self.access_key, secret_key: &self.secret_key, region: &self.region };
        let query = presign_query(&creds, &now, &host, &path, expires_secs.clamp(1, 7 * 24 * 3600));
        format!("{}{}?{query}", self.public_endpoint.as_str().trim_end_matches('/'), path)
    }

    fn path(&self, key: &str) -> String {
        if key.is_empty() { format!("/{}", self.bucket) } else { format!("/{}/{}", self.bucket, uri_encode(key, false)) }
    }

    async fn send(
        &self,
        method: Method,
        key: &str,
        query: &[(&str, String)],
        payload_hash: &str,
        body: Option<(reqwest::Body, u64, &str)>,
    ) -> Result<reqwest::Response> {
        let now = AmzTime::now();
        let path = self.path(key);
        let canonical_query = canonical_query(query.iter().map(|(k, v)| (*k, v.as_str())));
        let mut headers = vec![
            ("host".to_string(), host_header(&self.endpoint)),
            ("x-amz-content-sha256".to_string(), payload_hash.to_string()),
            ("x-amz-date".to_string(), now.stamp.clone()),
        ];
        if let Some((_, _, content_type)) = &body {
            headers.push(("content-type".to_string(), content_type.to_string()));
        }
        let creds = Credentials { access_key: &self.access_key, secret_key: &self.secret_key, region: &self.region };
        let authorization = authorization(&creds, &now, method.as_str(), &path, &canonical_query, &headers, payload_hash);

        let mut url = format!("{}{path}", self.endpoint.as_str().trim_end_matches('/'));
        if !canonical_query.is_empty() {
            url = format!("{url}?{canonical_query}");
        }
        let mut req = self.http.request(method, url).header("authorization", authorization);
        for (name, value) in headers.iter().filter(|(n, _)| n != "host") {
            req = req.header(name, value);
        }
        if let Some((body, len, _)) = body {
            req = req.header("content-length", len).body(body);
        }
        let resp = req.send().await.map_err(|e| Error::Transport(e.without_url().to_string()))?;
        let status = resp.status();
        if status.is_success() {
            return Ok(resp);
        }
        // S3 errors are XML: <Error><Code>NoSuchBucket</Code><Message>…</Message></Error>.
        let text = resp.text().await.unwrap_or_default();
        let detail = match (tag(&text, "Code"), tag(&text, "Message")) {
            (Some(code), Some(message)) => format!("{code}: {message}"),
            (Some(code), None) => code,
            _ => text.chars().take(256).collect(),
        };
        Err(Error::Status(status, detail))
    }
}

struct Credentials<'a> {
    access_key: &'a str,
    secret_key: &'a str,
    region: &'a str,
}

/// The request time in SigV4's two formats.
struct AmzTime {
    /// `20130524T000000Z`
    stamp: String,
    /// `20130524`
    date: String,
}

impl AmzTime {
    fn now() -> Self {
        let secs = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
        Self::at(secs)
    }

    fn at(unix: u64) -> Self {
        let (days, rem) = (unix / 86_400, unix % 86_400);
        let (y, m, d) = civil_from_days(days as i64);
        let date = format!("{y:04}{m:02}{d:02}");
        let stamp = format!("{date}T{:02}{:02}{:02}Z", rem / 3600, rem / 60 % 60, rem % 60);
        AmzTime { stamp, date }
    }
}

/// Days since 1970-01-01 to (year, month, day), proleptic Gregorian
/// (Howard Hinnant's `civil_from_days`).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

fn host_header(url: &Url) -> String {
    match url.port() {
        Some(port) => format!("{}:{port}", url.host_str().unwrap_or_default()),
        None => url.host_str().unwrap_or_default().to_string(),
    }
}

/// SigV4 URI encoding: unreserved characters stay, everything else is
/// `%XX`; `/` stays in paths and is encoded in query components.
fn uri_encode(s: &str, encode_slash: bool) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(b as char),
            b'/' if !encode_slash => out.push('/'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// Query parameters encoded and sorted, as both the URL and the signature use them.
fn canonical_query<'a>(params: impl Iterator<Item = (&'a str, &'a str)>) -> String {
    let mut pairs: Vec<(String, String)> = params.map(|(k, v)| (uri_encode(k, true), uri_encode(v, true))).collect();
    pairs.sort();
    pairs.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("&")
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn hmac_sha256(key: &[u8], data: &str) -> Vec<u8> {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), data.as_bytes()).as_ref().to_vec()
}

fn scope(creds: &Credentials<'_>, time: &AmzTime) -> String {
    format!("{}/{}/s3/aws4_request", time.date, creds.region)
}

/// The SigV4 signature of a canonical request.
fn signature(creds: &Credentials<'_>, time: &AmzTime, canonical_request: &str) -> String {
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        time.stamp,
        scope(creds, time),
        hex(digest::digest(&digest::SHA256, canonical_request.as_bytes()).as_ref())
    );
    let k_date = hmac_sha256(format!("AWS4{}", creds.secret_key).as_bytes(), &time.date);
    let k_region = hmac_sha256(&k_date, creds.region);
    let k_service = hmac_sha256(&k_region, "s3");
    let k_signing = hmac_sha256(&k_service, "aws4_request");
    hex(&hmac_sha256(&k_signing, &string_to_sign))
}

/// The `Authorization` header for a request. `headers` are lowercase names
/// (all of them signed, `host` included).
fn authorization(
    creds: &Credentials<'_>,
    time: &AmzTime,
    method: &str,
    path: &str,
    canonical_query: &str,
    headers: &[(String, String)],
    payload_hash: &str,
) -> String {
    let mut headers: Vec<&(String, String)> = headers.iter().collect();
    headers.sort();
    let canonical_headers: String = headers.iter().map(|(n, v)| format!("{n}:{}\n", v.trim())).collect();
    let signed_headers = headers.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>().join(";");
    let canonical_request =
        format!("{method}\n{path}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}");
    format!(
        "AWS4-HMAC-SHA256 Credential={}/{},SignedHeaders={signed_headers},Signature={}",
        creds.access_key,
        scope(creds, time),
        signature(creds, time, &canonical_request)
    )
}

/// The query string of a presigned GET (signature last).
fn presign_query(creds: &Credentials<'_>, time: &AmzTime, host: &str, path: &str, expires: u32) -> String {
    let credential = format!("{}/{}", creds.access_key, scope(creds, time));
    let expires = expires.to_string();
    let query = canonical_query(
        [
            ("X-Amz-Algorithm", "AWS4-HMAC-SHA256"),
            ("X-Amz-Credential", credential.as_str()),
            ("X-Amz-Date", time.stamp.as_str()),
            ("X-Amz-Expires", expires.as_str()),
            ("X-Amz-SignedHeaders", "host"),
        ]
        .into_iter(),
    );
    let canonical_request = format!("GET\n{path}\n{query}\nhost:{host}\n\nhost\n{UNSIGNED_PAYLOAD}");
    format!("{query}&X-Amz-Signature={}", signature(creds, time, &canonical_request))
}

struct ListPage {
    objects: Vec<Object>,
    /// The continuation token, when the listing is truncated.
    next: Option<String>,
}

/// The few fields of a ListObjectsV2 response we use.
fn parse_list(xml: &str) -> Result<ListPage> {
    let mut objects = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find("<Contents>") {
        let after = &rest[start..];
        let end = after.find("</Contents>").ok_or_else(|| Error::Protocol("unterminated <Contents>".into()))?;
        let entry = &after[..end];
        let key = tag(entry, "Key").ok_or_else(|| Error::Protocol("<Contents> without <Key>".into()))?;
        objects.push(Object { key });
        rest = &after[end..];
    }
    let truncated = tag(xml, "IsTruncated").as_deref() == Some("true");
    let next = if truncated {
        Some(tag(xml, "NextContinuationToken").ok_or_else(|| Error::Protocol("truncated listing without a token".into()))?)
    } else {
        None
    };
    Ok(ListPage { objects, next })
}

/// The unescaped text of the first `<name>…</name>` in `xml`.
fn tag(xml: &str, name: &str) -> Option<String> {
    let open = format!("<{name}>");
    let start = xml.find(&open)? + open.len();
    let len = xml[start..].find(&format!("</{name}>"))?;
    Some(
        xml[start..start + len]
            .replace("&lt;", "<")
            .replace("&gt;", ">")
            .replace("&quot;", "\"")
            .replace("&apos;", "'")
            .replace("&amp;", "&"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    // The examples from AWS's "Signature Version 4 signing" docs for S3.
    const CREDS: Credentials<'static> = Credentials {
        access_key: "AKIAIOSFODNN7EXAMPLE",
        secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        region: "us-east-1",
    };

    fn example_time() -> AmzTime {
        AmzTime::at(1_369_353_600) // 2013-05-24T00:00:00Z
    }

    #[test]
    fn dates() {
        let t = example_time();
        assert_eq!((t.stamp.as_str(), t.date.as_str()), ("20130524T000000Z", "20130524"));
        assert_eq!(AmzTime::at(951_782_400).date, "20000229");
        assert_eq!(AmzTime::at(0).stamp, "19700101T000000Z");
    }

    #[test]
    fn signs_a_get_like_the_aws_example() {
        let headers = vec![
            ("host".to_string(), "examplebucket.s3.amazonaws.com".to_string()),
            ("range".to_string(), "bytes=0-9".to_string()),
            ("x-amz-content-sha256".to_string(), EMPTY_SHA256.to_string()),
            ("x-amz-date".to_string(), "20130524T000000Z".to_string()),
        ];
        let auth = authorization(&CREDS, &example_time(), "GET", "/test.txt", "", &headers, EMPTY_SHA256);
        assert_eq!(
            auth,
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,\
             SignedHeaders=host;range;x-amz-content-sha256;x-amz-date,\
             Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
    }

    #[test]
    fn presigns_like_the_aws_example() {
        let query = presign_query(&CREDS, &example_time(), "examplebucket.s3.amazonaws.com", "/test.txt", 86_400);
        assert!(query.ends_with(
            "&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"
        ), "{query}");
    }

    #[test]
    fn encodes_like_sigv4() {
        assert_eq!(uri_encode("jobs/a b/c+d~e.f", false), "jobs/a%20b/c%2Bd~e.f");
        assert_eq!(uri_encode("a/b", true), "a%2Fb");
        assert_eq!(canonical_query([("prefix", "jobs/x/"), ("list-type", "2")].into_iter()), "list-type=2&prefix=jobs%2Fx%2F");
    }

    #[test]
    fn parses_a_listing() {
        let xml = "<ListBucketResult><IsTruncated>true</IsTruncated>\
            <Contents><Key>jobs/a&amp;b/manifest.json</Key><Size>12</Size></Contents>\
            <Contents><Key>jobs/c</Key><Size>3</Size></Contents>\
            <NextContinuationToken>tok/1=</NextContinuationToken></ListBucketResult>";
        let page = parse_list(xml).unwrap();
        let keys: Vec<_> = page.objects.iter().map(|o| o.key.as_str()).collect();
        assert_eq!(keys, ["jobs/a&b/manifest.json", "jobs/c"]);
        assert_eq!(page.next.as_deref(), Some("tok/1="));
        let last = parse_list("<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>").unwrap();
        assert!(last.objects.is_empty() && last.next.is_none());
    }
}
