//! HTTP API (ntex). Handlers only do auth/parsing; all I/O runs on the engine's
//! tokio runtime (ntex workers are single-threaded runtimes of their own).
//!
//! ```text
//! GET    /healthz                     no auth
//! GET    /status                       -> capacity (slots, running, queued)
//! POST   /jobs   {"params": <any json>, "inputs": [{"name", "url"}], "outputs": [{"name", "url"}]}
//!                [Idempotency-Key: <key>]  -> 202 job (200 if the key replayed a job)
//! GET    /jobs                         -> [job]   (no download URLs)
//! GET    /jobs/{id}?wait=<secs>        -> job     (long-poll; presigned URLs when done)
//! DELETE /jobs/{id}                    -> cancel if running, delete results if finished
//! ```

use std::future::Future;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use ntex::http::StatusCode;
use ntex::util::Bytes;
use ntex::web::{self, HttpRequest, HttpResponse};
use serde::Deserialize;

use crate::config::hash_key;
use crate::engine::{CancelResult, Engine, EngineError};

pub static ENGINE: OnceLock<Arc<Engine>> = OnceLock::new();
pub static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

fn engine() -> &'static Arc<Engine> {
    ENGINE.get().expect("engine initialised before serving")
}

/// Run a future on the engine runtime and await it from the ntex worker.
async fn on_engine<F, T>(f: F) -> Result<T, HttpResponse>
where
    F: Future<Output = Result<T, EngineError>> + Send + 'static,
    T: Send + 'static,
{
    let rt = RUNTIME.get().expect("runtime initialised before serving");
    match rt.spawn(f).await {
        Ok(Ok(v)) => Ok(v),
        Ok(Err(e)) => Err(error_response(e)),
        Err(e) => {
            tracing::error!("engine task failed: {e}");
            Err(err(StatusCode::INTERNAL_SERVER_ERROR, "internal error"))
        }
    }
}

fn err(status: StatusCode, msg: &str) -> HttpResponse {
    HttpResponse::builder(status).json(&serde_json::json!({ "error": msg }))
}

fn error_response(e: EngineError) -> HttpResponse {
    match e {
        EngineError::NotFound => err(StatusCode::NOT_FOUND, "job not found"),
        EngineError::BadRequest(msg) => err(StatusCode::BAD_REQUEST, &msg),
        EngineError::Conflict(msg) => err(StatusCode::CONFLICT, &msg),
        EngineError::QueueFull => {
            let mut r = err(StatusCode::SERVICE_UNAVAILABLE, "queue full, retry later");
            r.headers_mut().insert(
                ntex::http::header::RETRY_AFTER,
                ntex::http::header::HeaderValue::from_static("60"),
            );
            r
        }
        EngineError::Storage(e) => {
            tracing::error!("storage error: {e}");
            err(StatusCode::BAD_GATEWAY, "storage unavailable")
        }
    }
}

/// `Authorization: Bearer <key>` -> tenant name.
fn authenticate(req: &HttpRequest) -> Result<String, HttpResponse> {
    let key = req
        .headers()
        .get(ntex::http::header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "))
        .map(str::trim);
    // Lookup is by SHA-256 of the key, so timing reveals nothing useful about valid keys.
    match key.and_then(|k| engine().cfg.api_keys.get(&hash_key(k))) {
        Some(tenant) => Ok(tenant.clone()),
        None => Err(err(StatusCode::UNAUTHORIZED, "missing or invalid API key")),
    }
}

/// Job IDs are `{instance}.{uuid}`. Enforcing that keeps arbitrary input out
/// of object keys; another instance's job is simply not found here.
fn job_id(req: &HttpRequest) -> Result<String, HttpResponse> {
    let instance = &engine().cfg.instance;
    req.match_info()
        .get("id")
        .and_then(|s| s.split_once('.'))
        .filter(|(owner, _)| owner == instance)
        .and_then(|(_, uuid)| uuid::Uuid::parse_str(uuid).ok())
        .map(|u| format!("{instance}.{u}"))
        .ok_or_else(|| err(StatusCode::NOT_FOUND, "job not found"))
}

fn wait_param(req: &HttpRequest) -> Duration {
    let secs = req
        .query_string()
        .split('&')
        .find_map(|kv| kv.strip_prefix("wait="))
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    Duration::from_secs(secs).min(engine().cfg.max_wait)
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct SubmitBody {
    #[serde(default)]
    params: serde_json::Value,
    /// Files to fetch into `$JOB_INPUT_DIR` before the job runs.
    #[serde(default)]
    inputs: Vec<crate::job::Input>,
    /// Results to upload to these URLs instead of the server's bucket.
    #[serde(default)]
    outputs: Vec<crate::job::Output>,
}

macro_rules! tri {
    ($e:expr) => {
        match $e {
            Ok(v) => v,
            Err(resp) => return resp,
        }
    };
}

async fn submit(req: HttpRequest, body: Bytes) -> HttpResponse {
    let tenant = tri!(authenticate(&req));
    let parsed: SubmitBody = if body.iter().all(u8::is_ascii_whitespace) {
        SubmitBody::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(b) => b,
            Err(e) => return err(StatusCode::BAD_REQUEST, &format!("invalid JSON body: {e}")),
        }
    };
    let key = match req.headers().get("idempotency-key").map(|h| h.to_str()) {
        None => None,
        Some(Ok(k)) => Some(k.trim().to_string()),
        Some(Err(_)) => return err(StatusCode::BAD_REQUEST, "Idempotency-Key must be ASCII"),
    };
    let eng = engine().clone();
    let submitted =
        tri!(on_engine(async move { eng.submit(&tenant, parsed.params, parsed.inputs, parsed.outputs, key).await }).await);
    if submitted.replayed {
        let mut r = HttpResponse::Ok().json(&submitted.view);
        r.headers_mut().insert(
            ntex::http::header::HeaderName::from_static("idempotent-replayed"),
            ntex::http::header::HeaderValue::from_static("true"),
        );
        r
    } else {
        HttpResponse::builder(StatusCode::ACCEPTED).json(&submitted.view)
    }
}

async fn status(req: HttpRequest) -> HttpResponse {
    tri!(authenticate(&req));
    HttpResponse::Ok().json(&engine().status())
}

async fn get_job(req: HttpRequest) -> HttpResponse {
    let tenant = tri!(authenticate(&req));
    let id = tri!(job_id(&req));
    let wait = wait_param(&req);
    let eng = engine().clone();
    let view = tri!(on_engine(async move { eng.get(&tenant, &id, wait).await }).await);
    HttpResponse::Ok().json(&view)
}

async fn list_jobs(req: HttpRequest) -> HttpResponse {
    let tenant = tri!(authenticate(&req));
    let eng = engine().clone();
    let jobs = tri!(on_engine(async move { eng.list(&tenant).await }).await);
    HttpResponse::Ok().json(&jobs)
}

async fn delete_job(req: HttpRequest) -> HttpResponse {
    let tenant = tri!(authenticate(&req));
    let id = tri!(job_id(&req));
    let eng = engine().clone();
    match tri!(on_engine(async move { eng.cancel(&tenant, &id).await }).await) {
        CancelResult::Cancelling => HttpResponse::builder(StatusCode::ACCEPTED)
            .json(&serde_json::json!({ "status": "cancelling" })),
        CancelResult::Deleted => HttpResponse::NoContent().build(),
    }
}

pub async fn serve(listen: &str) -> std::io::Result<()> {
    // Params plus headroom for the envelope and the input URLs (presigned
    // URLs run to a couple of KB).
    let cfg = &engine().cfg;
    let body_limit = cfg.max_params_bytes + 4096 + cfg.max_inputs * 2 * 8192;
    web::HttpServer::new(async move |_| {
        web::App::new()
            .with_config(web::WebAppConfig::default().set_value(web::types::PayloadConfig::new(body_limit)))
            .service(web::resource("/healthz").route(web::get().to(async || "ok")))
            .service(web::resource("/status").route(web::get().to(status)))
            .service(
                web::resource("/jobs")
                    .route(web::post().to(submit))
                    .route(web::get().to(list_jobs)),
            )
            .service(
                web::resource("/jobs/{id}")
                    .route(web::get().to(get_job))
                    .route(web::delete().to(delete_job)),
            )
    })
    .bind(listen, ntex::SharedCfg::default())?
    .workers(cfg.http_workers)
    .run()
    .await
}
