mod config;
mod engine;
mod fetch;
mod http;
mod job;
mod s3;
mod store;
mod worker;

use std::sync::Arc;

fn main() -> std::io::Result<()> {
    // The runtime image is distroless (no shell, no curl), so the container
    // healthcheck is a subcommand of this binary.
    match std::env::args().nth(1).as_deref() {
        Some("healthcheck") => std::process::exit(healthcheck()),
        Some("--version" | "version") => {
            println!("capstan {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        _ => {}
    }

    // ntex logs through the `log` facade; tracing-subscriber bridges it.
    tracing_subscriber::fmt()
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout()))
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                "info,ntex=warn,ntex_server=warn,ntex_rt=warn,ntex_service=warn,ntex_io=warn".into()
            }),
        )
        .init();

    let cfg = match config::Config::from_env() {
        Ok(c) => c,
        Err(e) => {
            tracing::error!("config: {e}");
            std::process::exit(2);
        }
    };
    let listen = cfg.listen.clone();

    // Engine runtime: job runners, uploads, janitor, all S3 calls. It lives for the
    // whole process (stored in a static, never dropped).
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("engine")
        .build()?;
    let engine: Arc<engine::Engine> = match rt.block_on(engine::Engine::start(cfg)) {
        Ok(e) => e,
        Err(e) => {
            tracing::error!("startup: {e}");
            std::process::exit(1);
        }
    };
    let handle = rt.handle().clone();
    let _ = http::RUNTIME.set(rt);
    let _ = http::ENGINE.set(engine.clone());

    tracing::info!("listening on {listen}");
    let result = serve(listen);
    handle.block_on(engine.shutdown());
    result
}

/// `GET /healthz` on the local listener; exit 0 iff it answers 200.
fn healthcheck() -> i32 {
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpStream};
    use std::time::Duration;

    let listen = std::env::var("LISTEN_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".into());
    let port = listen.rsplit(':').next().and_then(|p| p.parse::<u16>().ok()).unwrap_or(8080);
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let check = || -> std::io::Result<bool> {
        let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(3))?;
        s.set_read_timeout(Some(Duration::from_secs(3)))?;
        s.write_all(b"GET /healthz HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
        let mut buf = [0u8; 32];
        let n = s.read(&mut buf)?;
        Ok(buf[..n].starts_with(b"HTTP/1.1 200") || buf[..n].starts_with(b"HTTP/1.0 200"))
    };
    match check() {
        Ok(true) => 0,
        Ok(false) => {
            eprintln!("unhealthy: non-200 from {addr}");
            1
        }
        Err(e) => {
            eprintln!("unhealthy: {addr}: {e}");
            1
        }
    }
}

/// `ntex::main` builds the ntex system (with SIGINT/SIGTERM handling) around this.
#[ntex::main(name = "capstan", signals = true)]
async fn serve(listen: String) -> std::io::Result<()> {
    http::serve(&listen).await
}
