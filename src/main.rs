mod api;
mod download;
mod engine;
mod exchange;
mod files;
mod metrics;
mod model;
mod storage;
mod watchdog;

use anyhow::{Context, Result, ensure};
use api::{Action, App};
use axum::http::HeaderValue;
use std::{
    env,
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, signal, sync::mpsc};
use tokio_util::task::TaskTracker;

fn origins(bind: SocketAddr) -> Result<Vec<HeaderValue>> {
    let mut allowed = vec![
        format!("http://localhost:{}", bind.port()),
        format!("http://127.0.0.1:{}", bind.port()),
        format!("http://[::1]:{}", bind.port()),
    ];
    if let Ok(list) = env::var("TICKACHE_ORIGINS") {
        for origin in list.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let url = reqwest::Url::parse(origin)?;
            ensure!(
                matches!(url.scheme(), "https" | "http")
                    && url.origin().ascii_serialization() == origin,
                "Expected exact browser origin without a path in TICKACHE_ORIGINS"
            );
            allowed.push(origin.into());
        }
    }
    allowed
        .iter()
        .map(|v| Ok(HeaderValue::from_str(v)?))
        .collect()
}

async fn termination() {
    #[cfg(unix)]
    {
        let mut terminate =
            signal::unix::signal(signal::unix::SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {_ = signal::ctrl_c()=>(),_ = terminate.recv()=>()}
    }
    #[cfg(not(unix))]
    let _ = signal::ctrl_c().await;
}

async fn run(root: PathBuf, bind: SocketAddr, restarting: bool) -> Result<Action> {
    let notifier = watchdog::Notifier::connect()?;
    let listener = TcpListener::bind(bind)
        .await
        .context("Cannot bind API listener")?;
    let bound = listener.local_addr()?;
    let origins = origins(bound)?;
    let history = api::HistoryQueue::open(&root)?;
    let tokens = Arc::new(files::Tokens::load(&root)?);
    let adapters = exchange::adapters()?;
    let stop = tokio_util::sync::CancellationToken::new();
    let load = engine::Engine::load_guarded(root.clone(), adapters, stop.clone());
    let (engine, host) = notifier.restore(load, restarting).await?;
    let (control, mut commands) = mpsc::channel(1);
    let jobs = TaskTracker::new();
    let router = api::router(
        App {
            history,
            engine: engine.clone(),
            tokens,
            control,
            host,
            started: Instant::now(),
            jobs: jobs.clone(),
            stop: stop.clone(),
        },
        origins,
    );
    let mut server = tokio::spawn(
        axum::serve(listener, router)
            .with_graceful_shutdown(stop.clone().cancelled_owned())
            .into_future(),
    );
    let check = engine.clone();
    let _watchdog = notifier.start(move || check.healthy())?;
    tracing::info!(address=%bound,token_file=%root.join("token").display(),"APEX Tickache ready");
    let action = tokio::select! {
        _=termination()=>Action::Stop,
        cmd=commands.recv()=>cmd.unwrap_or(Action::Stop),
        result=&mut server=>{result??;Action::Stop},
    };
    tracing::info!(?action, "Draining HTTP requests and writers");
    stop.cancel();
    if !server.is_finished()
        && tokio::time::timeout(Duration::from_secs(10), &mut server)
            .await
            .is_err()
    {
        tracing::warn!("HTTP shutdown deadline reached");
        server.abort();
    }
    jobs.close();
    jobs.wait().await;
    engine.shutdown().await?;
    Ok(action)
}

fn main() -> Result<()> {
    if std::env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("--history-worker")) {
        return api::worker_main();
    }
    tracing_subscriber::fmt()
        .with_target(false)
        .with_ansi(false)
        .init();
    let root = env::var_os("TICKACHE_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| "data".into());
    let bind = env::var("TICKACHE_BIND")
        .unwrap_or_else(|_| "127.0.0.1:8787".into())
        .parse()?;
    let _lock = files::lock(&root)?;
    let mut restarting = false;
    loop {
        // A restart creates a new runtime, including fresh listeners, adapters,
        // timers and tasks. The process and its exclusive directory lock stay.
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        if runtime.block_on(run(root.clone(), bind, restarting))? == Action::Stop {
            return Ok(());
        }
        restarting = true;
    }
}
