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
use axum::{http::HeaderValue, serve::ListenerExt};
use std::{
    env,
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, signal, sync::mpsc};
use tokio_util::task::TaskTracker;

// Explicit opt-in for the dashboard served on this node's own Tailscale
// listener. It does not add any cross-origin permissions.
fn tailnet_hosts(bind: SocketAddr, name: Option<String>) -> Result<Vec<HeaderValue>> {
    let Some(name) = name else {
        return Ok(Vec::new());
    };
    ensure!(
        matches!(bind.ip(), std::net::IpAddr::V4(ip) if u32::from(ip) >> 22 == u32::from(std::net::Ipv4Addr::new(100,64,0,0)) >> 22),
        "TICKACHE_TAILNET_HOST requires a specific Tailscale IPv4 listener in 100.64.0.0/10"
    );
    // Some browsers force HTTPS for single-label addresses.
    // Accept only the configured node, never a wildcard for its tailnet.
    let name = name.to_ascii_lowercase();
    let label = |s: &str| {
        (1..=63).contains(&s.len())
            && !s.starts_with('-')
            && !s.ends_with('-')
            && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    };
    let node = if let Some((node, tailnet)) = name.split_once('.') {
        ensure!(
            tailnet.strip_suffix(".ts.net").is_some_and(label),
            "Specify the full node.tailnet.ts.net name in TICKACHE_TAILNET_HOST"
        );
        node
    } else {
        name.as_str()
    };
    ensure!(
        label(node),
        "Invalid MagicDNS node in TICKACHE_TAILNET_HOST"
    );
    let port = if bind.port() == 80 {
        String::new()
    } else {
        format!(":{}", bind.port())
    };
    let mut hosts = vec![
        format!("{node}{port}").parse()?,
        format!("{}{port}", bind.ip()).parse()?,
    ];
    if name != node {
        hosts.push(format!("{name}{port}").parse()?);
    }
    Ok(hosts)
}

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

// Engine::shutdown has joined every writer before returning its first error.
// During an explicit restart the fresh runtime can recover a failed stream
// from its journal. An ordinary stop must still report a failed final sync.
fn drained(action: Action, result: Result<()>) -> Result<Action> {
    if let Err(error) = result {
        if action != Action::Restart {
            return Err(error);
        }
        tracing::error!(%error, "Writer failed during drain, restarting with journal recovery");
    }
    Ok(action)
}

async fn run(root: PathBuf, bind: SocketAddr, restarting: bool) -> Result<Action> {
    let notifier = watchdog::Notifier::connect()?;
    let listener = TcpListener::bind(bind)
        .await
        .context("Cannot bind API listener")?;
    let bound = listener.local_addr()?;
    // Small live frames should not wait for a previous frame's ACK.
    let listener = listener.tap_io(|socket| {
        if let Err(error) = socket.set_nodelay(true) {
            tracing::debug!(%error, "Cannot set TCP_NODELAY on API socket");
        }
    });
    let origins = origins(bound)?;
    let private_hosts = tailnet_hosts(bound, env::var("TICKACHE_TAILNET_HOST").ok())?;
    // Validate configuration now. History storage recovery runs separately
    // once the recorder has started and the API can report its progress.
    let history = api::HistoryQueue::deferred(&root)?;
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
        private_hosts,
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
    engine.drain_progress();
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
    engine.drain_progress();
    let mut remaining = jobs.len();
    loop {
        tokio::select! {
            _ = jobs.wait() => break,
            _ = tokio::time::sleep(Duration::from_secs(1)) => {
                let pending = jobs.len();
                if pending < remaining {
                    engine.drain_progress();
                    remaining = pending;
                }
            }
        }
    }
    drained(action, engine.shutdown().await)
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
    exchange::rest::init(&root)?;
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

#[cfg(test)]
mod tailnet_tests {
    use super::*;
    #[test]
    fn private_dashboard_requires_opt_in_and_a_tailnet_listener() {
        let bind = "100.64.0.1:8787".parse().unwrap();
        assert!(tailnet_hosts(bind, None).unwrap().is_empty());
        let allowed = tailnet_hosts(bind, Some("node".into())).unwrap();
        assert_eq!(allowed[0], "node:8787");
        assert_eq!(allowed[1], "100.64.0.1:8787");
        for addr in [
            "0.0.0.0:8787",
            "100.63.255.255:8787",
            "100.128.0.1:8787",
            "192.168.0.1:8787",
        ] {
            assert!(tailnet_hosts(addr.parse().unwrap(), Some("node".into())).is_err());
        }
        for name in [
            "",
            "node/path",
            "node:80",
            "other.example.org",
            "node..ts.net",
            "*.tailnet.ts.net",
            "node.a.b.ts.net",
            "node.example.ts.net.invalid",
        ] {
            assert!(tailnet_hosts(bind, Some(name.into())).is_err());
        }
    }

    #[test]
    fn private_dashboard_accepts_only_the_named_magicdns_node_and_ip() {
        let bind = "100.64.0.1:8787".parse().unwrap();
        let hosts = tailnet_hosts(bind, Some("Node.Example.ts.net".into())).unwrap();
        assert_eq!(hosts.len(), 3);
        assert_eq!(hosts[0], "node:8787");
        assert_eq!(hosts[1], "100.64.0.1:8787");
        assert_eq!(hosts[2], "node.example.ts.net:8787");
    }
}
