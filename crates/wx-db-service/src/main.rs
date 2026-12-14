//! wx-db-service 独立守护进程入口（UDS 默认监听 + 可选 HTTP）。

#[cfg(not(target_os = "linux"))]
compile_error!("wx-db-service 仅支持 Linux。");

use anyhow::{Context, Result};
use clap::Parser;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::net::{TcpListener, UnixListener};
use tokio::sync::Notify;
use tracing::info;
use wx_db_service::{build_router, run_watcher_loop, ServiceConfig, ServiceState};

fn default_socket_path() -> PathBuf {
    if let Ok(rt) = std::env::var("XDG_RUNTIME_DIR") {
        if !rt.trim().is_empty() {
            return PathBuf::from(rt).join("wx-db.sock");
        }
    }
    let uid = unsafe { libc::getuid() };
    let run_user = PathBuf::from(format!("/run/user/{uid}"));
    if run_user.is_dir() {
        run_user.join("wx-db.sock")
    } else {
        std::env::temp_dir().join(format!("wx-db-{uid}.sock"))
    }
}

#[derive(Parser)]
#[command(
    name = "wx-db-service",
    version,
    about = "Event-driven WeChat 4.x DB local UDS/HTTP & SSE service"
)]
struct Cli {
    /// 显式指定 xwechat_files 根目录
    #[arg(long, env = "WX_DB_DIR")]
    db_dir: Option<PathBuf>,
    /// 账号目录名
    #[arg(long, env = "WX_ACCOUNT")]
    account: Option<String>,
    /// 密钥缓存文件
    #[arg(long, env = "WX_KEYS_FILE")]
    keys_file: Option<PathBuf>,
    /// Unix Domain Socket 监听路径（设空字符串可跳过 UDS；默认 $XDG_RUNTIME_DIR/wx-db.sock）
    #[arg(long, env = "WX_DB_SOCKET")]
    socket: Option<PathBuf>,
    /// HTTP 与查询网页监听地址（默认 127.0.0.1:9101，可用 --no-http 关闭）
    #[arg(long, env = "WX_DB_LISTEN", default_value = "127.0.0.1:9101")]
    listen: SocketAddr,
    /// 仅监听 UDS，不启动 HTTP 与查询网页端口
    #[arg(long)]
    no_http: bool,
    /// inotify 节流静默窗口（ms，50-150）
    #[arg(long, default_value_t = 80)]
    debounce_ms: u64,
    /// inotify 节流最大等待上限（ms）
    #[arg(long, default_value_t = 300)]
    ceiling_ms: u64,
    /// 20s 兜底全量 stat 巡检周期（秒）
    #[arg(long, default_value_t = 20)]
    sweep_secs: u64,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "wx_db_service=info,wx_db_explorer=info".into()),
        )
        .init();

    let cli = Cli::parse();
    let cfg = ServiceConfig {
        db_dir: cli.db_dir,
        account: cli.account,
        keys_file: cli.keys_file,
        watch_debounce_ms: cli.debounce_ms,
        watch_ceiling_ms: cli.ceiling_ms,
        fallback_sweep_secs: cli.sweep_secs,
    };

    let state = ServiceState::new(cfg);
    // 先仅凭磁盘缓存毫秒级热加载已解锁账号，避免 /proc/<pid>/mem 扫描阻塞 HTTP/UDS 监听；
    // 未缓存或新登录账号由后台 watcher 协程异步扫描解锁（Lazy Init -> 503 waiting_for_wechat）。
    if let Err(reason) = state.try_init_cached_only().await {
        info!(reason, "cached accounts not ready yet; starting HTTP/UDS and scanning in background");
    }

    let shutdown = Arc::new(Notify::new());
    let watcher_state = state.clone();
    let watcher_shutdown = shutdown.clone();
    let watcher_task = tokio::spawn(async move {
        run_watcher_loop(watcher_state, watcher_shutdown).await;
    });

    let app = build_router(state.clone());
    let mut serve_handles = Vec::new();

    let sock_path = cli.socket.unwrap_or_else(default_socket_path);
    if !sock_path.as_os_str().is_empty() {
        if let Some(parent) = sock_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if sock_path.exists() {
            let _ = std::fs::remove_file(&sock_path);
        }
        let listener = UnixListener::bind(&sock_path)
            .with_context(|| format!("failed to bind UDS at {}", sock_path.display()))?;
        std::fs::set_permissions(&sock_path, std::fs::Permissions::from_mode(0o600))?;
        info!(socket = %sock_path.display(), "wx-db-service UDS listening");
        let uds_app = app.clone();
        let uds_shutdown = shutdown.clone();
        serve_handles.push(tokio::spawn(async move {
            let _ = axum::serve(listener, uds_app)
                .with_graceful_shutdown(async move {
                    uds_shutdown.notified().await;
                })
                .await;
        }));
    }

    if !cli.no_http {
        let addr = cli.listen;
        let listener = TcpListener::bind(addr)
            .await
            .with_context(|| format!("failed to bind HTTP at {addr}"))?;
        info!(listen = %addr, web_ui = %format!("http://{addr}/"), "wx-db-service HTTP & Web UI listening");
        let http_shutdown = shutdown.clone();
        serve_handles.push(tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    http_shutdown.notified().await;
                })
                .await;
        }));
    }

    tokio::signal::ctrl_c().await?;
    info!("shutting down wx-db-service");
    shutdown.notify_waiters();
    for h in serve_handles {
        let _ = h.await;
    }
    let _ = watcher_task.await;
    Ok(())
}
