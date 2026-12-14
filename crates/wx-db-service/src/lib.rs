//! wx-db-service —— 事件驱动的本地微信 4.x 数据库 HTTP/UDS 与 SSE 微服务。

#[cfg(not(target_os = "linux"))]
compile_error!("wx-db-service 依赖 Linux inotify 与 /proc/<pid>/mem，仅支持 Linux。");

pub mod server;
pub mod state;
pub mod watcher;

pub use server::build_router;
pub use state::{AccountLookupError, BroadcastEvent, ServiceConfig, ServiceState};
pub use watcher::{run_watcher_loop, Debouncer, DeltaExtractor};
