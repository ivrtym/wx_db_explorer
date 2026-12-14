//! wx_db_explorer CLI 入口。

#[cfg(not(target_os = "linux"))]
compile_error!(
    "wx_db_explorer 目前仅支持 Linux。它通过 /proc/<pid>/mem 读取微信进程内存、\
     并使用 Unix 权限位保护密钥缓存；Windows/macOS 支持尚未实现。"
);

mod cli;

fn main() {
    #[cfg(unix)]
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }
    if let Err(e) = cli::run() {
        eprintln!("错误：{e}");
        std::process::exit(1);
    }
}
