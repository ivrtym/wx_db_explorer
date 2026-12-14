//! wx_db_explorer —— 微信 4.x 本地数据库读取库与 CLI。

#[cfg(not(target_os = "linux"))]
compile_error!(
    "wx_db_explorer 目前仅支持 Linux。它通过 /proc/<pid>/mem 读取微信进程内存、\
     并使用 Unix 权限位保护密钥缓存；Windows/macOS 支持尚未实现。"
);

pub mod crypto;
pub mod decode;
pub mod keys;
pub mod media;
pub mod moment;
pub mod paths;
pub mod proc;
pub mod query;
pub mod store;
pub mod sync;

pub use wx_db_types as model;

use anyhow::{anyhow, Result};
use std::path::Path;

pub use query::Ctx;
pub use wx_db_types::{AccountSummary, AccountsResponse, DoctorReport};

/// 枚举 `xwechat_files` 下全部含 `db_storage` 的账号目录（按最新活跃度倒序）。
pub fn discover_accounts(db_dir: Option<&Path>) -> Result<(std::path::PathBuf, Vec<paths::Account>)> {
    paths::discover_accounts(db_dir)
}

/// 为指定 `paths::Account` 初始化只读数据库上下文（按账号隔离密钥与解密库缓存）。
pub fn open_ctx_for_account(
    acct: &paths::Account,
    keys_file: Option<&Path>,
) -> Result<(Ctx, Option<String>)> {
    let dbs = paths::db_files(&acct.dir);
    let cache = keys_file
        .map(Path::to_path_buf)
        .unwrap_or_else(|| keys::cache_file_for(&acct.account));
    let (keys, cfg_dwords, err) = keys::load_or_extract(&dbs, &cache)?;
    let ctx = Ctx::from_parts(
        acct.account.clone(),
        acct.dir.clone(),
        cfg_dwords,
        acct.wxid(),
        dbs,
        keys,
        store::Store::new(&acct.account),
    );
    Ok((ctx, err))
}

/// 仅从本地缓存快速构建只读上下文（不扫描 `/proc/<pid>/mem`），返回 `(ctx, missing_keys)`。
pub fn open_ctx_cached_for_account(
    acct: &paths::Account,
    keys_file: Option<&Path>,
) -> (Ctx, bool) {
    let dbs = paths::db_files(&acct.dir);
    let cache = keys_file
        .map(Path::to_path_buf)
        .unwrap_or_else(|| keys::cache_file_for(&acct.account));
    let (keys, cfg_dwords) = keys::load_cached_verified(&dbs, &cache);
    let missing_keys = dbs.iter().any(|d| !keys.contains_key(&d.rel));
    let warn = if missing_keys {
        Some("等待后台进程内存扫密钥".to_string())
    } else {
        None
    };
    let _ = warn;
    let ctx = Ctx::from_parts(
        acct.account.clone(),
        acct.dir.clone(),
        cfg_dwords,
        acct.wxid(),
        dbs,
        keys,
        store::Store::new(&acct.account),
    );
    (ctx, missing_keys)
}

/// 打开并初始化微信只读数据库上下文（自动探测目录、提取或命中缓存密钥）。
pub fn open_ctx(
    db_dir: Option<&Path>,
    account: Option<&str>,
    keys_file: Option<&Path>,
) -> Result<(Ctx, Option<String>)> {
    let root = paths::detect_root(db_dir)
        .ok_or_else(|| anyhow!("没找到 xwechat_files（可传 --db-dir）"))?;
    let acct = paths::pick_account(&root, account)?;
    open_ctx_for_account(&acct, keys_file)
}

/// 生成当前数据库上下文的只读诊断报告。
pub fn doctor_report(ctx: &Ctx, key_warning: Option<String>) -> DoctorReport {
    ctx.doctor_report(key_warning)
}
