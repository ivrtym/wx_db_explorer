//! 服务运行时状态：原生多账号管理、Lazy Init、按 `db_rel` 分片连接池与 `Name2Id` 缓存、`?fresh=true` 强一致旁路。

use anyhow::{anyhow, Result};
use rusqlite::Connection;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::sync::{broadcast, Mutex as AsyncMutex, Notify, RwLock};
use wx_db_explorer::paths::{self, Account};
use wx_db_explorer::query::shard::{is_message_shard_rel, name2id_map};
use wx_db_explorer::{self, Ctx};
use wx_db_types::{AccountSummary, AccountsResponse, DbEvent, DoctorReport};

#[derive(Debug, Clone)]
pub struct ServiceConfig {
    pub db_dir: Option<PathBuf>,
    pub account: Option<String>,
    pub keys_file: Option<PathBuf>,
    pub watch_debounce_ms: u64,
    pub watch_ceiling_ms: u64,
    pub fallback_sweep_secs: u64,
}

impl Default for ServiceConfig {
    fn default() -> Self {
        Self {
            db_dir: None,
            account: None,
            keys_file: None,
            watch_debounce_ms: 80,
            watch_ceiling_ms: 300,
            fallback_sweep_secs: 20,
        }
    }
}

pub struct CachedShard {
    pub conn: Connection,
    pub senders: Arc<HashMap<i64, String>>,
}

/// 按 `db_rel` 粒度的只读连接与 `Name2Id` 缓存池；不同分片各自独立加锁，互不阻塞。
#[derive(Default)]
pub struct DbPool {
    shards: Mutex<HashMap<String, Arc<Mutex<CachedShard>>>>,
}

impl DbPool {
    pub fn new() -> Self {
        Self::default()
    }

    /// 让单个 `db_rel` 的缓存连接失效（由 FsWatcher/DeltaExtractor 在刷新 WAL/解密文件后调用）。
    pub fn invalidate(&self, rel: &str) {
        if let Ok(mut map) = self.shards.lock() {
            map.remove(rel);
        }
    }

    pub fn clear(&self) {
        if let Ok(mut map) = self.shards.lock() {
            map.clear();
        }
    }

    pub fn cached_count(&self) -> usize {
        self.shards.lock().map(|m| m.len()).unwrap_or(0)
    }

    /// 以连接池或 `?fresh=true` 强一致模式访问某个 `db_rel`。
    pub fn with_shard<R>(
        &self,
        ctx: &Ctx,
        rel: &str,
        fresh: bool,
        f: impl FnOnce(&Connection, &HashMap<i64, String>) -> Result<R>,
    ) -> Result<R> {
        if fresh {
            let conn = ctx.open_current(rel)?;
            let senders = if is_message_shard_rel(rel) {
                name2id_map(&conn).unwrap_or_default()
            } else {
                HashMap::new()
            };
            return f(&conn, &senders);
        }

        let shard_arc = {
            let mut map = self
                .shards
                .lock()
                .map_err(|_| anyhow!("db pool lock poisoned"))?;
            if let Some(existing) = map.get(rel) {
                existing.clone()
            } else {
                let conn = ctx.open(rel)?;
                let senders = if is_message_shard_rel(rel) {
                    Arc::new(name2id_map(&conn).unwrap_or_default())
                } else {
                    Arc::new(HashMap::new())
                };
                let entry = Arc::new(Mutex::new(CachedShard { conn, senders }));
                map.insert(rel.to_string(), entry.clone());
                entry
            }
        };

        let guard = shard_arc
            .lock()
            .map_err(|_| anyhow!("shard lock poisoned for {rel}"))?;
        f(&guard.conn, &guard.senders)
    }

    /// 同时以有序加锁方式借用多个分片连接（复用连接池，避免反复 `open_ro` 与锁顺序死锁）。
    pub fn with_shards<R>(
        &self,
        ctx: &Ctx,
        rels: &[&str],
        fresh: bool,
        f: impl FnOnce(&HashMap<&str, &Connection>) -> Result<R>,
    ) -> Result<R> {
        let mut sorted: Vec<&str> = rels.to_vec();
        sorted.sort_unstable();
        sorted.dedup();

        if fresh {
            let mut conns: Vec<(&str, Connection)> = Vec::with_capacity(sorted.len());
            for &rel in &sorted {
                if ctx.has_key(rel) {
                    if let Ok(c) = ctx.open_current(rel) {
                        conns.push((rel, c));
                    }
                }
            }
            let map: HashMap<&str, &Connection> = conns.iter().map(|(r, c)| (*r, c)).collect();
            return f(&map);
        }

        let mut missing: Vec<&str> = Vec::new();
        {
            let map = self
                .shards
                .lock()
                .map_err(|_| anyhow!("db pool lock poisoned"))?;
            for &rel in &sorted {
                if !map.contains_key(rel) && ctx.has_key(rel) {
                    missing.push(rel);
                }
            }
        }

        let mut newly_opened: Vec<(&str, Arc<Mutex<CachedShard>>)> = Vec::new();
        for rel in missing {
            if let Ok(conn) = ctx.open(rel) {
                let senders = if is_message_shard_rel(rel) {
                    Arc::new(name2id_map(&conn).unwrap_or_default())
                } else {
                    Arc::new(HashMap::new())
                };
                newly_opened.push((rel, Arc::new(Mutex::new(CachedShard { conn, senders }))));
            }
        }

        let mut arcs: Vec<(&str, Arc<Mutex<CachedShard>>)> = Vec::with_capacity(sorted.len());
        {
            let mut map = self
                .shards
                .lock()
                .map_err(|_| anyhow!("db pool lock poisoned"))?;
            for (rel, arc) in newly_opened {
                map.entry(rel.to_string()).or_insert(arc);
            }
            for &rel in &sorted {
                if let Some(existing) = map.get(rel) {
                    arcs.push((rel, existing.clone()));
                }
            }
        }

        let mut guards = Vec::with_capacity(arcs.len());
        for (rel, arc) in &arcs {
            let guard = arc
                .lock()
                .map_err(|_| anyhow!("shard lock poisoned for {rel}"))?;
            guards.push((*rel, guard));
        }
        let conn_map: HashMap<&str, &Connection> =
            guards.iter().map(|(r, g)| (*r, &g.conn)).collect();
        f(&conn_map)
    }

    /// 同时打开多个分片用于跨分片归并（例如 `message_changes` / `friend_requests`），
    /// 避免在未知全部连接前过早释放锁，或按顺序持有各分片结果。
    pub fn collect_message_shards<T>(
        &self,
        ctx: &Ctx,
        fresh: bool,
        mut f: impl FnMut(&str, &Connection) -> Result<T>,
    ) -> Vec<(String, T)> {
        let mut out = Vec::new();
        for rel in ctx.message_shard_rels() {
            if let Ok(res) = self.with_shard(ctx, &rel, fresh, |conn, _| f(&rel, conn)) {
                out.push((rel, res));
            }
        }
        out
    }
}

pub struct LoadedDb {
    pub ctx: Arc<Ctx>,
    pub key_warning: Option<String>,
    pub pool: Arc<DbPool>,
    pub nick_name: String,
    pub alias: String,
    pub avatar_url: String,
}

impl LoadedDb {
    fn from_ctx(ctx: Ctx, key_warning: Option<String>) -> Arc<Self> {
        let (nick_name, alias, avatar_url) = ctx.self_profile();
        Arc::new(Self {
            ctx: Arc::new(ctx),
            key_warning,
            pool: Arc::new(DbPool::new()),
            nick_name,
            alias,
            avatar_url,
        })
    }
}

/// 带账号来源标识的广播事件，供 SSE 流按账号过滤并在 JSON 中附带 `account`/`wxid`。
#[derive(Debug, Clone)]
pub struct BroadcastEvent {
    pub account: String,
    pub wxid: String,
    pub event: DbEvent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AccountOrigin {
    Disk,
    Manual,
}

#[derive(Clone)]
struct AccountEntry {
    account: String,
    wxid: String,
    dir: PathBuf,
    last_mtime: u64,
    loaded: Option<Arc<LoadedDb>>,
    last_error: Option<String>,
    origin: AccountOrigin,
}

impl AccountEntry {
    fn from_loaded(
        loaded: Arc<LoadedDb>,
        dir: PathBuf,
        last_mtime: u64,
        origin: AccountOrigin,
    ) -> (Self, DoctorReport) {
        let rep = loaded.ctx.doctor_report(loaded.key_warning.clone());
        let entry = Self {
            account: rep.account.clone(),
            wxid: rep.wxid.clone(),
            dir,
            last_mtime,
            loaded: Some(loaded),
            last_error: None,
            origin,
        };
        (entry, rep)
    }

    fn to_summary(&self, active: bool) -> AccountSummary {
        if let Some(loaded) = &self.loaded {
            let rep = loaded.ctx.doctor_report(loaded.key_warning.clone());
            let ready = rep.keys_ok > 0 || rep.db_files == 0;
            AccountSummary {
                account: rep.account,
                wxid: rep.wxid,
                nick_name: loaded.nick_name.clone(),
                alias: loaded.alias.clone(),
                avatar_url: loaded.avatar_url.clone(),
                dir: self.dir.display().to_string(),
                db_files: rep.db_files,
                keys_ok: rep.keys_ok,
                wal_count: rep.wal_count,
                ready,
                active,
                last_mtime: self.last_mtime,
                cached_conns: loaded.pool.cached_count(),
                key_warning: rep.key_warning,
                error: self.last_error.clone(),
            }
        } else {
            AccountSummary {
                account: self.account.clone(),
                wxid: self.wxid.clone(),
                nick_name: String::new(),
                alias: String::new(),
                avatar_url: String::new(),
                dir: self.dir.display().to_string(),
                db_files: 0,
                keys_ok: 0,
                wal_count: 0,
                ready: false,
                active,
                last_mtime: self.last_mtime,
                cached_conns: 0,
                key_warning: None,
                error: self.last_error.clone(),
            }
        }
    }
}

#[derive(Debug, Clone)]
pub enum AccountLookupError {
    NotReady(String),
    NotFound(String),
}

pub struct ServiceState {
    pub config: ServiceConfig,
    accounts: RwLock<HashMap<String, AccountEntry>>,
    active_account: RwLock<Option<String>>,
    last_init_error: RwLock<Option<String>>,
    last_bg_scan: RwLock<HashMap<String, (Vec<i32>, u64)>>,
    init_lock: AsyncMutex<()>,
    events_tx: broadcast::Sender<BroadcastEvent>,
    watcher_notify: Arc<Notify>,
}

fn match_entry_key(map: &HashMap<String, AccountEntry>, selector: &str) -> Option<String> {
    let want = selector.trim();
    if want.is_empty() {
        return None;
    }
    if map.contains_key(want) {
        return Some(want.to_string());
    }
    if let Some((k, _)) = map.iter().find(|(_, e)| e.wxid == want) {
        return Some(k.clone());
    }
    if let Some((k, _)) = map
        .iter()
        .find(|(_, e)| e.loaded.as_ref().is_some_and(|l| !l.alias.is_empty() && l.alias == want))
    {
        return Some(k.clone());
    }
    // 前缀匹配时按账号目录名升序保证确定性
    let mut keys: Vec<&String> = map.keys().filter(|k| k.starts_with(want)).collect();
    keys.sort();
    keys.into_iter().next().cloned()
}

fn is_entry_unlocked(e: &AccountEntry) -> bool {
    e.loaded
        .as_ref()
        .map(|l| l.ctx.available() > 0 || l.ctx.db_files().is_empty())
        .unwrap_or(false)
}

fn keys_file_for_discovered(
    cfg: &ServiceConfig,
    acct: &Account,
    total_accounts: usize,
) -> Option<PathBuf> {
    match cfg.keys_file.as_ref() {
        Some(path) => {
            let matches_cfg_acct = cfg
                .account
                .as_deref()
                .map(|want| paths::matches_account_selector(acct, want))
                .unwrap_or(false);
            if matches_cfg_acct || total_accounts <= 1 {
                Some(path.clone())
            } else {
                None
            }
        }
        None => None,
    }
}

impl ServiceState {
    pub fn new(config: ServiceConfig) -> Arc<Self> {
        let (events_tx, _) = broadcast::channel(512);
        Arc::new(Self {
            config,
            accounts: RwLock::new(HashMap::new()),
            active_account: RwLock::new(None),
            last_init_error: RwLock::new(None),
            last_bg_scan: RwLock::new(HashMap::new()),
            init_lock: AsyncMutex::new(()),
            events_tx,
            watcher_notify: Arc::new(Notify::new()),
        })
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<BroadcastEvent> {
        self.events_tx.subscribe()
    }

    pub fn subscribe_watcher(&self) -> Arc<Notify> {
        self.watcher_notify.clone()
    }

    pub fn notify_watcher(&self) {
        self.watcher_notify.notify_one();
    }

    pub fn emit_account_event(&self, account: &str, wxid: &str, event: DbEvent) {
        let _ = self.events_tx.send(BroadcastEvent {
            account: account.to_string(),
            wxid: wxid.to_string(),
            event,
        });
    }

    pub fn emit_event(&self, ev: DbEvent) {
        let (account, wxid) = match &ev {
            DbEvent::DbReady { account, wxid, .. } => (account.clone(), wxid.clone()),
            _ => (String::new(), String::new()),
        };
        let _ = self.events_tx.send(BroadcastEvent {
            account,
            wxid,
            event: ev,
        });
    }

    pub async fn get_loaded(&self) -> Option<Arc<LoadedDb>> {
        self.get_loaded_for(None).await
    }

    pub async fn get_loaded_for(&self, selector: Option<&str>) -> Option<Arc<LoadedDb>> {
        let map = self.accounts.read().await;
        let key = match selector.map(str::trim).filter(|s| !s.is_empty()) {
            Some(sel) => match_entry_key(&map, sel)?,
            None => self.active_account.read().await.clone()?,
        };
        map.get(&key).and_then(|e| e.loaded.clone())
    }

    /// 返回当前所有已就绪（有 `LoadedDb`）的账号及其上下文，供多账号 watcher 并发监听。
    pub async fn ready_accounts(&self) -> Vec<(String, Arc<LoadedDb>)> {
        let map = self.accounts.read().await;
        let mut out: Vec<(String, Arc<LoadedDb>)> = map
            .values()
            .filter_map(|e| e.loaded.as_ref().map(|l| (e.account.clone(), l.clone())))
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    pub async fn last_error(&self) -> Option<String> {
        self.last_init_error.read().await.clone()
    }

    async fn is_manual_only(&self) -> bool {
        let map = self.accounts.read().await;
        !map.is_empty() && map.values().all(|e| e.origin == AccountOrigin::Manual)
    }

    /// 注入预构建的 `Ctx`（供测试或自定义初始化使用），将其设为活动账号并广播 `DbReady`。
    pub async fn install_ctx(&self, ctx: Ctx, key_warning: Option<String>) -> Arc<LoadedDb> {
        let dir = ctx.account_dir().to_path_buf();
        let last_mtime = paths::latest_mtime(&dir);
        let loaded = LoadedDb::from_ctx(ctx, key_warning);
        let (entry, rep) =
            AccountEntry::from_loaded(loaded.clone(), dir, last_mtime, AccountOrigin::Manual);
        {
            let mut map = self.accounts.write().await;
            map.insert(rep.account.clone(), entry);
        }
        *self.active_account.write().await = Some(rep.account.clone());
        *self.last_init_error.write().await = None;
        let ev_account = rep.account.clone();
        let ev_wxid = rep.wxid.clone();
        self.emit_account_event(
            &ev_account,
            &ev_wxid,
            DbEvent::DbReady {
                account: rep.account,
                wxid: rep.wxid,
                keys_ok: rep.keys_ok,
                db_files: rep.db_files,
            },
        );
        self.notify_watcher();
        loaded
    }

    /// 仅从磁盘密钥缓存快速加载已验真的账号（不触发 `/proc/<pid>/mem` 扫描），用于服务毫秒级启动。
    pub async fn try_init_cached_only(&self) -> Result<Arc<LoadedDb>, String> {
        let _guard = self.init_lock.lock().await;
        let cfg = self.config.clone();
        let disc_res = tokio::task::spawn_blocking(move || {
            let (root, discovered) = wx_db_explorer::discover_accounts(cfg.db_dir.as_deref())?;
            if discovered.is_empty() {
                return Err(anyhow!("{} 下没有含 db_storage 的账号目录", root.display()));
            }
            let total = discovered.len();
            let mut results = Vec::with_capacity(discovered.len());
            for acct in discovered {
                let mtime = acct.last_mtime();
                let kf = keys_file_for_discovered(&cfg, &acct, total);
                let (ctx, missing) =
                    wx_db_explorer::open_ctx_cached_for_account(&acct, kf.as_deref());
                let warn = if missing {
                    Some("部分或全部数据库密钥尚未缓存，等待后台扫描或登录".to_string())
                } else {
                    None
                };
                let loaded = LoadedDb::from_ctx(ctx, warn);
                results.push((acct, mtime, loaded));
            }
            Ok(results)
        })
        .await;

        let opened_list = match disc_res {
            Ok(Ok(list)) => list,
            Ok(Err(e)) => {
                let msg = e.to_string();
                *self.last_init_error.write().await = Some(msg.clone());
                return Err(msg);
            }
            Err(e) => {
                let msg = format!("cached init task panicked: {e}");
                *self.last_init_error.write().await = Some(msg.clone());
                return Err(msg);
            }
        };

        let mut ready_events = Vec::new();
        {
            let mut map = self.accounts.write().await;
            for (acct, last_mtime, loaded) in opened_list {
                let (entry, rep) =
                    AccountEntry::from_loaded(loaded, acct.dir, last_mtime, AccountOrigin::Disk);
                let name = entry.account.clone();
                let wxid = entry.wxid.clone();
                map.insert(name.clone(), entry);
                if rep.keys_ok > 0 || rep.db_files == 0 {
                    ready_events.push((name, wxid, rep));
                }
            }
        }

        let selected_name = {
            let map = self.accounts.read().await;
            let chosen = if let Some(pref) = self.config.account.as_deref() {
                match_entry_key(&map, pref)
            } else {
                let mut entries: Vec<&AccountEntry> = map.values().collect();
                entries.sort_by(|a, b| {
                    is_entry_unlocked(b)
                        .cmp(&is_entry_unlocked(a))
                        .then_with(|| b.last_mtime.cmp(&a.last_mtime))
                        .then_with(|| a.account.cmp(&b.account))
                });
                entries.into_iter().next().map(|e| e.account.clone())
            };
            drop(map);
            *self.active_account.write().await = chosen.clone();
            chosen
        };

        for (acct_name, wxid, rep) in ready_events {
            self.emit_account_event(
                &acct_name,
                &wxid,
                DbEvent::DbReady {
                    account: rep.account,
                    wxid: rep.wxid,
                    keys_ok: rep.keys_ok,
                    db_files: rep.db_files,
                },
            );
        }
        self.notify_watcher();

        let map = self.accounts.read().await;
        if let Some(name) = selected_name {
            if let Some(entry) = map.get(&name) {
                if let Some(loaded) = &entry.loaded {
                    return Ok(loaded.clone());
                }
            }
        }
        Err("暂无已缓存密钥的账号，等待后台扫描".to_string())
    }

    pub async fn has_locked_accounts(&self) -> bool {
        let map = self.accounts.read().await;
        map.values().any(|e| !is_entry_unlocked(e))
    }

    /// Lazy Init：探测并初始化所有账号（或指定单个账号）；失败时保留等待状态并返回 Err(reason)，不崩溃。
    pub async fn try_init(&self, force_reload: bool) -> Result<Arc<LoadedDb>, String> {
        self.try_init_for(force_reload, None).await
    }

    pub async fn try_init_for(
        &self,
        force_reload: bool,
        target_account: Option<&str>,
    ) -> Result<Arc<LoadedDb>, String> {
        let target_clean = target_account.map(str::trim).filter(|s| !s.is_empty());
        if !force_reload {
            if let Some(existing) = self.get_loaded_for(target_clean).await {
                return Ok(existing);
            }
        }

        let _guard = self.init_lock.lock().await;
        if !force_reload {
            if let Some(existing) = self.get_loaded_for(target_clean).await {
                return Ok(existing);
            }
        }

        let cfg = self.config.clone();
        let target_owned = target_clean.map(str::to_string);
        let disc_res = tokio::task::spawn_blocking(move || {
            let (root, discovered) = wx_db_explorer::discover_accounts(cfg.db_dir.as_deref())?;
            if discovered.is_empty() {
                return Err(anyhow!("{} 下没有含 db_storage 的账号目录", root.display()));
            }
            let total = discovered.len();
            let to_open: Vec<Account> = if let Some(ref want) = target_owned {
                let matched = discovered
                    .iter()
                    .find(|a| a.account == *want)
                    .or_else(|| discovered.iter().find(|a| a.wxid() == *want))
                    .or_else(|| discovered.iter().find(|a| a.account.starts_with(want.as_str())))
                    .cloned()
                    .ok_or_else(|| anyhow!("找不到账号目录：{want}"))?;
                vec![matched]
            } else {
                if let Some(ref pref) = cfg.account {
                    if !discovered
                        .iter()
                        .any(|a| paths::matches_account_selector(a, pref))
                    {
                        return Err(anyhow!("找不到账号目录：{pref}"));
                    }
                }
                discovered
            };

            let mut results = Vec::with_capacity(to_open.len());
            for acct in to_open {
                let mtime = acct.last_mtime();
                let kf = keys_file_for_discovered(&cfg, &acct, total);
                let opened = wx_db_explorer::open_ctx_for_account(&acct, kf.as_deref())
                    .map(|(ctx, warn)| LoadedDb::from_ctx(ctx, warn));
                results.push((acct, mtime, opened));
            }
            Ok(results)
        })
        .await;

        let opened_list = match disc_res {
            Ok(Ok(list)) => list,
            Ok(Err(e)) => {
                let msg = e.to_string();
                *self.last_init_error.write().await = Some(msg.clone());
                return Err(msg);
            }
            Err(e) => {
                let msg = format!("init task panicked: {e}");
                *self.last_init_error.write().await = Some(msg.clone());
                return Err(msg);
            }
        };

        let mut ready_events: Vec<(String, String, DoctorReport)> = Vec::new();
        {
            let mut map = self.accounts.write().await;
            if target_clean.is_none() && force_reload {
                // 全量重载时移除已经从磁盘消失的旧 Disk 账号条目（保留 Manual 测试注入条目）
                let present: HashSet<String> =
                    opened_list.iter().map(|(a, _, _)| a.account.clone()).collect();
                map.retain(|k, e| e.origin == AccountOrigin::Manual || present.contains(k));
            }

            for (acct, last_mtime, res) in opened_list {
                match res {
                    Ok(loaded) => {
                        let (entry, rep) = AccountEntry::from_loaded(
                            loaded,
                            acct.dir,
                            last_mtime,
                            AccountOrigin::Disk,
                        );
                        let name = entry.account.clone();
                        let wxid = entry.wxid.clone();
                        map.insert(name.clone(), entry);
                        ready_events.push((name, wxid, rep));
                    }
                    Err(e) => {
                        let err_msg = e.to_string();
                        map.insert(
                            acct.account.clone(),
                            AccountEntry {
                                account: acct.account.clone(),
                                wxid: acct.wxid(),
                                dir: acct.dir,
                                last_mtime,
                                loaded: None,
                                last_error: Some(err_msg),
                                origin: AccountOrigin::Disk,
                            },
                        );
                    }
                }
            }
        }

        // 选择/保留默认活动账号
        let selected_name = {
            let map = self.accounts.read().await;
            let current_active = self.active_account.read().await.clone();
            let chosen = if let Some(sel) = target_clean {
                match_entry_key(&map, sel)
            } else if let Some(cur) = current_active
                .as_deref()
                .and_then(|c| map.get(c))
                .filter(|e| e.loaded.is_some())
            {
                Some(cur.account.clone())
            } else if let Some(pref) = self.config.account.as_deref() {
                match_entry_key(&map, pref)
            } else {
                let mut entries: Vec<&AccountEntry> = map.values().collect();
                entries.sort_by(|a, b| {
                    is_entry_unlocked(b)
                        .cmp(&is_entry_unlocked(a))
                        .then_with(|| b.last_mtime.cmp(&a.last_mtime))
                        .then_with(|| a.account.cmp(&b.account))
                });
                entries.into_iter().next().map(|e| e.account.clone())
            };
            drop(map);
            if target_clean.is_none() || self.active_account.read().await.is_none() {
                *self.active_account.write().await = chosen.clone();
            }
            chosen
        };

        for (acct_name, wxid, rep) in ready_events {
            self.emit_account_event(
                &acct_name,
                &wxid,
                DbEvent::DbReady {
                    account: rep.account,
                    wxid: rep.wxid,
                    keys_ok: rep.keys_ok,
                    db_files: rep.db_files,
                },
            );
        }
        self.notify_watcher();

        let map = self.accounts.read().await;
        if let Some(name) = selected_name {
            if let Some(entry) = map.get(&name) {
                if let Some(loaded) = &entry.loaded {
                    *self.last_init_error.write().await = None;
                    return Ok(loaded.clone());
                }
                let reason = entry
                    .last_error
                    .clone()
                    .unwrap_or_else(|| format!("账号 {name} 初始化失败"));
                *self.last_init_error.write().await = Some(reason.clone());
                return Err(reason);
            }
        }
        let reason = "未检测到可用微信账号".to_string();
        *self.last_init_error.write().await = Some(reason.clone());
        Err(reason)
    }

    /// 后台兜底巡检调用：静默发现新登录的二号/多号目录或解锁之前缺密钥的账号，不影响已就绪账号连接池。
    pub async fn try_refresh_background_accounts(&self) {
        if self.is_manual_only().await {
            return;
        }
        let Ok(_guard) = self.init_lock.try_lock() else {
            return;
        };
        let existing_snapshot: HashMap<String, bool> = {
            let map = self.accounts.read().await;
            map.iter()
                .map(|(k, e)| (k.clone(), is_entry_unlocked(e)))
                .collect()
        };
        let prev_scans = self.last_bg_scan.read().await.clone();
        let cfg = self.config.clone();
        let res = tokio::task::spawn_blocking(move || {
            let Ok((_, discovered)) = wx_db_explorer::discover_accounts(cfg.db_dir.as_deref())
            else {
                return (Vec::new(), Vec::new());
            };
            let mut cur_pids = wx_db_explorer::proc::find_pids();
            cur_pids.sort_unstable();
            let total = discovered.len();
            let mut updated = Vec::new();
            let mut scanned = Vec::new();
            for acct in discovered {
                let already_unlocked = existing_snapshot
                    .get(&acct.account)
                    .copied()
                    .unwrap_or(false);
                if already_unlocked {
                    continue;
                }
                let mtime = acct.last_mtime();
                // 仅在微信进程集合或该账号 db_storage mtime 发生变化时才重扫 `/proc/<pid>/mem`，避免休眠旧号每 20s 重复扫内存
                if let Some((old_pids, old_mtime)) = prev_scans.get(&acct.account) {
                    if *old_pids == cur_pids && *old_mtime == mtime {
                        continue;
                    }
                }
                let kf = keys_file_for_discovered(&cfg, &acct, total);
                scanned.push((acct.account.clone(), cur_pids.clone(), mtime));
                if let Ok((ctx, warn)) = wx_db_explorer::open_ctx_for_account(&acct, kf.as_deref()) {
                    if !existing_snapshot.contains_key(&acct.account) || ctx.available() > 0 {
                        let loaded = LoadedDb::from_ctx(ctx, warn);
                        updated.push((acct, mtime, loaded));
                    }
                }
            }
            (updated, scanned)
        })
        .await;

        let Ok((updates, scanned)) = res else {
            return;
        };
        if !scanned.is_empty() {
            let mut bg = self.last_bg_scan.write().await;
            for (acct_name, pids, mtime) in scanned {
                bg.insert(acct_name, (pids, mtime));
            }
        }
        if updates.is_empty() {
            return;
        }
        let mut ready_events = Vec::new();
        {
            let mut map = self.accounts.write().await;
            for (acct, last_mtime, loaded) in updates {
                let (entry, rep) =
                    AccountEntry::from_loaded(loaded, acct.dir, last_mtime, AccountOrigin::Disk);
                let name = entry.account.clone();
                let wxid = entry.wxid.clone();
                map.insert(name.clone(), entry);
                ready_events.push((name, wxid, rep));
            }
        }
        if self.active_account.read().await.is_none() {
            if let Some((first, _, _)) = ready_events.first() {
                *self.active_account.write().await = Some(first.clone());
            }
        }
        for (acct_name, wxid, rep) in ready_events {
            self.emit_account_event(
                &acct_name,
                &wxid,
                DbEvent::DbReady {
                    account: rep.account,
                    wxid: rep.wxid,
                    keys_ok: rep.keys_ok,
                    db_files: rep.db_files,
                },
            );
        }
        self.notify_watcher();
    }

    /// 获取已就绪的活动 `LoadedDb`，若未就绪会尝试 Lazy Init。
    pub async fn require_loaded(&self) -> Result<Arc<LoadedDb>, String> {
        self.require_loaded_for(None).await.map_err(|e| match e {
            AccountLookupError::NotReady(m) | AccountLookupError::NotFound(m) => m,
        })
    }

    /// 按可选 `?account=` 解析并获取目标账号的 `LoadedDb`。
    pub async fn require_loaded_for(
        &self,
        selector: Option<&str>,
    ) -> Result<Arc<LoadedDb>, AccountLookupError> {
        let sel_clean = selector.map(str::trim).filter(|s| !s.is_empty());
        if let Some(loaded) = self.get_loaded_for(sel_clean).await {
            return Ok(loaded);
        }

        if let Some(sel) = sel_clean {
            let (has_any, matching_err) = {
                let map = self.accounts.read().await;
                let has_any = !map.is_empty();
                let err = match_entry_key(&map, sel).and_then(|k| {
                    map.get(&k).map(|e| {
                        e.last_error
                            .clone()
                            .unwrap_or_else(|| format!("账号 {k} 尚未就绪"))
                    })
                });
                (has_any, err)
            };
            if let Some(err) = matching_err {
                return Err(AccountLookupError::NotReady(err));
            }
            if has_any && self.is_manual_only().await {
                return Err(AccountLookupError::NotFound(format!("找不到账号：{sel}")));
            }
            // 未命中缓存时尝试惰性发现一次
            match self.try_init_for(false, Some(sel)).await {
                Ok(loaded) => Ok(loaded),
                Err(msg) => {
                    if msg.contains("找不到账号") {
                        Err(AccountLookupError::NotFound(msg))
                    } else {
                        Err(AccountLookupError::NotReady(msg))
                    }
                }
            }
        } else {
            self.try_init(false)
                .await
                .map_err(AccountLookupError::NotReady)
        }
    }

    /// 枚举当前已知账号（若尚未初始化则先尝试 Lazy Init 一次）。
    pub async fn accounts_snapshot(&self) -> AccountsResponse {
        if self.accounts.read().await.is_empty() {
            let _ = self.try_init(false).await;
        }
        let active = self.active_account.read().await.clone();
        let map = self.accounts.read().await;
        let mut list: Vec<AccountSummary> = map
            .values()
            .map(|e| {
                let is_active = active.as_deref() == Some(e.account.as_str());
                e.to_summary(is_active)
            })
            .collect();
        list.sort_by(|a, b| {
            b.active
                .cmp(&a.active)
                .then_with(|| b.ready.cmp(&a.ready))
                .then_with(|| b.last_mtime.cmp(&a.last_mtime))
                .then_with(|| a.account.cmp(&b.account))
        });
        AccountsResponse {
            active_account: active,
            accounts: list,
        }
    }

    /// 切换服务默认活动账号（供未显式传 `?account=` 的请求与 `/healthz` 使用）。
    pub async fn activate_account(&self, selector: &str) -> Result<AccountSummary, AccountLookupError> {
        let sel = selector.trim();
        if sel.is_empty() {
            return Err(AccountLookupError::NotFound("账号参数不能为空".to_string()));
        }
        if self.accounts.read().await.is_empty() {
            let _ = self.try_init(false).await;
        }
        let canonical = {
            let map = self.accounts.read().await;
            match_entry_key(&map, sel)
        };
        let canonical = match canonical {
            Some(c) => c,
            None => {
                if self.is_manual_only().await {
                    return Err(AccountLookupError::NotFound(format!("找不到账号：{sel}")));
                }
                match self.try_init_for(false, Some(sel)).await {
                    Ok(loaded) => loaded.ctx.account().to_string(),
                    Err(msg) => {
                        return if msg.contains("找不到账号") {
                            Err(AccountLookupError::NotFound(msg))
                        } else {
                            Err(AccountLookupError::NotReady(msg))
                        };
                    }
                }
            }
        };

        *self.active_account.write().await = Some(canonical.clone());
        let map = self.accounts.read().await;
        let entry = map
            .get(&canonical)
            .ok_or_else(|| AccountLookupError::NotFound(format!("找不到账号：{sel}")))?;
        Ok(entry.to_summary(true))
    }

    /// 根据可选 `?account=` 解析为规范账号标识（`(account, wxid)`），用于 SSE 过滤器。
    pub async fn resolve_selector_identity(&self, selector: &str) -> (Option<String>, String) {
        let map = self.accounts.read().await;
        if let Some(key) = match_entry_key(&map, selector) {
            if let Some(e) = map.get(&key) {
                return (Some(e.account.clone()), e.wxid.clone());
            }
        }
        (None, selector.trim().to_string())
    }

    pub async fn health_snapshot(&self) -> serde_json::Value {
        let active_name = self.active_account.read().await.clone();
        let map = self.accounts.read().await;
        let mut summaries: Vec<AccountSummary> = map
            .values()
            .map(|e| e.to_summary(active_name.as_deref() == Some(e.account.as_str())))
            .collect();
        summaries.sort_by(|a, b| {
            b.active
                .cmp(&a.active)
                .then_with(|| b.ready.cmp(&a.ready))
                .then_with(|| b.last_mtime.cmp(&a.last_mtime))
                .then_with(|| a.account.cmp(&b.account))
        });

        let active_loaded = active_name
            .as_deref()
            .and_then(|n| map.get(n))
            .and_then(|e| e.loaded.clone());
        let accounts_total = summaries.len();
        let accounts_ready = summaries.iter().filter(|a| a.ready).count();

        if let Some(loaded) = active_loaded {
            let rep: DoctorReport = loaded.ctx.doctor_report(loaded.key_warning.clone());
            serde_json::json!({
                "status": "ok",
                "ready": true,
                "account": rep.account,
                "wxid": rep.wxid,
                "nick_name": loaded.nick_name,
                "alias": loaded.alias,
                "avatar_url": loaded.avatar_url,
                "db_files": rep.db_files,
                "keys_ok": rep.keys_ok,
                "wal_count": rep.wal_count,
                "cached_conns": loaded.pool.cached_count(),
                "active_account": active_name,
                "accounts_total": accounts_total,
                "accounts_ready": accounts_ready,
                "accounts": summaries,
            })
        } else {
            serde_json::json!({
                "status": "waiting_for_wechat",
                "ready": false,
                "active_account": active_name,
                "accounts_total": accounts_total,
                "accounts_ready": accounts_ready,
                "accounts": summaries,
                "error": self.last_error().await,
            })
        }
    }
}
