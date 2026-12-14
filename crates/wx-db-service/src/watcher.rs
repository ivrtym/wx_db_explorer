//! Linux `inotify` + 节流合并（Debouncer）+ `DeltaExtractor` + 20s `stat` 兜底巡检。

use crate::state::{DbPool, ServiceState};
use anyhow::{anyhow, Result};
use rusqlite::Connection;
use std::collections::{BTreeSet, HashMap};
use std::ffi::OsStr;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, UNIX_EPOCH};
use tokio::io::unix::AsyncFd;
use tokio::sync::Notify;
use tracing::{debug, info, warn};
use wx_db_explorer::moment;
use wx_db_explorer::query::shard::is_message_shard_rel;
use wx_db_explorer::{paths, query, sync, Ctx};
use wx_db_types::{DbEvent, FriendRequest, MessageChangesCursor};

// ---------------------------------------------------------------------------
// Per-db_rel Debouncer（quiet window 50-150ms, ceiling 300ms）
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct DirtyEntry {
    first_at: Instant,
    last_at: Instant,
}

#[derive(Debug)]
pub struct Debouncer {
    quiet_window: Duration,
    max_ceiling: Duration,
    pending: HashMap<String, DirtyEntry>,
}

impl Debouncer {
    pub fn new(quiet_ms: u64, ceiling_ms: u64) -> Self {
        let quiet = Duration::from_millis(quiet_ms.clamp(50, 150));
        let ceiling = Duration::from_millis(ceiling_ms.max(quiet_ms.clamp(50, 150)));
        Self {
            quiet_window: quiet,
            max_ceiling: ceiling,
            pending: HashMap::new(),
        }
    }

    pub fn push(&mut self, rel: impl Into<String>, now: Instant) {
        let rel = rel.into();
        self.pending
            .entry(rel)
            .and_modify(|e| e.last_at = now)
            .or_insert(DirtyEntry {
                first_at: now,
                last_at: now,
            });
    }

    pub fn next_deadline(&self) -> Option<Instant> {
        self.pending
            .values()
            .map(|e| (e.last_at + self.quiet_window).min(e.first_at + self.max_ceiling))
            .min()
    }

    pub fn drain_ready(&mut self, now: Instant) -> Vec<String> {
        let mut ready = Vec::new();
        self.pending.retain(|rel, e| {
            let due = (e.last_at + self.quiet_window).min(e.first_at + self.max_ceiling);
            if now >= due {
                ready.push(rel.clone());
                false
            } else {
                true
            }
        });
        ready.sort();
        ready
    }

    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }
}

// ---------------------------------------------------------------------------
// Linux inotify 封装
// ---------------------------------------------------------------------------

struct InotifyFd(OwnedFd);

impl InotifyFd {
    fn new() -> Result<Self> {
        let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        if fd < 0 {
            return Err(anyhow!(
                "inotify_init1 failed: {}",
                std::io::Error::last_os_error()
            ));
        }
        Ok(Self(unsafe { OwnedFd::from_raw_fd(fd) }))
    }

    fn add_watch(&self, path: &Path, mask: u32) -> Result<i32> {
        let mut bytes = path.as_os_str().as_bytes().to_vec();
        bytes.push(0);
        let wd = unsafe {
            libc::inotify_add_watch(self.0.as_raw_fd(), bytes.as_ptr() as *const _, mask)
        };
        if wd < 0 {
            return Err(anyhow!(
                "inotify_add_watch({}) failed: {}",
                path.display(),
                std::io::Error::last_os_error()
            ));
        }
        Ok(wd)
    }
}

impl AsFd for InotifyFd {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.0.as_fd()
    }
}

impl AsRawFd for InotifyFd {
    fn as_raw_fd(&self) -> RawFd {
        self.0.as_raw_fd()
    }
}

const WATCH_MASK: u32 = libc::IN_CLOSE_WRITE
    | libc::IN_MODIFY
    | libc::IN_MOVED_TO
    | libc::IN_CREATE
    | libc::IN_DELETE
    | libc::IN_DELETE_SELF;

struct WatchTable {
    root_dir: PathBuf,
    wd_to_dir: HashMap<i32, PathBuf>,
    dir_to_wd: HashMap<PathBuf, i32>,
}

impl WatchTable {
    fn new(root_dir: PathBuf, fd: &InotifyFd) -> Self {
        let mut wt = Self {
            root_dir,
            wd_to_dir: HashMap::new(),
            dir_to_wd: HashMap::new(),
        };
        wt.rearm_recursive(fd);
        wt
    }

    fn watch_dir(&mut self, fd: &InotifyFd, dir: &Path) {
        if self.dir_to_wd.contains_key(dir) {
            return;
        }
        if let Ok(wd) = fd.add_watch(dir, WATCH_MASK) {
            self.dir_to_wd.insert(dir.to_path_buf(), wd);
            self.wd_to_dir.insert(wd, dir.to_path_buf());
        }
    }

    fn rearm_recursive(&mut self, fd: &InotifyFd) {
        let mut stack = vec![self.root_dir.clone()];
        while let Some(dir) = stack.pop() {
            if !dir.is_dir() {
                continue;
            }
            self.watch_dir(fd, &dir);
            if let Ok(rd) = std::fs::read_dir(&dir) {
                for ent in rd.flatten() {
                    let p = ent.path();
                    if p.is_dir() {
                        stack.push(p);
                    }
                }
            }
        }
    }
}

/// 将文件系统路径归一为相对于 `db_storage` 的 `*.db` 相对路径（`foo.db-wal` -> `foo.db`）。
pub fn map_path_to_db_rel(db_storage_root: &Path, full_path: &Path) -> Option<String> {
    let rel = full_path.strip_prefix(db_storage_root).ok()?;
    let mut s = rel.to_string_lossy().replace('\\', "/");
    if let Some(base) = s.strip_suffix("-wal") {
        s = base.to_string();
    } else if let Some(base) = s.strip_suffix("-shm") {
        let _ = base;
        return None;
    }
    if s.ends_with(".db") {
        Some(s)
    } else {
        None
    }
}

enum PollBatch {
    Events {
        rels: Vec<String>,
        overflow: bool,
    },
    WouldBlock,
}

fn read_inotify_batch(fd: &InotifyFd, table: &mut WatchTable, db_storage_root: &Path) -> PollBatch {
    let mut buf = vec![0u8; 32 * 1024];
    let n = unsafe { libc::read(fd.as_raw_fd(), buf.as_mut_ptr() as *mut _, buf.len()) };
    if n < 0 {
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::WouldBlock {
            return PollBatch::WouldBlock;
        }
        return PollBatch::Events {
            rels: Vec::new(),
            overflow: true,
        };
    }
    let len = n as usize;
    let hdr_sz = std::mem::size_of::<libc::inotify_event>();
    let mut off = 0usize;
    let mut rels = BTreeSet::new();
    let mut overflow = false;

    while off + hdr_sz <= len {
        let ev = unsafe { &*(buf.as_ptr().add(off) as *const libc::inotify_event) };
        let name_len = ev.len as usize;
        let name_slice = if name_len > 0 && off + hdr_sz + name_len <= len {
            let raw = &buf[off + hdr_sz..off + hdr_sz + name_len];
            let nul = raw.iter().position(|&b| b == 0).unwrap_or(raw.len());
            Some(OsStr::from_bytes(&raw[..nul]))
        } else {
            None
        };
        off += hdr_sz + name_len;

        if (ev.mask & libc::IN_Q_OVERFLOW) != 0 {
            overflow = true;
            continue;
        }

        let Some(dir) = table.wd_to_dir.get(&ev.wd).cloned() else {
            continue;
        };
        if let Some(name) = name_slice {
            let child = dir.join(name);
            if (ev.mask & libc::IN_ISDIR) != 0
                && (ev.mask & (libc::IN_CREATE | libc::IN_MOVED_TO)) != 0
            {
                table.rearm_recursive(fd);
            }
            if let Some(rel) = map_path_to_db_rel(db_storage_root, &child) {
                rels.insert(rel);
            }
        }
    }

    PollBatch::Events {
        rels: rels.into_iter().collect(),
        overflow,
    }
}

// ---------------------------------------------------------------------------
// DeltaExtractor: stat 巡检 + WAL 刷新 + 缓存失效 + 事件差量提取
// ---------------------------------------------------------------------------

#[derive(Default)]
pub struct DeltaExtractor {
    stat_cache: HashMap<String, (u64, u64)>,
    msg_cursor: Option<MessageChangesCursor>,
    seen_friend_reqs: HashMap<String, (i64, String, String)>,
    last_moment_tid: Option<i64>,
    contact_hash: Option<Vec<(String, String, String)>>,
    seeded: bool,
}

fn db_fingerprint(db_path: &Path) -> (u64, u64) {
    let wal = paths::wal_sidecar(db_path);
    let stat_of = |p: &Path| -> (u64, u64) {
        let Ok(m) = std::fs::metadata(p) else {
            return (0, 0);
        };
        let ns = m
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        (ns, m.len())
    };
    let (dm, dl) = stat_of(db_path);
    let (wm, wl) = stat_of(&wal);
    (dm ^ wm.rotate_left(13), dl.wrapping_add(wl))
}

fn friend_req_key(r: &FriendRequest) -> String {
    if !r.username.is_empty() {
        r.username.clone()
    } else {
        r.encrypt_username.clone()
    }
}

impl DeltaExtractor {
    pub fn new() -> Self {
        Self::default()
    }

    fn update_stats(&mut self, ctx: &Ctx) -> Vec<String> {
        let mut changed = Vec::new();
        for db in ctx.db_files() {
            if !ctx.has_key(&db.rel) {
                continue;
            }
            let fp = db_fingerprint(&db.path);
            let prev = self.stat_cache.insert(db.rel.clone(), fp);
            if prev.is_some_and(|p| p != fp) {
                changed.push(db.rel.clone());
            }
        }
        changed
    }

    /// 首次基线打点：定位消息最新游标、好友申请快照、朋友圈 max_tid、联系人基线，不重放历史。
    pub fn seed(&mut self, ctx: &Ctx, pool: &DbPool) {
        self.stat_cache.clear();
        for db in ctx.db_files() {
            self.stat_cache
                .insert(db.rel.clone(), db_fingerprint(&db.path));
        }

        if let Ok(page) = self.query_message_changes(
            ctx,
            pool,
            &query::MessageChangesOpts {
                seed: true,
                limit: 1,
                include_hidden: true,
                ..Default::default()
            },
        ) {
            self.msg_cursor = MessageChangesCursor::decode(&page.next_cursor).ok();
        }

        if let Ok(reqs) = self.query_friend_requests(ctx, pool, 200) {
            self.seen_friend_reqs.clear();
            for r in reqs {
                self.seen_friend_reqs
                    .insert(friend_req_key(&r), (r.create_time, r.status, r.greeting));
            }
        }

        if let Ok(moms) = self.query_moments_recent(ctx, pool, 1) {
            self.last_moment_tid = Some(moms.first().map(|m| m.tid).unwrap_or(0));
        }

        if let Ok(ct) = self.query_contacts_raw(ctx, pool) {
            self.contact_hash = Some(ct);
        }

        self.seeded = true;
    }

    /// 巡检全部已注册数据库文件的 `(mtime, size)`（包括 `-wal`），返回发生变化等待提取的 `db_rel`。
    pub fn scan_changed_rels(&mut self, ctx: &Ctx) -> Vec<String> {
        self.update_stats(ctx)
    }

    /// 对变动的 `db_rel` 列表执行增量 WAL 刷新、缓存失效，并提取/广播域事件。
    pub fn process_dirty_rels(
        &mut self,
        ctx: &Ctx,
        pool: &DbPool,
        dirty_rels: &[String],
        emit: &mut impl FnMut(DbEvent),
    ) {
        if dirty_rels.is_empty() {
            return;
        }
        if !self.seeded {
            self.seed(ctx, pool);
        }

        let mut touch_messages = false;
        let mut touch_friends = false;
        let mut touch_contacts = false;
        let mut touch_moments = false;

        for rel in dirty_rels {
            if ctx.has_key(rel) {
                match ctx.refresh_rel(rel, false) {
                    Ok(out) => {
                        debug!(rel, strategy = ?out.strategy, applied_frames = out.applied_frames, "refreshed db");
                        pool.invalidate(rel);
                    }
                    Err(e) => {
                        warn!(rel, error = %e, "refresh_rel failed, invalidating cache anyway");
                        pool.invalidate(rel);
                    }
                }
            }
            if let Some(db) = ctx.db_files().iter().find(|d| d.rel == *rel) {
                self.stat_cache
                    .insert(rel.clone(), db_fingerprint(&db.path));
            }

            if is_message_shard_rel(rel) || rel == "session/session.db" {
                touch_messages = true;
            }
            if rel == "general/general.db" || rel == "contact/contact.db" {
                touch_friends = true;
            }
            if rel == "contact/contact.db" {
                touch_contacts = true;
            }
            if rel == "sns/sns.db" {
                touch_moments = true;
            }
        }

        if touch_messages {
            self.extract_messages(ctx, pool, emit);
        }
        if touch_friends {
            self.extract_friend_requests(ctx, pool, emit);
        }
        if touch_contacts {
            self.extract_contact_changes(ctx, pool, emit);
        }
        if touch_moments {
            self.extract_moments(ctx, pool, emit);
        }
    }

    fn extract_messages(
        &mut self,
        ctx: &Ctx,
        pool: &DbPool,
        emit: &mut impl FnMut(DbEvent),
    ) {
        let mut guard = 0usize;
        loop {
            guard += 1;
            if guard > 16 {
                break;
            }
            let prev_seq = self.msg_cursor.as_ref().map(|c| c.sort_seq).unwrap_or(0);
            let opts = query::MessageChangesOpts {
                cursor: self.msg_cursor.clone(),
                limit: 100,
                include_hidden: true,
                ..Default::default()
            };
            let Ok(page) = self.query_message_changes(ctx, pool, &opts) else {
                break;
            };
            if page.items.is_empty() {
                if let Ok(nc) = MessageChangesCursor::decode(&page.next_cursor) {
                    self.msg_cursor = Some(nc);
                }
                break;
            }
            if let Some(first) = page.items.first() {
                if sync::is_gap(prev_seq, first.sort_seq) {
                    emit(DbEvent::Gap {
                        chat: first.chat.clone(),
                        before_seq: prev_seq,
                        after_seq: first.sort_seq,
                        shard: first.shard.clone(),
                        db_rel: first.shard.clone(),
                    });
                }
            }
            for msg in page.items {
                let cursor = MessageChangesCursor {
                    sort_seq: msg.sort_seq,
                    chat: msg.chat.clone(),
                    local_id: msg.local_id,
                };
                emit(DbEvent::Message {
                    message: msg,
                    cursor: cursor.clone(),
                });
                self.msg_cursor = Some(cursor);
            }
            if let Ok(nc) = MessageChangesCursor::decode(&page.next_cursor) {
                self.msg_cursor = Some(nc);
            }
            if !page.has_more {
                break;
            }
        }
    }

    fn extract_friend_requests(
        &mut self,
        ctx: &Ctx,
        pool: &DbPool,
        emit: &mut impl FnMut(DbEvent),
    ) {
        let Ok(reqs) = self.query_friend_requests(ctx, pool, 100) else {
            return;
        };
        for req in reqs {
            let key = friend_req_key(&req);
            if key.is_empty() {
                continue;
            }
            let cur_sig = (req.create_time, req.status.clone(), req.greeting.clone());
            let changed = match self.seen_friend_reqs.get(&key) {
                None => true,
                Some(prev) => prev != &cur_sig,
            };
            if changed {
                self.seen_friend_reqs.insert(key, cur_sig);
                emit(DbEvent::FriendRequest { request: req });
            }
        }
    }

    fn extract_contact_changes(
        &mut self,
        ctx: &Ctx,
        pool: &DbPool,
        emit: &mut impl FnMut(DbEvent),
    ) {
        let Ok(now) = self.query_contacts_raw(ctx, pool) else {
            return;
        };
        if let Some(ref prev) = self.contact_hash {
            let prev_map: HashMap<&str, (&str, &str)> = prev
                .iter()
                .map(|(u, n, r)| (u.as_str(), (n.as_str(), r.as_str())))
                .collect();
            let now_map: HashMap<&str, (&str, &str)> = now
                .iter()
                .map(|(u, n, r)| (u.as_str(), (n.as_str(), r.as_str())))
                .collect();
            let mut added = Vec::new();
            let mut removed = Vec::new();
            let mut changed = Vec::new();
            for (u, v) in &now_map {
                match prev_map.get(u) {
                    None => added.push((*u).to_string()),
                    Some(ov) if ov != v => changed.push((*u).to_string()),
                    _ => {}
                }
            }
            for u in prev_map.keys() {
                if !now_map.contains_key(u) {
                    removed.push((*u).to_string());
                }
            }
            if !added.is_empty() || !removed.is_empty() || !changed.is_empty() {
                added.sort();
                removed.sort();
                changed.sort();
                emit(DbEvent::ContactChanged {
                    added,
                    removed,
                    changed,
                });
            }
        }
        self.contact_hash = Some(now);
    }

    fn extract_moments(
        &mut self,
        ctx: &Ctx,
        pool: &DbPool,
        emit: &mut impl FnMut(DbEvent),
    ) {
        let after = self.last_moment_tid.unwrap_or(0);
        let Ok(rows) = self.query_moments_after(ctx, pool, after, 50) else {
            return;
        };
        for m in rows {
            self.last_moment_tid = Some(self.last_moment_tid.unwrap_or(0).max(m.tid));
            emit(DbEvent::Moment { moment: m });
        }
    }

    fn query_message_changes(
        &self,
        ctx: &Ctx,
        pool: &DbPool,
        opts: &query::MessageChangesOpts,
    ) -> Result<wx_db_types::MessageChangesPage> {
        let mut shard_rels = ctx.message_shard_rels();
        shard_rels.sort();
        let mut all_rels: Vec<&str> = Vec::with_capacity(1 + shard_rels.len());
        all_rels.push("session/session.db");
        for rel in &shard_rels {
            all_rels.push(rel.as_str());
        }
        pool.with_shards(ctx, &all_rels, false, |conns| {
            let sconn = conns
                .get("session/session.db")
                .copied()
                .ok_or_else(|| anyhow!("session/session.db unavailable"))?;
            let pairs: Vec<(&str, &Connection)> = shard_rels
                .iter()
                .filter_map(|rel| conns.get(rel.as_str()).map(|c| (rel.as_str(), *c)))
                .collect();
            query::message_changes_with_conns(ctx.wxid(), sconn, &pairs, opts)
        })
    }

    fn query_friend_requests(
        &self,
        ctx: &Ctx,
        pool: &DbPool,
        limit: usize,
    ) -> Result<Vec<FriendRequest>> {
        let shard_rels = ctx.message_shard_rels();
        let mut all_rels: Vec<&str> = Vec::with_capacity(2 + shard_rels.len());
        all_rels.push("general/general.db");
        all_rels.push("contact/contact.db");
        for rel in &shard_rels {
            all_rels.push(rel.as_str());
        }
        pool.with_shards(ctx, &all_rels, false, |conns| {
            let gconn = conns.get("general/general.db").copied();
            let cconn = conns.get("contact/contact.db").copied();
            let refs: Vec<&Connection> = shard_rels
                .iter()
                .filter_map(|rel| conns.get(rel.as_str()).copied())
                .collect();
            query::friend_requests_with_conns(ctx.wxid(), gconn, cconn, &refs, limit)
        })
    }

    fn query_contacts_raw(
        &self,
        ctx: &Ctx,
        pool: &DbPool,
    ) -> Result<Vec<(String, String, String)>> {
        if !ctx.has_key("contact/contact.db") {
            return Ok(Vec::new());
        }
        pool.with_shard(ctx, "contact/contact.db", false, |conn, _| {
            let mut stmt = conn.prepare_cached(
                "SELECT username, COALESCE(nick_name, ''), COALESCE(remark, '') FROM contact",
            )?;
            let mut rows = stmt.query([])?;
            let mut out = Vec::new();
            while let Some(r) = rows.next()? {
                out.push((r.get(0)?, r.get(1)?, r.get(2)?));
            }
            Ok(out)
        })
    }

    fn query_moments_recent(
        &self,
        ctx: &Ctx,
        pool: &DbPool,
        limit: usize,
    ) -> Result<Vec<wx_db_types::Moment>> {
        if !ctx.has_key("sns/sns.db") {
            return Ok(Vec::new());
        }
        pool.with_shard(ctx, "sns/sns.db", false, |sconn, _| {
            moment::moments_conn(sconn, None, ctx.wxid(), limit, 0, false, None)
        })
    }

    fn query_moments_after(
        &self,
        ctx: &Ctx,
        pool: &DbPool,
        after: i64,
        limit: usize,
    ) -> Result<Vec<wx_db_types::Moment>> {
        if !ctx.has_key("sns/sns.db") {
            return Ok(Vec::new());
        }
        pool.with_shards(ctx, &["sns/sns.db", "contact/contact.db"], false, |conns| {
            let sconn = conns
                .get("sns/sns.db")
                .copied()
                .ok_or_else(|| anyhow!("sns/sns.db unavailable"))?;
            let cconn = conns.get("contact/contact.db").copied();
            moment::moments_after_conn(sconn, cconn, after, limit)
        })
    }
}

// ---------------------------------------------------------------------------
// 后台守护协程：等待 Lazy Init 就绪 -> 按账号并发运行 inotify + Debouncer + DeltaExtractor
// ---------------------------------------------------------------------------

struct AccountWatchHandle {
    loaded: Arc<crate::state::LoadedDb>,
    stop: Arc<Notify>,
    join: tokio::task::JoinHandle<()>,
}

pub async fn run_watcher_loop(state: Arc<ServiceState>, shutdown: Arc<Notify>) {
    let sweep_every = Duration::from_secs(state.config.fallback_sweep_secs.max(5));
    let notify = state.subscribe_watcher();
    let mut active_watchers: HashMap<String, AccountWatchHandle> = HashMap::new();
    let mut kicked_initial_bg_refresh = false;

    loop {
        if state.ready_accounts().await.is_empty() {
            if state.try_init(false).await.is_err() {
                tokio::select! {
                    _ = shutdown.notified() => break,
                    _ = notify.notified() => continue,
                    _ = tokio::time::sleep(Duration::from_secs(3)) => continue,
                }
            }
        } else if !kicked_initial_bg_refresh && state.has_locked_accounts().await {
            kicked_initial_bg_refresh = true;
            let bg_state = state.clone();
            tokio::spawn(async move {
                bg_state.try_refresh_background_accounts().await;
            });
        }

        // 同步各账号的并发 watcher 任务
        let desired = state.ready_accounts().await;
        let desired_map: HashMap<String, Arc<crate::state::LoadedDb>> =
            desired.into_iter().collect();

        // 停止已移除或已重载替换的账号 watcher
        let to_stop: Vec<String> = active_watchers
            .iter()
            .filter_map(|(acct, handle)| match desired_map.get(acct) {
                Some(cur) if Arc::ptr_eq(&handle.loaded, cur) => None,
                _ => Some(acct.clone()),
            })
            .collect();
        for acct in to_stop {
            if let Some(h) = active_watchers.remove(&acct) {
                h.stop.notify_waiters();
                let _ = h.join.await;
            }
        }

        // 为新就绪账号拉起独立 watcher
        for (acct, loaded) in desired_map {
            if active_watchers.contains_key(&acct) {
                continue;
            }
            let stop = Arc::new(Notify::new());
            let join = tokio::spawn(run_account_watcher(
                state.clone(),
                acct.clone(),
                loaded.clone(),
                sweep_every,
                stop.clone(),
            ));
            active_watchers.insert(acct, AccountWatchHandle { loaded, stop, join });
        }

        tokio::select! {
            _ = shutdown.notified() => break,
            _ = notify.notified() => {}
            _ = tokio::time::sleep(sweep_every) => {
                state.try_refresh_background_accounts().await;
            }
        }
    }

    for (_, h) in active_watchers {
        h.stop.notify_waiters();
        let _ = h.join.await;
    }
}

async fn run_account_watcher(
    state: Arc<ServiceState>,
    account: String,
    loaded: Arc<crate::state::LoadedDb>,
    sweep_every: Duration,
    shutdown: Arc<Notify>,
) {
    let db_storage_root = loaded.ctx.account_dir().join("db_storage");
    let watch_root = if db_storage_root.is_dir() {
        db_storage_root.clone()
    } else {
        loaded.ctx.account_dir().to_path_buf()
    };

    let mut extractor = {
        let ext_ctx = loaded.ctx.clone();
        let ext_pool = loaded.pool.clone();
        tokio::task::spawn_blocking(move || {
            let mut ex = DeltaExtractor::new();
            ex.seed(&ext_ctx, &ext_pool);
            ex
        })
        .await
        .unwrap_or_default()
    };

    loop {
        let raw_fd = match InotifyFd::new() {
            Ok(raw) => raw,
            Err(e) => {
                warn!(account = %account, error = %e, "failed to create inotify fd; falling back to periodic sweep");
                run_sweep_only_loop(state, loaded, extractor, sweep_every, shutdown).await;
                return;
            }
        };
        let mut table = WatchTable::new(watch_root.clone(), &raw_fd);
        // SAFETY: `InotifyFd` exclusively owns the non-blocking `OwnedFd` for its entire lifetime.
        let fd = match unsafe { AsyncFd::register(raw_fd) } {
            Ok(f) => f,
            Err(e) => {
                warn!(account = %account, error = %e, "failed to register AsyncFd; falling back to periodic sweep");
                run_sweep_only_loop(state, loaded, extractor, sweep_every, shutdown).await;
                return;
            }
        };

        info!(account = %account, root = %watch_root.display(), "inotify FsWatcher started");
        let mut debouncer = Debouncer::new(
            state.config.watch_debounce_ms,
            state.config.watch_ceiling_ms,
        );
        let mut next_sweep = tokio::time::Instant::now() + sweep_every;

        loop {
            let debounce_sleep = debouncer
                .next_deadline()
                .map(tokio::time::Instant::from_std)
                .unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_secs(3600));

            tokio::select! {
                _ = shutdown.notified() => return,
                ready = fd.readable() => {
                    match ready {
                        Ok(mut guard) => {
                            let inner_fd = guard.get_inner();
                            loop {
                                match read_inotify_batch(inner_fd, &mut table, &db_storage_root) {
                                    PollBatch::WouldBlock => break,
                                    PollBatch::Events { rels, overflow } => {
                                        let now = Instant::now();
                                        for rel in rels {
                                            debouncer.push(rel, now);
                                        }
                                        if overflow {
                                            warn!(account = %account, "inotify IN_Q_OVERFLOW; re-arming watches and running full stat rescan");
                                            table.rearm_recursive(inner_fd);
                                            for rel in extractor.scan_changed_rels(&loaded.ctx) {
                                                debouncer.push(rel, now);
                                            }
                                        }
                                    }
                                }
                            }
                            guard.clear_ready();
                        }
                        Err(e) => {
                            warn!(account = %account, error = %e, "inotify AsyncFd error");
                            break;
                        }
                    }
                }
                _ = tokio::time::sleep_until(debounce_sleep), if !debouncer.is_empty() => {
                    let due = debouncer.drain_ready(Instant::now());
                    if !due.is_empty() {
                        extractor = flush_dirty(state.clone(), loaded.clone(), extractor, due).await;
                    }
                }
                _ = tokio::time::sleep_until(next_sweep) => {
                    table.rearm_recursive(fd.get_ref());
                    let changed = extractor.scan_changed_rels(&loaded.ctx);
                    if !changed.is_empty() {
                        let now = Instant::now();
                        for rel in changed {
                            debouncer.push(rel, now);
                        }
                    }
                    next_sweep = tokio::time::Instant::now() + sweep_every;
                }
            }
        }
    }
}

async fn flush_dirty(
    state: Arc<ServiceState>,
    loaded: Arc<crate::state::LoadedDb>,
    mut extractor: DeltaExtractor,
    dirty_rels: Vec<String>,
) -> DeltaExtractor {
    let state_emit = state.clone();
    tokio::task::spawn_blocking(move || {
        let mut events = Vec::new();
        extractor.process_dirty_rels(&loaded.ctx, &loaded.pool, &dirty_rels, &mut |ev| {
            events.push(ev);
        });
        let acct = loaded.ctx.account();
        let wxid = loaded.ctx.wxid();
        for ev in events {
            state_emit.emit_account_event(acct, wxid, ev);
        }
        extractor
    })
    .await
    .unwrap_or_default()
}

async fn run_sweep_only_loop(
    state: Arc<ServiceState>,
    loaded: Arc<crate::state::LoadedDb>,
    mut extractor: DeltaExtractor,
    sweep_every: Duration,
    shutdown: Arc<Notify>,
) {
    loop {
        tokio::select! {
            _ = shutdown.notified() => return,
            _ = tokio::time::sleep(sweep_every) => {
                let changed = extractor.scan_changed_rels(&loaded.ctx);
                if !changed.is_empty() {
                    extractor = flush_dirty(state.clone(), loaded.clone(), extractor, changed).await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debouncer_merges_burst_within_quiet_window_and_respects_ceiling() {
        let mut db = Debouncer::new(80, 300);
        let t0 = Instant::now();
        db.push("message/message_0.db", t0);
        assert!(db.drain_ready(t0 + Duration::from_millis(50)).is_empty());

        // Continuous writes keep pushing quiet_window forward until max_ceiling (300ms) fires.
        db.push("message/message_0.db", t0 + Duration::from_millis(70));
        assert!(db.drain_ready(t0 + Duration::from_millis(120)).is_empty());
        db.push("message/message_0.db", t0 + Duration::from_millis(260));
        assert!(db.drain_ready(t0 + Duration::from_millis(290)).is_empty());
        let drained = db.drain_ready(t0 + Duration::from_millis(301));
        assert_eq!(drained, vec!["message/message_0.db".to_string()]);
    }

    #[test]
    fn map_path_normalizes_wal_and_ignores_shm() {
        let root = Path::new("/tmp/xwechat_files/wxid_a/db_storage");
        assert_eq!(
            map_path_to_db_rel(root, &root.join("message/message_0.db-wal")).as_deref(),
            Some("message/message_0.db")
        );
        assert_eq!(
            map_path_to_db_rel(root, &root.join("contact/contact.db")).as_deref(),
            Some("contact/contact.db")
        );
        assert!(map_path_to_db_rel(root, &root.join("message/message_0.db-shm")).is_none());
    }
}
