//! 查询层门面：`Ctx` 上下文 + 各领域子模块重导出。

pub mod changes;
pub mod contact;
pub mod favorite;
pub mod friend_request;
pub mod message;
pub mod relation;
pub mod session;
pub mod shard;

pub use changes::{message_changes, message_changes_with_conns, MessageChangesOpts};
pub use contact::{
    contact_details, contact_details_conn, contacts, contacts_conn, group_detail,
    group_detail_conn, group_members, group_members_conn, group_members_detailed,
    group_members_detailed_conn, groups, groups_conn, labels, labels_conn, self_profile_conn,
};
pub use favorite::{fav_sub_kind, fav_type_name, favorites, favorites_conn};
pub use friend_request::{friend_requests, friend_requests_with_conns};
pub use message::{
    message_details, message_details_after, message_details_from_shard_conn,
    message_details_range_conn, messages, messages_after, messages_from_shard_conn,
};
pub use relation::{
    classify_peer_notice_text, compute_base_relation_status, enrich_contacts_relation,
    infer_peer_relation_from_signals, infer_peer_relations_for_usernames, is_friend_record,
    is_system_account, PeerRelationNotice, RelationSignalMsg,
};
pub use session::{
    session_details, session_details_conn, sessions, sessions_conn, ui_unread_overview,
};
pub use shard::{msg_table_name, name2id_map, shard_index, shard_of, table_exists};

use crate::media::{self, ExportedMedia};
use crate::paths::DbFile;
use crate::store::{self, EnsureOutcome, Store};
use anyhow::{anyhow, Result};
use rusqlite::{types::ValueRef, Connection};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use wx_db_types::{
    Contact, ContactDetail, DoctorReport, FavoriteItem, FriendRequest, Group, GroupDetail,
    GroupMember, GroupMemberDetail, Label, Message, MessageChangesPage, MessageDetail, Session,
    SessionDetail, UiUnreadSessionBucket,
};

pub struct Ctx {
    pub(crate) account: String,
    pub(crate) account_dir: PathBuf,
    pub(crate) cfg_dwords: Vec<u32>,
    pub(crate) wxid: String,
    pub(crate) dbs: Vec<DbFile>,
    pub(crate) keys: HashMap<String, [u8; 32]>,
    pub(crate) store: Store,
}

impl Ctx {
    /// 由已定位的账号与密钥构造查询上下文。
    pub fn from_parts(
        account: String,
        account_dir: PathBuf,
        cfg_dwords: Vec<u32>,
        wxid: String,
        dbs: Vec<DbFile>,
        keys: HashMap<String, [u8; 32]>,
        store: Store,
    ) -> Self {
        Self {
            account,
            account_dir,
            cfg_dwords,
            wxid,
            dbs,
            keys,
            store,
        }
    }

    pub fn account(&self) -> &str {
        &self.account
    }

    pub fn wxid(&self) -> &str {
        &self.wxid
    }

    pub fn account_dir(&self) -> &Path {
        &self.account_dir
    }

    pub fn db_files(&self) -> &[DbFile] {
        &self.dbs
    }

    pub fn cfg_dwords(&self) -> &[u32] {
        &self.cfg_dwords
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    pub fn has_key(&self, rel: &str) -> bool {
        self.keys.contains_key(rel)
    }

    pub fn available(&self) -> usize {
        self.dbs
            .iter()
            .filter(|d| self.keys.contains_key(&d.rel))
            .count()
    }

    pub fn message_shard_rels(&self) -> Vec<String> {
        shard::message_shard_rels(&self.dbs)
    }

    pub fn db_source(&self, rel: &str) -> Result<(&DbFile, &[u8; 32])> {
        let db = self
            .dbs
            .iter()
            .find(|d| d.rel == rel)
            .ok_or_else(|| anyhow!("找不到库：{rel}"))?;
        let key = self
            .keys
            .get(rel)
            .ok_or_else(|| anyhow!("没有 {rel} 的可用密钥"))?;
        Ok((db, key))
    }

    pub fn open(&self, rel: &str) -> Result<Connection> {
        let (db, key) = self.db_source(rel)?;
        let path = self.store.ensure(&db.path, &db.rel, key)?;
        store::open_ro(&path)
    }

    /// 绕过缓存做一次校验刷新后再打开（强一致写后读）。
    pub fn open_current(&self, rel: &str) -> Result<Connection> {
        let (db, key) = self.db_source(rel)?;
        self.store.open_current(&db.path, &db.rel, key)
    }

    /// 根据 `fresh` 选择普通缓存读或强一致最新读。
    pub fn open_with_fresh(&self, rel: &str, fresh: bool) -> Result<Connection> {
        if fresh {
            self.open_current(rel)
        } else {
            self.open(rel)
        }
    }

    pub fn open_public(&self, rel: &str) -> Result<Connection> {
        self.open(rel)
    }

    /// 让指定相对路径库的内存策略切换到重新对齐（并在必要时执行 WAL 增量合并或全量解密）。
    pub fn refresh_rel(&self, rel: &str, force_full: bool) -> Result<EnsureOutcome> {
        let (db, key) = self.db_source(rel)?;
        self.store.ensure_detailed(&db.path, &db.rel, key, force_full)
    }

    pub fn invalidate(&self, rel: &str) {
        self.store.invalidate(rel);
    }

    pub fn sessions(&self, limit: usize) -> Result<Vec<Session>> {
        session::sessions(self, limit)
    }

    pub fn session_details(&self, limit: usize, include_hidden: bool) -> Result<Vec<SessionDetail>> {
        session::session_details(self, limit, include_hidden)
    }

    pub fn ui_unread_overview(
        &self,
        session_limit: usize,
        per_chat_limit: usize,
    ) -> Result<Vec<UiUnreadSessionBucket>> {
        session::ui_unread_overview(self, session_limit, per_chat_limit)
    }

    pub fn messages(&self, chat: &str, limit: usize) -> Result<Vec<Message>> {
        message::messages(self, chat, limit)
    }

    pub fn message_details(&self, chat: &str, limit: usize) -> Result<Vec<MessageDetail>> {
        message::message_details(self, chat, limit)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn message_details_after(
        &self,
        chat: &str,
        shards: &[String],
        after_seq: i64,
        limit: usize,
        kinds: Option<&HashSet<String>>,
        since: Option<i64>,
        until: Option<i64>,
    ) -> Result<Vec<MessageDetail>> {
        message::message_details_after(self, chat, shards, after_seq, limit, kinds, since, until)
    }

    pub fn message_changes(&self, opts: &MessageChangesOpts) -> Result<MessageChangesPage> {
        changes::message_changes(self, opts)
    }

    pub fn contacts(&self, search: Option<&str>, limit: usize) -> Result<Vec<Contact>> {
        contact::contacts(self, search, limit)
    }

    pub fn contact_details(
        &self,
        search: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ContactDetail>> {
        contact::contact_details(self, search, limit)
    }

    pub fn groups(&self) -> Result<Vec<Group>> {
        contact::groups(self)
    }

    pub fn group_detail(&self, group: &str) -> Result<Option<GroupDetail>> {
        contact::group_detail(self, group)
    }

    pub fn group_members(&self, group: &str) -> Result<Vec<GroupMember>> {
        contact::group_members(self, group)
    }

    pub fn group_members_detailed(&self, group: &str) -> Result<Vec<GroupMemberDetail>> {
        contact::group_members_detailed(self, group)
    }

    pub fn labels(&self) -> Result<Vec<Label>> {
        contact::labels(self)
    }

    /// 读取当前账号在 `contact/contact.db` 中的自身档案 `(nick_name, alias, small_head_url)`。
    pub fn self_profile(&self) -> (String, String, String) {
        if !self.has_key("contact/contact.db") {
            return (String::new(), String::new(), String::new());
        }
        let Ok(conn) = self.open("contact/contact.db") else {
            return (String::new(), String::new(), String::new());
        };
        contact::self_profile_conn(&conn, &self.wxid)
    }

    pub fn friend_requests(&self, limit: usize) -> Result<Vec<FriendRequest>> {
        friend_request::friend_requests(self, limit)
    }

    pub fn favorites(
        &self,
        kind_filter: Option<&str>,
        search: Option<&str>,
        limit: usize,
    ) -> Result<Vec<FavoriteItem>> {
        favorite::favorites(self, kind_filter, search, limit)
    }

    pub fn export_media_bytes(
        &self,
        kind: &str,
        chat: &str,
        local_id: i64,
        tier: Option<&str>,
    ) -> Result<ExportedMedia> {
        media::export_media_bytes(
            &self.account_dir,
            &self.cfg_dwords,
            &self.wxid,
            &self.store,
            &self.keys,
            &self.dbs,
            kind,
            chat,
            local_id,
            tier,
        )
    }

    pub fn doctor_report(&self, key_warning: Option<String>) -> DoctorReport {
        let wal_count = self
            .dbs
            .iter()
            .filter(|d| crate::paths::wal_sidecar(&d.path).exists())
            .count();
        let missing = self
            .dbs
            .iter()
            .filter(|d| !self.keys.contains_key(&d.rel))
            .map(|d| d.rel.clone())
            .collect();
        DoctorReport {
            account: self.account.clone(),
            wxid: self.wxid.clone(),
            db_files: self.dbs.len(),
            keys_ok: self.available(),
            wal_count,
            cfg_dwords_count: self.cfg_dwords.len(),
            cache_dir: self.store.dir().display().to_string(),
            missing,
            key_warning,
        }
    }
}

/// 过滤参数 `kinds` 兼容一级分类（`kind`）及群聊邀请细分类型（`group_invite`/`群聊邀请`、`group_invite_notice`/`入群通知`）。
pub fn matches_kind_filter(filter: &HashSet<String>, kind: &str, sub_kind: Option<&str>) -> bool {
    if filter.contains(kind) {
        return true;
    }
    match sub_kind {
        Some("group_invite") => filter.contains("group_invite") || filter.contains("群聊邀请"),
        Some("group_invite_notice") => {
            filter.contains("group_invite_notice") || filter.contains("入群通知")
        }
        Some(sk) => filter.contains(sk),
        None => false,
    }
}

pub fn base_type_code(type_code: i64) -> i64 {
    if type_code > 0xFFFF {
        type_code & 0xFFFF_FFFF
    } else {
        type_code
    }
}

/// 消息类型码 → 中文名（兼容 4.x 复合码：低 32 位才是真实类型）。
pub fn type_name(t: i64) -> String {
    fn base_name(t: i64) -> Option<&'static str> {
        Some(match t {
            1 => "文本",
            3 => "图片",
            34 => "语音",
            35 => "邮件提醒",
            42 => "名片",
            43 => "视频",
            47 => "动画表情",
            48 => "位置",
            49 => "文件/链接/卡片",
            50 => "音视频通话",
            67 => "企业名片",
            10000 => "系统消息",
            11000 => "动画表情",
            8594229559345 => "红包",
            _ => return None,
        })
    }
    if let Some(n) = base_name(t) {
        return n.to_string();
    }
    if t > 0xFFFF {
        let base = t & 0xFFFF_FFFF;
        if let Some(n) = base_name(base) {
            return n.to_string();
        }
        if let Some(n) = base_name(base & 0xFF) {
            return n.to_string();
        }
    }
    t.to_string()
}

/// 正文归一化：文本 / zstd 长文本 / 二进制占位。
pub(crate) fn friendly_content(v: ValueRef<'_>, kind: &str) -> String {
    let placeholder = format!("[{kind}]");
    let bytes: Option<&[u8]> = match v {
        ValueRef::Text(b) | ValueRef::Blob(b) => Some(b),
        _ => None,
    };
    let Some(b) = bytes else { return placeholder };
    if b.is_empty() {
        return placeholder;
    }
    if let Ok(s) = std::str::from_utf8(b) {
        let s = s.trim();
        return if s.is_empty() {
            placeholder
        } else {
            s.to_string()
        };
    }
    if b.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
        if let Ok(out) = zstd::stream::decode_all(std::io::Cursor::new(b)) {
            if let Ok(s) = std::str::from_utf8(&out) {
                let s = s.trim();
                if !s.is_empty() {
                    return s.to_string();
                }
            }
        }
    }
    placeholder
}

pub(crate) fn value_bytes<'a>(v: ValueRef<'a>) -> &'a [u8] {
    match v {
        ValueRef::Text(b) | ValueRef::Blob(b) => b,
        _ => &[],
    }
}

pub(crate) fn strip_sender_prefix(mut content: String, sender: &str) -> String {
    if !sender.is_empty() {
        if let Some(rest) = content.strip_prefix(&format!("{sender}:\n")) {
            content = rest.trim_start().to_string();
        } else if let Some(rest) = content.strip_prefix(&format!("{sender}:")) {
            content = rest.trim_start().to_string();
        }
    }
    content
}
