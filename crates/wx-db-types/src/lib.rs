//! Pure DTOs and event contracts for WeChat 4.x read-only database services.
//!
//! Zero SQLite, OpenSSL, or OS-specific dependencies so downstream API clients,
//! services, and tools can depend on a lightweight contract crate.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Core Sessions, Messages, Contacts, Groups & Labels
// ---------------------------------------------------------------------------

/// 会话摘要（注意：`ui_unread` 仅代表微信客户端 UI 红点状态，切勿用于上游业务消费判断）。
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct Session {
    pub username: String,
    /// 微信桌面/移动端 UI 红点未读数（人工点看会话即清零，非上游业务消费状态）。
    pub ui_unread: i64,
    pub summary: String,
    pub last_time: i64,
    pub last_sender: String,
}

/// 会话完整明细（`SessionTable` 19 字段；`ui_unread*` 仅为客户端 UI 红点状态）。
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionDetail {
    pub username: String,
    pub session_type: i64,
    /// 微信客户端 UI 红点未读数（点开会话即清零，非业务消费水位）。
    pub ui_unread: i64,
    pub ui_unread_first_msg_srv_id: i64,
    pub ui_unread_first_pat_msg_local_id: i64,
    pub ui_unread_first_pat_msg_sort_seq: i64,
    pub is_hidden: bool,
    pub summary: String,
    pub draft: String,
    pub status: i64,
    pub last_time: i64,
    pub sort_timestamp: i64,
    pub last_clear_ui_unread_timestamp: i64,
    pub last_msg_local_id: i64,
    pub last_msg_type: i64,
    pub last_msg_sub_type: i64,
    pub last_sender: String,
    pub last_sender_display_name: String,
    pub last_msg_ext_type: i64,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct Message {
    pub chat: String,
    pub server_id: i64,
    pub local_id: i64,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sub_kind: Option<String>,
    pub type_code: i64,
    pub sender_id: i64,
    pub sender: String,
    pub create_time: i64,
    pub sort_seq: i64,
    pub content: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_invite: Option<GroupInviteMeta>,
    pub shard: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct MessageDetail {
    pub chat: String,
    pub server_id: i64,
    pub local_id: i64,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sub_kind: Option<String>,
    pub type_code: i64,
    pub sender_id: i64,
    pub sender: String,
    pub from_self: bool,
    pub create_time: i64,
    pub sort_seq: i64,
    pub status: i64,
    pub upload_status: i64,
    pub download_status: i64,
    pub content: String,
    pub source_info: MessageSourceInfo,
    pub xml_meta: Option<MessageXmlMeta>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_invite: Option<GroupInviteMeta>,
    pub shard: String,
}

impl MessageDetail {
    /// Base message type stripping upper flag bits present in composite type codes.
    pub fn base_type_code(&self) -> i64 {
        if self.type_code > 0xFFFF {
            self.type_code & 0xFFFF_FFFF
        } else {
            self.type_code
        }
    }

    /// Returns true if the message appears to have failed transmission locally.
    pub fn is_send_failed(&self) -> bool {
        self.from_self && (self.status == 5 || self.upload_status < 0)
    }

    /// Returns true if this is a recall/revocation notice (`type_code == 10002` or recalled sub_kind).
    pub fn is_recalled(&self) -> bool {
        self.base_type_code() == 10002 && self.content.contains("revokemsg")
    }

    /// Returns true if this message represents a group invitation card or system notice.
    pub fn is_group_invite(&self) -> bool {
        matches!(
            self.sub_kind.as_deref(),
            Some("group_invite") | Some("group_invite_notice")
        )
    }

    /// Returns true if a local media/file attachment has not finished downloading locally.
    pub fn is_pending_download(&self) -> bool {
        self.download_status == 0 && matches!(self.base_type_code(), 3 | 34 | 43 | 49)
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, Default)]
pub struct MessageChangesCursor {
    pub sort_seq: i64,
    #[serde(default)]
    pub chat: String,
    #[serde(default)]
    pub local_id: i64,
}

impl MessageChangesCursor {
    pub fn encode(&self) -> String {
        let mut hex_chat = String::with_capacity(self.chat.len() * 2);
        for b in self.chat.as_bytes() {
            use std::fmt::Write;
            let _ = write!(&mut hex_chat, "{b:02x}");
        }
        format!("{}:{}:{}", self.sort_seq, self.local_id, hex_chat)
    }

    pub fn decode(raw: &str) -> Result<Self, String> {
        let mut parts = raw.trim().splitn(3, ':');
        let seq_s = parts
            .next()
            .ok_or_else(|| "invalid message cursor: missing sort_seq".to_string())?;
        let lid_s = parts
            .next()
            .ok_or_else(|| "invalid message cursor: missing local_id".to_string())?;
        let chat_hex = parts
            .next()
            .ok_or_else(|| "invalid message cursor: missing chat".to_string())?;
        let sort_seq: i64 = seq_s
            .parse()
            .map_err(|_| "invalid message cursor sort_seq".to_string())?;
        let local_id: i64 = lid_s
            .parse()
            .map_err(|_| "invalid message cursor local_id".to_string())?;
        if chat_hex.len() % 2 != 0 {
            return Err("invalid message cursor chat hex length".to_string());
        }
        let mut chat_bytes = Vec::with_capacity(chat_hex.len() / 2);
        let bytes = chat_hex.as_bytes();
        for i in (0..bytes.len()).step_by(2) {
            let hi = (bytes[i] as char).to_digit(16);
            let lo = (bytes[i + 1] as char).to_digit(16);
            match (hi, lo) {
                (Some(h), Some(l)) => chat_bytes.push(((h << 4) | l) as u8),
                _ => return Err("invalid message cursor chat hex".to_string()),
            }
        }
        let chat = String::from_utf8(chat_bytes)
            .map_err(|_| "invalid message cursor chat utf8".to_string())?;
        Ok(Self {
            sort_seq,
            chat,
            local_id,
        })
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct MessageChangesPage {
    pub items: Vec<MessageDetail>,
    pub next_cursor: String,
    pub latest_seq: i64,
    pub has_more: bool,
    pub seeded: bool,
}

/// 微信客户端 UI 红点未读会话桶（仅反映界面红点，勿用于上游业务增量消费；业务消费请使用游标分页或 SSE）。
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct UiUnreadSessionBucket {
    pub session: SessionDetail,
    pub messages: Vec<MessageDetail>,
}

// ---------------------------------------------------------------------------
// Contacts, Relations, Groups, Friend Requests & Favorites
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct Contact {
    pub username: String,
    pub alias: String,
    pub nick_name: String,
    pub remark: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub small_head_url: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct ContactExtra {
    pub sex: i64,
    pub signature: String,
    pub country: String,
    pub province: String,
    pub city: String,
    pub add_scene: i64,
    pub verify_info: String,
    pub flag_17: i64,
    pub flag_18: i64,
    pub sns_bg_flag: i64,
    pub sns_bg_url: String,
    pub sns_bg_object_id: u64,
    pub sns_flag: i64,
    pub sns_flag_ex: i64,
    pub updated_at: i64,
    pub present_tags: Vec<u32>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct ContactDetail {
    pub id: i64,
    pub username: String,
    pub local_type: i64,
    pub is_friend: bool,
    pub relation_status: String,
    pub relation_hint: String,
    pub relation_updated_at: i64,
    pub alias: String,
    pub encrypt_username: String,
    pub flag: i64,
    pub delete_flag: i64,
    pub verify_flag: i64,
    pub remark: String,
    pub nick_name: String,
    pub pin_yin_initial: String,
    pub quan_pin: String,
    pub big_head_url: String,
    pub small_head_url: String,
    pub head_img_md5: String,
    pub description: String,
    pub extra: ContactExtra,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct FriendProfile {
    pub username: String,
    pub alias: String,
    pub nick_name: String,
    pub remark: String,
    pub avatar_url: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct FriendSnapshot {
    pub owner_wxid: String,
    pub captured_at: DateTime<Utc>,
    pub complete: bool,
    pub count: usize,
    pub items: Vec<FriendProfile>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct Group {
    pub username: String,
    pub name: String,
    pub owner: String,
    pub member_count: i64,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct ChatRoomMemberDisplay {
    pub username: String,
    pub flag: i64,
    pub display_name: String,
    #[serde(default)]
    pub inviter: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct ChatRoomExt {
    pub members: Vec<ChatRoomMemberDisplay>,
    pub field_3: i64,
    pub field_4: i64,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct GroupDetail {
    pub username: String,
    pub name: String,
    pub owner: String,
    pub member_count: i64,
    pub announcement: String,
    pub announcement_editor: String,
    pub announcement_publish_time: i64,
    pub chat_room_status: i64,
    pub ext: ChatRoomExt,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct GroupMember {
    pub username: String,
    pub alias: String,
    pub nick_name: String,
    pub remark: String,
    pub is_owner: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct GroupMemberDetail {
    pub username: String,
    pub local_type: i64,
    pub flag: i64,
    pub is_friend: bool,
    pub alias: String,
    pub nick_name: String,
    pub remark: String,
    pub room_display_name: String,
    pub big_head_url: String,
    pub small_head_url: String,
    pub is_owner: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct Label {
    pub label_id: i64,
    pub name: String,
    pub sort_order: i64,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct FriendRequestMessage {
    pub server_id: i64,
    pub content: String,
    pub timestamp: i64,
    pub is_sender: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct FriendRequest {
    pub source: String,
    pub local_id: i64,
    pub server_id: i64,
    pub create_time: i64,
    pub sort_seq: i64,
    pub username: String,
    pub encrypt_username: String,
    pub nick_name: String,
    pub alias: String,
    pub greeting: String,
    /// `pending` | `accepted`
    pub status: String,
    pub is_friend: bool,
    pub is_accepted: bool,
    pub relation_status: String,
    /// `incoming` | `outgoing` | `unknown`
    pub direction: String,
    pub is_sender: bool,
    pub remark: String,
    pub scene: Option<i64>,
    pub ticket: String,
    pub big_head_url: String,
    pub small_head_url: String,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub messages: Vec<FriendRequestMessage>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct FavoriteItem {
    pub local_id: i64,
    pub server_id: i64,
    pub type_code: i64,
    pub kind: String,
    pub sub_kind: String,
    pub update_time: i64,
    pub title: String,
    pub description: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub url: String,
    pub source_id: String,
    pub source_username: String,
    pub tags: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub weapp: Option<WeAppMeta>,
}

// ---------------------------------------------------------------------------
// Decoded Message / Favorite / FMessage Metadata DTOs
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct MessageSourceInfo {
    pub at_users: Vec<String>,
    pub silence: Option<i64>,
    pub member_count: Option<i64>,
    pub alnode_fr: Option<String>,
    pub raw_xml: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct ReferMessageMeta {
    pub refer_type: Option<i64>,
    pub svrid: String,
    pub from_usr: String,
    pub chat_usr: String,
    pub display_name: String,
    pub content: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct WeAppMeta {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub username: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub appid: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub pagepath: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub sourcedisplayname: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub icon_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct MessageXmlMeta {
    pub appmsg_type: Option<i64>,
    pub title: String,
    pub description: String,
    pub url: String,
    pub app_name: String,
    pub file_size: Option<u64>,
    pub md5: String,
    pub refer: Option<ReferMessageMeta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weapp: Option<WeAppMeta>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct FavoriteXmlMeta {
    pub fav_type: Option<i64>,
    pub title: String,
    pub description: String,
    pub url: String,
    pub source_username: String,
    pub source_id: String,
    pub tags: Vec<String>,
    pub weapp: Option<WeAppMeta>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct GroupInviteMeta {
    pub scene: String,
    pub inviter: String,
    pub group_name: String,
    pub url: String,
    pub is_openim: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct FriendRequestXml {
    pub from_username: String,
    pub encrypt_username: String,
    pub from_nickname: String,
    pub alias: String,
    pub content: String,
    pub scene: Option<i64>,
    pub ticket: String,
    pub big_head_url: String,
    pub small_head_url: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct FMessageDetailItem {
    pub server_id: i64,
    pub content: String,
    pub timestamp: i64,
    pub is_sender: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct FMessageDetail {
    pub items: Vec<FMessageDetailItem>,
    pub flag_2: i64,
    pub flag_3: i64,
    pub flag_4: i64,
}

// ---------------------------------------------------------------------------
// Moments (SNS) DTOs
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct MediaItem {
    pub md5: String,
    pub url: String,
    pub size: u64,
    pub width: u32,
    pub height: u32,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct UserComment {
    pub username: String,
    pub nickname: String,
    pub content: String,
    pub create_time: i64,
    pub kind: i64,
    pub comment_id: String,
    pub ref_comment_id: String,
    pub deleted: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct Moment {
    pub tid: i64,
    pub id: String,
    pub username: String,
    pub nickname: String,
    pub text: String,
    pub location: Option<(String, String)>,
    pub create_time: i64,
    pub images: Vec<MediaItem>,
    pub videos: Vec<MediaItem>,
    pub likes: Vec<UserComment>,
    pub comments: Vec<UserComment>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct Interaction {
    pub local_id: i64,
    pub create_time: i64,
    pub kind: i64,
    pub feed_id: i64,
    pub from_username: String,
    pub from_nickname: String,
    pub to_username: String,
    pub to_nickname: String,
    pub content: String,
    pub comment_id: i64,
    pub deleted: bool,
    pub relative_me: bool,
    pub unread: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct MomentInteractionsPayload {
    pub items: Vec<Interaction>,
    pub unread_count: i64,
}

// ---------------------------------------------------------------------------
// Diagnostics & Service Event Stream Contracts
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct DoctorReport {
    pub account: String,
    pub wxid: String,
    pub db_files: usize,
    pub keys_ok: usize,
    pub wal_count: usize,
    pub cfg_dwords_count: usize,
    pub cache_dir: String,
    pub missing: Vec<String>,
    pub key_warning: Option<String>,
}

/// Discovered WeChat account status summary returned by `/v1/accounts` and `/healthz`.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct AccountSummary {
    pub account: String,
    pub wxid: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub nick_name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub alias: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub avatar_url: String,
    pub dir: String,
    pub db_files: usize,
    pub keys_ok: usize,
    pub wal_count: usize,
    pub ready: bool,
    pub active: bool,
    pub last_mtime: u64,
    pub cached_conns: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_warning: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Response payload for `GET /v1/accounts`.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct AccountsResponse {
    pub active_account: Option<String>,
    pub accounts: Vec<AccountSummary>,
}

/// Real-time domain events emitted by the inotify watcher / DeltaExtractor pipeline
/// and streamed over `wx-db-service` SSE endpoints.
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(tag = "event", content = "data", rename_all = "snake_case")]
pub enum DbEvent {
    DbReady {
        account: String,
        wxid: String,
        keys_ok: usize,
        db_files: usize,
    },
    Message {
        message: MessageDetail,
        cursor: MessageChangesCursor,
    },
    Gap {
        chat: String,
        before_seq: i64,
        after_seq: i64,
        shard: String,
        db_rel: String,
    },
    FriendRequest {
        request: FriendRequest,
    },
    Moment {
        moment: Moment,
    },
    ContactChanged {
        added: Vec<String>,
        removed: Vec<String>,
        changed: Vec<String>,
    },
}

impl DbEvent {
    pub fn event_name(&self) -> &'static str {
        match self {
            DbEvent::DbReady { .. } => "db_ready",
            DbEvent::Message { .. } => "message",
            DbEvent::Gap { .. } => "gap",
            DbEvent::FriendRequest { .. } => "friend_request",
            DbEvent::Moment { .. } => "moment",
            DbEvent::ContactChanged { .. } => "contact_changed",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_roundtrip_and_message_helpers() {
        let cur = MessageChangesCursor {
            sort_seq: 1735000001000,
            chat: "123456@chatroom".into(),
            local_id: 42,
        };
        let encoded = cur.encode();
        let decoded = MessageChangesCursor::decode(&encoded).unwrap();
        assert_eq!(decoded, cur);

        let mut msg = MessageDetail {
            from_self: true,
            status: 5,
            type_code: 49,
            sub_kind: Some("group_invite".into()),
            ..Default::default()
        };
        assert!(msg.is_send_failed());
        assert!(msg.is_group_invite());
        assert!(!msg.is_recalled());
        msg.type_code = 10002;
        msg.content = "<revokemsg>recalled</revokemsg>".into();
        assert!(msg.is_recalled());
    }
}
