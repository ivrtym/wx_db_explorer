//! 联系人关系推理：识别对端单删 / 拉黑拒收 / 重新加好友信号。

use super::shard::{is_message_shard_rel, name2id_map};
use super::{base_type_code, friendly_content, type_name, Ctx};
use md5::{Digest, Md5};
use rusqlite::Connection;
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use wx_db_types::ContactDetail;

pub fn is_system_account(username: &str) -> bool {
    matches!(
        username,
        "filehelper"
            | "fmessage"
            | "medianote"
            | "floatbottle"
            | "weixin"
            | "qmessage"
            | "qqmail"
            | "newsapp"
            | "tmessage"
            | "mphelper"
            | "notifymessage"
    )
}

pub fn is_friend_record(
    self_wxid: &str,
    username: &str,
    local_type: i64,
    flag: i64,
    verify_flag: i64,
) -> bool {
    local_type == 1
        && (flag & 2) != 0
        && verify_flag == 0
        && username != self_wxid
        && !username.ends_with("@chatroom")
        && !username.starts_with("gh_")
        && !is_system_account(username)
}

#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
pub struct PeerRelationNotice {
    /// `peer_deleted` | `peer_blocked`
    pub status: String,
    pub message: String,
    pub create_time: i64,
    pub sort_seq: i64,
}

#[derive(Debug, Clone, Copy)]
pub struct RelationSignalMsg<'a> {
    pub type_code: i64,
    pub server_id: i64,
    pub status: i64,
    pub from_self: bool,
    pub create_time: i64,
    pub sort_seq: i64,
    pub content: &'a str,
}

/// 识别系统消息（`local_type=10000`）中的对端单删 / 拉黑拒收提示。
pub fn classify_peer_notice_text(content: &str) -> Option<&'static str> {
    if content.contains("开启了朋友验证")
        || content.contains("你还不是他（她）朋友")
        || content.contains("你还不是他(她)朋友")
    {
        return Some("peer_deleted");
    }
    if content.contains("被对方拒收")
        || content.contains("已被对方拉黑")
        || content.contains("对方拒收了")
    {
        return Some("peer_blocked");
    }
    None
}

pub(crate) fn is_friend_restored_notice(content: &str) -> bool {
    content.contains("你已添加了")
        || content.contains("以上是打招呼的消息")
        || content.contains("现在可以开始聊天")
        || content.contains("通过了你的朋友验证")
}

/// 基于 `contact.db` 静态字段计算基础关系分类（未叠加消息表中的对端拒收/删除证据）。
pub fn compute_base_relation_status(
    self_wxid: &str,
    username: &str,
    local_type: i64,
    flag: i64,
    verify_flag: i64,
) -> &'static str {
    if !self_wxid.is_empty() && username == self_wxid {
        "self"
    } else if is_friend_record(self_wxid, username, local_type, flag, verify_flag) {
        "friend"
    } else if is_system_account(username) {
        "system"
    } else if local_type == 2 || username.ends_with("@chatroom") {
        "group"
    } else if verify_flag > 0 || username.starts_with("gh_") {
        "biz"
    } else if local_type == 3 {
        "group_member"
    } else if local_type == 1 && (flag & 2) == 0 && verify_flag == 0 {
        "local_removed"
    } else {
        "other"
    }
}

/// 按 `sort_seq` 降序扫描单个单聊的近期消息，推断对端是否单删或拉黑本号。
/// 若在异常提示之后出现重新加好友系统消息、对方来信、或成功发出（`server_id > 0 && status != 5`）的消息，则自动恢复为 `None`。
pub fn infer_peer_relation_from_signals<'a, I>(msgs_desc: I) -> Option<PeerRelationNotice>
where
    I: IntoIterator<Item = RelationSignalMsg<'a>>,
{
    for m in msgs_desc {
        let base_type = base_type_code(m.type_code);
        if base_type == 10000 {
            if let Some(status) = classify_peer_notice_text(m.content) {
                return Some(PeerRelationNotice {
                    status: status.to_string(),
                    message: m.content.to_string(),
                    create_time: m.create_time,
                    sort_seq: m.sort_seq,
                });
            }
            if is_friend_restored_notice(m.content) {
                return None;
            }
            continue;
        }
        if !m.from_self {
            return None;
        }
        if m.server_id > 0 && m.status != 5 {
            return None;
        }
    }
    None
}

#[derive(Debug, Clone)]
pub(crate) struct UserRelationSignals {
    pub notice: Option<PeerRelationNotice>,
    pub latest_restored_at: Option<i64>,
}

fn collect_recent_user_msgs_from_conn(
    conn: &Connection,
    table_to_user: &HashMap<String, String>,
    self_wxid: &str,
    per_user_msgs: &mut HashMap<String, Vec<(i64, i64, i64, i64, bool, i64, String)>>,
) {
    let Ok(mut tstmt) =
        conn.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'Msg_%'")
    else {
        return;
    };
    let Ok(mut trows) = tstmt.query([]) else {
        return;
    };
    let mut matched_tables: Vec<(String, String)> = Vec::new();
    while let Ok(Some(r)) = trows.next() {
        let Ok(tbl) = r.get::<_, String>(0) else {
            continue;
        };
        if let Some(u) = table_to_user.get(&tbl) {
            matched_tables.push((tbl, u.clone()));
        }
    }
    if matched_tables.is_empty() {
        return;
    }

    let senders = name2id_map(conn).unwrap_or_default();
    let self_sender_ids: HashSet<i64> = senders
        .iter()
        .filter_map(|(id, name)| (name == self_wxid).then_some(*id))
        .collect();

    for (tbl, user) in matched_tables {
        let sql = format!(
            "SELECT local_type, server_id, status, real_sender_id, create_time, sort_seq, \
             message_content FROM \"{tbl}\" ORDER BY sort_seq DESC LIMIT 16"
        );
        let Ok(mut mstmt) = conn.prepare(&sql) else {
            continue;
        };
        let Ok(mut mrows) = mstmt.query([]) else {
            continue;
        };
        let entry = per_user_msgs.entry(user.clone()).or_default();
        while let Ok(Some(r)) = mrows.next() {
            let Ok(type_code) = r.get::<_, i64>(0) else {
                continue;
            };
            let server_id = r.get::<_, Option<i64>>(1).ok().flatten().unwrap_or(0);
            let status = r.get::<_, Option<i64>>(2).ok().flatten().unwrap_or(0);
            let sender_id = r.get::<_, Option<i64>>(3).ok().flatten().unwrap_or(0);
            let create_time = r.get::<_, Option<i64>>(4).ok().flatten().unwrap_or(0);
            let sort_seq = r.get::<_, Option<i64>>(5).ok().flatten().unwrap_or(0);
            let from_self = self_sender_ids.contains(&sender_id);
            let content = r
                .get_ref(6)
                .ok()
                .map(|v| friendly_content(v, &type_name(type_code)))
                .unwrap_or_default();
            entry.push((
                sort_seq,
                type_code,
                server_id,
                status,
                from_self,
                create_time,
                content,
            ));
        }
    }
}

pub(crate) fn summarize_user_relation_signals(
    msg_conns: &[&Connection],
    self_wxid: &str,
    usernames: &[String],
) -> HashMap<String, UserRelationSignals> {
    let mut table_to_user: HashMap<String, String> = HashMap::new();
    for u in usernames {
        if u.is_empty()
            || u == self_wxid
            || u.ends_with("@chatroom")
            || u.starts_with("gh_")
            || is_system_account(u)
        {
            continue;
        }
        table_to_user
            .entry(format!("Msg_{:x}", Md5::digest(u.as_bytes())))
            .or_insert_with(|| u.clone());
    }
    if table_to_user.is_empty() {
        return HashMap::new();
    }

    let mut per_user_msgs: HashMap<String, Vec<(i64, i64, i64, i64, bool, i64, String)>> =
        HashMap::new();
    for conn in msg_conns {
        collect_recent_user_msgs_from_conn(conn, &table_to_user, self_wxid, &mut per_user_msgs);
    }

    let mut out = HashMap::new();
    for (user, mut msgs) in per_user_msgs {
        msgs.sort_by(|a, b| b.0.cmp(&a.0));
        let latest_restored_at = msgs
            .iter()
            .filter(|m| base_type_code(m.1) == 10000 && is_friend_restored_notice(&m.6))
            .map(|m| m.5)
            .max();
        let notice = infer_peer_relation_from_signals(msgs.iter().map(|m| RelationSignalMsg {
            sort_seq: m.0,
            type_code: m.1,
            server_id: m.2,
            status: m.3,
            from_self: m.4,
            create_time: m.5,
            content: &m.6,
        }));
        if notice.is_some() || latest_restored_at.is_some() {
            out.insert(
                user,
                UserRelationSignals {
                    notice,
                    latest_restored_at,
                },
            );
        }
    }
    out
}

/// 批量读取指定单聊用户名在各消息分片中的近期消息，推断是否存在未恢复的 `peer_deleted` / `peer_blocked`。
pub fn infer_peer_relations_for_usernames(
    ctx: &Ctx,
    usernames: &[String],
) -> HashMap<String, PeerRelationNotice> {
    let mut conns = Vec::new();
    for db in &ctx.dbs {
        if !is_message_shard_rel(&db.rel) {
            continue;
        }
        if let Ok(conn) = ctx.open(&db.rel) {
            conns.push(conn);
        }
    }
    let refs: Vec<&Connection> = conns.iter().collect();
    summarize_user_relation_signals(&refs, &ctx.wxid, usernames)
        .into_iter()
        .filter_map(|(u, s)| s.notice.map(|n| (u, n)))
        .collect()
}

/// 将 `message_*.db` 中的对端验证/拒收信号补充到 `ContactDetail` 列表中。
pub fn enrich_contacts_relation(ctx: &Ctx, contacts: &mut [ContactDetail]) {
    let friend_usernames: Vec<String> = contacts
        .iter()
        .filter(|c| c.is_friend)
        .map(|c| c.username.clone())
        .collect();
    if friend_usernames.is_empty() {
        return;
    }
    let notices = infer_peer_relations_for_usernames(ctx, &friend_usernames);
    for c in contacts.iter_mut() {
        if let Some(n) = notices.get(&c.username) {
            c.relation_status = n.status.clone();
            c.relation_hint = n.message.clone();
            c.relation_updated_at = n.create_time;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compute_base_relation_distinguishes_local_removed_and_system() {
        assert_eq!(compute_base_relation_status("me", "me", 1, 7, 0), "self");
        assert_eq!(
            compute_base_relation_status("me", "wxid_friend", 1, 3, 0),
            "friend"
        );
        assert_eq!(
            compute_base_relation_status("me", "wxid_deleted_by_me", 1, 1, 0),
            "local_removed"
        );
        assert_eq!(
            compute_base_relation_status("me", "filehelper", 1, 3, 0),
            "system"
        );
        assert_eq!(
            compute_base_relation_status("me", "notifymessage", 1, 3, 0),
            "system"
        );
        assert_eq!(
            compute_base_relation_status("me", "wxid_stranger", 3, 4, 0),
            "group_member"
        );
        assert_eq!(
            compute_base_relation_status("me", "123@chatroom", 2, 3, 0),
            "group"
        );
        assert_eq!(
            compute_base_relation_status("me", "gh_abc", 1, 3, 24),
            "biz"
        );
    }

    #[test]
    fn infer_peer_relation_detects_deleted_blocked_and_recovery() {
        let msgs_deleted = vec![
            RelationSignalMsg {
                type_code: 10000,
                server_id: 2039293675610337320,
                status: 4,
                from_self: false,
                create_time: 1796270602,
                sort_seq: 1796270602001,
                content: "gugubang开启了朋友验证，你还不是他（她）朋友。请先发送朋友验证请求，对方验证通过后，才能聊天。",
            },
            RelationSignalMsg {
                type_code: 1,
                server_id: 0,
                status: 5,
                from_self: true,
                create_time: 1796270602,
                sort_seq: 1796270602000,
                content: "<text>",
            },
        ];
        let res = infer_peer_relation_from_signals(msgs_deleted).expect("should detect peer_deleted");
        assert_eq!(res.status, "peer_deleted");
        assert_eq!(res.sort_seq, 1796270602001);

        let msgs_blocked = vec![
            RelationSignalMsg {
                type_code: 1,
                server_id: 0,
                status: 5,
                from_self: true,
                create_time: 1796270700,
                sort_seq: 1796270700000,
                content: "ping",
            },
            RelationSignalMsg {
                type_code: 10000,
                server_id: 123,
                status: 4,
                from_self: false,
                create_time: 1796270600,
                sort_seq: 1796270600001,
                content: "消息已发出，但被对方拒收了。",
            },
        ];
        let res = infer_peer_relation_from_signals(msgs_blocked).expect("should detect peer_blocked");
        assert_eq!(res.status, "peer_blocked");

        let msgs_readded = vec![
            RelationSignalMsg {
                type_code: 10000,
                server_id: 999,
                status: 4,
                from_self: false,
                create_time: 1796270800,
                sort_seq: 1796270800000,
                content: "你已添加了gugubang，现在可以开始聊天了。",
            },
            RelationSignalMsg {
                type_code: 10000,
                server_id: 888,
                status: 4,
                from_self: false,
                create_time: 1796270602,
                sort_seq: 1796270602001,
                content: "gugubang开启了朋友验证，你还不是他（她）朋友。",
            },
        ];
        assert!(infer_peer_relation_from_signals(msgs_readded).is_none());

        let msgs_peer_reply = vec![
            RelationSignalMsg {
                type_code: 1,
                server_id: 999,
                status: 3,
                from_self: false,
                create_time: 1796270900,
                sort_seq: 1796270900000,
                content: "你好",
            },
            RelationSignalMsg {
                type_code: 10000,
                server_id: 888,
                status: 4,
                from_self: false,
                create_time: 1796270602,
                sort_seq: 1796270602001,
                content: "gugubang开启了朋友验证，你还不是他（她）朋友。",
            },
        ];
        assert!(infer_peer_relation_from_signals(msgs_peer_reply).is_none());
    }
}
