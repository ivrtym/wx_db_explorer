//! 好友验证请求查询（三源适配器 + 关系状态裁决）。

use super::relation::{
    compute_base_relation_status, is_friend_record, summarize_user_relation_signals,
    UserRelationSignals,
};
use super::shard::{is_message_shard_rel, msg_table_name, table_exists};
use super::{value_bytes, Ctx};
use crate::decode;
use anyhow::Result;
use rusqlite::Connection;
use std::collections::{HashMap, HashSet};
use wx_db_types::{FriendRequest, FriendRequestMessage};

#[derive(Default, Clone)]
struct ContactMetaEntry {
    username: String,
    encrypt_username: String,
    alias: String,
    nick_name: String,
    remark: String,
    big_head_url: String,
    small_head_url: String,
    ticket: String,
    is_friend: bool,
    relation_status: String,
}

#[derive(Default)]
struct ContactMetaIndex {
    entries: Vec<ContactMetaEntry>,
    by_username: HashMap<String, usize>,
    by_encrypt: HashMap<String, usize>,
}

impl ContactMetaIndex {
    fn from_conn(self_wxid: &str, conn: &Connection, table: &str, ticket_table: &str) -> Self {
        let mut idx = Self::default();
        if !table_exists(conn, table).unwrap_or(false) {
            return idx;
        }
        let has_ticket = table_exists(conn, ticket_table).unwrap_or(false);
        let sql = if has_ticket {
            format!(
                "SELECT c.username, COALESCE(c.encrypt_username, ''), COALESCE(c.alias, ''), \
                 COALESCE(c.nick_name, ''), COALESCE(c.remark, ''), COALESCE(c.big_head_url, ''), \
                 COALESCE(c.small_head_url, ''), COALESCE(t.ticket, ''), \
                 c.local_type, c.flag, c.verify_flag \
                 FROM \"{table}\" c LEFT JOIN \"{ticket_table}\" t ON t.id = c.id"
            )
        } else {
            format!(
                "SELECT c.username, COALESCE(c.encrypt_username, ''), COALESCE(c.alias, ''), \
                 COALESCE(c.nick_name, ''), COALESCE(c.remark, ''), COALESCE(c.big_head_url, ''), \
                 COALESCE(c.small_head_url, ''), '', \
                 c.local_type, c.flag, c.verify_flag \
                 FROM \"{table}\" c"
            )
        };
        let Ok(mut stmt) = conn.prepare(&sql) else {
            return idx;
        };
        let Ok(mut rows) = stmt.query([]) else {
            return idx;
        };
        let is_contact_table = table == "contact";
        while let Ok(Some(r)) = rows.next() {
            let username: String = r.get::<_, Option<String>>(0).ok().flatten().unwrap_or_default();
            let encrypt_username: String = r.get::<_, Option<String>>(1).ok().flatten().unwrap_or_default();
            let local_type: i64 = r.get(8).unwrap_or(0);
            let flag: i64 = r.get(9).unwrap_or(0);
            let verify_flag: i64 = r.get(10).unwrap_or(0);
            let is_friend = is_contact_table
                && is_friend_record(self_wxid, &username, local_type, flag, verify_flag);
            let relation_status = if is_contact_table {
                compute_base_relation_status(self_wxid, &username, local_type, flag, verify_flag)
                    .to_string()
            } else {
                "stranger".to_string()
            };
            let pos = idx.entries.len();
            if !username.is_empty() {
                idx.by_username.entry(username.clone()).or_insert(pos);
            }
            if !encrypt_username.is_empty() {
                idx.by_encrypt.entry(encrypt_username.clone()).or_insert(pos);
            }
            idx.entries.push(ContactMetaEntry {
                username,
                encrypt_username,
                alias: r.get::<_, Option<String>>(2).ok().flatten().unwrap_or_default(),
                nick_name: r.get::<_, Option<String>>(3).ok().flatten().unwrap_or_default(),
                remark: r.get::<_, Option<String>>(4).ok().flatten().unwrap_or_default(),
                big_head_url: r.get::<_, Option<String>>(5).ok().flatten().unwrap_or_default(),
                small_head_url: r.get::<_, Option<String>>(6).ok().flatten().unwrap_or_default(),
                ticket: r.get::<_, Option<String>>(7).ok().flatten().unwrap_or_default(),
                is_friend,
                relation_status,
            });
        }
        idx
    }

    fn find(&self, username: &str, encrypt_username: &str) -> Option<&ContactMetaEntry> {
        if !username.is_empty() {
            if let Some(&i) = self.by_username.get(username) {
                return self.entries.get(i);
            }
        }
        if !encrypt_username.is_empty() {
            if let Some(&i) = self.by_encrypt.get(encrypt_username) {
                return self.entries.get(i);
            }
        }
        None
    }
}

fn non_empty_first(candidates: &[&str]) -> String {
    candidates
        .iter()
        .map(|s| s.trim())
        .find(|s| !s.is_empty())
        .unwrap_or("")
        .to_string()
}

fn resolve_friend_request_acceptance(
    contact_meta: Option<&ContactMetaEntry>,
    signals: Option<&UserRelationSignals>,
    create_time: i64,
    is_sender: bool,
) -> (bool, bool, &'static str, String) {
    if let Some(notice) = signals.and_then(|s| s.notice.as_ref()) {
        return (false, false, "pending", notice.status.clone());
    }
    let rel = contact_meta
        .map(|c| c.relation_status.clone())
        .unwrap_or_else(|| "stranger".to_string());
    let base_friend = contact_meta.is_some_and(|c| c.is_friend);
    if !base_friend {
        return (false, false, "pending", rel);
    }
    // 若消息流中已有“你已添加了...”记录，但此后(>5s)对方又发来新的验证请求，视为重新申请待验证
    if !is_sender && create_time > 0 {
        if let Some(restored_at) = signals.and_then(|s| s.latest_restored_at) {
            if create_time > restored_at + 5 {
                return (false, false, "pending", "re_requested".to_string());
            }
        }
    }
    (true, true, "accepted", rel)
}

fn already_seen_request(seen: &HashSet<String>, username: &str, encrypt_username: &str) -> bool {
    (!username.is_empty() && seen.contains(username))
        || (!encrypt_username.is_empty() && seen.contains(encrypt_username))
}

fn record_seen_request(seen: &mut HashSet<String>, username: &str, encrypt_username: &str) {
    if !username.is_empty() {
        seen.insert(username.to_string());
    }
    if !encrypt_username.is_empty() {
        seen.insert(encrypt_username.to_string());
    }
}

/// 适配器 1：WeChat 4.x 主源 `general/general.db -> FMessageTable`。
fn read_fmessage_table(
    gconn: &Connection,
    scan_limit: i64,
    contacts_idx: &ContactMetaIndex,
    stranger_idx: &ContactMetaIndex,
    seen_keys: &mut HashSet<String>,
    out: &mut Vec<FriendRequest>,
) {
    if !table_exists(gconn, "FMessageTable").unwrap_or(false) {
        return;
    }
    let sql = "SELECT rowid, COALESCE(user_name_, ''), COALESCE(type_, 0), \
               COALESCE(timestamp_, 0), COALESCE(encrypt_user_name_, ''), \
               COALESCE(content_, ''), COALESCE(is_sender_, 0), COALESCE(ticket_, ''), \
               COALESCE(scene_, 0), fmessage_detail_buf_, \
               COALESCE(remark_, '') \
               FROM FMessageTable \
               ORDER BY timestamp_ DESC, rowid DESC LIMIT ?1";
    let Ok(mut stmt) = gconn.prepare(sql) else {
        return;
    };
    let Ok(mut rows) = stmt.query([scan_limit]) else {
        return;
    };
    while let Ok(Some(r)) = rows.next() {
        let Ok(local_id) = r.get::<_, i64>(0) else {
            continue;
        };
        let username: String = r.get(1).unwrap_or_default();
        let create_time: i64 = r.get(3).unwrap_or(0);
        let encrypt_username: String = r.get(4).unwrap_or_default();
        let raw_content: String = r.get(5).unwrap_or_default();
        let is_sender_val: i64 = r.get(6).unwrap_or(0);
        let raw_ticket: String = r.get(7).unwrap_or_default();
        let raw_scene: i64 = r.get(8).unwrap_or(0);
        let Ok(detail_ref) = r.get_ref(9) else {
            continue;
        };
        let detail_raw = value_bytes(detail_ref);
        let raw_remark: String = r.get(10).unwrap_or_default();

        if username.is_empty() && encrypt_username.is_empty() {
            continue;
        }
        if already_seen_request(seen_keys, &username, &encrypt_username) {
            continue;
        }

        let detail = decode::decode_fmessage_detail(detail_raw).unwrap_or_default();
        let mut messages: Vec<FriendRequestMessage> = detail
            .items
            .into_iter()
            .filter(|m| !m.content.trim().is_empty() || m.timestamp > 0)
            .map(|m| FriendRequestMessage {
                server_id: m.server_id,
                content: m.content.trim().to_string(),
                timestamp: m.timestamp,
                is_sender: m.is_sender,
            })
            .collect();
        let is_sender = is_sender_val != 0;
        let greeting = {
            let c = raw_content.trim();
            if !c.is_empty() {
                c.to_string()
            } else {
                messages
                    .iter()
                    .rev()
                    .find(|m| !m.content.is_empty())
                    .map(|m| m.content.clone())
                    .unwrap_or_default()
            }
        };
        if messages.is_empty() && !greeting.is_empty() {
            messages.push(FriendRequestMessage {
                server_id: 0,
                content: greeting.clone(),
                timestamp: create_time,
                is_sender,
            });
        }
        let server_id = messages
            .iter()
            .rev()
            .find(|m| m.server_id != 0)
            .map(|m| m.server_id)
            .unwrap_or(0);

        let cmeta = contacts_idx.find(&username, &encrypt_username);
        let smeta = stranger_idx.find(&encrypt_username, &username);
        let eff_username = non_empty_first(&[
            &username,
            cmeta.map(|c| c.username.as_str()).unwrap_or(""),
        ]);
        let eff_encrypt = non_empty_first(&[
            &encrypt_username,
            cmeta.map(|c| c.encrypt_username.as_str()).unwrap_or(""),
            smeta.map(|s| s.encrypt_username.as_str()).unwrap_or(""),
        ]);
        record_seen_request(seen_keys, &eff_username, &eff_encrypt);

        out.push(FriendRequest {
            source: "fmessage_table".to_string(),
            local_id,
            server_id,
            create_time,
            sort_seq: 0,
            username: eff_username,
            encrypt_username: eff_encrypt,
            nick_name: non_empty_first(&[
                cmeta.map(|c| c.nick_name.as_str()).unwrap_or(""),
                smeta.map(|s| s.nick_name.as_str()).unwrap_or(""),
            ]),
            alias: non_empty_first(&[
                cmeta.map(|c| c.alias.as_str()).unwrap_or(""),
                smeta.map(|s| s.alias.as_str()).unwrap_or(""),
            ]),
            greeting,
            status: "pending".to_string(),
            is_friend: false,
            is_accepted: false,
            relation_status: "stranger".to_string(),
            direction: if is_sender {
                "outgoing".to_string()
            } else {
                "incoming".to_string()
            },
            is_sender,
            remark: non_empty_first(&[
                &raw_remark,
                cmeta.map(|c| c.remark.as_str()).unwrap_or(""),
            ]),
            scene: (raw_scene > 0).then_some(raw_scene),
            ticket: non_empty_first(&[
                &raw_ticket,
                cmeta.map(|c| c.ticket.as_str()).unwrap_or(""),
                smeta.map(|s| s.ticket.as_str()).unwrap_or(""),
            ]),
            big_head_url: non_empty_first(&[
                cmeta.map(|c| c.big_head_url.as_str()).unwrap_or(""),
                smeta.map(|s| s.big_head_url.as_str()).unwrap_or(""),
            ]),
            small_head_url: non_empty_first(&[
                cmeta.map(|c| c.small_head_url.as_str()).unwrap_or(""),
                smeta.map(|s| s.small_head_url.as_str()).unwrap_or(""),
            ]),
            messages,
        });
    }
}

/// 适配器 2：兼容源 `message_*.db -> Msg_<md5("fmessage")>`。
fn read_fmessage_msg_shard(
    conn: &Connection,
    fmsg_table: &str,
    scan_limit: i64,
    contacts_idx: &ContactMetaIndex,
    seen_keys: &mut HashSet<String>,
    out: &mut Vec<FriendRequest>,
) -> Result<()> {
    if !table_exists(conn, fmsg_table).unwrap_or(false) {
        return Ok(());
    }
    let sql = format!(
        "SELECT local_id, server_id, create_time, sort_seq, message_content \
         FROM \"{fmsg_table}\" ORDER BY sort_seq DESC LIMIT ?1"
    );
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query([scan_limit])?;
    while let Some(r) = rows.next()? {
        let raw = value_bytes(r.get_ref(4)?);
        let parsed = decode::decode_friend_request_xml(raw).unwrap_or_default();
        let cmeta = contacts_idx.find(&parsed.from_username, &parsed.encrypt_username);
        let eff_username = non_empty_first(&[
            &parsed.from_username,
            cmeta.map(|c| c.username.as_str()).unwrap_or(""),
        ]);
        let eff_encrypt = non_empty_first(&[
            &parsed.encrypt_username,
            cmeta.map(|c| c.encrypt_username.as_str()).unwrap_or(""),
        ]);
        if already_seen_request(seen_keys, &eff_username, &eff_encrypt) {
            continue;
        }
        record_seen_request(seen_keys, &eff_username, &eff_encrypt);
        let create_time = r.get::<_, Option<i64>>(2)?.unwrap_or(0);
        let server_id = r.get::<_, Option<i64>>(1)?.unwrap_or(0);
        let greeting = parsed.content.trim().to_string();
        let mut messages = Vec::new();
        if !greeting.is_empty() {
            messages.push(FriendRequestMessage {
                server_id,
                content: greeting.clone(),
                timestamp: create_time,
                is_sender: false,
            });
        }
        out.push(FriendRequest {
            source: "fmessage".to_string(),
            local_id: r.get(0)?,
            server_id,
            create_time,
            sort_seq: r.get::<_, Option<i64>>(3)?.unwrap_or(0),
            username: eff_username,
            encrypt_username: eff_encrypt,
            nick_name: non_empty_first(&[
                &parsed.from_nickname,
                cmeta.map(|c| c.nick_name.as_str()).unwrap_or(""),
            ]),
            alias: non_empty_first(&[
                &parsed.alias,
                cmeta.map(|c| c.alias.as_str()).unwrap_or(""),
            ]),
            greeting,
            status: "pending".to_string(),
            is_friend: false,
            is_accepted: false,
            relation_status: "stranger".to_string(),
            direction: "incoming".to_string(),
            is_sender: false,
            remark: cmeta.map(|c| c.remark.clone()).unwrap_or_default(),
            scene: parsed.scene,
            ticket: non_empty_first(&[
                &parsed.ticket,
                cmeta.map(|c| c.ticket.as_str()).unwrap_or(""),
            ]),
            big_head_url: non_empty_first(&[
                &parsed.big_head_url,
                cmeta.map(|c| c.big_head_url.as_str()).unwrap_or(""),
            ]),
            small_head_url: non_empty_first(&[
                &parsed.small_head_url,
                cmeta.map(|c| c.small_head_url.as_str()).unwrap_or(""),
            ]),
            messages,
        });
    }
    Ok(())
}

/// 适配器 3：兜底源 `contact.db -> stranger`。
fn read_stranger_table(
    conn: &Connection,
    scan_limit: i64,
    contacts_idx: &ContactMetaIndex,
    seen_keys: &mut HashSet<String>,
    out: &mut Vec<FriendRequest>,
) {
    if !table_exists(conn, "stranger").unwrap_or(false) {
        return;
    }
    let has_ticket = table_exists(conn, "stranger_ticket_info").unwrap_or(false);
    let sql = if has_ticket {
        "SELECT s.id, s.username, COALESCE(s.encrypt_username, ''), COALESCE(s.nick_name, ''), \
         COALESCE(s.alias, ''), COALESCE(s.big_head_url, ''), COALESCE(s.small_head_url, ''), \
         COALESCE(s.extra_buffer, X''), COALESCE(t.ticket, ''), COALESCE(s.remark, '') \
         FROM stranger s LEFT JOIN stranger_ticket_info t ON t.id = s.id LIMIT ?1"
    } else {
        "SELECT s.id, s.username, COALESCE(s.encrypt_username, ''), COALESCE(s.nick_name, ''), \
         COALESCE(s.alias, ''), COALESCE(s.big_head_url, ''), COALESCE(s.small_head_url, ''), \
         COALESCE(s.extra_buffer, X''), '', COALESCE(s.remark, '') \
         FROM stranger s LIMIT ?1"
    };
    let Ok(mut stmt) = conn.prepare(sql) else {
        return;
    };
    let Ok(mut rows) = stmt.query([scan_limit]) else {
        return;
    };
    while let Ok(Some(r)) = rows.next() {
        let Ok(uname) = r.get::<_, String>(1) else {
            continue;
        };
        let enc: String = r.get(2).unwrap_or_default();
        let cmeta = contacts_idx.find(&uname, &enc);
        let eff_username = non_empty_first(&[
            &uname,
            cmeta.map(|c| c.username.as_str()).unwrap_or(""),
        ]);
        let eff_encrypt = non_empty_first(&[
            &enc,
            cmeta.map(|c| c.encrypt_username.as_str()).unwrap_or(""),
        ]);
        if already_seen_request(seen_keys, &eff_username, &eff_encrypt) {
            continue;
        }
        record_seen_request(seen_keys, &eff_username, &eff_encrypt);
        let extra_raw = r.get_ref(7).map(value_bytes).unwrap_or(&[]);
        let extra = decode::decode_contact_extra(extra_raw).unwrap_or_default();
        out.push(FriendRequest {
            source: "stranger".to_string(),
            local_id: r.get(0).unwrap_or(0),
            server_id: 0,
            create_time: extra.updated_at,
            sort_seq: 0,
            username: eff_username,
            encrypt_username: eff_encrypt,
            nick_name: non_empty_first(&[
                &r.get::<_, String>(3).unwrap_or_default(),
                cmeta.map(|c| c.nick_name.as_str()).unwrap_or(""),
            ]),
            alias: non_empty_first(&[
                &r.get::<_, String>(4).unwrap_or_default(),
                cmeta.map(|c| c.alias.as_str()).unwrap_or(""),
            ]),
            greeting: String::new(),
            status: "pending".to_string(),
            is_friend: false,
            is_accepted: false,
            relation_status: "stranger".to_string(),
            direction: "unknown".to_string(),
            is_sender: false,
            remark: non_empty_first(&[
                &r.get::<_, String>(9).unwrap_or_default(),
                cmeta.map(|c| c.remark.as_str()).unwrap_or(""),
            ]),
            scene: (extra.add_scene > 0).then_some(extra.add_scene),
            ticket: non_empty_first(&[
                &r.get::<_, String>(8).unwrap_or_default(),
                cmeta.map(|c| c.ticket.as_str()).unwrap_or(""),
            ]),
            big_head_url: non_empty_first(&[
                &r.get::<_, String>(5).unwrap_or_default(),
                cmeta.map(|c| c.big_head_url.as_str()).unwrap_or(""),
            ]),
            small_head_url: non_empty_first(&[
                &r.get::<_, String>(6).unwrap_or_default(),
                cmeta.map(|c| c.small_head_url.as_str()).unwrap_or(""),
            ]),
            messages: Vec::new(),
        });
    }
}

/// 合并查询 `FMessageTable`、`Msg_<md5("fmessage")>` 与 `stranger`，并通过 `contact` 与近期系统消息区分 `pending` / `accepted`。
pub fn friend_requests(ctx: &Ctx, limit: usize) -> Result<Vec<FriendRequest>> {
    let general_conn = ctx.open("general/general.db").ok();
    let contact_conn = ctx.open("contact/contact.db").ok();
    let mut msg_conns = Vec::new();
    for db in &ctx.dbs {
        if !is_message_shard_rel(&db.rel) {
            continue;
        }
        if let Ok(conn) = ctx.open(&db.rel) {
            msg_conns.push(conn);
        }
    }
    let msg_refs: Vec<&Connection> = msg_conns.iter().collect();
    friend_requests_with_conns(
        &ctx.wxid,
        general_conn.as_ref(),
        contact_conn.as_ref(),
        &msg_refs,
        limit,
    )
}

pub fn friend_requests_with_conns(
    self_wxid: &str,
    general_conn: Option<&Connection>,
    contact_conn: Option<&Connection>,
    msg_conns: &[&Connection],
    limit: usize,
) -> Result<Vec<FriendRequest>> {
    let contacts_idx = contact_conn
        .map(|c| ContactMetaIndex::from_conn(self_wxid, c, "contact", "ticket_info"))
        .unwrap_or_default();
    let stranger_idx = contact_conn
        .map(|c| ContactMetaIndex::from_conn(self_wxid, c, "stranger", "stranger_ticket_info"))
        .unwrap_or_default();

    let mut out: Vec<FriendRequest> = Vec::new();
    let mut seen_keys: HashSet<String> = HashSet::new();
    let scan_limit = limit.max(200) as i64;

    if let Some(gconn) = general_conn {
        read_fmessage_table(
            gconn,
            scan_limit,
            &contacts_idx,
            &stranger_idx,
            &mut seen_keys,
            &mut out,
        );
    }

    let fmsg_table = msg_table_name("fmessage");
    for conn in msg_conns {
        read_fmessage_msg_shard(
            conn,
            &fmsg_table,
            scan_limit,
            &contacts_idx,
            &mut seen_keys,
            &mut out,
        )?;
    }

    if let Some(conn) = contact_conn {
        read_stranger_table(conn, scan_limit, &contacts_idx, &mut seen_keys, &mut out);
    }

    let req_usernames: Vec<String> = out
        .iter()
        .filter(|r| !r.username.is_empty() && !r.username.ends_with("@stranger"))
        .map(|r| r.username.clone())
        .collect();
    let msg_signals = if req_usernames.is_empty() || msg_conns.is_empty() {
        HashMap::new()
    } else {
        summarize_user_relation_signals(msg_conns, self_wxid, &req_usernames)
    };
    for req in out.iter_mut() {
        let cmeta = contacts_idx.find(&req.username, &req.encrypt_username);
        let sig = msg_signals.get(&req.username);
        let (is_friend, is_accepted, status, relation_status) =
            resolve_friend_request_acceptance(cmeta, sig, req.create_time, req.is_sender);
        req.is_friend = is_friend;
        req.is_accepted = is_accepted;
        req.status = status.to_string();
        req.relation_status = relation_status;
    }

    out.sort_by(|a, b| {
        b.create_time
            .cmp(&a.create_time)
            .then_with(|| b.sort_seq.cmp(&a.sort_seq))
            .then_with(|| b.local_id.cmp(&a.local_id))
    });
    out.truncate(limit);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use md5::{Digest, Md5};

    #[test]
    fn friend_requests_reads_fmessage_table_and_distinguishes_accepted() {
        let gconn = Connection::open_in_memory().unwrap();
        gconn
            .execute_batch(
                "CREATE TABLE FMessageTable (
                    user_name_ TEXT, type_ INT, timestamp_ INT, encrypt_user_name_ TEXT,
                    content_ TEXT, is_sender_ INT, ticket_ TEXT, scene_ INT,
                    fmessage_detail_buf_ TEXT, remark_ TEXT, label_ids_ TEXT
                );",
            )
            .unwrap();

        let cconn = Connection::open_in_memory().unwrap();
        cconn
            .execute_batch(
                "CREATE TABLE contact (
                    id INT, username TEXT, local_type INT, alias TEXT, encrypt_username TEXT,
                    flag INT, verify_flag INT, remark TEXT, nick_name TEXT,
                    big_head_url TEXT, small_head_url TEXT
                );
                CREATE TABLE ticket_info (id INT, ticket TEXT);
                CREATE TABLE stranger (
                    id INT, username TEXT, local_type INT, alias TEXT, encrypt_username TEXT,
                    flag INT, verify_flag INT, remark TEXT, nick_name TEXT,
                    big_head_url TEXT, small_head_url TEXT, extra_buffer BLOB
                );
                CREATE TABLE stranger_ticket_info (id INT, ticket TEXT);",
            )
            .unwrap();

        let mconn = Connection::open_in_memory().unwrap();
        mconn
            .execute_batch(
                "CREATE TABLE Name2Id (user_name TEXT, is_session INT);
                 INSERT INTO Name2Id VALUES ('wxid_me', 0), ('wxid_readd', 0), ('wxid_acc', 0);",
            )
            .unwrap();

        fn pb_varint(out: &mut Vec<u8>, mut v: u64) {
            loop {
                let b = (v & 0x7f) as u8;
                v >>= 7;
                if v == 0 {
                    out.push(b);
                    break;
                }
                out.push(b | 0x80);
            }
        }
        fn pb_item(svr_id: u64, txt: &str, ts: u64, sender: u64) -> Vec<u8> {
            let mut item = Vec::new();
            item.push(0x08);
            pb_varint(&mut item, svr_id);
            item.push(0x12);
            pb_varint(&mut item, txt.len() as u64);
            item.extend_from_slice(txt.as_bytes());
            item.push(0x18);
            pb_varint(&mut item, ts);
            item.push(0x20);
            pb_varint(&mut item, sender);
            item
        }
        fn pb_detail(items: &[Vec<u8>]) -> Vec<u8> {
            let mut out = Vec::new();
            for it in items {
                out.push(0x0a);
                pb_varint(&mut out, it.len() as u64);
                out.extend_from_slice(it);
            }
            out.extend_from_slice(&[0x10, 0x01]);
            out
        }
        fn pb_sig_extra(sig: &str) -> Vec<u8> {
            let mut out = Vec::new();
            out.push(0x22);
            pb_varint(&mut out, sig.len() as u64);
            out.extend_from_slice(sig.as_bytes());
            out
        }

        let buf_pending = pb_detail(&[
            pb_item(0, "我是\"群友\"的明珠", 1000, 1),
            pb_item(999, "我是谁还不是通天代", 1200, 0),
        ]);
        gconn
            .execute(
                "INSERT INTO FMessageTable VALUES (?1, 37, 1200, ?2, ?3, 0, 'v4_pending', 3, CAST(?4 AS TEXT), '', '')",
                rusqlite::params![
                    "wxid_pend",
                    "v3_pend@stranger",
                    "我是谁还不是通天代",
                    buf_pending
                ],
            )
            .unwrap();
        cconn
            .execute(
                "INSERT INTO contact VALUES (1, 'wxid_pend', 3, 'pend_alias', '', 2, 0, '', '通天代', 'big1', 'small1')",
                [],
            )
            .unwrap();
        cconn
            .execute(
                "INSERT INTO stranger VALUES (1, 'v3_pend@stranger', 4, '', 'v3_pend@stranger', 0, 0, '', '通天代', 'big1', 'small1', ?1)",
                [pb_sig_extra("个性签名不该当成打招呼")],
            )
            .unwrap();

        let buf_acc = pb_detail(&[pb_item(555, "加个好友交流", 1100, 0)]);
        gconn
            .execute(
                "INSERT INTO FMessageTable VALUES ('wxid_acc', 37, 1100, 'v3_acc@stranger', '加个好友交流', 0, 'v4_acc', 14, ?1, '张三备注', '')",
                [buf_acc],
            )
            .unwrap();
        cconn
            .execute(
                "INSERT INTO contact VALUES (2, 'wxid_acc', 1, 'acc_alias', '', 3, 0, '', '已通过好友', 'big2', 'small2')",
                [],
            )
            .unwrap();

        gconn
            .execute(
                "INSERT INTO FMessageTable VALUES ('wxid_readd', 37, 1500, 'v3_re@stranger', '删后重加验证', 0, 'v4_re', 3, X'', '', '')",
                [],
            )
            .unwrap();
        cconn
            .execute(
                "INSERT INTO contact VALUES (3, 'wxid_readd', 1, '', '', 3, 0, '', '重加好友', 'b3', 's3')",
                [],
            )
            .unwrap();
        let readd_tbl = format!("Msg_{:x}", Md5::digest(b"wxid_readd"));
        mconn
            .execute_batch(&format!(
                "CREATE TABLE \"{readd_tbl}\" (local_id INT, server_id INT, local_type INT, status INT, real_sender_id INT, create_time INT, sort_seq INT, message_content TEXT);
                 INSERT INTO \"{readd_tbl}\" VALUES (1, 88, 10000, 4, 2, 1000, 1000000, '你已添加了重加好友，现在可以开始聊天了。');"
            ))
            .unwrap();

        cconn
            .execute(
                "INSERT INTO stranger VALUES (2, 'v3_only@stranger', 4, '', 'v3_only@stranger', 0, 0, '', '纯陌生人', 'b4', 's4', ?1)",
                [pb_sig_extra("这是签名")],
            )
            .unwrap();

        let res = friend_requests_with_conns("wxid_me", Some(&gconn), Some(&cconn), &[&mconn], 50)
            .unwrap();
        assert_eq!(res.len(), 4);

        assert_eq!(res[0].username, "wxid_readd");
        assert_eq!(res[0].status, "pending");
        assert!(!res[0].is_accepted);
        assert_eq!(res[0].greeting, "删后重加验证");

        assert_eq!(res[1].username, "wxid_pend");
        assert_eq!(res[1].source, "fmessage_table");
        assert_eq!(res[1].alias, "pend_alias");
        assert_eq!(res[1].greeting, "我是谁还不是通天代");
        assert_eq!(res[1].status, "pending");
        assert!(!res[1].is_accepted);
        assert_eq!(res[1].direction, "incoming");
        assert_eq!(res[1].messages.len(), 2);
        assert!(res[1].messages[0].is_sender);
        assert_eq!(res[1].messages[0].content, "我是\"群友\"的明珠");
        assert!(!res[1].messages[1].is_sender);

        assert_eq!(res[2].username, "wxid_acc");
        assert_eq!(res[2].status, "accepted");
        assert!(res[2].is_accepted);
        assert!(res[2].is_friend);
        assert_eq!(res[2].remark, "张三备注");
        assert_eq!(res[2].greeting, "加个好友交流");

        assert_eq!(res[3].source, "stranger");
        assert_eq!(res[3].username, "v3_only@stranger");
        assert_eq!(res[3].greeting, "");
        assert_eq!(res[3].status, "pending");
    }
}
