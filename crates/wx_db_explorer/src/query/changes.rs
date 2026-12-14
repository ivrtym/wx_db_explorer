//! 全局增量新消息查询（基于复合游标 `(sort_seq, chat, local_id)` 跨分片/跨会话归并分页）。

use super::message::query_msg_details_with_senders;
use super::session::session_details_conn;
use super::shard::{is_message_shard_rel, msg_table_name, name2id_map};
use super::Ctx;
use anyhow::Result;
use rusqlite::Connection;
use std::collections::{HashMap, HashSet};
use wx_db_types::{MessageChangesCursor, MessageChangesPage, MessageDetail, SessionDetail};

/// 全局增量新消息查询选项。
#[derive(Debug, Clone, Default)]
pub struct MessageChangesOpts {
    pub cursor: Option<MessageChangesCursor>,
    pub after_seq: Option<i64>,
    pub seed: bool,
    pub limit: usize,
    pub kinds: Option<HashSet<String>>,
    pub since: Option<i64>,
    pub until: Option<i64>,
    pub include_hidden: bool,
}

fn find_latest_cursor_from_sessions<FShard>(
    sessions: &[SessionDetail],
    shard_rels: &[String],
    with_shard: &FShard,
) -> Result<MessageChangesCursor>
where
    FShard: Fn(&str, &mut dyn FnMut(&Connection) -> Result<()>) -> Result<()>,
{
    let mut want: HashMap<String, String> = HashMap::new();
    for s in sessions.iter().take(30) {
        want.insert(msg_table_name(&s.username), s.username.clone());
    }
    let mut best: Option<MessageChangesCursor> = None;
    if want.is_empty() {
        return Ok(MessageChangesCursor::default());
    }
    for rel in shard_rels {
        let _ = with_shard(rel, &mut |conn| {
            let Ok(mut tbl_stmt) = conn.prepare_cached(
                "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'Msg_%'",
            ) else {
                return Ok(());
            };
            let Ok(mut tbl_rows) = tbl_stmt.query([]) else {
                return Ok(());
            };
            while let Ok(Some(tr)) = tbl_rows.next() {
                let Ok(tbl) = tr.get::<_, String>(0) else {
                    continue;
                };
                let Some(chat) = want.get(&tbl) else {
                    continue;
                };
                let sql = format!(
                    "SELECT local_id, sort_seq FROM \"{tbl}\" ORDER BY sort_seq DESC, local_id DESC LIMIT 1"
                );
                if let Ok(mut st) = conn.prepare_cached(&sql) {
                    if let Ok(mut rs) = st.query([]) {
                        if let Ok(Some(r)) = rs.next() {
                            let lid: i64 = r.get(0).unwrap_or(0);
                            let seq: i64 = r.get::<_, Option<i64>>(1).unwrap_or(None).unwrap_or(0);
                            let cand = MessageChangesCursor {
                                sort_seq: seq,
                                chat: chat.clone(),
                                local_id: lid,
                            };
                            let replace = best.as_ref().is_none_or(|b| {
                                (cand.sort_seq, cand.chat.as_str(), cand.local_id)
                                    > (b.sort_seq, b.chat.as_str(), b.local_id)
                            });
                            if replace {
                                best = Some(cand);
                            }
                        }
                    }
                }
            }
            Ok(())
        });
    }
    Ok(best.unwrap_or_default())
}

fn message_changes_impl<FShard>(
    self_wxid: &str,
    sess_conn: &Connection,
    shard_rels: &[String],
    with_shard: FShard,
    opts: &MessageChangesOpts,
) -> Result<MessageChangesPage>
where
    FShard: Fn(&str, &mut dyn FnMut(&Connection) -> Result<()>) -> Result<()>,
{
    let limit = opts.limit.clamp(1, 500);
    let all_sessions = session_details_conn(sess_conn, 100_000, opts.include_hidden)?;

    let effective_seed =
        opts.seed || (opts.cursor.is_none() && opts.after_seq.is_none() && opts.since.is_none());
    if effective_seed {
        let top = find_latest_cursor_from_sessions(&all_sessions, shard_rels, &with_shard)?;
        return Ok(MessageChangesPage {
            items: Vec::new(),
            next_cursor: top.encode(),
            latest_seq: top.sort_seq,
            has_more: false,
            seeded: true,
        });
    }

    let floor_seq = if let Some(c) = &opts.cursor {
        c.sort_seq
    } else if let Some(seq) = opts.after_seq {
        seq
    } else {
        opts.since.unwrap_or(0).saturating_mul(1000)
    };

    let prune_sec = floor_seq / 1000;
    let mut want: HashMap<String, String> = HashMap::new();
    for s in &all_sessions {
        let keep = floor_seq <= 0
            || s.last_time >= prune_sec.saturating_sub(120)
            || s.sort_timestamp >= prune_sec.saturating_sub(120)
            || s.ui_unread > 0;
        if keep {
            want.insert(msg_table_name(&s.username), s.username.clone());
        }
    }

    let per_chat_fetch = limit + 1;
    let mut merged: Vec<MessageDetail> = Vec::new();
    if !want.is_empty() {
        for rel in shard_rels {
            let _ = with_shard(rel, &mut |conn| {
                let Ok(mut tbl_stmt) = conn.prepare_cached(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'Msg_%'",
                ) else {
                    return Ok(());
                };
                let Ok(mut tbl_rows) = tbl_stmt.query([]) else {
                    return Ok(());
                };
                let mut tables: Vec<(String, String)> = Vec::new();
                while let Ok(Some(tr)) = tbl_rows.next() {
                    if let Ok(tbl) = tr.get::<_, String>(0) {
                        if let Some(chat) = want.get(&tbl) {
                            tables.push((tbl, chat.clone()));
                        }
                    }
                }
                drop(tbl_rows);
                drop(tbl_stmt);
                if tables.is_empty() {
                    return Ok(());
                }

                // 每个分片仅读取一次 Name2Id 映射，避免对每张 Msg_* 会话表重复扫 Name2Id
                let senders = name2id_map(conn).unwrap_or_default();
                for (tbl, chat) in tables {
                    let (where_clause, seq_param, lid_param) = if let Some(c) = &opts.cursor {
                        if chat.as_str() < c.chat.as_str() {
                            ("sort_seq > ?1", c.sort_seq, None)
                        } else if chat.as_str() == c.chat.as_str() {
                            (
                                "(sort_seq > ?1 OR (sort_seq = ?1 AND local_id > ?2))",
                                c.sort_seq,
                                Some(c.local_id),
                            )
                        } else {
                            ("sort_seq >= ?1", c.sort_seq, None)
                        }
                    } else if let Some(seq) = opts.after_seq {
                        ("sort_seq > ?1", seq, None)
                    } else {
                        ("sort_seq >= ?1", floor_seq, None)
                    };

                    let mut part = query_msg_details_with_senders(
                        conn,
                        &senders,
                        self_wxid,
                        &chat,
                        rel,
                        &tbl,
                        where_clause,
                        seq_param,
                        lid_param,
                        per_chat_fetch,
                        opts.kinds.as_ref(),
                        opts.since,
                        opts.until,
                    )?;
                    merged.append(&mut part);
                }
                Ok(())
            });
        }
    }

    merged.sort_by(|a, b| {
        (a.sort_seq, a.chat.as_str(), a.local_id).cmp(&(b.sort_seq, b.chat.as_str(), b.local_id))
    });
    let max_scanned_seq = merged.last().map(|m| m.sort_seq).unwrap_or(floor_seq);
    let has_more = merged.len() > limit;
    merged.truncate(limit);

    let (next_cursor, latest_seq) = if let Some(last) = merged.last() {
        let nc = MessageChangesCursor {
            sort_seq: last.sort_seq,
            chat: last.chat.clone(),
            local_id: last.local_id,
        }
        .encode();
        (nc, max_scanned_seq.max(last.sort_seq))
    } else {
        let base_cursor = if let Some(c) = &opts.cursor {
            c.encode()
        } else {
            MessageChangesCursor {
                sort_seq: floor_seq,
                chat: String::new(),
                local_id: 0,
            }
            .encode()
        };
        let top = find_latest_cursor_from_sessions(&all_sessions, shard_rels, &with_shard)?;
        (base_cursor, top.sort_seq.max(floor_seq))
    };

    Ok(MessageChangesPage {
        items: merged,
        next_cursor,
        latest_seq,
        has_more,
        seeded: false,
    })
}

/// 跨全部会话增量查询结构化新消息（基于复合游标 `(sort_seq, chat, local_id)` 归并分页）。
pub fn message_changes(ctx: &Ctx, opts: &MessageChangesOpts) -> Result<MessageChangesPage> {
    let sess_conn = ctx.open("session/session.db")?;
    let shard_rels: Vec<String> = ctx
        .dbs
        .iter()
        .filter(|db| is_message_shard_rel(&db.rel))
        .map(|db| db.rel.clone())
        .collect();
    message_changes_impl(
        &ctx.wxid,
        &sess_conn,
        &shard_rels,
        |rel, cb| {
            if let Ok(conn) = ctx.open(rel) {
                cb(&conn)?;
            }
            Ok(())
        },
        opts,
    )
}

/// 使用外部已打开的连接运行全局增量新消息查询（供测试与内部复用）。
pub fn message_changes_with_conns(
    self_wxid: &str,
    session_conn: &Connection,
    shards: &[(&str, &Connection)],
    opts: &MessageChangesOpts,
) -> Result<MessageChangesPage> {
    let shard_rels: Vec<String> = shards.iter().map(|(rel, _)| (*rel).to_string()).collect();
    message_changes_impl(
        self_wxid,
        session_conn,
        &shard_rels,
        |rel, cb| {
            if let Some((_, c)) = shards.iter().find(|(r, _)| *r == rel) {
                cb(c)?;
            }
            Ok(())
        },
        opts,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use md5::{Digest, Md5};

    #[test]
    fn message_changes_handles_seed_same_seq_pagination_hidden_and_filters() {
        let sconn = Connection::open_in_memory().unwrap();
        let mconn = Connection::open_in_memory().unwrap();
        sconn
            .execute_batch(
                "CREATE TABLE SessionTable (
                    username TEXT, type INT, unread_count INT,
                    unread_first_msg_srv_id INT, unread_first_pat_msg_local_id INT,
                    unread_first_pat_msg_sort_seq INT, is_hidden INT,
                    summary TEXT, draft TEXT, status INT,
                    last_timestamp INT, sort_timestamp INT,
                    last_clear_unread_timestamp INT, last_msg_locald_id INT,
                    last_msg_type INT, last_msg_sub_type INT,
                    last_msg_sender TEXT, last_sender_display_name TEXT,
                    last_msg_ext_type INT
                );
                INSERT INTO SessionTable (username, is_hidden, last_timestamp, sort_timestamp, unread_count)
                VALUES ('wxid_a', 0, 1796310496, 1796310496, 1),
                       ('wxid_b', 0, 1796310496, 1796310496, 0),
                       ('hidden@chatroom', 1, 1796310497, 1796310497, 2);",
            )
            .unwrap();

        mconn
            .execute_batch(
                "CREATE TABLE Name2Id (user_name TEXT);
                 INSERT INTO Name2Id VALUES ('wxid_me'), ('wxid_a'), ('wxid_b');",
            )
            .unwrap();
        for chat in ["wxid_a", "wxid_b", "hidden@chatroom"] {
            let tbl = format!("Msg_{:x}", Md5::digest(chat.as_bytes()));
            mconn
                .execute_batch(&format!(
                    "CREATE TABLE \"{tbl}\" (
                        local_id INT, server_id INT, local_type INT, sort_seq INT,
                        real_sender_id INT, create_time INT, message_content TEXT,
                        status INT, upload_status INT, download_status INT, source BLOB
                    );"
                ))
                .unwrap();
        }
        let tbl_a = format!("Msg_{:x}", Md5::digest(b"wxid_a"));
        let tbl_b = format!("Msg_{:x}", Md5::digest(b"wxid_b"));
        let tbl_h = format!("Msg_{:x}", Md5::digest(b"hidden@chatroom"));

        mconn
            .execute_batch(&format!(
                "INSERT INTO \"{tbl_a}\" VALUES (9, 90, 1, 1796310400000, 2, 1796310400, 'old_a', 2, 0, 0, X'');
                 INSERT INTO \"{tbl_a}\" VALUES (10, 91, 1, 1796310496000, 2, 1796310496, 'tie_a1', 2, 0, 0, X'');
                 INSERT INTO \"{tbl_a}\" VALUES (11, 92, 3, 1796310496000, 2, 1796310496, 'tie_a2_img', 2, 0, 0, X'');
                 INSERT INTO \"{tbl_b}\" VALUES (5, 93, 1, 1796310496000, 3, 1796310496, 'tie_b1', 2, 0, 0, X'');
                 INSERT INTO \"{tbl_h}\" VALUES (1, 94, 1, 1796310497000, 2, 1796310497, 'hidden_msg', 2, 0, 0, X'');"
            ))
            .unwrap();

        let shards = [("message/message_0.db", &mconn)];

        let seeded = message_changes_with_conns(
            "wxid_me",
            &sconn,
            &shards,
            &MessageChangesOpts {
                limit: 10,
                include_hidden: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(seeded.seeded);
        assert!(seeded.items.is_empty());
        assert_eq!(seeded.latest_seq, 1796310497000);
        assert!(!seeded.has_more);

        let p1 = message_changes_with_conns(
            "wxid_me",
            &sconn,
            &shards,
            &MessageChangesOpts {
                after_seq: Some(1796310400000),
                limit: 2,
                include_hidden: false,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(!p1.seeded);
        assert!(p1.has_more);
        assert_eq!(p1.items.len(), 2);
        assert_eq!(p1.items[0].content, "tie_a1");
        assert_eq!(p1.items[1].content, "tie_a2_img");

        let c1 = MessageChangesCursor::decode(&p1.next_cursor).unwrap();
        let p2 = message_changes_with_conns(
            "wxid_me",
            &sconn,
            &shards,
            &MessageChangesOpts {
                cursor: Some(c1),
                limit: 2,
                include_hidden: false,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(!p2.has_more);
        assert_eq!(p2.items.len(), 1);
        assert_eq!(p2.items[0].chat, "wxid_b");
        assert_eq!(p2.items[0].content, "tie_b1");

        let c2 = MessageChangesCursor::decode(&p2.next_cursor).unwrap();
        let p3 = message_changes_with_conns(
            "wxid_me",
            &sconn,
            &shards,
            &MessageChangesOpts {
                cursor: Some(c2.clone()),
                limit: 10,
                include_hidden: false,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(p3.items.is_empty());
        assert!(!p3.has_more);
        assert_eq!(p3.next_cursor, c2.encode());
        assert_eq!(p3.latest_seq, 1796310496000);

        let kinds = HashSet::from(["文本".to_string()]);
        let p_inc = message_changes_with_conns(
            "wxid_me",
            &sconn,
            &shards,
            &MessageChangesOpts {
                after_seq: Some(1796310496000),
                limit: 10,
                kinds: Some(kinds),
                include_hidden: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(p_inc.items.len(), 1);
        assert_eq!(p_inc.items[0].chat, "hidden@chatroom");
        assert_eq!(p_inc.items[0].content, "hidden_msg");
    }
}
