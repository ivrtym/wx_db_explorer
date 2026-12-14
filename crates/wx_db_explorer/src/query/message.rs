//! 消息基础与结构化明细查询（含 SQL `since` / `until` 下推与 `kinds` 零截断迭代）。

use super::shard::{bind_params, msg_table_name, name2id_map, table_exists, SqlWhere};
use super::{
    friendly_content, matches_kind_filter, strip_sender_prefix, type_name, value_bytes, Ctx,
};
use crate::decode;
use anyhow::Result;
use rusqlite::Connection;
use std::collections::{HashMap, HashSet};
use wx_db_types::{Message, MessageDetail};

fn build_message(
    r: &rusqlite::Row<'_>,
    senders: &HashMap<i64, String>,
    chat: &str,
    shard: &str,
) -> Result<Message> {
    let type_code: i64 = r.get(2)?;
    let kind = type_name(type_code);
    let sender_id: i64 = r.get::<_, Option<i64>>(4)?.unwrap_or(0);
    let sender = senders.get(&sender_id).cloned().unwrap_or_default();
    let content = strip_sender_prefix(friendly_content(r.get_ref(6)?, &kind), &sender);
    let (sub_kind, group_invite) = decode::classify_group_invite(type_code, &content, None);
    Ok(Message {
        chat: chat.to_string(),
        server_id: r.get::<_, Option<i64>>(1)?.unwrap_or(0),
        local_id: r.get(0)?,
        kind,
        sub_kind,
        type_code,
        sender_id,
        sender,
        create_time: r.get::<_, Option<i64>>(5)?.unwrap_or(0),
        sort_seq: r.get::<_, Option<i64>>(3)?.unwrap_or(0),
        content,
        group_invite,
        shard: shard.to_string(),
    })
}

pub(crate) fn build_message_detail(
    r: &rusqlite::Row<'_>,
    senders: &HashMap<i64, String>,
    self_wxid: &str,
    chat: &str,
    shard: &str,
) -> Result<MessageDetail> {
    let type_code: i64 = r.get(2)?;
    let kind = type_name(type_code);
    let sender_id: i64 = r.get::<_, Option<i64>>(4)?.unwrap_or(0);
    let sender = senders.get(&sender_id).cloned().unwrap_or_default();
    let content = strip_sender_prefix(friendly_content(r.get_ref(6)?, &kind), &sender);
    let source_raw = value_bytes(r.get_ref(10)?);
    let source_info = decode::decode_message_source(source_raw).unwrap_or_default();
    let xml_meta = if content.trim_start().starts_with('<') {
        decode::decode_message_xml(content.as_bytes()).ok()
    } else {
        None
    };
    let (sub_kind, group_invite) =
        decode::classify_group_invite(type_code, &content, xml_meta.as_ref());
    Ok(MessageDetail {
        chat: chat.to_string(),
        server_id: r.get::<_, Option<i64>>(1)?.unwrap_or(0),
        local_id: r.get(0)?,
        kind,
        sub_kind,
        type_code,
        sender_id,
        from_self: !sender.is_empty() && sender == self_wxid,
        sender,
        create_time: r.get::<_, Option<i64>>(5)?.unwrap_or(0),
        sort_seq: r.get::<_, Option<i64>>(3)?.unwrap_or(0),
        status: r.get::<_, Option<i64>>(7)?.unwrap_or(0),
        upload_status: r.get::<_, Option<i64>>(8)?.unwrap_or(0),
        download_status: r.get::<_, Option<i64>>(9)?.unwrap_or(0),
        content,
        source_info,
        xml_meta,
        group_invite,
        shard: shard.to_string(),
    })
}

/// 跨分片读消息：表名 = `Msg_<md5(username)>`（最近 N 条，降序）。
pub fn messages(ctx: &Ctx, chat: &str, limit: usize) -> Result<Vec<Message>> {
    let mut out: Vec<Message> = Vec::new();
    for rel in ctx.message_shard_rels() {
        let Ok(conn) = ctx.open(&rel) else {
            continue;
        };
        let senders = name2id_map(&conn).unwrap_or_default();
        let mut part = messages_from_shard_conn(&conn, &senders, chat, &rel, limit)?;
        out.append(&mut part);
    }
    out.sort_by(|a, b| b.sort_seq.cmp(&a.sort_seq));
    out.truncate(limit);
    Ok(out)
}

/// 使用已缓存的 shard 连接与 `Name2Id` 映射读取单分片最近 N 条基础消息。
pub fn messages_from_shard_conn(
    conn: &Connection,
    senders: &HashMap<i64, String>,
    chat: &str,
    rel: &str,
    limit: usize,
) -> Result<Vec<Message>> {
    let table = msg_table_name(chat);
    if !table_exists(conn, &table)? {
        return Ok(Vec::new());
    }
    let sql = format!(
        "SELECT local_id, server_id, local_type, sort_seq, real_sender_id, create_time, \
         message_content FROM \"{table}\" ORDER BY sort_seq DESC LIMIT ?1"
    );
    let mut stmt = conn.prepare_cached(&sql)?;
    let mut rows = stmt.query([limit as i64])?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        out.push(build_message(&r, senders, chat, rel)?);
    }
    Ok(out)
}

/// 增量读基础消息：`sort_seq > after_seq`，按 `sort_seq` 升序；`since`/`until` 下推至 SQL `WHERE`，
/// 若提供 `kinds` 则流式过滤至 `limit` 条再停止，避免 `LIMIT` 先行截断导致漏匹配。
#[allow(clippy::too_many_arguments)]
pub fn messages_after(
    ctx: &Ctx,
    chat: &str,
    shards: &[String],
    after_seq: i64,
    limit: usize,
    kinds: Option<&HashSet<String>>,
    since: Option<i64>,
    until: Option<i64>,
) -> Result<Vec<Message>> {
    let table = msg_table_name(chat);
    let mut out: Vec<Message> = Vec::new();
    for rel in shards {
        let Ok(conn) = ctx.open(rel) else {
            continue;
        };
        let mut part = query_msgs_conn(
            &conn,
            chat,
            rel,
            &table,
            "sort_seq > ?1",
            &[after_seq],
            limit,
            kinds,
            since,
            until,
        )?;
        out.append(&mut part);
    }
    out.sort_by(|a, b| (a.sort_seq, a.local_id).cmp(&(b.sort_seq, b.local_id)));
    out.truncate(limit);
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn query_msgs_conn(
    conn: &Connection,
    chat: &str,
    rel: &str,
    table: &str,
    base_where: &str,
    base_params: &[i64],
    limit: usize,
    kinds: Option<&HashSet<String>>,
    since: Option<i64>,
    until: Option<i64>,
) -> Result<Vec<Message>> {
    if !table_exists(conn, table)? {
        return Ok(Vec::new());
    }
    let senders = name2id_map(conn).unwrap_or_default();
    let mut sw = SqlWhere::new(base_where, base_params);
    sw.push_since(since);
    sw.push_until(until);
    let sql_limit = if kinds.is_some() { None } else { Some(limit) };
    let (limit_clause, params) = sw.finish(sql_limit);
    let sql = format!(
        "SELECT local_id, server_id, local_type, sort_seq, real_sender_id, create_time, \
         message_content FROM \"{table}\" WHERE {} ORDER BY sort_seq ASC, local_id ASC{limit_clause}",
        sw.sql_where()
    );
    let mut stmt = conn.prepare_cached(&sql)?;
    let bound = bind_params(&params);
    let mut rows = stmt.query(bound.as_slice())?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        let m = build_message(&r, &senders, chat, rel)?;
        if kinds.is_some_and(|k| !matches_kind_filter(k, &m.kind, m.sub_kind.as_deref())) {
            continue;
        }
        out.push(m);
        if out.len() >= limit {
            break;
        }
    }
    Ok(out)
}

/// 跨分片查询消息增强结构（降序）。
pub fn message_details(ctx: &Ctx, chat: &str, limit: usize) -> Result<Vec<MessageDetail>> {
    let mut out: Vec<MessageDetail> = Vec::new();
    for rel in ctx.message_shard_rels() {
        let Ok(conn) = ctx.open(&rel) else {
            continue;
        };
        let senders = name2id_map(&conn).unwrap_or_default();
        let mut part =
            message_details_from_shard_conn(&conn, &senders, &ctx.wxid, chat, &rel, limit)?;
        out.append(&mut part);
    }
    out.sort_by(|a, b| b.sort_seq.cmp(&a.sort_seq));
    out.truncate(limit);
    Ok(out)
}

/// 使用已缓存的 shard 连接与 `Name2Id` 映射读取单分片最近 N 条结构化消息。
pub fn message_details_from_shard_conn(
    conn: &Connection,
    senders: &HashMap<i64, String>,
    self_wxid: &str,
    chat: &str,
    rel: &str,
    limit: usize,
) -> Result<Vec<MessageDetail>> {
    let table = msg_table_name(chat);
    if !table_exists(conn, &table)? {
        return Ok(Vec::new());
    }
    let sql = format!(
        "SELECT local_id, server_id, local_type, sort_seq, real_sender_id, create_time, \
         message_content, status, upload_status, download_status, source \
         FROM \"{table}\" ORDER BY sort_seq DESC LIMIT ?1"
    );
    let mut stmt = conn.prepare_cached(&sql)?;
    let mut rows = stmt.query([limit as i64])?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        out.push(build_message_detail(&r, senders, self_wxid, chat, rel)?);
    }
    Ok(out)
}

/// 使用已有 `senders` 映射和可下推条件查询单分片增量子集。
#[allow(clippy::too_many_arguments)]
pub fn message_details_range_conn(
    conn: &Connection,
    senders: &HashMap<i64, String>,
    self_wxid: &str,
    chat: &str,
    rel: &str,
    after_seq: i64,
    limit: usize,
    kinds: Option<&HashSet<String>>,
    since: Option<i64>,
    until: Option<i64>,
) -> Result<Vec<MessageDetail>> {
    let table = msg_table_name(chat);
    query_msg_details_with_senders(
        conn,
        senders,
        self_wxid,
        chat,
        rel,
        &table,
        "sort_seq > ?1",
        after_seq,
        None,
        limit,
        kinds,
        since,
        until,
    )
}

/// 跨分片读取某张 `Msg_<md5>` 表中满足条件的明细记录；
/// `since` / `until` 下推至 SQL `WHERE`，有 `kinds` 过滤时不在 SQL 层过早 `LIMIT`。
#[allow(clippy::too_many_arguments)]
pub(crate) fn query_msg_details_conn(
    conn: &Connection,
    self_wxid: &str,
    chat: &str,
    rel: &str,
    table: &str,
    where_clause: &str,
    seq_param: i64,
    local_id_param: Option<i64>,
    limit: usize,
    kinds: Option<&HashSet<String>>,
    since: Option<i64>,
    until: Option<i64>,
) -> Result<Vec<MessageDetail>> {
    if !table_exists(conn, table)? {
        return Ok(Vec::new());
    }
    let senders = name2id_map(conn).unwrap_or_default();
    query_msg_details_with_senders(
        conn,
        &senders,
        self_wxid,
        chat,
        rel,
        table,
        where_clause,
        seq_param,
        local_id_param,
        limit,
        kinds,
        since,
        until,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn query_msg_details_with_senders(
    conn: &Connection,
    senders: &HashMap<i64, String>,
    self_wxid: &str,
    chat: &str,
    rel: &str,
    table: &str,
    where_clause: &str,
    seq_param: i64,
    local_id_param: Option<i64>,
    limit: usize,
    kinds: Option<&HashSet<String>>,
    since: Option<i64>,
    until: Option<i64>,
) -> Result<Vec<MessageDetail>> {
    if !table_exists(conn, table)? {
        return Ok(Vec::new());
    }
    let mut base_params = vec![seq_param];
    if let Some(lid) = local_id_param {
        base_params.push(lid);
    }
    let mut sw = SqlWhere::new(where_clause, &base_params);
    sw.push_since(since);
    sw.push_until(until);
    let sql_limit = if kinds.is_some() { None } else { Some(limit) };
    let (limit_clause, params) = sw.finish(sql_limit);

    let sql = format!(
        "SELECT local_id, server_id, local_type, sort_seq, real_sender_id, create_time, \
         message_content, status, upload_status, download_status, source \
         FROM \"{table}\" WHERE {} ORDER BY sort_seq ASC, local_id ASC{limit_clause}",
        sw.sql_where()
    );
    let mut stmt = conn.prepare_cached(&sql)?;
    let bound = bind_params(&params);
    let mut rows = stmt.query(bound.as_slice())?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        let m = build_message_detail(&r, senders, self_wxid, chat, rel)?;
        if kinds.is_some_and(|k| !matches_kind_filter(k, &m.kind, m.sub_kind.as_deref())) {
            continue;
        }
        out.push(m);
        if out.len() >= limit {
            break;
        }
    }
    Ok(out)
}

/// 增量查询消息增强结构（`sort_seq > after_seq`，升序）。
#[allow(clippy::too_many_arguments)]
pub fn message_details_after(
    ctx: &Ctx,
    chat: &str,
    shards: &[String],
    after_seq: i64,
    limit: usize,
    kinds: Option<&HashSet<String>>,
    since: Option<i64>,
    until: Option<i64>,
) -> Result<Vec<MessageDetail>> {
    let table = msg_table_name(chat);
    let mut out: Vec<MessageDetail> = Vec::new();
    for rel in shards {
        let Ok(conn) = ctx.open(rel) else {
            continue;
        };
        let mut part = query_msg_details_conn(
            &conn,
            &ctx.wxid,
            chat,
            rel,
            &table,
            "sort_seq > ?1",
            after_seq,
            None,
            limit,
            kinds,
            since,
            until,
        )?;
        out.append(&mut part);
    }
    out.sort_by(|a, b| (a.sort_seq, a.local_id).cmp(&(b.sort_seq, b.local_id)));
    out.truncate(limit);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn setup_shard_db() -> (Connection, String) {
        let conn = Connection::open_in_memory().unwrap();
        let tbl = msg_table_name("wxid_alice");
        conn.execute_batch(&format!(
            "CREATE TABLE Name2Id (user_name TEXT);
             INSERT INTO Name2Id VALUES ('wxid_me'), ('wxid_alice');
             CREATE TABLE \"{tbl}\" (
                local_id INT, server_id INT, local_type INT, sort_seq INT,
                real_sender_id INT, create_time INT, message_content TEXT,
                status INT, upload_status INT, download_status INT, source BLOB
             );"
        ))
        .unwrap();
        // Insert 10 earlier text messages, then 2 images inside a later window.
        for i in 1..=10 {
            conn.execute(
                &format!("INSERT INTO \"{tbl}\" VALUES (?1, ?2, 1, ?3, 2, ?4, ?5, 2, 0, 0, X'')"),
                rusqlite::params![i, 100 + i, i * 1000, 1000 + i, format!("text_{i}")],
            )
            .unwrap();
        }
        conn.execute(
            &format!("INSERT INTO \"{tbl}\" VALUES (11, 111, 3, 11000, 2, 2000, '<img/>', 2, 0, 0, X'')"),
            [],
        )
        .unwrap();
        conn.execute(
            &format!("INSERT INTO \"{tbl}\" VALUES (12, 112, 3, 12000, 2, 2050, '<img/>', 2, 0, 0, X'')"),
            [],
        )
        .unwrap();
        (conn, tbl)
    }

    #[test]
    fn since_until_pushdown_and_kinds_do_not_truncate_early() {
        let (conn, tbl) = setup_shard_db();
        // Even with limit=1 and since=2000, SQL pushdown must skip rows 1..10 rather than truncating at row 1.
        let by_time = query_msg_details_conn(
            &conn,
            "wxid_me",
            "wxid_alice",
            "message/message_0.db",
            &tbl,
            "sort_seq > ?1",
            0,
            None,
            2,
            None,
            Some(2000),
            Some(2050),
        )
        .unwrap();
        assert_eq!(by_time.len(), 2);
        assert_eq!(by_time[0].local_id, 11);
        assert_eq!(by_time[1].local_id, 12);

        // With kinds={"图片"} and tight limit=2, scanning after sort_seq=0 must still find rows 11 and 12.
        let kinds = HashSet::from(["图片".to_string()]);
        let by_kind = query_msg_details_conn(
            &conn,
            "wxid_me",
            "wxid_alice",
            "message/message_0.db",
            &tbl,
            "sort_seq > ?1",
            0,
            None,
            2,
            Some(&kinds),
            None,
            None,
        )
        .unwrap();
        assert_eq!(by_kind.len(), 2);
        assert_eq!(by_kind[0].local_id, 11);
        assert_eq!(by_kind[1].local_id, 12);

        let basic_kind = query_msgs_conn(
            &conn,
            "wxid_alice",
            "message/message_0.db",
            &tbl,
            "sort_seq > ?1",
            &[0],
            2,
            Some(&kinds),
            Some(2000),
            None,
        )
        .unwrap();
        assert_eq!(basic_kind.len(), 2);
    }
}
