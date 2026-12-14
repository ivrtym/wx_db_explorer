//! 会话与未读总览查询。

use super::message::message_details;
use super::Ctx;
use anyhow::Result;
use rusqlite::Connection;
use wx_db_types::{Session, SessionDetail, UiUnreadSessionBucket};

pub fn sessions(ctx: &Ctx, limit: usize) -> Result<Vec<Session>> {
    let conn = ctx.open("session/session.db")?;
    sessions_conn(&conn, limit)
}

pub fn sessions_conn(conn: &Connection, limit: usize) -> Result<Vec<Session>> {
    let mut stmt = conn.prepare_cached(
        "SELECT username, unread_count, summary, last_timestamp, \
         COALESCE(last_sender_display_name, last_msg_sender, '') \
         FROM SessionTable WHERE is_hidden=0 ORDER BY sort_timestamp DESC LIMIT ?1",
    )?;
    let mut rows = stmt.query([limit as i64])?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        out.push(Session {
            username: r.get(0)?,
            ui_unread: r.get::<_, Option<i64>>(1)?.unwrap_or(0),
            summary: r.get::<_, Option<String>>(2)?.unwrap_or_default(),
            last_time: r.get::<_, Option<i64>>(3)?.unwrap_or(0),
            last_sender: r.get::<_, Option<String>>(4)?.unwrap_or_default(),
        });
    }
    Ok(out)
}

/// 读取 `SessionTable` 完整详情（支持可选包含隐藏会话 `include_hidden`）。
pub fn session_details(ctx: &Ctx, limit: usize, include_hidden: bool) -> Result<Vec<SessionDetail>> {
    let conn = ctx.open("session/session.db")?;
    session_details_conn(&conn, limit, include_hidden)
}

pub fn session_details_conn(
    conn: &Connection,
    limit: usize,
    include_hidden: bool,
) -> Result<Vec<SessionDetail>> {
    let where_clause = if include_hidden {
        ""
    } else {
        "WHERE COALESCE(is_hidden, 0) = 0 "
    };
    let sql = format!(
        "SELECT username, COALESCE(type, 0), COALESCE(unread_count, 0), \
         COALESCE(unread_first_msg_srv_id, 0), COALESCE(unread_first_pat_msg_local_id, 0), \
         COALESCE(unread_first_pat_msg_sort_seq, 0), COALESCE(is_hidden, 0), \
         COALESCE(summary, ''), COALESCE(draft, ''), COALESCE(status, 0), \
         COALESCE(last_timestamp, 0), COALESCE(sort_timestamp, 0), \
         COALESCE(last_clear_unread_timestamp, 0), COALESCE(last_msg_locald_id, 0), \
         COALESCE(last_msg_type, 0), COALESCE(last_msg_sub_type, 0), \
         COALESCE(last_msg_sender, ''), COALESCE(last_sender_display_name, ''), \
         COALESCE(last_msg_ext_type, 0) \
         FROM SessionTable {where_clause}ORDER BY sort_timestamp DESC LIMIT ?1"
    );
    let mut stmt = conn.prepare_cached(&sql)?;
    let mut rows = stmt.query([limit as i64])?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        out.push(SessionDetail {
            username: r.get(0)?,
            session_type: r.get(1)?,
            ui_unread: r.get(2)?,
            ui_unread_first_msg_srv_id: r.get(3)?,
            ui_unread_first_pat_msg_local_id: r.get(4)?,
            ui_unread_first_pat_msg_sort_seq: r.get(5)?,
            is_hidden: r.get::<_, i64>(6)? != 0,
            summary: r.get(7)?,
            draft: r.get(8)?,
            status: r.get(9)?,
            last_time: r.get(10)?,
            sort_timestamp: r.get(11)?,
            last_clear_ui_unread_timestamp: r.get(12)?,
            last_msg_local_id: r.get(13)?,
            last_msg_type: r.get(14)?,
            last_msg_sub_type: r.get(15)?,
            last_sender: r.get(16)?,
            last_sender_display_name: r.get(17)?,
            last_msg_ext_type: r.get(18)?,
        });
    }
    Ok(out)
}

/// 拉取所有客户端 UI 红点 `ui_unread > 0` 会话，并按 `ui_unread_first_msg_srv_id` / `ui_unread` 切分展示。
/// 注意：仅为微信客户端 UI 未读红点视角，勿用于上游业务增量消费判断。
pub fn ui_unread_overview(
    ctx: &Ctx,
    session_limit: usize,
    per_chat_limit: usize,
) -> Result<Vec<UiUnreadSessionBucket>> {
    let sessions = session_details(ctx, session_limit.max(100), false)?;
    let mut out = Vec::new();
    for s in sessions {
        if s.ui_unread <= 0 {
            continue;
        }
        let fetch = (s.ui_unread as usize).clamp(1, per_chat_limit.max(1));
        let mut msgs = message_details(ctx, &s.username, fetch.max(50))?;
        if s.ui_unread_first_msg_srv_id > 0 {
            msgs.retain(|m| m.server_id >= s.ui_unread_first_msg_srv_id && !m.from_self);
        } else {
            msgs.retain(|m| !m.from_self);
            msgs.truncate(fetch);
        }
        msgs.sort_by(|a, b| a.sort_seq.cmp(&b.sort_seq));
        out.push(UiUnreadSessionBucket {
            session: s,
            messages: msgs,
        });
    }
    Ok(out)
}
