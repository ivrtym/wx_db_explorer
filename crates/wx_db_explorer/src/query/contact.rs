//! 联系人、群聊、群成员、标签查询。

use super::relation::{compute_base_relation_status, is_friend_record};
use super::Ctx;
use crate::decode;
use anyhow::Result;
use rusqlite::{Connection, OptionalExtension};
use std::collections::HashMap;
use wx_db_types::{Contact, ContactDetail, Group, GroupDetail, GroupMember, GroupMemberDetail, Label};

/// 读取当前账号在 `contact` 表中的自身档案 `(nick_name, alias, small_head_url)`。
pub fn self_profile_conn(conn: &Connection, self_wxid: &str) -> (String, String, String) {
    let row: Option<(Option<String>, Option<String>, Option<String>)> = conn
        .prepare_cached(
            "SELECT nick_name, alias, small_head_url FROM contact WHERE username=?1 LIMIT 1",
        )
        .ok()
        .and_then(|mut st| {
            st.query_row([self_wxid], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .optional()
                .ok()
                .flatten()
        });
    match row {
        Some((nick, alias, head)) => (
            nick.unwrap_or_default(),
            alias.unwrap_or_default(),
            head.unwrap_or_default(),
        ),
        None => (String::new(), String::new(), String::new()),
    }
}

pub fn contacts(ctx: &Ctx, search: Option<&str>, limit: usize) -> Result<Vec<Contact>> {
    let conn = ctx.open("contact/contact.db")?;
    contacts_conn(&conn, search, limit)
}

pub fn contacts_conn(conn: &Connection, search: Option<&str>, limit: usize) -> Result<Vec<Contact>> {
    let raw = search.unwrap_or("").trim();
    let mut out = Vec::new();
    if raw.is_empty() {
        let mut stmt = conn.prepare_cached(
            "SELECT username, COALESCE(alias, ''), COALESCE(nick_name, ''), \
             COALESCE(remark, ''), COALESCE(small_head_url, '') FROM contact LIMIT ?1",
        )?;
        let mut rows = stmt.query([limit as i64])?;
        while let Some(r) = rows.next()? {
            out.push(Contact {
                username: r.get(0)?,
                alias: r.get(1)?,
                nick_name: r.get(2)?,
                remark: r.get(3)?,
                small_head_url: r.get(4)?,
            });
        }
    } else {
        let kw = format!("%{raw}%");
        let mut stmt = conn.prepare_cached(
            "SELECT username, COALESCE(alias, ''), COALESCE(nick_name, ''), \
             COALESCE(remark, ''), COALESCE(small_head_url, '') FROM contact \
             WHERE nick_name LIKE ?1 OR remark LIKE ?1 OR username LIKE ?1 OR alias LIKE ?1 \
             LIMIT ?2",
        )?;
        let mut rows = stmt.query(rusqlite::params![kw, limit as i64])?;
        while let Some(r) = rows.next()? {
            out.push(Contact {
                username: r.get(0)?,
                alias: r.get(1)?,
                nick_name: r.get(2)?,
                remark: r.get(3)?,
                small_head_url: r.get(4)?,
            });
        }
    }
    Ok(out)
}

pub fn contact_details(ctx: &Ctx, search: Option<&str>, limit: usize) -> Result<Vec<ContactDetail>> {
    let conn = ctx.open("contact/contact.db")?;
    contact_details_conn(&conn, &ctx.wxid, search, limit)
}

pub fn contact_details_conn(
    conn: &Connection,
    self_wxid: &str,
    search: Option<&str>,
    limit: usize,
) -> Result<Vec<ContactDetail>> {
    let pat = match search {
        Some(s) if !s.is_empty() => format!("%{s}%"),
        _ => "%".to_string(),
    };
    let mut stmt = conn.prepare(
        "SELECT id, username, local_type, COALESCE(alias, ''), COALESCE(encrypt_username, ''), \
         flag, delete_flag, verify_flag, COALESCE(remark, ''), COALESCE(nick_name, ''), \
         COALESCE(pin_yin_initial, ''), COALESCE(quan_pin, ''), COALESCE(big_head_url, ''), \
         COALESCE(small_head_url, ''), COALESCE(head_img_md5, ''), COALESCE(description, ''), \
         COALESCE(extra_buffer, X'') \
         FROM contact \
         WHERE nick_name LIKE ?1 OR remark LIKE ?1 OR username LIKE ?1 OR alias LIKE ?1 \
         LIMIT ?2",
    )?;
    let mut rows = stmt.query(rusqlite::params![pat, limit as i64])?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        let username: String = r.get(1)?;
        let local_type: i64 = r.get(2)?;
        let flag: i64 = r.get(5)?;
        let verify_flag: i64 = r.get(7)?;
        let raw_extra: Vec<u8> = r.get(16)?;
        let extra = decode::decode_contact_extra(&raw_extra).unwrap_or_default();
        let is_friend = is_friend_record(self_wxid, &username, local_type, flag, verify_flag);
        let relation_status =
            compute_base_relation_status(self_wxid, &username, local_type, flag, verify_flag)
                .to_string();
        out.push(ContactDetail {
            id: r.get(0)?,
            username,
            local_type,
            is_friend,
            relation_status,
            relation_hint: String::new(),
            relation_updated_at: 0,
            alias: r.get(3)?,
            encrypt_username: r.get(4)?,
            flag,
            delete_flag: r.get(6)?,
            verify_flag,
            remark: r.get(8)?,
            nick_name: r.get(9)?,
            pin_yin_initial: r.get(10)?,
            quan_pin: r.get(11)?,
            big_head_url: r.get(12)?,
            small_head_url: r.get(13)?,
            head_img_md5: r.get(14)?,
            description: r.get(15)?,
            extra,
        });
    }
    Ok(out)
}

pub fn groups(ctx: &Ctx) -> Result<Vec<Group>> {
    let conn = ctx.open("contact/contact.db")?;
    groups_conn(&conn)
}

pub fn groups_conn(conn: &Connection) -> Result<Vec<Group>> {
    let mut stmt = conn.prepare(
        "SELECT r.username, COALESCE(c.nick_name, r.username) AS name, r.owner, \
         (SELECT COUNT(*) FROM chatroom_member m WHERE m.room_id = r.id) AS cnt \
         FROM chat_room r LEFT JOIN contact c ON c.username = r.username ORDER BY cnt DESC",
    )?;
    let mut rows = stmt.query([])?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        out.push(Group {
            username: r.get(0)?,
            name: r.get(1)?,
            owner: r.get::<_, Option<String>>(2)?.unwrap_or_default(),
            member_count: r.get::<_, Option<i64>>(3)?.unwrap_or(0),
        });
    }
    Ok(out)
}

/// 查询单个群聊完整详情（含群公告与 `ext_buffer` 群昵称列表）。
pub fn group_detail(ctx: &Ctx, group: &str) -> Result<Option<GroupDetail>> {
    let conn = ctx.open("contact/contact.db")?;
    group_detail_conn(&conn, group)
}

pub fn group_detail_conn(conn: &Connection, group: &str) -> Result<Option<GroupDetail>> {
    let mut stmt = conn.prepare(
        "SELECT r.username, COALESCE(c.nick_name, r.username), COALESCE(r.owner, ''), \
         (SELECT COUNT(*) FROM chatroom_member m WHERE m.room_id = r.id), \
         COALESCE(r.ext_buffer, X''), \
         COALESCE(d.announcement_, ''), COALESCE(d.announcement_editor_, ''), \
         COALESCE(d.announcement_publish_time_, 0), COALESCE(d.chat_room_status_, 0) \
         FROM chat_room r \
         LEFT JOIN contact c ON c.username = r.username \
         LEFT JOIN chat_room_info_detail d ON d.room_id_ = r.id \
         WHERE r.username = ?1 LIMIT 1",
    )?;
    let row = stmt
        .query_row([group], |r| {
            let ext_raw: Vec<u8> = r.get(4)?;
            let ext = decode::decode_chatroom_ext(&ext_raw).unwrap_or_default();
            Ok(GroupDetail {
                username: r.get(0)?,
                name: r.get(1)?,
                owner: r.get(2)?,
                member_count: r.get(3)?,
                announcement: r.get(5)?,
                announcement_editor: r.get(6)?,
                announcement_publish_time: r.get(7)?,
                chat_room_status: r.get(8)?,
                ext,
            })
        })
        .optional()?;
    Ok(row)
}

pub fn group_members(ctx: &Ctx, group: &str) -> Result<Vec<GroupMember>> {
    let conn = ctx.open("contact/contact.db")?;
    group_members_conn(&conn, group)
}

pub fn group_members_conn(conn: &Connection, group: &str) -> Result<Vec<GroupMember>> {
    let mut stmt = conn.prepare(
        "SELECT c.username, COALESCE(c.alias, ''), c.nick_name, c.remark, (c.username = r.owner) \
         FROM chat_room r \
         JOIN chatroom_member m ON m.room_id = r.id \
         JOIN contact c ON c.id = m.member_id \
         WHERE r.username = ?1 ORDER BY c.username",
    )?;
    let mut rows = stmt.query([group])?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        out.push(GroupMember {
            username: r.get(0)?,
            alias: r.get::<_, Option<String>>(1)?.unwrap_or_default(),
            nick_name: r.get::<_, Option<String>>(2)?.unwrap_or_default(),
            remark: r.get::<_, Option<String>>(3)?.unwrap_or_default(),
            is_owner: r.get::<_, i64>(4)? != 0,
        });
    }
    Ok(out)
}

/// 查询群成员详细列表（含 `local_type`/`flag`、头像及从 `chat_room.ext_buffer` 解码出的群昵称）。
pub fn group_members_detailed(ctx: &Ctx, group: &str) -> Result<Vec<GroupMemberDetail>> {
    let conn = ctx.open("contact/contact.db")?;
    group_members_detailed_conn(&conn, &ctx.wxid, group)
}

pub fn group_members_detailed_conn(
    conn: &Connection,
    self_wxid: &str,
    group: &str,
) -> Result<Vec<GroupMemberDetail>> {
    let ext_raw: Vec<u8> = conn
        .query_row(
            "SELECT COALESCE(ext_buffer, X'') FROM chat_room WHERE username = ?1 LIMIT 1",
            [group],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or_default();
    let display_map: HashMap<String, String> = decode::decode_chatroom_ext(&ext_raw)
        .unwrap_or_default()
        .members
        .into_iter()
        .map(|m| (m.username, m.display_name))
        .collect();

    let mut stmt = conn.prepare(
        "SELECT c.username, c.local_type, c.flag, c.verify_flag, COALESCE(c.alias, ''), \
         COALESCE(c.nick_name, ''), COALESCE(c.remark, ''), COALESCE(c.big_head_url, ''), \
         COALESCE(c.small_head_url, ''), (c.username = r.owner) \
         FROM chat_room r \
         JOIN chatroom_member m ON m.room_id = r.id \
         JOIN contact c ON c.id = m.member_id \
         WHERE r.username = ?1 ORDER BY c.username",
    )?;
    let mut rows = stmt.query([group])?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        let username: String = r.get(0)?;
        let local_type: i64 = r.get(1)?;
        let flag: i64 = r.get(2)?;
        let verify_flag: i64 = r.get(3)?;
        let is_friend = is_friend_record(self_wxid, &username, local_type, flag, verify_flag);
        let room_display_name = display_map.get(&username).cloned().unwrap_or_default();
        out.push(GroupMemberDetail {
            username,
            local_type,
            flag,
            is_friend,
            alias: r.get(4)?,
            nick_name: r.get(5)?,
            remark: r.get(6)?,
            room_display_name,
            big_head_url: r.get(7)?,
            small_head_url: r.get(8)?,
            is_owner: r.get::<_, i64>(9)? != 0,
        });
    }
    Ok(out)
}

pub fn labels(ctx: &Ctx) -> Result<Vec<Label>> {
    let conn = ctx.open("contact/contact.db")?;
    labels_conn(&conn)
}

pub fn labels_conn(conn: &Connection) -> Result<Vec<Label>> {
    let mut stmt = conn.prepare(
        "SELECT label_id_, label_name_, sort_order_ FROM contact_label ORDER BY sort_order_, label_id_",
    )?;
    let mut rows = stmt.query([])?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        out.push(Label {
            label_id: r.get(0)?,
            name: r.get::<_, Option<String>>(1)?.unwrap_or_default(),
            sort_order: r.get::<_, Option<i64>>(2)?.unwrap_or(0),
        });
    }
    Ok(out)
}
