//! 收藏条目 (`favorite/favorite.db`) 查询。

use super::shard::table_exists;
use super::{value_bytes, Ctx};
use crate::decode;
use anyhow::Result;
use std::collections::HashMap;
use wx_db_types::FavoriteItem;

pub fn fav_type_name(type_code: i64) -> &'static str {
    match type_code {
        1 => "文本",
        2 => "图片",
        3 => "语音",
        4 => "视频",
        5 => "链接/文章",
        6 => "位置",
        8 => "文件",
        14 => "聊天记录",
        18 => "笔记",
        19 => "小程序",
        20 => "音乐",
        21 => "视频号",
        _ => "其他收藏",
    }
}

pub fn fav_sub_kind(type_code: i64) -> &'static str {
    match type_code {
        19 => "mini_program",
        5 => "link",
        8 => "file",
        2 => "image",
        4 => "video",
        1 => "text",
        14 => "record",
        18 => "note",
        21 => "finder",
        _ => "other",
    }
}

/// 查询 `favorite/favorite.db` 中的收藏条目，支持按类型与关键字（标题/描述/标签/appid/username/pagepath/fav_id）筛选。
pub fn favorites(
    ctx: &Ctx,
    kind_filter: Option<&str>,
    search: Option<&str>,
    limit: usize,
) -> Result<Vec<FavoriteItem>> {
    let conn = ctx.open("favorite/favorite.db")?;
    favorites_conn(&conn, kind_filter, search, limit)
}

pub fn favorites_conn(
    conn: &rusqlite::Connection,
    kind_filter: Option<&str>,
    search: Option<&str>,
    limit: usize,
) -> Result<Vec<FavoriteItem>> {
    if !table_exists(&conn, "fav_db_item")? {
        return Ok(Vec::new());
    }

    let mut tag_names: HashMap<i64, String> = HashMap::new();
    if table_exists(&conn, "fav_tag_db_item").unwrap_or(false) {
        if let Ok(mut stmt) = conn.prepare("SELECT local_id, COALESCE(name, '') FROM fav_tag_db_item") {
            if let Ok(mut rows) = stmt.query([]) {
                while let Ok(Some(r)) = rows.next() {
                    let tid: i64 = r.get(0)?;
                    let tname: String = r.get(1)?;
                    if !tname.is_empty() {
                        tag_names.insert(tid, tname);
                    }
                }
            }
        }
    }

    let mut item_tags: HashMap<i64, Vec<String>> = HashMap::new();
    if table_exists(&conn, "fav_bind_tag_db_item").unwrap_or(false) {
        if let Ok(mut stmt) = conn.prepare(
            "SELECT fav_local_id, tag_local_id FROM fav_bind_tag_db_item WHERE COALESCE(op_code, 1) != 0",
        ) {
            if let Ok(mut rows) = stmt.query([]) {
                while let Ok(Some(r)) = rows.next() {
                    let fid: i64 = r.get(0)?;
                    let tid: i64 = r.get(1)?;
                    if let Some(name) = tag_names.get(&tid) {
                        let entry = item_tags.entry(fid).or_default();
                        if !entry.contains(name) {
                            entry.push(name.clone());
                        }
                    }
                }
            }
        }
    }

    let kind_norm = kind_filter
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "all")
        .map(|s| s.to_ascii_lowercase());
    let needle = search
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_lowercase());
    let fetch_cap = limit.clamp(1, 500);

    let mut stmt = conn.prepare(
        "SELECT local_id, COALESCE(server_id, 0), COALESCE(type, 0), COALESCE(flag, 0), \
         COALESCE(update_time, 0), COALESCE(source_id, ''), COALESCE(fromusr, ''), content \
         FROM fav_db_item \
         WHERE COALESCE(type, 0) > 0 AND COALESCE(flag, 0) = 0 \
         ORDER BY COALESCE(update_time, 0) DESC, local_id DESC",
    )?;
    let mut rows = stmt.query([])?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        let local_id: i64 = r.get(0)?;
        let server_id: i64 = r.get(1)?;
        let type_code: i64 = r.get(2)?;
        let _flag: i64 = r.get(3)?;
        let update_time: i64 = r.get(4)?;
        let source_id: String = r.get(5)?;
        let from_usr: String = r.get(6)?;
        let raw = value_bytes(r.get_ref(7)?);
        let parsed = decode::decode_favorite_xml(raw).unwrap_or_default();

        let kind = fav_type_name(type_code).to_string();
        let sub_kind = fav_sub_kind(type_code).to_string();
        if let Some(ref kf) = kind_norm {
            let hit = sub_kind.eq_ignore_ascii_case(kf)
                || kind.eq_ignore_ascii_case(kf)
                || type_code.to_string() == *kf
                || (kf == "weapp" && sub_kind == "mini_program");
            if !hit {
                continue;
            }
        }

        let mut tags = item_tags.remove(&local_id).unwrap_or_default();
        for xt in parsed.tags {
            if !tags.contains(&xt) {
                tags.push(xt);
            }
        }

        let source_username = if !parsed.source_username.is_empty() {
            parsed.source_username
        } else {
            from_usr
        };
        let eff_source_id = if !source_id.is_empty() {
            source_id
        } else {
            parsed.source_id
        };

        if let Some(ref q) = needle {
            let we = parsed.weapp.as_ref();
            let hit = local_id.to_string() == *q
                || server_id.to_string() == *q
                || parsed.title.to_ascii_lowercase().contains(q)
                || parsed.description.to_ascii_lowercase().contains(q)
                || parsed.url.to_ascii_lowercase().contains(q)
                || tags.iter().any(|t| t.to_ascii_lowercase().contains(q))
                || we.is_some_and(|w| {
                    w.appid.to_ascii_lowercase().contains(q)
                        || w.username.to_ascii_lowercase().contains(q)
                        || w.sourcedisplayname.to_ascii_lowercase().contains(q)
                        || w.pagepath.to_ascii_lowercase().contains(q)
                });
            if !hit {
                continue;
            }
        }

        out.push(FavoriteItem {
            local_id,
            server_id,
            type_code,
            kind,
            sub_kind,
            update_time,
            title: parsed.title,
            description: parsed.description,
            url: parsed.url,
            source_id: eff_source_id,
            source_username,
            tags,
            weapp: parsed.weapp,
        });
        if out.len() >= fetch_cap {
            break;
        }
    }
    Ok(out)
}
