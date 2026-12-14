//! 媒体行检索 + 一等公民内存导出 (`export_*_bytes`) + CLI 落盘包装。

use anyhow::{anyhow, Result};
use md5::Digest;
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};

use super::dat::{decrypt_dat, image_ext, mime_for_filename, mime_for_image_ext, TIER_ORDER};
use super::probe::{ascii_key, resolve_key_for};

#[derive(Debug, Clone)]
pub struct ExportedMedia {
    pub filename: String,
    pub mime: String,
    pub bytes: Vec<u8>,
    pub tier: Option<String>,
    pub path_hint: Option<PathBuf>,
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct MediaRow {
    pub local_id: i64,
    pub local_type: i64,
    pub server_id: i64,
    pub create_time: i64,
    pub content: String,
    pub packed_info: Vec<u8>,
}

/// 三档副本：`{tier: (path, size)}`。
pub fn image_files(
    account_dir: &Path,
    chat: &str,
    md5: &str,
) -> BTreeMap<&'static str, (PathBuf, u64)> {
    let chat_md5 = format!("{:x}", md5::Md5::digest(chat.as_bytes()));
    let base = account_dir.join("msg").join("attach").join(chat_md5);
    let want: [(&str, String); 3] = [
        ("original", format!("{md5}_h.dat")),
        ("mid", format!("{md5}.dat")),
        ("thumb", format!("{md5}_t.dat")),
    ];
    let mut out = BTreeMap::new();
    let mut stack = vec![base];
    while let Some(d) = stack.pop() {
        let Ok(rd) = fs::read_dir(&d) else { continue };
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
                continue;
            }
            let name = p.file_name().and_then(|s| s.to_str()).unwrap_or("");
            for (tier, target) in &want {
                if name == target && !out.contains_key(tier) {
                    let size = p.metadata().map(|m| m.len()).unwrap_or(0);
                    out.insert(*tier, (p.clone(), size));
                }
            }
        }
    }
    out
}

/// 从消息 XML 里取图片 md5。
pub fn extract_md5(content: &str) -> Option<String> {
    let idx = content.find("md5=\"")?;
    let rest = &content[idx + 5..];
    let end = rest.find('"')?;
    let md5 = &rest[..end];
    if md5.len() == 32 && md5.chars().all(|c| c.is_ascii_hexdigit()) {
        Some(md5.to_ascii_lowercase())
    } else {
        None
    }
}

/// 从 `packed_info` 里取 32 位十六进制 id（视频文件名）。
pub fn extract_hex32(bytes: &[u8]) -> Option<String> {
    if bytes.len() < 32 {
        return None;
    }
    for w in bytes.windows(32) {
        if w.iter().all(|b| b.is_ascii_hexdigit()) {
            return Some(String::from_utf8_lossy(w).to_string().to_ascii_lowercase());
        }
    }
    None
}

/// 按 (chat, local_id) 在消息分片里找回原始行（含 server_id / packed_info）。
pub fn find_media_row(
    store: &crate::store::Store,
    keys: &HashMap<String, [u8; 32]>,
    dbs: &[crate::paths::DbFile],
    chat: &str,
    local_id: i64,
) -> Option<MediaRow> {
    use rusqlite::OptionalExtension;
    let table = format!("Msg_{:x}", md5::Md5::digest(chat.as_bytes()));
    for db in dbs {
        let base = db.rel.rsplit('/').next().unwrap_or("");
        if !db.rel.starts_with("message/") || !base.starts_with("message_") {
            continue;
        }
        let Some(key) = keys.get(&db.rel) else {
            continue;
        };
        let Ok(path) = store.ensure(&db.path, &db.rel, key) else {
            continue;
        };
        let Ok(conn) = crate::store::open_ro(&path) else {
            continue;
        };
        let sql = format!(
            "SELECT local_id, local_type, server_id, create_time, message_content, packed_info_data \
             FROM \"{table}\" WHERE local_id=?1 LIMIT 1"
        );
        let row: Option<(i64, i64, i64, i64, rusqlite::types::Value, Vec<u8>)> = conn
            .query_row(&sql, [local_id], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get::<_, Option<i64>>(2)?.unwrap_or(0),
                    r.get::<_, Option<i64>>(3)?.unwrap_or(0),
                    r.get(4)?,
                    r.get::<_, Option<Vec<u8>>>(5)?.unwrap_or_default(),
                ))
            })
            .optional()
            .ok()?;
        if let Some((lid, lt, sid, ct, content, packed)) = row {
            let kind = crate::query::type_name(lt);
            let text = match content {
                rusqlite::types::Value::Blob(b) => {
                    crate::query::friendly_content(rusqlite::types::ValueRef::Blob(&b), &kind)
                }
                rusqlite::types::Value::Text(t) => crate::query::friendly_content(
                    rusqlite::types::ValueRef::Text(t.as_bytes()),
                    &kind,
                ),
                _ => String::new(),
            };
            return Some(MediaRow {
                local_id: lid,
                local_type: lt,
                server_id: sid,
                create_time: ct,
                content: text,
                packed_info: packed,
            });
        }
    }
    None
}

/// 内存解密图片消息的 `.dat`（支持指定档位或自动按 `original -> mid -> thumb` 优先级选择）。
pub fn export_image_bytes(
    account_dir: &Path,
    cfg_dwords: &[u32],
    wxid: &str,
    chat: &str,
    row: &MediaRow,
    tier_pref: Option<&str>,
) -> Result<ExportedMedia> {
    let md5 = extract_md5(&row.content).ok_or_else(|| anyhow!("图片消息缺少 md5"))?;
    let files = image_files(account_dir, chat, &md5);
    if files.is_empty() {
        return Err(anyhow!("未找到图片 .dat 文件 (md5={md5})"));
    }
    let chosen_tier = match tier_pref {
        Some(t) => files
            .get_key_value(t)
            .map(|(k, v)| (*k, v.0.clone()))
            .ok_or_else(|| anyhow!("指定档位 {t} 不存在"))?,
        None => TIER_ORDER
            .iter()
            .find_map(|t| files.get(*t).map(|(p, _)| (*t, p.clone())))
            .ok_or_else(|| anyhow!("未找到可用图片档位"))?,
    };
    let dat_path = chosen_tier.1;
    let raw = fs::read(&dat_path)?;
    let acct_name = account_dir.file_name().and_then(|s| s.to_str());
    let key = resolve_key_for(acct_name, cfg_dwords, wxid, &dat_path);
    let aes = key.as_ref().and_then(|k| ascii_key(&k.aes_key));
    let xor = key.as_ref().and_then(|k| k.xor_key);
    let bytes = decrypt_dat(&raw, aes.as_ref(), xor)?;
    let ext = image_ext(&bytes);
    let mime = mime_for_image_ext(ext).to_string();
    Ok(ExportedMedia {
        filename: format!("{}_{}_{}.{}", chat, row.local_id, chosen_tier.0, ext),
        mime,
        bytes,
        tier: Some(chosen_tier.0.to_string()),
        path_hint: Some(dat_path),
    })
}

/// 内存读取语音 (`media_*.db` `VoiceInfo.voice_data`)，零临时文件。
pub fn export_voice_bytes(
    store: &crate::store::Store,
    keys: &HashMap<String, [u8; 32]>,
    dbs: &[crate::paths::DbFile],
    chat: &str,
    row: &MediaRow,
) -> Result<ExportedMedia> {
    use rusqlite::OptionalExtension;
    if row.server_id == 0 {
        return Err(anyhow!("语音消息缺少 server_id"));
    }
    for db in dbs {
        let base = db.rel.rsplit('/').next().unwrap_or("");
        if !base.starts_with("media_") {
            continue;
        }
        let Some(key) = keys.get(&db.rel) else {
            continue;
        };
        let Ok(path) = store.ensure(&db.path, &db.rel, key) else {
            continue;
        };
        let Ok(conn) = crate::store::open_ro(&path) else {
            continue;
        };
        let chat_id: Option<i64> = conn
            .query_row(
                "SELECT rowid FROM Name2Id WHERE user_name=?1",
                [chat],
                |r| r.get(0),
            )
            .optional()
            .ok()
            .flatten();
        let Some(cid) = chat_id else { continue };
        let data: Option<Vec<u8>> = conn
            .query_row(
                "SELECT voice_data FROM VoiceInfo WHERE chat_name_id=?1 AND svr_id=?2 \
                 ORDER BY create_time DESC LIMIT 1",
                rusqlite::params![cid, row.server_id],
                |r| r.get(0),
            )
            .optional()
            .ok()
            .flatten();
        if let Some(bytes) = data.filter(|b| !b.is_empty()) {
            return Ok(ExportedMedia {
                filename: format!("{}_{}.silk", chat, row.local_id),
                mime: "audio/silk".to_string(),
                bytes,
                tier: None,
                path_hint: None,
            });
        }
    }
    Err(anyhow!("VoiceInfo 中未找到语音数据（可能未在客户端播放或未下载）"))
}

/// 语音导出到磁盘（薄封装）。
pub fn export_voice(
    store: &crate::store::Store,
    keys: &HashMap<String, [u8; 32]>,
    dbs: &[crate::paths::DbFile],
    chat: &str,
    row: &MediaRow,
    out_dir: &Path,
) -> Option<PathBuf> {
    let media = export_voice_bytes(store, keys, dbs, chat, row).ok()?;
    write_exported(out_dir, &media)
}

fn find_in_tree(root: &Path, pred: impl Fn(&str) -> bool) -> Option<PathBuf> {
    let mut stack = vec![root.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Ok(rd) = fs::read_dir(&d) else {
            continue;
        };
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
                continue;
            }
            let name = p.file_name().and_then(|s| s.to_str()).unwrap_or("");
            if pred(name) {
                return Some(p);
            }
        }
    }
    None
}

/// 内存读取视频（`msg/video/<id>.mp4`）。
pub fn export_video_bytes(
    account_dir: &Path,
    chat: &str,
    row: &MediaRow,
) -> Result<ExportedMedia> {
    let vid = extract_hex32(&row.packed_info).ok_or_else(|| anyhow!("packed_info 中缺少视频 id"))?;
    let target = format!("{vid}.mp4");
    let src = find_in_tree(&account_dir.join("msg").join("video"), |n| n == target)
        .ok_or_else(|| anyhow!("未找到本地视频 {target}（可能尚未下载）"))?;
    let bytes = fs::read(&src)?;
    Ok(ExportedMedia {
        filename: format!("{}_{}.mp4", chat, row.local_id),
        mime: "video/mp4".to_string(),
        bytes,
        tier: None,
        path_hint: Some(src),
    })
}

/// 视频导出到磁盘（薄封装）。
pub fn export_video(
    account_dir: &Path,
    chat: &str,
    row: &MediaRow,
    out_dir: &Path,
) -> Option<PathBuf> {
    let media = export_video_bytes(account_dir, chat, row).ok()?;
    write_exported(out_dir, &media)
}

/// 从文件消息 XML 里取 `<title>`（原名）与 `<totallen>`（长度）。
pub fn file_meta(content: &str) -> Option<(String, Option<u64>)> {
    fn tag<'a>(s: &'a str, name: &str) -> Option<&'a str> {
        let open = format!("<{name}>");
        let close = format!("</{name}>");
        let i = s.find(&open)? + open.len();
        let j = s[i..].find(&close)? + i;
        Some(&s[i..j])
    }
    let title = tag(content, "title")?.trim().to_string();
    if title.is_empty() {
        return None;
    }
    let size = tag(content, "totallen").and_then(|v| v.trim().parse::<u64>().ok());
    Some((title, size))
}

/// 内存读取文件（`msg/file/<YYYY-MM>/<原名>`）。
pub fn export_file_bytes(
    account_dir: &Path,
    chat: &str,
    row: &MediaRow,
) -> Result<ExportedMedia> {
    let (name, want_size) = file_meta(&row.content).ok_or_else(|| anyhow!("文件消息缺少 title"))?;
    let stem_ext: Vec<&str> = name.rsplitn(2, '.').collect();
    let (stem, ext) = if stem_ext.len() == 2 {
        (stem_ext[1], stem_ext[0])
    } else {
        (name.as_str(), "")
    };
    let family = |n: &str| -> bool {
        if n == name {
            return true;
        }
        let prefix = format!("{stem}(");
        let suffix = if ext.is_empty() {
            ")".to_string()
        } else {
            format!(").{ext}")
        };
        n.starts_with(&prefix) && n.ends_with(&suffix)
    };
    let base = account_dir.join("msg").join("file");
    let mut stack = vec![base];
    let mut candidates = Vec::new();
    while let Some(d) = stack.pop() {
        let Ok(rd) = fs::read_dir(&d) else {
            continue;
        };
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
                continue;
            }
            let n = p.file_name().and_then(|s| s.to_str()).unwrap_or("");
            if family(n) {
                let sz = p.metadata().map(|m| m.len()).unwrap_or(0);
                candidates.push((p, sz));
            }
        }
    }
    let chosen = match want_size {
        Some(w) => candidates.into_iter().find(|(_, sz)| *sz == w),
        None => {
            if candidates.len() == 1 {
                candidates.pop()
            } else {
                None
            }
        }
    }
    .ok_or_else(|| anyhow!("未找到匹配的文件 {name}"))?;

    let bytes = fs::read(&chosen.0)?;
    Ok(ExportedMedia {
        filename: format!("{}_{}_{}", chat, row.local_id, name),
        mime: mime_for_filename(&name).to_string(),
        bytes,
        tier: None,
        path_hint: Some(chosen.0),
    })
}

/// 文件导出到磁盘（薄封装）。
pub fn export_file(
    account_dir: &Path,
    chat: &str,
    row: &MediaRow,
    out_dir: &Path,
) -> Option<PathBuf> {
    let media = export_file_bytes(account_dir, chat, row).ok()?;
    write_exported(out_dir, &media)
}

/// 按类型统一内存导出：`kind` 支持 `image | voice | video | file`（以及常见别名 `图片 | 语音 | 视频 | 文件`）。
#[allow(clippy::too_many_arguments)]
pub fn export_media_bytes(
    account_dir: &Path,
    cfg_dwords: &[u32],
    wxid: &str,
    store: &crate::store::Store,
    keys: &HashMap<String, [u8; 32]>,
    dbs: &[crate::paths::DbFile],
    kind: &str,
    chat: &str,
    local_id: i64,
    tier_pref: Option<&str>,
) -> Result<ExportedMedia> {
    let row = find_media_row(store, keys, dbs, chat, local_id)
        .ok_or_else(|| anyhow!("未找到消息 chat={chat} local_id={local_id}"))?;
    match kind {
        "image" | "图片" => export_image_bytes(account_dir, cfg_dwords, wxid, chat, &row, tier_pref),
        "voice" | "语音" => export_voice_bytes(store, keys, dbs, chat, &row),
        "video" | "视频" => export_video_bytes(account_dir, chat, &row),
        "file" | "文件" => export_file_bytes(account_dir, chat, &row),
        other => Err(anyhow!("不支持的媒体类型: {other}（应为 image/voice/video/file）")),
    }
}

fn write_exported(out_dir: &Path, media: &ExportedMedia) -> Option<PathBuf> {
    let _ = fs::create_dir_all(out_dir);
    let dst = out_dir.join(&media.filename);
    fs::write(&dst, &media.bytes).ok()?;
    Some(dst)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_md5_from_xml() {
        let xml = r#"<msg><img aeskey="ab" md5="0123456789abcdef0123456789abcdef" /></msg>"#;
        assert_eq!(
            extract_md5(xml).as_deref(),
            Some("0123456789abcdef0123456789abcdef")
        );
        assert!(extract_md5("<msg/>").is_none());
    }

    #[test]
    fn hex32_from_packed_info() {
        let mut pi = vec![0x08, 0x47, 0x10, 0x06, 0x22, 0x22, 0x42, 0x20];
        pi.extend_from_slice(b"548641f67d05e39da14dd4a41ca4c55f");
        assert_eq!(
            extract_hex32(&pi).as_deref(),
            Some("548641f67d05e39da14dd4a41ca4c55f")
        );
        assert!(extract_hex32(b"short").is_none());
    }

    #[test]
    fn file_meta_parses_title_and_size() {
        let xml = "<msg><appmsg><title>报告.pdf</title><totallen>1234</totallen></appmsg></msg>";
        assert_eq!(file_meta(xml), Some(("报告.pdf".to_string(), Some(1234))));
        assert!(file_meta("<msg></msg>").is_none());
    }
}
