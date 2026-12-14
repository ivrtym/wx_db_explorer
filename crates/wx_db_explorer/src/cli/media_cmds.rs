//! 媒体与朋友圈子命令实现 (`Moments`, `Interactions`, `MomentMedia`, `Media`, `DecryptDat`, `ImageKey`, `Images`)。

use super::fmt::{fmt_ts, print_json, trunc};
use anyhow::{anyhow, Result};
use std::path::{Path, PathBuf};
use wx_db_explorer::{media, model, moment, paths, query, Ctx};

pub fn cmd_moments(
    ctx: &Ctx,
    limit: usize,
    me: bool,
    keyword: Option<&str>,
    json: bool,
) -> Result<()> {
    let rows = moment::moments(ctx, limit, 0, me, keyword)?;
    if json {
        return print_json(&rows);
    }
    for m in &rows {
        println!(
            "[{}] {} {}  图{} 视{} 赞{} 评{}  {}",
            m.tid,
            fmt_ts(m.create_time),
            m.nickname,
            m.images.len(),
            m.videos.len(),
            m.likes.len(),
            m.comments.len(),
            trunc(&m.text, 50)
        );
        for c in &m.comments {
            println!("    评论 {}: {}", c.nickname, trunc(&c.content, 60));
        }
    }
    println!("共 {} 条朋友圈", rows.len());
    Ok(())
}

pub fn cmd_interactions(ctx: &Ctx, limit: usize, unread: bool, json: bool) -> Result<()> {
    let rows = moment::interactions(ctx, limit, unread)?;
    if json {
        return print_json(&rows);
    }
    for i in &rows {
        println!(
            "[{}] {} {} -> {} {} {}",
            i.local_id,
            fmt_ts(i.create_time),
            i.from_nickname,
            i.to_nickname,
            trunc(&i.content, 40),
            if i.unread { "(未读)" } else { "" }
        );
    }
    println!(
        "共 {} 条互动（未读 {}）",
        rows.len(),
        moment::unread_count(ctx)?
    );
    Ok(())
}

pub fn cmd_moment_media(
    ctx: &Ctx,
    tid: i64,
    out: Option<PathBuf>,
    fetch: bool,
    kind: &str,
) -> Result<()> {
    let Some(m) = moment::moment(ctx, tid)? else {
        println!("没有 tid={tid} 的朋友圈");
        return Ok(());
    };
    let out_dir = out.unwrap_or_else(|| {
        paths::cache_root()
            .join("media")
            .join(ctx.account())
            .join("moments")
    });
    std::fs::create_dir_all(&out_dir)?;
    let key = media::load_cached_key_for(Some(ctx.account()));
    let aes = key.as_ref().and_then(|k| media::ascii_key(&k.aes_key));
    let xor = key.as_ref().and_then(|k| k.xor_key);
    let index = moment::scan_cached_images(ctx.account_dir(), aes.as_ref(), xor);
    println!("Sns 缓存里可识别的图片：{} 张", index.len());
    let (mut ok, mut miss) = (0usize, 0usize);

    if kind == "all" || kind == "image" {
        for (idx, it) in m.images.iter().enumerate() {
            match moment::match_cached_image(&index, it.width, it.height, it.size) {
                Some(c) => {
                    let ext = media::container_ext(&c.bytes);
                    let dst = out_dir.join(format!("{}_image_{}.{}", m.tid, idx, ext));
                    std::fs::write(&dst, &c.bytes)?;
                    println!(
                        "[ok] image #{} {}x{} -> {}（{} 字节）",
                        idx,
                        c.w,
                        c.h,
                        dst.display(),
                        c.bytes.len()
                    );
                    ok += 1;
                }
                None if fetch && !it.url.is_empty() => match moment::fetch_bytes(&it.url) {
                    Ok(bytes) if moment::is_placeholder(&bytes, it.width, it.height) => {
                        println!(
                            "[miss] image #{} CDN 返回「暂时无法查看」占位图（链接需会话态或已过期）",
                            idx
                        );
                        miss += 1;
                    }
                    Ok(bytes) => {
                        let ext = media::container_ext(&bytes);
                        let dims = moment::image_dims(&bytes);
                        let dst = out_dir.join(format!("{}_image_{}.{}", m.tid, idx, ext));
                        std::fs::write(&dst, &bytes)?;
                        println!(
                            "[fetch] image #{} -> {}（{} 字节，{:?}，期望 {}x{}）",
                            idx,
                            dst.display(),
                            bytes.len(),
                            dims,
                            it.width,
                            it.height
                        );
                        ok += 1;
                    }
                    Err(e) => {
                        println!("[miss] image #{} 远端拉取失败：{e}", idx);
                        miss += 1;
                    }
                },
                None => {
                    println!(
                        "[miss] image #{} 期望 {}x{} / {}B，缓存里无匹配{}",
                        idx,
                        it.width,
                        it.height,
                        it.size,
                        if it.url.is_empty() { "" } else { "，可加 --fetch" }
                    );
                    miss += 1;
                }
            }
        }
    }

    if kind == "all" || kind == "video" {
        for (idx, it) in m.videos.iter().enumerate() {
            match moment::match_cached_video(ctx.account_dir(), it.size) {
                Some(p) => {
                    let data = std::fs::read(&p)?;
                    let bytes = if data.starts_with(&[0x07, 0x08]) {
                        match media::decrypt_dat(&data, aes.as_ref(), xor) {
                            Ok(b) => b,
                            Err(e) => {
                                println!("[fail] video #{} 解密失败：{e}", idx);
                                miss += 1;
                                continue;
                            }
                        }
                    } else {
                        data
                    };
                    let ext = media::container_ext(&bytes);
                    let dst = out_dir.join(format!("{}_video_{}.{}", m.tid, idx, ext));
                    std::fs::write(&dst, &bytes)?;
                    println!(
                        "[ok] video #{} -> {}（{} 字节）",
                        idx,
                        dst.display(),
                        bytes.len()
                    );
                    ok += 1;
                }
                None if fetch && !it.url.is_empty() => match moment::fetch_bytes(&it.url) {
                    Ok(bytes) => {
                        let ext = media::container_ext(&bytes);
                        let dst = out_dir.join(format!("{}_video_{}.{}", m.tid, idx, ext));
                        std::fs::write(&dst, &bytes)?;
                        println!(
                            "[fetch] video #{} -> {}（{} 字节，期望 {}B）",
                            idx,
                            dst.display(),
                            bytes.len(),
                            it.size
                        );
                        ok += 1;
                    }
                    Err(e) => {
                        println!("[miss] video #{} 远端拉取失败：{e}", idx);
                        miss += 1;
                    }
                },
                None => {
                    println!("[miss] video #{} 期望 {}B，缓存里无匹配", idx, it.size);
                    miss += 1;
                }
            }
        }
    }
    println!("完成：导出 {ok}，未找到 {miss} -> {}", out_dir.display());
    Ok(())
}

pub fn cmd_media(
    ctx: &Ctx,
    chat: &str,
    limit: usize,
    out: Option<PathBuf>,
    kind: &str,
) -> Result<()> {
    let out_dir = out.unwrap_or_else(|| paths::cache_root().join("media").join(ctx.account()));
    std::fs::create_dir_all(&out_dir)?;
    let rows = query::messages(ctx, chat, 2000)?;
    let want = |k: &str| match kind {
        "voice" => k == "语音",
        "video" => k == "视频",
        "file" => k == "文件/链接/卡片",
        _ => matches!(k, "语音" | "视频" | "文件/链接/卡片"),
    };
    let mut picked: Vec<&model::Message> = rows.iter().filter(|m| want(&m.kind)).take(limit).collect();
    picked.reverse();
    if picked.is_empty() {
        println!("{} 最近 2000 条里没有匹配的媒体消息（kind={}）", chat, kind);
    }
    let (mut ok, mut miss) = (0usize, 0usize);
    for m in picked {
        let media_kind = match m.kind.as_str() {
            "语音" => "voice",
            "视频" => "video",
            _ => "file",
        };
        match ctx.export_media_bytes(media_kind, chat, m.local_id, None) {
            Ok(exported) => {
                let dst = out_dir.join(&exported.filename);
                std::fs::write(&dst, &exported.bytes)?;
                println!(
                    "[ok] {} {} -> {}（{} 字节）",
                    m.kind,
                    m.local_id,
                    dst.display(),
                    exported.bytes.len()
                );
                ok += 1;
            }
            Err(e) => {
                println!("[miss] {} {}：{}", m.kind, m.local_id, e);
                miss += 1;
            }
        }
    }
    println!("完成：导出 {ok}，未找到 {miss} -> {}", out_dir.display());
    Ok(())
}

pub fn cmd_decrypt_dat(ctx: &Ctx, path: &Path, out: Option<&Path>) -> Result<()> {
    let data = std::fs::read(path)?;
    let key = if media::find_probe(ctx.account_dir()).is_some() {
        media::resolve_key_for(Some(ctx.account()), ctx.cfg_dwords(), ctx.wxid(), path)
    } else {
        None
    };
    let aes = key.as_ref().and_then(|k| media::ascii_key(&k.aes_key));
    let bytes = media::decrypt_dat(&data, aes.as_ref(), key.as_ref().and_then(|k| k.xor_key))?;
    let ext = media::image_ext(&bytes);
    match out {
        Some(p) => {
            std::fs::write(p, &bytes)?;
            println!(
                "已解密 {} → {}（{} 字节，{}）",
                path.display(),
                p.display(),
                bytes.len(),
                ext
            );
        }
        None => println!(
            "格式={} 字节={} 头部={:02x?}",
            ext,
            bytes.len(),
            &bytes[..bytes.len().min(8)]
        ),
    }
    Ok(())
}

pub fn cmd_image_key(ctx: &Ctx, refresh: bool, json: bool) -> Result<()> {
    let probe = media::find_probe(ctx.account_dir())
        .ok_or_else(|| anyhow!("没有 V2 图片样本：请先在微信里点开任意一张图片"))?;
    println!("probe   : {}", probe.display());
    let mut k = media::resolve_key_for(Some(ctx.account()), ctx.cfg_dwords(), ctx.wxid(), &probe);
    if k.is_none() {
        println!("缓存未命中，尝试在 Config 对象附近反推 cfgDword…");
        k = media::scan_cfg_dword_for(Some(ctx.account()), &probe, ctx.wxid(), ctx.account());
    }
    if k.is_none() {
        println!("cfgDword 反推未命中，扫描内存字符串候选（首次可能十几秒）…");
        k = media::detect_image_key_for(Some(ctx.account()), &probe, refresh);
    }
    let k = k.ok_or_else(|| anyhow!("未找到可用的图片密钥（先在微信里打开任意一张图片再试）"))?;
    println!("aes_key : {}", k.aes_key);
    println!("xor_key : {:?}", k.xor_key);
    println!(
        "cache   : {}",
        media::key_cache_file_for(ctx.account()).display()
    );
    if json {
        print_json(&k)?;
    }
    Ok(())
}

pub fn cmd_images(
    ctx: &Ctx,
    chat: &str,
    limit: usize,
    out: Option<PathBuf>,
    tier: &str,
) -> Result<()> {
    let out_dir = out.unwrap_or_else(|| paths::cache_root().join("media").join(ctx.account()));
    std::fs::create_dir_all(&out_dir)?;
    let _probe = media::find_probe(ctx.account_dir())
        .ok_or_else(|| anyhow!("没有 V2 图片样本：请先在微信里点开任意一张图片"))?;
    let rows = query::messages(ctx, chat, 2000)?;
    let mut wanted: Vec<&model::Message> = rows
        .iter()
        .filter(|m| m.kind == "图片")
        .take(limit)
        .collect();
    wanted.reverse();
    if wanted.is_empty() {
        println!("{} 最近 2000 条里没有图片消息", chat);
    }
    let tier_arg = if tier == "best" { None } else { Some(tier) };
    let mut ok = 0usize;
    for m in wanted {
        let Some(md5) = media::extract_md5(&m.content) else {
            println!("[skip] {} 无 md5", m.local_id);
            continue;
        };
        match ctx.export_media_bytes("image", chat, m.local_id, tier_arg) {
            Ok(exported) => {
                let dst = out_dir.join(&exported.filename);
                std::fs::write(&dst, &exported.bytes)?;
                println!(
                    "[ok] {} {} tier={} {}B -> {}",
                    m.local_id,
                    &md5[..8],
                    exported.tier.as_deref().unwrap_or("-"),
                    exported.bytes.len(),
                    dst.display()
                );
                ok += 1;
            }
            Err(e) => println!("[fail] {} {}：{e}", m.local_id, &md5[..8]),
        }
    }
    println!("完成：{ok} 张 -> {}", out_dir.display());
    Ok(())
}
