//! 只读查询子命令实现 (`Doctor`, `Sessions`, `Messages`, `Contacts`, `Groups`, `Members`, `Labels`, `Favorites`, `Export`)。

use super::fmt::{fmt_ts, print_json, trunc};
use anyhow::Result;
use std::io::Write;
use std::path::Path;
use wx_db_explorer::{query, Ctx};

pub fn cmd_accounts(db_dir: Option<&Path>, json: bool) -> Result<()> {
    let (root, accounts) = wx_db_explorer::discover_accounts(db_dir)?;
    if json {
        let rows: Vec<_> = accounts
            .iter()
            .enumerate()
            .map(|(i, a)| {
                serde_json::json!({
                    "index": i,
                    "default": i == 0,
                    "account": a.account,
                    "wxid": a.wxid(),
                    "dir": a.dir.display().to_string(),
                    "last_mtime": a.last_mtime(),
                })
            })
            .collect();
        print_json(&serde_json::json!({
            "root": root.display().to_string(),
            "accounts": rows,
        }))?;
        return Ok(());
    }
    println!("root: {}", root.display());
    if accounts.is_empty() {
        println!("(未发现含 db_storage 的账号目录)");
        return Ok(());
    }
    for (i, a) in accounts.iter().enumerate() {
        let mark = if i == 0 { "*" } else { " " };
        println!(
            "{mark} {:<24} wxid={:<20} mtime={} dir={}",
            a.account,
            a.wxid(),
            fmt_ts(a.last_mtime() as i64),
            a.dir.display()
        );
    }
    Ok(())
}

pub fn cmd_doctor(ctx: &Ctx, json: bool) -> Result<()> {
    let rep = wx_db_explorer::doctor_report(ctx, None);
    println!("account : {}", rep.account);
    println!("wxid    : {}", rep.wxid);
    println!("db_files: {}", rep.db_files);
    println!("keys_ok : {}/{}", rep.keys_ok, rep.db_files);
    println!("wal     : {} 个库有 -wal（按需增量合并）", rep.wal_count);
    println!("cfg_dw  : {} 个图片密钥派生候选", rep.cfg_dwords_count);
    println!("cache   : {}", rep.cache_dir);
    if rep.missing.is_empty() {
        println!("missing : (无)");
    } else {
        println!("missing : {}/{}", rep.missing.len(), rep.db_files);
        for m in rep.missing.iter().take(10) {
            println!("  - {m}");
        }
    }
    if json {
        print_json(&serde_json::json!({
            "account": rep.account,
            "wxid": rep.wxid,
            "db_files": rep.db_files,
            "keys_ok": rep.keys_ok,
            "missing": rep.missing,
        }))?;
    }
    Ok(())
}

pub fn cmd_sessions(ctx: &Ctx, limit: usize, json: bool) -> Result<()> {
    let rows = query::sessions(ctx, limit)?;
    if json {
        return print_json(&rows);
    }
    for s in &rows {
        println!(
            "{:<40} ui_unread={:<4} {}  {}",
            trunc(&s.username, 40),
            s.ui_unread,
            fmt_ts(s.last_time),
            trunc(&s.summary, 40)
        );
    }
    println!("共 {} 个会话", rows.len());
    Ok(())
}

pub fn cmd_messages(ctx: &Ctx, chat: &str, limit: usize, json: bool) -> Result<()> {
    let rows = query::messages(ctx, chat, limit)?;
    if json {
        return print_json(&rows);
    }
    for m in &rows {
        println!(
            "[{}] {} {}: {}",
            m.kind,
            fmt_ts(m.create_time),
            trunc(&m.sender, 20),
            trunc(&m.content, 100)
        );
    }
    println!("{} 共 {} 条（截断到 {}）", chat, rows.len(), limit);
    Ok(())
}

pub fn cmd_contacts(ctx: &Ctx, search: &str, limit: usize, json: bool) -> Result<()> {
    let rows = query::contacts(ctx, Some(search), limit)?;
    if json {
        return print_json(&rows);
    }
    for c in &rows {
        let display_id = if c.alias.is_empty() {
            c.username.as_str()
        } else {
            c.alias.as_str()
        };
        println!(
            "{:<32} {:<24} {:<24} {}",
            c.username,
            display_id,
            trunc(&c.nick_name, 24),
            c.remark
        );
    }
    println!("共 {} 人", rows.len());
    Ok(())
}

pub fn cmd_groups(ctx: &Ctx, json: bool) -> Result<()> {
    let rows = query::groups(ctx)?;
    if json {
        return print_json(&rows);
    }
    for g in &rows {
        println!(
            "{:<30} {:<40} owner={} members={}",
            g.username,
            trunc(&g.name, 40),
            g.owner,
            g.member_count
        );
    }
    println!("共 {} 个群", rows.len());
    Ok(())
}

pub fn cmd_members(ctx: &Ctx, group: &str, json: bool) -> Result<()> {
    let rows = query::group_members(ctx, group)?;
    if json {
        return print_json(&rows);
    }
    for m in &rows {
        println!(
            "{:<40} {:<24} {}{}",
            m.username,
            trunc(&m.nick_name, 24),
            m.remark,
            if m.is_owner { "  [群主]" } else { "" }
        );
    }
    println!("{} 共 {} 人", group, rows.len());
    Ok(())
}

pub fn cmd_labels(ctx: &Ctx, json: bool) -> Result<()> {
    let rows = query::labels(ctx)?;
    if json {
        return print_json(&rows);
    }
    for l in &rows {
        println!("{:>4}  {}", l.label_id, l.name);
    }
    println!("共 {} 个标签", rows.len());
    Ok(())
}

pub fn cmd_favorites(
    ctx: &Ctx,
    kind: Option<&str>,
    search: &str,
    limit: usize,
    json: bool,
) -> Result<()> {
    let rows = query::favorites(ctx, kind, Some(search), limit)?;
    if json {
        return print_json(&rows);
    }
    for f in &rows {
        let tag_str = if f.tags.is_empty() {
            String::new()
        } else {
            format!(" [{}]", f.tags.join(","))
        };
        let app_str = f
            .weapp
            .as_ref()
            .map(|w| {
                format!(
                    " appid={} page={}",
                    if w.appid.is_empty() { "-" } else { &w.appid },
                    if w.pagepath.is_empty() { "-" } else { &w.pagepath }
                )
            })
            .unwrap_or_default();
        println!(
            "#{:<4} [{}] {}{}{}  {}",
            f.local_id,
            f.kind,
            trunc(&f.title, 36),
            tag_str,
            app_str,
            fmt_ts(f.update_time)
        );
    }
    println!("共 {} 条收藏", rows.len());
    Ok(())
}

pub fn cmd_export(ctx: &Ctx, chat: &str, out: Option<&Path>, limit: usize) -> Result<()> {
    let rows = query::messages(ctx, chat, limit)?;
    match out {
        Some(p) => {
            let mut f = std::fs::File::create(p)?;
            write!(f, "{}", serde_json::to_string_pretty(&rows)?)?;
            println!("已导出 {} 条 → {}", rows.len(), p.display());
        }
        None => print_json(&rows)?,
    }
    Ok(())
}
