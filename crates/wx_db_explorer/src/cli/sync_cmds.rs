//! 增量采集与监听子命令 (`Collect`, `Tail`)。

use anyhow::{anyhow, Result};
use std::collections::HashSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use wx_db_explorer::{paths, sync, Ctx};

fn parse_kinds(kinds: Option<&str>) -> Option<HashSet<String>> {
    kinds.map(|k| {
        k.split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect::<HashSet<_>>()
    })
}

#[allow(clippy::too_many_arguments)]
pub fn cmd_collect(
    ctx: &Ctx,
    dataset: &str,
    chat: Option<String>,
    all: bool,
    since: Option<i64>,
    until: Option<i64>,
    out: Option<PathBuf>,
    state: Option<PathBuf>,
    batch: usize,
    full: bool,
    kinds: Option<String>,
    update: bool,
) -> Result<()> {
    if dataset == "messages" && !all && chat.is_none() {
        return Err(anyhow!("messages 采集请给 --chat 或 --all"));
    }
    let out_path = out.clone().unwrap_or_else(|| {
        paths::cache_root()
            .join("export")
            .join(ctx.account())
            .join(format!("{dataset}.jsonl"))
    });
    let state_path = state.unwrap_or_else(|| {
        paths::cache_root()
            .join("state")
            .join(ctx.account())
            .join(format!("{dataset}.json"))
    });
    let make = |p: &Path| -> Result<Box<dyn sync::Sink>> {
        let sqlite = p
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| e == "db" || e == "sqlite")
            .unwrap_or(false);
        Ok(if sqlite {
            Box::new(sync::SqliteSink::create(p)?)
        } else {
            Box::new(sync::JsonlSink::create(p)?)
        })
    };
    let kind_set = parse_kinds(kinds.as_deref());

    match dataset {
        "messages" => {
            if full && out.is_some() {
                let _ = std::fs::remove_file(&out_path);
            }
            let mut sink = make(&out_path)?;
            let chats = if all {
                None
            } else {
                Some(vec![chat.unwrap_or_default()])
            };
            let opts = sync::CollectOpts {
                chats,
                kinds: kind_set,
                since,
                until,
                batch,
                full,
            };
            let rep = sync::collect_messages(ctx, sink.as_mut(), &state_path, &opts)?;
            println!(
                "messages: {} 条 / {} 个会话，epoch={} -> {}（state {}）",
                rep.rows,
                rep.chats,
                rep.epoch,
                out_path.display(),
                state_path.display()
            );
        }
        "moments" | "interactions" => {
            if full && out.is_some() {
                let _ = std::fs::remove_file(&out_path);
            }
            let mut sink = make(&out_path)?;
            let n = if dataset == "moments" {
                sync::collect_moments(ctx, sink.as_mut(), &state_path, full)?
            } else {
                sync::collect_interactions(ctx, sink.as_mut(), &state_path, full)?
            };
            println!(
                "{}: {} 条 -> {}（state {}）",
                dataset,
                n,
                out_path.display(),
                state_path.display()
            );
        }
        "diff" => {
            let diffs = if out.is_some() {
                let mut sink = make(&out_path)?;
                sync::collect_diff(ctx, &state_path, Some(sink.as_mut()), update)?
            } else {
                sync::collect_diff(ctx, &state_path, None, update)?
            };
            let mut total = 0usize;
            for d in &diffs {
                total += d.added.len() + d.removed.len() + d.changed.len();
                println!(
                    "{:<10} +{} -{} ~{}",
                    d.dataset,
                    d.added.len(),
                    d.removed.len(),
                    d.changed.len()
                );
                for k in d.added.iter().take(5) {
                    println!("   + {k}");
                }
                for k in d.removed.iter().take(5) {
                    println!("   - {k}");
                }
                for k in d.changed.iter().take(5) {
                    println!("   ~ {k}");
                }
            }
            println!(
                "共 {} 处变更{} -> {}",
                total,
                if update { "（已写回检查点）" } else { "" },
                state_path.display()
            );
        }
        other => {
            let mut sink = make(&out_path)?;
            let n = sync::collect_dimension(ctx, other, sink.as_mut())?;
            println!("{}: {} 条 -> {}", other, n, out_path.display());
        }
    }
    Ok(())
}

pub fn cmd_tail(
    ctx: &Ctx,
    chat: Option<String>,
    all: bool,
    state: Option<PathBuf>,
    interval: f64,
    once: bool,
    limit: usize,
    kinds: Option<String>,
) -> Result<()> {
    if !all && chat.is_none() {
        return Err(anyhow!("tail 请给 --chat 或 --all"));
    }
    let state_path = state.unwrap_or_else(|| {
        paths::cache_root()
            .join("state")
            .join(ctx.account())
            .join("tail.json")
    });
    let opts = sync::TailOpts {
        chats: if all {
            None
        } else {
            Some(vec![chat.unwrap_or_default()])
        },
        kinds: parse_kinds(kinds.as_deref()),
        interval,
        once,
        limit,
    };
    let mut out = std::io::stdout();
    sync::tail(ctx, &state_path, &opts, |ev| {
        writeln!(out, "{}", serde_json::to_string(ev)?)?;
        out.flush()?;
        Ok(())
    })
}
