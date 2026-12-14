//! 消息分片表发现、SQL 参数化 `WHERE` 下推与 `Name2Id` 映射公共原语。

use crate::paths::DbFile;
use anyhow::Result;
use md5::{Digest, Md5};
use rusqlite::{types::ToSqlOutput, Connection, ToSql};
use std::collections::HashMap;
use std::path::Path;

pub fn table_exists(conn: &Connection, name: &str) -> Result<bool> {
    let mut stmt = conn
        .prepare_cached("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1 LIMIT 1")?;
    Ok(stmt.exists([name])?)
}

pub fn name2id_map(conn: &Connection) -> Result<HashMap<i64, String>> {
    let mut out = HashMap::new();
    if !table_exists(conn, "Name2Id")? {
        return Ok(out);
    }
    let mut stmt = conn.prepare("SELECT rowid, user_name FROM Name2Id")?;
    let mut rows = stmt.query([])?;
    while let Some(r) = rows.next()? {
        let id: i64 = r.get(0)?;
        let name: String = r.get(1)?;
        out.insert(id, name);
    }
    Ok(out)
}

#[inline]
pub fn msg_table_name(chat: &str) -> String {
    format!("Msg_{:x}", Md5::digest(chat.as_bytes()))
}

#[inline]
pub fn is_message_shard_rel(rel: &str) -> bool {
    let base = rel.rsplit('/').next().unwrap_or("");
    rel.starts_with("message/") && base.starts_with("message_")
}

pub fn message_shard_rels(dbs: &[DbFile]) -> Vec<String> {
    dbs.iter()
        .filter(|db| is_message_shard_rel(&db.rel))
        .map(|db| db.rel.clone())
        .collect()
}

/// 某组会话在哪些消息分片里有 `Msg_<md5>` 表（每分片只查一次 `sqlite_master`）。
pub fn shard_index(ctx: &super::Ctx, chats: &[String]) -> HashMap<String, Vec<String>> {
    let mut want: HashMap<String, String> = HashMap::new();
    for c in chats {
        want.insert(format!("{:x}", Md5::digest(c.as_bytes())), c.clone());
    }
    let mut out: HashMap<String, Vec<String>> = HashMap::new();
    for rel in ctx.message_shard_rels() {
        let Ok(conn) = ctx.open(&rel) else {
            continue;
        };
        let Ok(mut stmt) =
            conn.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'Msg_%'")
        else {
            continue;
        };
        let Ok(mut rows) = stmt.query([]) else {
            continue;
        };
        while let Ok(Some(r)) = rows.next() {
            let Ok(name) = r.get::<_, String>(0) else {
                continue;
            };
            if let Some(hex) = name.strip_prefix("Msg_") {
                if let Some(chat) = want.get(hex) {
                    out.entry(chat.clone()).or_default().push(rel.clone());
                }
            }
        }
    }
    out
}

#[allow(dead_code)]
pub fn shard_of(path: &Path) -> String {
    path.file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_string()
}

/// 动态构建包含基准游标与 `since` / `until` 下推的 SQL `WHERE` 子句与绑定参数。
pub(crate) struct SqlWhere {
    clauses: Vec<String>,
    params: Vec<i64>,
}

impl SqlWhere {
    pub fn new(base_clause: &str, base_params: &[i64]) -> Self {
        Self {
            clauses: vec![base_clause.to_string()],
            params: base_params.to_vec(),
        }
    }

    pub fn push_since(&mut self, since: Option<i64>) {
        if let Some(s) = since {
            let idx = self.params.len() + 1;
            self.clauses.push(format!("create_time >= ?{idx}"));
            self.params.push(s);
        }
    }

    pub fn push_until(&mut self, until: Option<i64>) {
        if let Some(u) = until {
            let idx = self.params.len() + 1;
            self.clauses.push(format!("create_time <= ?{idx}"));
            self.params.push(u);
        }
    }

    pub fn sql_where(&self) -> String {
        self.clauses.join(" AND ")
    }

    /// 绑定当前参数并可选追加 `LIMIT` 参数，返回 SQL 片段后缀和参数列表。
    pub fn finish(&self, sql_limit: Option<usize>) -> (String, Vec<ToSqlOutput<'static>>) {
        let mut out: Vec<ToSqlOutput<'static>> =
            self.params.iter().map(|v| (*v).into()).collect();
        let limit_clause = if let Some(lim) = sql_limit {
            let idx = out.len() + 1;
            out.push((lim as i64).into());
            format!(" LIMIT ?{idx}")
        } else {
            String::new()
        };
        (limit_clause, out)
    }
}

pub(crate) fn bind_params<'a>(params: &'a [ToSqlOutput<'static>]) -> Vec<&'a dyn ToSql> {
    params.iter().map(|p| p as &dyn ToSql).collect()
}
