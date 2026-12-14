//! Axum HTTP/UDS 路由、SSE 事件流与流式内存媒体下载。

use crate::state::{AccountLookupError, LoadedDb, ServiceState};
use axum::body::Body;
use axum::extract::{FromRequestParts, Path, Query, State};
use axum::http::request::Parts;
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use rusqlite::Connection;
use serde::Deserialize;
use std::collections::HashSet;
use std::convert::Infallible;
use std::sync::{Arc, OnceLock};
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt;
use wx_db_explorer::{moment, query};
use wx_db_types::{AccountSummary, AccountsResponse, DbEvent, MessageChangesCursor};

// ---------------------------------------------------------------------------
// Unified API Error
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub code: &'static str,
    pub message: String,
}

impl ApiError {
    pub fn not_ready(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "DB_NOT_READY",
            message: msg.into(),
        }
    }

    pub fn bad_request(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "BAD_REQUEST",
            message: msg.into(),
        }
    }

    pub fn not_found(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "NOT_FOUND",
            message: msg.into(),
        }
    }

    pub fn internal(msg: impl std::fmt::Display) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "INTERNAL_ERROR",
            message: msg.to_string(),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(serde_json::json!({
                "error": self.code,
                "message": self.message,
            })),
        )
            .into_response()
    }
}

#[derive(Deserialize, Default)]
struct AccountQueryOnly {
    #[serde(default)]
    account: Option<String>,
}

/// 从查询参数 `?account=` 或请求头 `X-Wx-Account` 解析可选的目标账号选择符。
pub struct AccountParam(pub Option<String>);

impl<S> FromRequestParts<S> for AccountParam
where
    S: Send + Sync,
{
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let from_query = Query::<AccountQueryOnly>::from_request_parts(parts, state)
            .await
            .ok()
            .and_then(|Query(q)| q.account)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let from_header = parts
            .headers
            .get("x-wx-account")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        Ok(Self(from_query.or(from_header)))
    }
}

async fn require_db_for(
    state: &ServiceState,
    account: Option<&str>,
) -> Result<Arc<LoadedDb>, ApiError> {
    state
        .require_loaded_for(account)
        .await
        .map_err(|e| match e {
            AccountLookupError::NotReady(msg) => ApiError::not_ready(msg),
            AccountLookupError::NotFound(msg) => ApiError::not_found(msg),
        })
}

async fn run_blocking<T, F>(f: F) -> Result<T, ApiError>
where
    T: Send + 'static,
    F: FnOnce() -> anyhow::Result<T> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| ApiError::internal(format!("blocking task failed: {e}")))?
        .map_err(ApiError::internal)
}

// ---------------------------------------------------------------------------
// Query Parameter Structs
// ---------------------------------------------------------------------------

#[derive(Deserialize, Default)]
pub struct FreshOnly {
    #[serde(default)]
    pub fresh: bool,
}

#[derive(Deserialize, Default)]
pub struct SessionsQuery {
    #[serde(default = "default_50")]
    pub limit: usize,
    #[serde(default)]
    pub detail: bool,
    #[serde(default)]
    pub include_hidden: bool,
    #[serde(default)]
    pub fresh: bool,
}

#[derive(Deserialize, Default)]
pub struct UiUnreadQuery {
    #[serde(default = "default_100")]
    pub session_limit: usize,
    #[serde(default = "default_20")]
    pub per_chat_limit: usize,
    #[serde(default)]
    pub fresh: bool,
}

#[derive(Deserialize, Default)]
pub struct MessagesQuery {
    #[serde(default)]
    pub chat: String,
    #[serde(default = "default_20")]
    pub limit: usize,
    #[serde(default)]
    pub detail: bool,
    #[serde(default)]
    pub fresh: bool,
}

#[derive(Deserialize, Default)]
pub struct MessageChangesQuery {
    pub cursor: Option<String>,
    pub after_seq: Option<i64>,
    #[serde(default)]
    pub seed: bool,
    #[serde(default = "default_100")]
    pub limit: usize,
    pub kinds: Option<String>,
    pub since: Option<i64>,
    pub until: Option<i64>,
    #[serde(default)]
    pub include_hidden: bool,
    #[serde(default)]
    pub fresh: bool,
}

#[derive(Deserialize, Default)]
pub struct ContactsQuery {
    #[serde(default)]
    pub search: String,
    #[serde(default = "default_50")]
    pub limit: usize,
    #[serde(default)]
    pub detail: bool,
    #[serde(default)]
    pub enrich: bool,
    #[serde(default)]
    pub fresh: bool,
}

#[derive(Deserialize, Default)]
pub struct MembersQuery {
    #[serde(default)]
    pub detail: bool,
    #[serde(default)]
    pub fresh: bool,
}

#[derive(Deserialize, Default)]
pub struct FriendRequestsQuery {
    #[serde(default = "default_50")]
    pub limit: usize,
    #[serde(default)]
    pub fresh: bool,
}

#[derive(Deserialize, Default)]
pub struct FavoritesQuery {
    pub kind: Option<String>,
    #[serde(default)]
    pub search: String,
    #[serde(default = "default_50")]
    pub limit: usize,
    #[serde(default)]
    pub fresh: bool,
}

#[derive(Deserialize, Default)]
pub struct MomentsQuery {
    #[serde(default = "default_20")]
    pub limit: usize,
    #[serde(default)]
    pub offset: usize,
    #[serde(default)]
    pub me: bool,
    pub keyword: Option<String>,
    #[serde(default)]
    pub fresh: bool,
}

#[derive(Deserialize, Default)]
pub struct InteractionsQuery {
    #[serde(default = "default_20")]
    pub limit: usize,
    #[serde(default)]
    pub unread: bool,
    #[serde(default)]
    pub fresh: bool,
}

#[derive(Deserialize, Default)]
pub struct MediaQuery {
    pub tier: Option<String>,
}

fn default_20() -> usize {
    20
}
fn default_50() -> usize {
    50
}
fn default_100() -> usize {
    100
}

// ---------------------------------------------------------------------------
// Router
// ---------------------------------------------------------------------------

const EXPLORER_HTML: &str = include_str!("../assets/explorer.html");
const OPENAPI_YAML: &str = include_str!("../assets/openapi.yaml");
static OPENAPI_DOC: OnceLock<serde_json::Value> = OnceLock::new();

fn openapi_doc() -> &'static serde_json::Value {
    OPENAPI_DOC.get_or_init(|| serde_yaml::from_str(OPENAPI_YAML).unwrap_or(serde_json::json!({})))
}

const SWAGGER_HTML: &str = r#"<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>wx-db-service — Swagger API 文档</title>
  <link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5/swagger-ui.css" />
  <style>
    body { margin: 0; font-family: system-ui, -apple-system, sans-serif; background: #f8fafc; }
    .topbar-custom { display: flex; align-items: center; justify-content: space-between; padding: 10px 20px; background: #0f172a; color: #e2e8f0; border-bottom: 1px solid #334155; flex-wrap: wrap; gap: 10px; }
    .topbar-custom a { color: #38bdf8; text-decoration: none; font-size: 13px; padding: 5px 10px; border: 1px solid #334155; border-radius: 6px; background: #1e293b; }
    .topbar-custom a:hover { border-color: #38bdf8; }
    .topbar-links { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
    #swagger-fallback { display: none; max-width: 820px; margin: 24px auto; padding: 18px; background: #fff; border: 1px solid #cbd5e1; border-radius: 8px; color: #0f172a; }
  </style>
</head>
<body>
  <div class="topbar-custom">
    <strong>wx-db-service — OpenAPI 3.0.3 (Swagger)</strong>
    <div class="topbar-links">
      <a href="/v1/openapi.yaml" download="wx-db-openapi.yaml">下载 openapi.yaml</a>
      <a href="/v1/openapi.json" download="wx-db-openapi.json">下载 openapi.json</a>
      <a href="/">返回查询页</a>
    </div>
  </div>
  <div id="swagger-fallback">
    <strong>离线/外网受限提示：</strong>无法加载外部 Swagger UI CDN 静态脚本，请点击上方按钮下载
    <code>openapi.yaml</code> / <code>openapi.json</code>，或返回 <a href="/">wx-db Explorer 左侧「API 文档」</a> 直接在线调试。
  </div>
  <div id="swagger-ui"></div>
  <script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
  <script>
    if (window.SwaggerUIBundle) {
      window.SwaggerUIBundle({
        url: '/v1/openapi.json',
        dom_id: '#swagger-ui',
        deepLinking: true,
        docExpansion: 'list',
        persistAuthorization: true
      });
    } else {
      document.getElementById('swagger-fallback').style.display = 'block';
    }
  </script>
</body>
</html>"#;

pub fn build_router(state: Arc<ServiceState>) -> Router {
    Router::new()
        .route("/", get(web_ui))
        .route("/ui", get(web_ui))
        .route("/swagger", get(swagger_ui))
        .route("/v1/openapi.json", get(openapi_json))
        .route("/v1/openapi.yaml", get(openapi_yaml))
        .route("/healthz", get(healthz))
        .route("/v1/accounts", get(list_accounts))
        .route("/v1/accounts/switch", post(switch_account))
        .route("/v1/accounts/{account}/activate", post(activate_account))
        .route("/v1/doctor", get(doctor))
        .route("/v1/reload", post(reload))
        .route("/v1/sessions", get(sessions))
        .route("/v1/ui-unread", get(ui_unread))
        .route("/v1/messages", get(messages))
        .route("/v1/messages/changes", get(message_changes))
        .route("/v1/contacts", get(contacts))
        .route("/v1/groups", get(groups))
        .route("/v1/groups/{group}", get(group_detail))
        .route("/v1/groups/{group}/members", get(group_members))
        .route("/v1/labels", get(labels))
        .route("/v1/friend-requests", get(friend_requests))
        .route("/v1/favorites", get(favorites))
        .route("/v1/moments", get(moments))
        .route("/v1/moments/interactions", get(moment_interactions))
        .route("/v1/moments/{tid}", get(moment_detail))
        .route("/v1/media/{kind}/{chat}/{local_id}", get(media_download))
        .route("/v1/events/messages", get(sse_messages))
        .route("/v1/events/friend-requests", get(sse_friend_requests))
        .route("/v1/events/all", get(sse_all))
        .with_state(state)
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

async fn web_ui() -> Response {
    let mut resp = Html(EXPLORER_HTML).into_response();
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-store, max-age=0"),
    );
    resp
}

async fn swagger_ui() -> impl IntoResponse {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (
                header::CACHE_CONTROL,
                "no-store, no-cache, must-revalidate, max-age=0",
            ),
            (header::PRAGMA, "no-cache"),
        ],
        SWAGGER_HTML,
    )
}

fn openapi_response(
    content_type: &'static str,
    disposition: &'static str,
    body: String,
) -> Response {
    let ver = openapi_doc()
        .pointer("/info/version")
        .and_then(|v| v.as_str())
        .unwrap_or("0.2.0");
    let mut resp = Response::new(Body::from(body));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    resp.headers_mut().insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_static(disposition),
    );
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=60"),
    );
    if let Ok(etag) = HeaderValue::from_str(&format!("\"wx-db-openapi-{ver}\"")) {
        resp.headers_mut().insert(header::ETAG, etag);
    }
    resp
}

async fn openapi_yaml() -> Response {
    openapi_response(
        "application/yaml; charset=utf-8",
        "inline; filename=\"wx-db-openapi.yaml\"",
        OPENAPI_YAML.to_string(),
    )
}

async fn openapi_json() -> Response {
    let body = serde_json::to_string_pretty(openapi_doc()).unwrap_or_else(|_| "{}".to_string());
    openapi_response(
        "application/json; charset=utf-8",
        "inline; filename=\"wx-db-openapi.json\"",
        body,
    )
}

async fn healthz(State(state): State<Arc<ServiceState>>) -> Json<serde_json::Value> {
    Json(state.health_snapshot().await)
}

#[derive(Deserialize, Default)]
struct SwitchAccountBody {
    #[serde(default)]
    account: Option<String>,
}

async fn list_accounts(State(state): State<Arc<ServiceState>>) -> Json<AccountsResponse> {
    Json(state.accounts_snapshot().await)
}

async fn activate_account(
    State(state): State<Arc<ServiceState>>,
    Path(account): Path<String>,
) -> Result<Json<AccountSummary>, ApiError> {
    state
        .activate_account(&account)
        .await
        .map(Json)
        .map_err(|e| match e {
            AccountLookupError::NotReady(msg) => ApiError::not_ready(msg),
            AccountLookupError::NotFound(msg) => ApiError::not_found(msg),
        })
}

async fn switch_account(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
    body: axum::body::Bytes,
) -> Result<Json<AccountSummary>, ApiError> {
    let from_body = if !body.is_empty() {
        serde_json::from_slice::<SwitchAccountBody>(&body)
            .ok()
            .and_then(|b| b.account)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    } else {
        None
    };
    let target = acct_sel
        .or(from_body)
        .ok_or_else(|| ApiError::bad_request("missing account selector (?account= or JSON {\"account\":...})"))?;
    state
        .activate_account(&target)
        .await
        .map(Json)
        .map_err(|e| match e {
            AccountLookupError::NotReady(msg) => ApiError::not_ready(msg),
            AccountLookupError::NotFound(msg) => ApiError::not_found(msg),
        })
}

async fn doctor(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
) -> Result<Json<wx_db_types::DoctorReport>, ApiError> {
    let loaded = require_db_for(&state, acct_sel.as_deref()).await?;
    Ok(Json(loaded.ctx.doctor_report(loaded.key_warning.clone())))
}

async fn reload(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
) -> Result<Json<wx_db_types::DoctorReport>, ApiError> {
    let loaded = state
        .try_init_for(true, acct_sel.as_deref())
        .await
        .map_err(|msg| {
            if msg.contains("找不到账号") {
                ApiError::not_found(msg)
            } else {
                ApiError::not_ready(msg)
            }
        })?;
    Ok(Json(loaded.ctx.doctor_report(loaded.key_warning.clone())))
}

async fn sessions(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
    Query(q): Query<SessionsQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let loaded = require_db_for(&state, acct_sel.as_deref()).await?;
    let limit = q.limit.clamp(1, 5000);
    run_blocking(move || {
        loaded
            .pool
            .with_shard(&loaded.ctx, "session/session.db", q.fresh, |conn, _| {
                if q.detail {
                    let rows = query::session_details_conn(conn, limit, q.include_hidden)?;
                    Ok(serde_json::to_value(rows)?)
                } else {
                    let rows = query::sessions_conn(conn, limit)?;
                    Ok(serde_json::to_value(rows)?)
                }
            })
    })
    .await
    .map(Json)
}

async fn ui_unread(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
    Query(q): Query<UiUnreadQuery>,
) -> Result<Json<Vec<wx_db_types::UiUnreadSessionBucket>>, ApiError> {
    let loaded = require_db_for(&state, acct_sel.as_deref()).await?;
    let sess_lim = q.session_limit.clamp(10, 1000);
    let per_chat = q.per_chat_limit.clamp(1, 200);
    run_blocking(move || {
        let sessions = loaded.pool.with_shard(
            &loaded.ctx,
            "session/session.db",
            q.fresh,
            |conn, _| query::session_details_conn(conn, sess_lim, false),
        )?;
        let shard_rels = loaded.ctx.message_shard_rels();
        let mut out = Vec::new();
        for s in sessions {
            if s.ui_unread <= 0 {
                continue;
            }
            let fetch = (s.ui_unread as usize).clamp(1, per_chat);
            let mut msgs = Vec::new();
            for rel in &shard_rels {
                if let Ok(mut part) = loaded.pool.with_shard(&loaded.ctx, rel, q.fresh, |conn, senders| {
                    query::message_details_from_shard_conn(
                        conn,
                        senders,
                        loaded.ctx.wxid(),
                        &s.username,
                        rel,
                        fetch.max(50),
                    )
                }) {
                    msgs.append(&mut part);
                }
            }
            msgs.sort_by(|a, b| b.sort_seq.cmp(&a.sort_seq));
            if s.ui_unread_first_msg_srv_id > 0 {
                msgs.retain(|m| m.server_id >= s.ui_unread_first_msg_srv_id && !m.from_self);
            } else {
                msgs.retain(|m| !m.from_self);
                msgs.truncate(fetch);
            }
            msgs.sort_by(|a, b| a.sort_seq.cmp(&b.sort_seq));
            out.push(wx_db_types::UiUnreadSessionBucket {
                session: s,
                messages: msgs,
            });
        }
        Ok(out)
    })
    .await
    .map(Json)
}

async fn messages(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
    Query(q): Query<MessagesQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    if q.chat.trim().is_empty() {
        return Err(ApiError::bad_request("query parameter 'chat' is required"));
    }
    let loaded = require_db_for(&state, acct_sel.as_deref()).await?;
    let limit = q.limit.clamp(1, 1000);
    let chat = q.chat;
    run_blocking(move || {
        let shard_rels = loaded.ctx.message_shard_rels();
        if q.detail {
            let mut out = Vec::new();
            for rel in &shard_rels {
                if let Ok(mut part) = loaded.pool.with_shard(&loaded.ctx, rel, q.fresh, |conn, senders| {
                    query::message_details_from_shard_conn(
                        conn,
                        senders,
                        loaded.ctx.wxid(),
                        &chat,
                        rel,
                        limit,
                    )
                }) {
                    out.append(&mut part);
                }
            }
            out.sort_by(|a, b| b.sort_seq.cmp(&a.sort_seq));
            out.truncate(limit);
            Ok(serde_json::to_value(out)?)
        } else {
            let mut out = Vec::new();
            for rel in &shard_rels {
                if let Ok(mut part) = loaded.pool.with_shard(&loaded.ctx, rel, q.fresh, |conn, senders| {
                    query::messages_from_shard_conn(conn, senders, &chat, rel, limit)
                }) {
                    out.append(&mut part);
                }
            }
            out.sort_by(|a, b| b.sort_seq.cmp(&a.sort_seq));
            out.truncate(limit);
            Ok(serde_json::to_value(out)?)
        }
    })
    .await
    .map(Json)
}

async fn message_changes(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
    Query(q): Query<MessageChangesQuery>,
) -> Result<Json<wx_db_types::MessageChangesPage>, ApiError> {
    let cursor = match q.cursor.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => Some(MessageChangesCursor::decode(raw).map_err(ApiError::bad_request)?),
        None => None,
    };
    let kinds = q.kinds.map(|raw| {
        raw.split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect::<HashSet<_>>()
    });
    let opts = query::MessageChangesOpts {
        cursor,
        after_seq: q.after_seq,
        seed: q.seed,
        limit: q.limit.clamp(1, 500),
        kinds,
        since: q.since,
        until: q.until,
        include_hidden: q.include_hidden,
    };
    let loaded = require_db_for(&state, acct_sel.as_deref()).await?;
    run_blocking(move || {
        let shard_rels = loaded.ctx.message_shard_rels();
        let mut all_rels: Vec<&str> = Vec::with_capacity(1 + shard_rels.len());
        all_rels.push("session/session.db");
        for rel in &shard_rels {
            all_rels.push(rel.as_str());
        }
        loaded.pool.with_shards(&loaded.ctx, &all_rels, q.fresh, |conns| {
            let sconn = conns
                .get("session/session.db")
                .copied()
                .ok_or_else(|| anyhow::anyhow!("找不到或无密钥打开 session/session.db"))?;
            let refs: Vec<(&str, &Connection)> = shard_rels
                .iter()
                .filter_map(|rel| conns.get(rel.as_str()).map(|c| (rel.as_str(), *c)))
                .collect();
            query::message_changes_with_conns(loaded.ctx.wxid(), sconn, &refs, &opts)
        })
    })
    .await
    .map(Json)
}

async fn contacts(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
    Query(q): Query<ContactsQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let loaded = require_db_for(&state, acct_sel.as_deref()).await?;
    let limit = q.limit.clamp(1, 100_000);
    let search = (!q.search.trim().is_empty()).then_some(q.search);
    run_blocking(move || {
        if q.detail {
            let mut list = loaded.pool.with_shard(
                &loaded.ctx,
                "contact/contact.db",
                q.fresh,
                |conn, _| {
                    query::contact_details_conn(conn, loaded.ctx.wxid(), search.as_deref(), limit)
                },
            )?;
            if q.enrich {
                query::enrich_contacts_relation(&loaded.ctx, &mut list);
            }
            Ok(serde_json::to_value(list)?)
        } else {
            let list = loaded.pool.with_shard(
                &loaded.ctx,
                "contact/contact.db",
                q.fresh,
                |conn, _| query::contacts_conn(conn, search.as_deref(), limit),
            )?;
            Ok(serde_json::to_value(list)?)
        }
    })
    .await
    .map(Json)
}

async fn groups(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
    Query(q): Query<FreshOnly>,
) -> Result<Json<Vec<wx_db_types::Group>>, ApiError> {
    let loaded = require_db_for(&state, acct_sel.as_deref()).await?;
    run_blocking(move || {
        loaded
            .pool
            .with_shard(&loaded.ctx, "contact/contact.db", q.fresh, |conn, _| {
                query::groups_conn(conn)
            })
    })
    .await
    .map(Json)
}

async fn group_detail(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
    Path(group): Path<String>,
    Query(q): Query<FreshOnly>,
) -> Result<Json<wx_db_types::GroupDetail>, ApiError> {
    let loaded = require_db_for(&state, acct_sel.as_deref()).await?;
    let gname = group.clone();
    let res = run_blocking(move || {
        loaded
            .pool
            .with_shard(&loaded.ctx, "contact/contact.db", q.fresh, |conn, _| {
                query::group_detail_conn(conn, &group)
            })
    })
    .await?;
    res.map(Json)
        .ok_or_else(|| ApiError::not_found(format!("group {gname} not found")))
}

async fn group_members(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
    Path(group): Path<String>,
    Query(q): Query<MembersQuery>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let loaded = require_db_for(&state, acct_sel.as_deref()).await?;
    run_blocking(move || {
        loaded
            .pool
            .with_shard(&loaded.ctx, "contact/contact.db", q.fresh, |conn, _| {
                if q.detail {
                    let rows =
                        query::group_members_detailed_conn(conn, loaded.ctx.wxid(), &group)?;
                    Ok(serde_json::to_value(rows)?)
                } else {
                    let rows = query::group_members_conn(conn, &group)?;
                    Ok(serde_json::to_value(rows)?)
                }
            })
    })
    .await
    .map(Json)
}

async fn labels(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
    Query(q): Query<FreshOnly>,
) -> Result<Json<Vec<wx_db_types::Label>>, ApiError> {
    let loaded = require_db_for(&state, acct_sel.as_deref()).await?;
    run_blocking(move || {
        loaded
            .pool
            .with_shard(&loaded.ctx, "contact/contact.db", q.fresh, |conn, _| {
                query::labels_conn(conn)
            })
    })
    .await
    .map(Json)
}

async fn friend_requests(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
    Query(q): Query<FriendRequestsQuery>,
) -> Result<Json<Vec<wx_db_types::FriendRequest>>, ApiError> {
    let loaded = require_db_for(&state, acct_sel.as_deref()).await?;
    let limit = q.limit.clamp(1, 500);
    run_blocking(move || {
        let shard_rels = loaded.ctx.message_shard_rels();
        let mut all_rels: Vec<&str> = Vec::with_capacity(2 + shard_rels.len());
        all_rels.push("general/general.db");
        all_rels.push("contact/contact.db");
        for rel in &shard_rels {
            all_rels.push(rel.as_str());
        }
        loaded.pool.with_shards(&loaded.ctx, &all_rels, q.fresh, |conns| {
            let gconn = conns.get("general/general.db").copied();
            let cconn = conns.get("contact/contact.db").copied();
            let refs: Vec<&Connection> = shard_rels
                .iter()
                .filter_map(|rel| conns.get(rel.as_str()).copied())
                .collect();
            query::friend_requests_with_conns(loaded.ctx.wxid(), gconn, cconn, &refs, limit)
        })
    })
    .await
    .map(Json)
}

async fn favorites(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
    Query(q): Query<FavoritesQuery>,
) -> Result<Json<Vec<wx_db_types::FavoriteItem>>, ApiError> {
    let loaded = require_db_for(&state, acct_sel.as_deref()).await?;
    let limit = q.limit.clamp(1, 500);
    let kind = q.kind;
    let search = (!q.search.trim().is_empty()).then_some(q.search);
    run_blocking(move || {
        loaded
            .pool
            .with_shard(&loaded.ctx, "favorite/favorite.db", q.fresh, |conn, _| {
                query::favorites_conn(conn, kind.as_deref(), search.as_deref(), limit)
            })
    })
    .await
    .map(Json)
}

async fn moments(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
    Query(q): Query<MomentsQuery>,
) -> Result<Json<Vec<wx_db_types::Moment>>, ApiError> {
    let loaded = require_db_for(&state, acct_sel.as_deref()).await?;
    let limit = q.limit.clamp(1, 500);
    run_blocking(move || {
        loaded.pool.with_shards(
            &loaded.ctx,
            &["sns/sns.db", "contact/contact.db"],
            q.fresh,
            |conns| {
                let sconn = conns
                    .get("sns/sns.db")
                    .copied()
                    .ok_or_else(|| anyhow::anyhow!("找不到或无密钥打开 sns/sns.db"))?;
                let cconn = conns.get("contact/contact.db").copied();
                moment::moments_conn(
                    sconn,
                    cconn,
                    loaded.ctx.wxid(),
                    limit,
                    q.offset,
                    q.me,
                    q.keyword.as_deref(),
                )
            },
        )
    })
    .await
    .map(Json)
}

async fn moment_detail(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
    Path(tid): Path<i64>,
    Query(q): Query<FreshOnly>,
) -> Result<Json<wx_db_types::Moment>, ApiError> {
    let loaded = require_db_for(&state, acct_sel.as_deref()).await?;
    let res = run_blocking(move || {
        loaded.pool.with_shards(
            &loaded.ctx,
            &["sns/sns.db", "contact/contact.db"],
            q.fresh,
            |conns| {
                let sconn = conns
                    .get("sns/sns.db")
                    .copied()
                    .ok_or_else(|| anyhow::anyhow!("找不到或无密钥打开 sns/sns.db"))?;
                let cconn = conns.get("contact/contact.db").copied();
                moment::moment_conn(sconn, cconn, tid)
            },
        )
    })
    .await?;
    res.map(Json)
        .ok_or_else(|| ApiError::not_found(format!("moment tid={tid} not found")))
}

async fn moment_interactions(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
    Query(q): Query<InteractionsQuery>,
) -> Result<Json<wx_db_types::MomentInteractionsPayload>, ApiError> {
    let loaded = require_db_for(&state, acct_sel.as_deref()).await?;
    let limit = q.limit.clamp(1, 500);
    run_blocking(move || {
        loaded
            .pool
            .with_shard(&loaded.ctx, "sns/sns.db", q.fresh, |sconn, _| {
                let items = moment::interactions_conn(sconn, limit, q.unread)?;
                let unread_count = moment::unread_count_conn(sconn)?;
                Ok(wx_db_types::MomentInteractionsPayload {
                    items,
                    unread_count,
                })
            })
    })
    .await
    .map(Json)
}

async fn media_download(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
    Path((kind, chat, local_id)): Path<(String, String, i64)>,
    Query(q): Query<MediaQuery>,
) -> Result<Response, ApiError> {
    let loaded = require_db_for(&state, acct_sel.as_deref()).await?;
    let tier = q.tier.clone();
    let exported = tokio::task::spawn_blocking(move || {
        loaded
            .ctx
            .export_media_bytes(&kind, &chat, local_id, tier.as_deref())
    })
    .await
    .map_err(|e| ApiError::internal(format!("media task failed: {e}")))?
    .map_err(|e| ApiError::not_found(e.to_string()))?;

    let mut resp = Response::new(Body::from(exported.bytes));
    *resp.status_mut() = StatusCode::OK;
    if let Ok(ct) = HeaderValue::from_str(&exported.mime) {
        resp.headers_mut().insert(header::CONTENT_TYPE, ct);
    }
    let disp = format!(
        "inline; filename=\"{}\"",
        exported.filename.replace(['"', '\\'], "_")
    );
    if let Ok(cd) = HeaderValue::from_str(&disp) {
        resp.headers_mut().insert(header::CONTENT_DISPOSITION, cd);
    }
    if let Some(t) = exported.tier {
        if let Ok(hv) = HeaderValue::from_str(&t) {
            resp.headers_mut().insert("X-Media-Tier", hv);
        }
    }
    Ok(resp)
}

// ---------------------------------------------------------------------------
// SSE Streams
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum SseFilter {
    Messages,
    FriendRequests,
    All,
}

impl SseFilter {
    fn accepts(self, ev: &DbEvent) -> bool {
        match self {
            Self::Messages => matches!(
                ev,
                DbEvent::Message { .. } | DbEvent::Gap { .. } | DbEvent::DbReady { .. }
            ),
            Self::FriendRequests => {
                matches!(ev, DbEvent::FriendRequest { .. } | DbEvent::DbReady { .. })
            }
            Self::All => true,
        }
    }
}

async fn sse_stream(
    state: Arc<ServiceState>,
    filter: SseFilter,
    account_selector: Option<String>,
) -> Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>> {
    let resolved_filter = match account_selector
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => {
            let (canon, _wxid) = state.resolve_selector_identity(raw).await;
            Some((canon, raw.to_string()))
        }
        None => None,
    };

    let rx = state.subscribe_events();
    let stream = BroadcastStream::new(rx).filter_map(move |item| match item {
        Ok(bcast) if filter.accepts(&bcast.event) => {
            if let Some((ref canon, ref raw)) = resolved_filter {
                let matched = canon.as_deref() == Some(bcast.account.as_str())
                    || bcast.account == *raw
                    || bcast.wxid == *raw
                    || bcast.account.starts_with(raw.as_str());
                if !matched {
                    return None;
                }
            }
            let name = bcast.event.event_name();
            let json = match serde_json::to_value(&bcast.event) {
                Ok(mut val) => {
                    if let Some(obj) = val.as_object_mut() {
                        if !bcast.account.is_empty() {
                            obj.entry("account".to_string())
                                .or_insert_with(|| serde_json::Value::String(bcast.account.clone()));
                        }
                        if !bcast.wxid.is_empty() {
                            obj.entry("wxid".to_string())
                                .or_insert_with(|| serde_json::Value::String(bcast.wxid.clone()));
                        }
                    }
                    serde_json::to_string(&val).unwrap_or_else(|_| "{}".to_string())
                }
                Err(_) => "{}".to_string(),
            };
            Some(Ok(Event::default().event(name).data(json)))
        }
        Ok(_) => None,
        Err(BroadcastStreamRecvError::Lagged(skipped)) => Some(Ok(Event::default()
            .event("lagged")
            .data(format!("{{\"skipped\":{skipped}}}")))),
    });
    Sse::new(stream).keep_alive(KeepAlive::default())
}

async fn sse_messages(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
) -> Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>> {
    sse_stream(state, SseFilter::Messages, acct_sel).await
}

async fn sse_friend_requests(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
) -> Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>> {
    sse_stream(state, SseFilter::FriendRequests, acct_sel).await
}

async fn sse_all(
    State(state): State<Arc<ServiceState>>,
    AccountParam(acct_sel): AccountParam,
) -> Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>> {
    sse_stream(state, SseFilter::All, acct_sel).await
}
