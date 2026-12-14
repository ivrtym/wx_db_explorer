<div align="right">

**简体中文（默认）** · [English（页面内切换）](#english) · [English Standalone (`README.en.md`)](./README.en.md)

</div>

<a id="zh-cn"></a>

# `wx_db_explorer` (`wx-db`)

基于 Rust 构建的**微信 4.x（Linux）本地只读数据库引擎、事件驱动 HTTP/UDS & SSE 微服务与内置 Web 查询台**。

- **只读无侵入**：仅读取 SQLCipher4 密文库与 `-wal` 增量文件，不注入、不修改微信客户端进程及 `xwechat_files/` 目录。
- **原生多账号**：支持同机多账号目录并发发现（`discover_accounts`）、密钥/图片密钥/解密库按账号隔离（`accounts/<account>/`）、多账号并发 `inotify` 监听、`?account=` / `X-Wx-Account` 按需路由、服务默认账号热切换及自账号昵称/微信号/头像展示。
- **高性能引擎**：页级零堆分配原地解密（`decrypt_page_into`）、基于 `PRAGMA schema_version` 的 O(1) 增量 WAL 合并（`try_incremental_wal`）、跨分片连接池有序复用（`DbPool::with_shards` + `prepare_cached`）、`/proc/<pid>/mem` 主进程优先与单遍多模式扫描（`find_all_multi`）。
- **语义清晰隔离**：严格区分微信客户端 **UI 未读红点**（`ui_unread` / `GET /v1/ui-unread`）与**上游业务消费游标**（`GET /v1/messages/changes` 与 SSE 事件流），避免点开窗口清零红点导致上游漏消息。

---

## 界面预览

> 本地内置单页 Web 查询台（`/ui`）与 Swagger OpenAPI 3.0.3 文档（`/swagger`）：

| 多账号切换与群聊消息时间线 | 联系人关系解码与分类 |
| :---: | :---: |
| ![多账号切换与群聊消息时间线](./screenshots/截图%202026-12-14%2011-40-38.webp) | ![联系人关系解码与分类](./screenshots/截图%202026-12-14%2011-42-24.webp) |

<details>
<summary>📖 展开查看 Swagger UI（OpenAPI 3.0.3 交互文档）截图</summary>

![Swagger OpenAPI 3.0.3 接口文档](./screenshots/截图%202026-12-14%2011-34-05.webp)

</details>

---

## 目录

1. [工作区结构与模块分层](#1-工作区结构与模块分层)
2. [快速开始（CLI / 服务 / Web 查询台）](#2-快速开始)
3. [HTTP / UDS 接口与多账号路由](#3-http--uds-接口与多账号路由)
4. [二次开发指南](#4-二次开发指南)
5. [打包分发、运行要求与开源许可](#5-打包分发运行要求与开源许可)
6. [🌐 English Documentation (In-Page Toggle / 页面内切换英文版)](#english)

---

## 1. 工作区结构与模块分层

```text
wx-db (Cargo Workspace)
├── Cargo.toml                  # 工作区配置（[profile.dev.package."*"] opt-level=2；Release LTO）
├── LICENSE                     # Apache-2.0 协议
├── scripts/release.sh          # 一键打包 wx_db_explorer + wx-db-service + 文档 + LICENSE
└── crates/
    ├── wx-db-types/            # 纯可序列化契约 DTO 与 DbEvent（零 SQLite / OS 依赖）
    ├── wx_db_explorer/         # 核心解密、解码、媒体导出、查询引擎、增量同步与 CLI
    │   └── src/
    │       ├── lib.rs          # 库门面：discover_accounts / open_ctx_for_account / open_ctx
    │       ├── paths.rs        # xwechat_files 探测、多账号枚举、跳过 *_fts.db
    │       ├── proc.rs         # /proc/<pid>/mem 扫描（wechat/weixin 优先、find_all_multi）
    │       ├── keys.rs         # WCDB Config Cipher 提取、页 1 HMAC 验真、分账号 keys.json
    │       ├── crypto.rs       # 零分配 decrypt_page_into + 按 salt 过滤合帧 merge_wal
    │       ├── store.rs        # 解密缓存（STAMP_VERSION=4）、增量 WAL 快路径、open_current
    │       ├── decode/         # Protobuf wire 解析、扩展字段记录、zstd XML 消息解析
    │       ├── media/          # V1/V2 .dat 解密、cfgDword 派生图片密钥、纯内存 export_media_bytes
    │       ├── query/          # shard / session / message / changes / contact / relation / friend_request / favorite
    │       ├── moment.rs       # 朋友圈时间线、互动通知与本地 SNS 图片尺寸消歧导出
    │       ├── sync.rs         # 断点续采 Collector、Tailer 与维度键哈希 diff
    │       └── cli/            # Clap 命令行入口（accounts / doctor / sessions / collect / tail ...）
    └── wx-db-service/          # 事件驱动 Axum UDS/HTTP & SSE 微服务 + 内置 Web 控制台
        ├── src/
        │   ├── main.rs         # 缓存秒启（try_init_cached_only）-> 立即监听 UDS/HTTP -> 后台协程
        │   ├── state.rs        # 多账号 ServiceState、DbPool（with_shard/with_shards）、Lazy Init
        │   ├── watcher.rs      # 每账号独立并发 inotify + Debouncer + DeltaExtractor
        │   └── server.rs       # Axum 路由、AccountParam 提取器、SSE 过滤、Swagger/OpenAPI
        ├── assets/
        │   ├── explorer.html   # 内置单页查询台（多账号切换、聊天气泡、SSE 监控、交互式 API 文档）
        │   └── openapi.yaml    # OpenAPI 3.0.3 规范文档（v0.3.0）
        └── tests/service_integration.rs  # Lazy Init / 多账号切换与并发 SSE / WAL 端到端集成测试
```

> **关于 `*_fts.db`**：`contact_fts.db`、`message_fts.db`、`favorite_fts.db` 使用了 WCDB 自定义分词器 `MMFtsTokenizer`，系统 SQLite 无法直接打开，且本身是检索索引而非数据源，[`walk_collect`](crates/wx_db_explorer/src/paths.rs) 会自动跳过。

---

## 2. 快速开始

### 环境要求
- **仅支持 Linux**：依赖 `/proc/<pid>/mem`、Linux `inotify` 与 Unix `0600` 权限位；其他系统会在编译期触发 `compile_error!`。
- **首次取密钥权限**：首次解锁需要 `root`、`CAP_SYS_PTRACE` 或 `kernel.yama.ptrace_scope=0`（且目标微信账号处于登录状态）；命中缓存后可脱离微信进程直接启动。
- **零外部 SQLite 依赖**：`rusqlite` 开启 `bundled` 静态编入，无需系统安装 `libsqlite3`。

### 编译与测试

```bash
# 运行工作区全量单测与集成测试（38 项测试）
cargo test --workspace

# 编译 Release 优化版二进制（wx_db_explorer 与 wx-db-service）
cargo build --release --workspace
```

### CLI 用法（`wx_db_explorer`）

```bash
B=./target/release/wx_db_explorer

# 枚举本机发现的所有微信账号（按 db_storage 最新活跃度倒序）
$B accounts
$B accounts --json

# 指定目标账号（支持目录名、wxid 或目录前缀）
$B --account <目录名或wxid> doctor
$B sessions --limit 20
$B messages <会话username> --limit 50 --json
$B contacts --search 关键词 --limit 100
$B groups
$B members <群ID@chatroom>
$B labels
$B favorites --kind mini_program --limit 50
$B moments --limit 20
$B interactions --unread

# 媒体解密与导出
$B image-key
$B images <会话username> --limit 20 --out ./imgs --tier best
$B media <会话username> --kind all --out ./media
$B decrypt-dat path/to/xxx.dat --out out.jpg

# 增量采集与准实时监听（JSONL / SQLite）
$B collect messages --all --out msgs.jsonl --state state.json
$B collect diff --state dim.json --update
$B tail --all --state tail.json
```

### 启动本地服务与 Web 查询台（`wx-db-service`）

```bash
# 默认同时监听 UDS（$XDG_RUNTIME_DIR/wx-db.sock）与 HTTP（127.0.0.1:9101）
cargo run --release -p wx-db-service --bin wx-db-service

# 常用参数 / 环境变量
./target/release/wx-db-service \
  --db-dir ~/文档/xwechat_files \
  --account <默认活动账号> \
  --socket /run/user/$(id -u)/wx-db.sock \
  --listen 127.0.0.1:9101 \
  --debounce-ms 80 \
  --ceiling-ms 300 \
  --sweep-secs 20
```

- **Web 查询台**：<http://127.0.0.1:9101/>（或 `/ui`）
- **Swagger 文档页**：<http://127.0.0.1:9101/swagger>
- **OpenAPI 契约**：`/v1/openapi.json`、`/v1/openapi.yaml`

---

## 3. HTTP / UDS 接口与多账号路由

所有查询、诊断、媒体下载与 SSE 接口均支持：
- **多账号精准路由**：通过 Query `?account=<目录名|wxid|alias|前缀>` 或请求头 `X-Wx-Account` 指定目标账号；省略时默认访问当前活动账号。
- **强一致旁路读**：查询接口附加 `?fresh=true` 会跳过 `DbPool` 缓存，即时执行源库+WAL 一致性快照（`Ctx::open_current`）。

| 分类 | 方法与路径 | 说明 |
|---|---|---|
| **账号管理** | `GET /v1/accounts` | 列出所有发现账号，返回 `ready`、`active`、`nick_name`、`alias`、`avatar_url`、`keys_ok/db_files` |
| **账号管理** | `POST /v1/accounts/{account}/activate` | 切换服务端默认活动账号 |
| **账号管理** | `POST /v1/accounts/switch` | 通过 `?account=` 或 JSON `{"account":"..."}` 切换默认活动账号 |
| **系统控制** | `GET /healthz` | 恒返回 `200`，含默认账号及全部账号摘要 |
| **系统控制** | `GET /v1/doctor` | 返回库数量、密钥覆盖率、缓存路径与缺失列表（未就绪返回 `503 DB_NOT_READY`） |
| **系统控制** | `POST /v1/reload` | 触发重新探测与密钥加载（传 `?account=` 仅重载单账号，不传重载全部） |
| **会话消息** | `GET /v1/sessions` | 会话列表（`?limit=&detail=&include_hidden=&fresh=`） |
| **会话消息** | `GET /v1/ui-unread` | **仅微信客户端 UI 红点未读会话与消息切片**（`ui_unread > 0`；**勿用于上游业务判断**） |
| **会话消息** | `GET /v1/messages` | 按会话查询最近消息（`?chat=&limit=&detail=&fresh=`） |
| **会话消息** | `GET /v1/messages/changes` | **全局增量游标分页**（基于 `(sort_seq, chat, local_id)`，支持 `?cursor=&after_seq=&seed=&limit=&kinds=&since=&until=&include_hidden=`） |
| **联系人/群** | `GET /v1/contacts` | 联系人查询（`?search=&limit=&detail=&enrich=&fresh=`，`detail=false` 亦返回 `small_head_url`） |
| **联系人/群** | `GET /v1/groups`, `/v1/groups/{group}`, `/v1/groups/{group}/members` | 群列表、群详情与群内昵称解码列表 |
| **联系人/群** | `GET /v1/labels` | 联系人标签 |
| **社交/收藏** | `GET /v1/friend-requests` | 合并 `FMessageTable`、`fmessage`、`stranger` 并裁决验证状态 |
| **社交/收藏** | `GET /v1/favorites` | 收藏条目（含小程序 appid/pagepath 与标签） |
| **朋友圈** | `GET /v1/moments`, `/v1/moments/{tid}`, `/v1/moments/interactions` | 朋友圈时间线、详情与互动通知 |
| **媒体流** | `GET /v1/media/{kind}/{chat}/{local_id}` | 纯内存解密并流式返回 `image` / `voice` / `video` / `file`（`?tier=original\|mid\|thumb`） |
| **实时事件** | `GET /v1/events/messages`, `/v1/events/friend-requests`, `/v1/events/all` | SSE 实时事件流（JSON 顶层均携带 `account` 与 `wxid`，支持 `?account=` 过滤） |

---

## 4. 二次开发指南

### 4.1 作为 Rust 库嵌入上游项目

1. **轻量契约依赖（推荐给中控/工作流引擎/HTTP 客户端）**
   只引入 `wx-db-types`，零 `rusqlite`、`aes`、`libc` 依赖，方便跨服务复用类型与事件契约：
   ```rust
   use wx_db_types::{AccountSummary, AccountsResponse, DbEvent, MessageChangesPage, MessageDetail};
   ```
   并通过 Unix Domain Socket（`/run/user/<uid>/wx-db.sock`）或 HTTP 调用 `wx-db-service`。

2. **进程内直连嵌入（同容器/同宿主机只读工具）**
   直接依赖 `wx_db_explorer`：
   ```rust
   use wx_db_explorer::query::{message_changes, MessageChangesOpts};

   let (_root, accounts) = wx_db_explorer::discover_accounts(None)?;
   let (ctx, _warn) = wx_db_explorer::open_ctx_for_account(&accounts[0], None)?;

   // 获取当前会话自账号档案 (nick_name, alias, avatar_url)
   let (nick, alias, avatar) = ctx.self_profile();

   // 全局游标锚定与增量分页
   let seed = message_changes(&ctx, &MessageChangesOpts {
       seed: true,
       limit: 1,
       ..Default::default()
   })?;

   // 纯内存解密图片/语音/视频/文件（零临时文件）
   let media = ctx.export_media_bytes("image", "wxid_peer", 101, Some("original"))?;
   ```

### 4.2 上游自动化/业务接入最佳实践

1. **严禁使用 `ui_unread` / `GET /v1/ui-unread` 驱动业务状态**
   - `SessionTable.unread_count` 仅反映微信客户端界面红点。用户在电脑/手机点看聊天或 UI 自动化切换窗口时，红点会立刻清零；依赖 `ui_unread > 0` 会导致上游漏消息。
   - **正确接入链路**：
     1. 首次启动调用 `GET /v1/messages/changes?seed=true` 记录 `next_cursor` 作为业务基线水位；
     2. 订阅 `SSE /v1/events/messages?account=<id>` 接收实时新消息，由上游在消费完成后持久化推进自己的 `cursor`；
     3. 断线重连或服务重启后，拿本地持久化的 `cursor` 调 `GET /v1/messages/changes?cursor=<saved>` 无缝补齐遗漏消息。
2. **发送/操作后的实时核验请传 `?fresh=true`**
   - 默认查询走 `DbPool` 分片长连接缓存（最快 `<1ms`），由 `inotify` 防抖 80ms 后刷新；
   - 当上游刚执行完发送消息、通过好友等操作并需立刻在数据库侧验证落库结果时，直接带 `?fresh=true` 触发即时增量 WAL 快照校验。

### 4.3 扩展新数据表 / 新接口 / 新 SSE 事件标准步骤

假设你要为某个尚未暴露的表（例如新的消息扩展字段或业务库表）新增 API：

1. **定义契约（`crates/wx-db-types/src/lib.rs`）**
   - 新增带 `#[derive(Serialize, Deserialize, Debug, Clone)]` 的 DTO；
   - 如需 SSE 实时推送，在 `DbEvent` 枚举新增变体并补充 `DbEvent::event_name()`。
2. **实现纯查询原语（`crates/wx_db_explorer/src/query/`）**
   - 按 `pub fn foo_conn(conn: &Connection, ...) -> Result<...>` 编写无状态连接函数，尽量使用 `conn.prepare_cached(...)` 以复用连接池编译缓存；
   - 再在 `Ctx`（`query/mod.rs`）提供便捷包装方法；
   - **注意**：读取消息表时必须按分片隔离——`local_id` 仅单分片唯一，发送者 ID 必须查**当前分片**的 `Name2Id`。
3. **接入连接池与路由（`crates/wx-db-service/src/`）**
   - 在 `server.rs` 注册路由，在 Handler 参数加入 `AccountParam(acct_sel)`，通过 `require_db_for(&state, acct_sel.as_deref()).await?` 解析目标账号；
   - 单库查询使用 `loaded.pool.with_shard(&loaded.ctx, "rel/foo.db", q.fresh, ...)`；
   - 跨多库查询务必使用 `loaded.pool.with_shards(&loaded.ctx, &rels, q.fresh, ...)` 一次性按字典序借用连接，禁止嵌套多次 `with_shard` 以免死锁；
   - 所有同步 SQLite 操作放入 `run_blocking(move || ...)` 避免阻塞 Tokio 执行器；
   - 如需实时推送，在 `watcher.rs` 的 `DeltaExtractor::process_dirty_rels` 中判定对应 `db_rel` 变脏后提取增量并调用 `state.emit_account_event(acct, wxid, ev)`。
4. **同步 OpenAPI 与集成测试**
   - 在 `assets/openapi.yaml` 补充路径（并引用 `#/components/parameters/AccountParam` 与 `#/components/parameters/FreshParam`）；
   - 如涉及 Web UI 展示，同步更新 `assets/explorer.html`；
   - 运行 `cargo test --workspace`（`tests/service_integration.rs` 会校验 `openapi.yaml` 路由覆盖完整度）。

### 4.4 缓存与目录约定

- **账号 DB 密钥缓存**：`~/.local/share/wx_db_explorer/accounts/<account>/keys.json`（权限 `0600`，按页 1 salt+HMAC 验真；首次迁移时兼容读取旧路径 `keys.json`）。
- **账号图片密钥缓存**：`~/.local/share/wx_db_explorer/accounts/<account>/image_key.json`（优先通过内存 `cfgDword` + `wxid` MD5 派生，无需在微信里点开图片）。
- **明文解密缓存副本**：`~/.local/share/wx_db_explorer/db/<account>/`（`.stamp` 版本 `STAMP_VERSION = 4` 记录主库/WAL 状态；增量合并与全量解密均先写临时文件校验后再原子 `rename`）。

---

## 5. 打包分发、运行要求与开源许可

```bash
# 一键生成包含 wx_db_explorer、wx-db-service、文档与 LICENSE 的分发包
sh scripts/release.sh
# 输出产物：dist/wx_db_explorer-<version>-<target>.tar.gz + sha256
```

- 需要完全静态链接 musl 二进制可执行：
  `cargo build --release --workspace --target x86_64-unknown-linux-musl`
- **开源许可**：[Apache License 2.0](./LICENSE)

---

<a id="english"></a>

<details>
<summary>🌐 Switch to English / 切换到英文版（点击此处在页面内展开完整英文文档与二次开发指南）</summary>

<br/>

# `wx_db_explorer` (`wx-db`) — English Edition

A pure-Rust, read-only WeChat 4.x local database engine, event-driven HTTP/UDS & SSE microservice, and built-in Web Query Console for Linux.

- **100% Read-Only & Non-Intrusive**: Reads SQLCipher4 databases and `-wal` sidecars directly; never injects into or modifies the WeChat client process or `xwechat_files/`.
- **Native Multi-Account**: Automatic multi-account discovery (`discover_accounts`), per-account key/media/decrypted DB isolation (`accounts/<account>/`), parallel Linux `inotify` watchers across active accounts, `?account=` / `X-Wx-Account` request routing, default account hot-switching, and self profile (`nick_name`, `alias`, `avatar_url`).
- **High-Performance Engine**: Zero-heap-allocation in-place page decryption (`decrypt_page_into`), O(1) schema-checked incremental WAL merge (`try_incremental_wal`), deadlock-free pooled shard access (`DbPool::with_shards` + `prepare_cached`), and primary-process-first `/proc/<pid>/mem` scanning (`find_all_multi`).
- **UI Unread vs. Business Ingestion Separation**: Clearly separates WeChat client UI red-badge state (`ui_unread` / `GET /v1/ui-unread`) from cursor-based incremental ingestion (`GET /v1/messages/changes` & SSE).

## Screenshots

| Multi-Account Switcher & Chat Timeline (`/ui`) | Contacts & Relation Classification (`/ui`) |
| :---: | :---: |
| ![Multi-Account Switcher & Chat Timeline](./screenshots/截图%202026-12-14%2011-40-38.webp) | ![Contacts & Relation Classification](./screenshots/截图%202026-12-14%2011-42-24.webp) |

![Swagger OpenAPI 3.0.3 Docs](./screenshots/截图%202026-12-14%2011-34-05.webp)

## Architecture Overview

- `crates/wx-db-types`: Pure `serde` DTOs & `DbEvent` contracts (zero SQLite or OS dependencies).
- `crates/wx_db_explorer`: Decryption (`crypto.rs`, `store.rs`), key & process discovery (`paths.rs`, `proc.rs`, `keys.rs`), decoders (`decode/`), media export (`media/`), query facades (`query/`), moments (`moment.rs`), sync (`sync.rs`), and CLI (`cli/`).
- `crates/wx-db-service`: Axum UDS/HTTP & SSE microservice (`state.rs`, `watcher.rs`, `server.rs`), embedded Web Console (`assets/explorer.html`), OpenAPI 3.0.3 (`assets/openapi.yaml` + `/swagger`), and integration tests (`tests/service_integration.rs`).

## Quick Start

```bash
# Run all tests (38 unit & integration tests)
cargo test --workspace

# Build release binaries (LTO + stripped via scripts/release.sh)
cargo build --release --workspace

# CLI multi-account & query examples
./target/release/wx_db_explorer accounts
./target/release/wx_db_explorer --account <dir_or_wxid> doctor
./target/release/wx_db_explorer sessions --limit 20

# Start HTTP (127.0.0.1:9101) + UDS ($XDG_RUNTIME_DIR/wx-db.sock) + Web UI
cargo run --release -p wx-db-service --bin wx-db-service
```

## Key API Endpoints

All endpoints accept `?account=<dir|wxid|alias|prefix>` (or header `X-Wx-Account`) and query endpoints accept `?fresh=true` for live WAL snapshot reads:

- **Accounts**: `GET /v1/accounts`, `POST /v1/accounts/{account}/activate`, `POST /v1/accounts/switch`
- **System**: `GET /healthz`, `GET /v1/doctor`, `POST /v1/reload`, `GET /swagger`, `GET /v1/openapi.json`
- **Messages**: `GET /v1/sessions`, `GET /v1/ui-unread` *(UI red-badge only)*, `GET /v1/messages`, `GET /v1/messages/changes` *(composite cursor `(sort_seq, chat, local_id)`)*
- **Contacts & Social**: `GET /v1/contacts`, `GET /v1/groups`, `GET /v1/groups/{group}`, `GET /v1/groups/{group}/members`, `GET /v1/labels`, `GET /v1/friend-requests`, `GET /v1/favorites`
- **Moments & Media**: `GET /v1/moments`, `GET /v1/moments/{tid}`, `GET /v1/moments/interactions`, `GET /v1/media/{kind}/{chat}/{local_id}` *(RAM-only decrypted streaming)*
- **Live SSE**: `GET /v1/events/messages`, `GET /v1/events/friend-requests`, `GET /v1/events/all` *(each JSON payload carries top-level `account` & `wxid`)*

## Secondary Development Guide

1. **Contract-Only Consumers**: Depend on `wx-db-types` and talk over `$XDG_RUNTIME_DIR/wx-db.sock` or HTTP (`?account=` + SSE).
2. **Embedded Rust Consumers**: Depend on `wx_db_explorer` (`discover_accounts`, `open_ctx_for_account`, `query::message_changes`, `ctx.export_media_bytes`).
3. **Never Drive Business Logic from `ui_unread`**: Anchor with `GET /v1/messages/changes?seed=true`, consume live pushes via `SSE /v1/events/messages`, persist your own cursor, and recover gaps with `GET /v1/messages/changes?cursor=...`. Use `?fresh=true` after UI actions that need immediate read-after-write verification.
4. **Adding New Queries/Routes/Events**: Add DTO/event in `wx-db-types` → implement `*_conn(&Connection, ...)` using `prepare_cached` in `wx_db_explorer/src/query/` → wire route in `wx-db-service/src/server.rs` with `AccountParam`, `DbPool::with_shard` / `with_shards` (never nest `with_shard`), and `run_blocking` → update `DeltaExtractor` if real-time SSE is needed → update `assets/openapi.yaml` & run `cargo test --workspace`.

See full standalone English reference in [README.en.md](./README.en.md).

</details>
