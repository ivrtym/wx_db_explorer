**English** · [简体中文](./README.md)

# `wx_db_explorer` (`wx-db`)

A pure-Rust, read-only WeChat 4.x local database engine, event-driven HTTP/UDS & SSE microservice, and built-in Web Query Console for Linux.

- **100% Read-Only & Non-Intrusive**: Reads SQLCipher4 databases and `-wal` files directly; never injects into or modifies the WeChat client process or `xwechat_files/`.
- **Native Multi-Account**: Concurrent account discovery (`discover_accounts`), isolated key/media/decrypted DB caches per account (`accounts/<account>/`), parallel Linux `inotify` watchers across active accounts, `?account=` / `X-Wx-Account` request routing, and live self-profile (`nick_name`, `alias`, `avatar_url`).
- **Real-Time & Consistent**: Incremental WAL page merge (`try_incremental_wal`), zero-heap-allocation page decryption (`decrypt_page_into`), shared `DbPool` across shards (`with_shards`), `?fresh=true` read-after-write bypass (`open_current`), and SSE domain event streaming.
- **UI Unread vs. Business Ingestion Separation**: Clearly isolates WeChat desktop UI red-badge state (`ui_unread` / `GET /v1/ui-unread`) from cursor-based business ingestion (`GET /v1/messages/changes` & SSE streams).

---

## Screenshots

| Multi-Account Switcher & Chat Timeline (`/ui`) | Contacts & Relation Classification (`/ui`) |
| :---: | :---: |
| ![Multi-Account Switcher & Chat Timeline](./screenshots/截图%202026-12-14%2011-40-38.webp) | ![Contacts & Relation Classification](./screenshots/截图%202026-12-14%2011-42-24.webp) |

<details>
<summary>📖 Expand Swagger UI (OpenAPI 3.0.3 Interactive Docs) screenshot</summary>

![Swagger OpenAPI 3.0.3 Interactive Docs](./screenshots/截图%202026-12-14%2011-34-05.webp)

</details>

---

## 1. Workspace Architecture

```text
wx-db (Cargo Workspace)
├── Cargo.toml                  # Workspace manifest ([profile.dev.package."*"] opt-level = 2 + LTO release)
├── scripts/release.sh          # Package wx_db_explorer + wx-db-service + docs + LICENSE
└── crates/
    ├── wx-db-types/            # Pure serde DTOs & DbEvent contracts (zero SQLite / OS dependencies)
    ├── wx_db_explorer/         # Core decryption, decode, media export, query engine, sync & CLI
    │   └── src/
    │       ├── paths.rs        # xwechat_files & multi-account discovery, *_fts.db exclusion
    │       ├── proc.rs         # /proc/<pid>/mem scan (wechat/weixin prioritized, find_all_multi)
    │       ├── keys.rs         # WCDB Config Cipher extraction, page-1 HMAC verify, per-account keys.json
    │       ├── crypto.rs       # Zero-alloc AES-256-CBC decrypt_page_into + salt-filtered merge_wal
    │       ├── store.rs        # Plaintext cache (STAMP_VERSION=4), try_incremental_wal, open_current
    │       ├── decode/         # Protobuf wire parser, records, zstd-compressed message XML
    │       ├── media/          # V1/V2 .dat AES+XOR decrypt, cfgDword key derive, RAM export_media_bytes
    │       ├── query/          # shard, session, message, changes, contact, relation, friend_request, favorite
    │       ├── moment.rs       # Moments timeline, interactions & cached SNS image disambiguation
    │       ├── sync.rs         # Incremental collector, tailer, checkpoints & dimension diff
    │       └── cli/            # Clap CLI (accounts, doctor, sessions, messages, collect, tail, ...)
    └── wx-db-service/          # Event-driven Axum UDS/HTTP & SSE daemon + embedded Web UI
        ├── src/
        │   ├── main.rs         # Fast cached-only startup -> immediate UDS/HTTP bind -> background watcher
        │   ├── state.rs        # Multi-account ServiceState, DbPool (with_shard/with_shards), Lazy Init
        │   ├── watcher.rs      # Per-account concurrent inotify + Debouncer + DeltaExtractor
        │   └── server.rs       # Axum routes, AccountParam extractor, SSE filter, OpenAPI/Swagger UI
        ├── assets/
        │   ├── explorer.html   # Single-file dark-mode Web Query Console + built-in API docs
        │   └── openapi.yaml    # OpenAPI 3.0.3 contract (v0.3.0)
        └── tests/service_integration.rs
```

> **Note on `*_fts.db`**: `contact_fts.db`, `message_fts.db`, and `favorite_fts.db` use WCDB's custom `MMFtsTokenizer` and are full-text search indexes rather than primary data sources, so [`walk_collect`](crates/wx_db_explorer/src/paths.rs) intentionally skips them.

---

## 2. Quick Start

### Prerequisites
- **Linux only** (depends on `/proc/<pid>/mem`, Linux `inotify`, and Unix `0600` file permissions; other OS targets fail fast with `compile_error!`).
- Rust toolchain (`cargo`, `rustc`). SQLite is statically compiled via `rusqlite` (`bundled`), requiring no external `libsqlite3`.
- First-time memory key extraction requires `root`, `CAP_SYS_PTRACE`, or `kernel.yama.ptrace_scope=0` while WeChat is logged in; subsequent runs use cached keys in `~/.local/share/wx_db_explorer/accounts/<account>/keys.json`.

### Build & Test

```bash
# Run all workspace unit & integration tests (38 tests)
cargo test --workspace

# Build optimized release binaries
cargo build --release --workspace
```

### CLI Usage (`wx_db_explorer`)

```bash
B=./target/release/wx_db_explorer

# Discover all local WeChat accounts & active status
$B accounts [--json]

# Target a specific account (by folder name, wxid, alias, or folder prefix)
$B --account <account_or_wxid> doctor
$B sessions --limit 20
$B messages <chat_username> --limit 50 --json
$B contacts --search "keyword" --limit 100
$B groups
$B members <group_id@chatroom>
$B labels
$B favorites --kind mini_program --limit 50
$B moments --limit 20
$B interactions --unread

# Media decryption (in-memory or to directory)
$B image-key
$B images <chat_username> --limit 20 --out ./imgs --tier best
$B media <chat_username> --kind all --out ./media
$B decrypt-dat path/to/file.dat --out decrypted.jpg

# Incremental collection & tailing (JSONL / SQLite)
$B collect messages --all --out msgs.jsonl --state state.json
$B collect diff --state dim.json --update
$B tail --all --state tail.json
```

### Local Service & Web Query Console (`wx-db-service`)

```bash
# Start UDS ($XDG_RUNTIME_DIR/wx-db.sock) + HTTP (127.0.0.1:9101)
cargo run --release -p wx-db-service --bin wx-db-service

# Optional CLI flags / environment variables
./target/release/wx-db-service \
  --db-dir ~/文档/xwechat_files \
  --account <default_account> \
  --socket /run/user/$(id -u)/wx-db.sock \
  --listen 127.0.0.1:9101 \
  --debounce-ms 80 \
  --ceiling-ms 300 \
  --sweep-secs 20
```

- **Web Query Console**: <http://127.0.0.1:9101/> (or `/ui`)
- **Swagger UI**: <http://127.0.0.1:9101/swagger>
- **OpenAPI Spec**: `/v1/openapi.json` and `/v1/openapi.yaml`

---

## 3. HTTP / UDS API Reference

Every read, diagnostic, media, and SSE endpoint supports:
- **`?account=<account|wxid|alias|prefix>`** or request header **`X-Wx-Account`** (defaults to the service's active account).
- **`?fresh=true`** on query endpoints to bypass `DbPool` and run an atomic WAL-merged snapshot (`Ctx::open_current`).

| Category | Method & Path | Description |
|---|---|---|
| **Accounts** | `GET /v1/accounts` | List all discovered accounts with `ready`, `active`, `nick_name`, `alias`, `avatar_url`, `keys_ok/db_files` |
| **Accounts** | `POST /v1/accounts/{account}/activate` | Switch default active account |
| **Accounts** | `POST /v1/accounts/switch` | Switch default active account via `?account=` or `{"account":"..."}` |
| **System** | `GET /healthz` | Always `200`; returns readiness & multi-account summary |
| **System** | `GET /v1/doctor` | Key & database match diagnostics (`503 DB_NOT_READY` if not ready) |
| **System** | `POST /v1/reload` | Force re-scan (`?account=` reloads one account; omitted reloads all) |
| **Messages** | `GET /v1/sessions` | Recent sessions (`?limit=&detail=&include_hidden=&fresh=`) |
| **Messages** | `GET /v1/ui-unread` | **Client UI red-badge sessions only** (`ui_unread > 0`; do not use for business ingestion) |
| **Messages** | `GET /v1/messages` | Chat messages (`?chat=&limit=&detail=&fresh=`) |
| **Messages** | `GET /v1/messages/changes` | **Global incremental cursor pagination** (`(sort_seq, chat, local_id)`, `?cursor=&after_seq=&seed=&limit=&kinds=&since=&until=&include_hidden=`) |
| **Contacts** | `GET /v1/contacts` | Contacts (`?search=&limit=&detail=&enrich=&fresh=`) |
| **Contacts** | `GET /v1/groups`, `/v1/groups/{group}`, `/v1/groups/{group}/members` | Groups & members (`?detail=&fresh=`) |
| **Contacts** | `GET /v1/labels` | Contact labels |
| **Social** | `GET /v1/friend-requests` | Merged `FMessageTable` + `fmessage` + `stranger` requests |
| **Social** | `GET /v1/favorites` | Favorites (`?kind=&search=&limit=&fresh=`) |
| **Moments** | `GET /v1/moments`, `/v1/moments/{tid}`, `/v1/moments/interactions` | Moments timeline & unread interactions |
| **Media** | `GET /v1/media/{kind}/{chat}/{local_id}` | Stream decrypted `image` / `voice` / `video` / `file` directly from RAM (`?tier=original\|mid\|thumb`) |
| **Events** | `GET /v1/events/messages`, `/v1/events/friend-requests`, `/v1/events/all` | Live SSE streams (`account` & `wxid` included in JSON payload; filterable via `?account=`) |

---

## 4. Secondary Development Guide

### 4.1 Embedding as a Rust Crate

1. **Upstream client / workflow service (no SQLite/OS coupling)**:
   Depend only on `wx-db-types`:
   ```rust
   use wx_db_types::{AccountSummary, DbEvent, MessageChangesPage, MessageDetail};
   ```
   All DTOs are plain `serde` structs decoupled from `rusqlite`, `aes`, and Linux `/proc`.

2. **Direct embedded read-only access (same Linux host/container)**:
   Depend on `wx_db_explorer`:
   ```rust
   let (_root, accounts) = wx_db_explorer::discover_accounts(None)?;
   let (ctx, _warn) = wx_db_explorer::open_ctx_for_account(&accounts[0], None)?;
   let page = wx_db_explorer::query::message_changes(&ctx, &wx_db_explorer::query::MessageChangesOpts {
       seed: true,
       limit: 100,
       ..Default::default()
   })?;
   let media = ctx.export_media_bytes("image", "wxid_peer", 42, Some("original"))?;
   ```

### 4.2 Upstream Business Integration Best Practices

1. **Never drive workflows from `ui_unread` / `GET /v1/ui-unread`**:
   `Session.ui_unread` reflects desktop/mobile UI badge state. Opening a chat window or reading on phone resets `unread_count` to `0` immediately.
2. **Use cursor + SSE + consumer watermark**:
   - On first startup, call `GET /v1/messages/changes?seed=true` to anchor `next_cursor`.
   - Subscribe to `GET /v1/events/messages?account=<id>` for millisecond-latency pushes.
   - Persist your own processed `cursor` on the upstream side; after reconnects or restarts, catch up losslessly with `GET /v1/messages/changes?cursor=<saved_cursor>`.
3. **Use `?fresh=true` for post-action verification**:
   After automating a UI action (e.g., sending a message or accepting a friend request), query `/v1/messages?fresh=true` or `/v1/friend-requests?fresh=true` to read a live WAL snapshot immediately without waiting for the watcher debounce window.

### 4.3 How to Extend (New Table / Endpoint / SSE Event)

1. **Contract (`crates/wx-db-types/src/lib.rs`)**:
   Define a serializable DTO (with `#[derive(Serialize, Deserialize, Debug, Clone)]`) and, if real-time push is needed, add a variant to `DbEvent` + `DbEvent::event_name()`.
2. **Pure Query (`crates/wx_db_explorer/src/query/`)**:
   Implement a connection-based `*_conn(conn: &Connection, ...)` function using `conn.prepare_cached(...)` so `DbPool` reuses compiled SQLite statements. Never assume global `local_id` uniqueness; always scope by `(shard, chat, local_id)` and use that shard's `Name2Id`.
3. **Service Wiring (`crates/wx-db-service/src/`)**:
   - Register the route in `server.rs`, extract `AccountParam(acct_sel)`, acquire connections via `loaded.pool.with_shard(...)` (single DB) or `loaded.pool.with_shards(...)` (multi-DB — locks shards in sorted `rel` order to guarantee deadlock freedom), and run SQLite work inside `run_blocking`.
   - If the new feature emits real-time events, update `DeltaExtractor::process_dirty_rels` in `watcher.rs` to trigger on the target `db_rel` and call `state.emit_account_event`.
4. **Docs & Tests**:
   Update `assets/openapi.yaml` and add coverage in `tests/service_integration.rs` (note: `swagger_and_openapi_endpoints_serve_complete_spec` verifies route parity against `openapi.yaml`).

### 4.4 Core Engineering Invariants

1. **Per-DB Key Isolation**: Each `.db` file has its own page-1 salt; keys must pass PBKDF2-HMAC-SHA512 verification.
2. **Shard-Scoped Identity**: `local_id` is unique only within a single message shard; `real_sender_id` must be resolved against that shard's own `Name2Id` table.
3. **Atomic Cache Swaps**: Decryption and incremental WAL merges always stage in temporary files and atomically `rename` into `~/.local/share/wx_db_explorer/db/<account>/`.
4. **Deadlock-Free Multi-Shard Locking**: Always pass all required `db_rel`s together into `DbPool::with_shards` rather than nesting separate `with_shard` calls.

---

## 5. Packaging & Distribution

```bash
sh scripts/release.sh
# -> dist/wx_db_explorer-<version>-<target>.tar.gz (includes wx_db_explorer, wx-db-service, README.md, README.en.md, LICENSE)
```

For fully static musl binaries:

```bash
cargo build --release --workspace --target x86_64-unknown-linux-musl
```

## License

Apache-2.0 ([LICENSE](./LICENSE))
