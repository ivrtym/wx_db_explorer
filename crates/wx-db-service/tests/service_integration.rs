//! Integration tests for `wx-db-service`:
//! - Lazy Init (`503 DB_NOT_READY` -> `200` after DB appears / reload)
//! - Real Linux `inotify` + `Debouncer` + WAL incremental decrypt + `DeltaExtractor` -> SSE events
//! - Pooled connection read & `?fresh=true` strong consistency
//! - Streaming in-memory media download `/v1/media/...`
//! - Unix Domain Socket & HTTP TCP serving

use aes::cipher::{BlockEncryptMut, KeyIvInit};
use cbc::Encryptor;
use hmac::{Hmac, Mac};
use md5::{Digest, Md5};
use pbkdf2::pbkdf2_hmac;
use rusqlite::Connection;
use sha2::Sha512;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};
use tokio::sync::Notify;
use wx_db_explorer::{store::Store, Ctx};
use wx_db_service::{build_router, run_watcher_loop, ServiceConfig, ServiceState};

const PAGE_SZ: usize = 4096;
const SALT_SZ: usize = 16;
const RESERVE_SZ: usize = 80;
const IV_SZ: usize = 16;

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "{prefix}_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn encrypt_page_for_test(plain_page: &[u8; PAGE_SZ], pgno: usize, key: &[u8; 32], salt: &[u8; 16]) -> Vec<u8> {
    let mut mac_salt = [0u8; SALT_SZ];
    for i in 0..SALT_SZ {
        mac_salt[i] = salt[i] ^ 0x3a;
    }
    let mut mac_key = [0u8; 32];
    pbkdf2_hmac::<Sha512>(key, &mac_salt, 2, &mut mac_key);

    let data_start = if pgno == 1 { SALT_SZ } else { 0 };
    let enc_end = PAGE_SZ - RESERVE_SZ;
    let iv = [0x42u8; IV_SZ];

    let mut page = vec![0u8; PAGE_SZ];
    if pgno == 1 {
        page[..SALT_SZ].copy_from_slice(salt);
    }
    let mut buf = plain_page[data_start..enc_end].to_vec();
    let enc = Encryptor::<aes::Aes256>::new(key.into(), &iv.into())
        .encrypt_padded_mut::<aes::cipher::block_padding::NoPadding>(
            &mut buf,
            plain_page[data_start..enc_end].len(),
        )
        .unwrap();
    page[data_start..enc_end].copy_from_slice(enc);
    page[enc_end..enc_end + IV_SZ].copy_from_slice(&iv);

    let mut mac = <Hmac<Sha512> as Mac>::new_from_slice(&mac_key).unwrap();
    mac.update(&page[data_start..enc_end + IV_SZ]);
    mac.update(&(pgno as u32).to_le_bytes());
    let tag = mac.finalize().into_bytes();
    page[enc_end + IV_SZ..enc_end + IV_SZ + 64].copy_from_slice(&tag[..64]);
    page
}

fn build_encrypted_db(plain: &[u8], key: &[u8; 32], salt: &[u8; 16]) -> Vec<u8> {
    let mut out = Vec::with_capacity(plain.len());
    for (idx, chunk) in plain.chunks(PAGE_SZ).enumerate() {
        let mut pg = [0u8; PAGE_SZ];
        pg[..chunk.len()].copy_from_slice(chunk);
        out.extend_from_slice(&encrypt_page_for_test(&pg, idx + 1, key, salt));
    }
    out
}

fn wal_checksum(data: &[u8], mut s0: u32, mut s1: u32) -> (u32, u32) {
    for chunk in data.chunks_exact(8) {
        let a = u32::from_le_bytes(chunk[0..4].try_into().unwrap());
        let b = u32::from_le_bytes(chunk[4..8].try_into().unwrap());
        s0 = s0.wrapping_add(a).wrapping_add(s1);
        s1 = s1.wrapping_add(b).wrapping_add(s0);
    }
    (s0, s1)
}

fn build_wal_from_pages(
    plain_after: &[u8],
    changed_pgnos: &[usize],
    commit_pages: u32,
    key: &[u8; 32],
    salt: &[u8; 16],
    wal_salt: (u32, u32),
) -> Vec<u8> {
    let mut wal = vec![0u8; 32];
    wal[0..4].copy_from_slice(&0x377F_0682u32.to_be_bytes());
    wal[4..8].copy_from_slice(&3007000u32.to_be_bytes());
    wal[8..12].copy_from_slice(&(PAGE_SZ as u32).to_be_bytes());
    wal[16..20].copy_from_slice(&wal_salt.0.to_be_bytes());
    wal[20..24].copy_from_slice(&wal_salt.1.to_be_bytes());
    let (h0, h1) = wal_checksum(&wal[0..24], 0, 0);
    wal[24..28].copy_from_slice(&h0.to_be_bytes());
    wal[28..32].copy_from_slice(&h1.to_be_bytes());

    let (mut s0, mut s1) = (h0, h1);
    for (idx, &pgno) in changed_pgnos.iter().enumerate() {
        let start = (pgno - 1) * PAGE_SZ;
        let mut pg = [0u8; PAGE_SZ];
        let copy_len = plain_after.len().saturating_sub(start).min(PAGE_SZ);
        pg[..copy_len].copy_from_slice(&plain_after[start..start + copy_len]);
        let enc_pg = encrypt_page_for_test(&pg, pgno, key, salt);

        let is_last = idx + 1 == changed_pgnos.len();
        let mut fhdr = [0u8; 24];
        fhdr[0..4].copy_from_slice(&(pgno as u32).to_be_bytes());
        let commit = if is_last { commit_pages } else { 0 };
        fhdr[4..8].copy_from_slice(&commit.to_be_bytes());
        fhdr[8..12].copy_from_slice(&wal_salt.0.to_be_bytes());
        fhdr[12..16].copy_from_slice(&wal_salt.1.to_be_bytes());
        let (ns0, ns1) = wal_checksum(&fhdr[0..8], s0, s1);
        let (fs0, fs1) = wal_checksum(&enc_pg, ns0, ns1);
        s0 = fs0;
        s1 = fs1;
        fhdr[16..20].copy_from_slice(&s0.to_be_bytes());
        fhdr[20..24].copy_from_slice(&s1.to_be_bytes());
        wal.extend_from_slice(&fhdr);
        wal.extend_from_slice(&enc_pg);
    }
    wal
}

fn create_plain_sqlite(path: &Path, sql: &str) {
    // Initialize an empty 4096-byte page with SQLite reserve=80 so bytes 4016..4096 remain untouched.
    let mut p1 = vec![0u8; PAGE_SZ];
    p1[..16].copy_from_slice(b"SQLite format 3\0");
    p1[16..18].copy_from_slice(&(PAGE_SZ as u16).to_be_bytes());
    p1[18] = 1;
    p1[19] = 1;
    p1[20] = RESERVE_SZ as u8;
    p1[21] = 64;
    p1[22] = 32;
    p1[23] = 32;
    p1[24..28].copy_from_slice(&1u32.to_be_bytes());
    p1[28..32].copy_from_slice(&1u32.to_be_bytes());
    p1[44..48].copy_from_slice(&4u32.to_be_bytes());
    p1[56..60].copy_from_slice(&1u32.to_be_bytes());
    // Page 1 B-tree leaf table header at offset 100
    p1[100] = 13;
    p1[105..107].copy_from_slice(&((PAGE_SZ - RESERVE_SZ) as u16).to_be_bytes());
    std::fs::write(path, &p1).unwrap();

    let conn = Connection::open(path).unwrap();
    conn.execute_batch("PRAGMA journal_mode = DELETE;").unwrap();
    conn.execute_batch(sql).unwrap();
}

async fn http_get(addr: std::net::SocketAddr, path: &str) -> (u16, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8_lossy(&raw[..split]);
    let status: u16 = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (status, raw[split + 4..].to_vec())
}

async fn http_post(addr: std::net::SocketAddr, path: &str) -> (u16, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8_lossy(&raw[..split]);
    let status: u16 = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (status, raw[split + 4..].to_vec())
}

#[tokio::test]
async fn lazy_init_returns_503_until_db_loaded_then_serves_200_and_streams_media() {
    let tmp = TempDir::new("wx_svc_lazy");
    let state = ServiceState::new(ServiceConfig {
        db_dir: Some(tmp.0.join("missing_xwechat")),
        ..Default::default()
    });

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = build_router(state.clone());
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    // 0. Embedded Query Web UI is immediately served on / and /ui even before DB is ready
    let (st_root, body_root) = http_get(addr, "/").await;
    assert_eq!(st_root, 200);
    let html = String::from_utf8_lossy(&body_root);
    assert!(html.contains("<title>wx-db Explorer"));
    assert!(html.contains("/v1/messages/changes"));

    let (st_ui, body_ui) = http_get(addr, "/ui").await;
    assert_eq!(st_ui, 200);
    assert_eq!(body_ui.len(), body_root.len());

    // 1. Before WeChat DB exists: /healthz -> 200 ready=false, /v1/sessions -> 503 DB_NOT_READY
    let (st_h, body_h) = http_get(addr, "/healthz").await;
    assert_eq!(st_h, 200);
    let h_json: serde_json::Value = serde_json::from_slice(&body_h).unwrap();
    assert_eq!(h_json["ready"], false);

    let (st_s, body_s) = http_get(addr, "/v1/sessions").await;
    assert_eq!(st_s, 503);
    let err_json: serde_json::Value = serde_json::from_slice(&body_s).unwrap();
    assert_eq!(err_json["error"], "DB_NOT_READY");

    // 2. Build synthetic account DBs + file attachment + install Ctx
    let acct_dir = tmp.0.join("acct_1");
    let db_storage = acct_dir.join("db_storage");
    std::fs::create_dir_all(db_storage.join("session")).unwrap();
    std::fs::create_dir_all(db_storage.join("message")).unwrap();
    std::fs::create_dir_all(acct_dir.join("msg/file/2026-12")).unwrap();
    std::fs::write(
        acct_dir.join("msg/file/2026-12/report.txt"),
        b"hello from wx-db-service media",
    )
    .unwrap();

    let key = [0x33u8; 32];
    let salt = [0x12u8; 16];

    let sess_plain_p = tmp.0.join("sess_plain.db");
    create_plain_sqlite(
        &sess_plain_p,
        "CREATE TABLE SessionTable (
            username TEXT, type INT, unread_count INT,
            unread_first_msg_srv_id INT, unread_first_pat_msg_local_id INT,
            unread_first_pat_msg_sort_seq INT, is_hidden INT,
            summary TEXT, draft TEXT, status INT,
            last_timestamp INT, sort_timestamp INT,
            last_clear_unread_timestamp INT, last_msg_locald_id INT,
            last_msg_type INT, last_msg_sub_type INT,
            last_msg_sender TEXT, last_sender_display_name TEXT,
            last_msg_ext_type INT
        );
        INSERT INTO SessionTable (username, is_hidden, unread_count, summary, last_timestamp, sort_timestamp, last_msg_sender)
        VALUES ('wxid_bob', 0, 1, 'hello', 1700000000, 1700000000, 'wxid_bob');",
    );
    let sess_enc = build_encrypted_db(&std::fs::read(&sess_plain_p).unwrap(), &key, &salt);
    let sess_db = db_storage.join("session/session.db");
    std::fs::write(&sess_db, sess_enc).unwrap();

    let tbl_bob = format!("Msg_{:x}", Md5::digest(b"wxid_bob"));
    let msg_plain_p = tmp.0.join("msg_plain.db");
    create_plain_sqlite(
        &msg_plain_p,
        &format!(
            "CREATE TABLE Name2Id (user_name TEXT);
             INSERT INTO Name2Id VALUES ('wxid_me'), ('wxid_bob');
             CREATE TABLE \"{tbl_bob}\" (
                local_id INT, server_id INT, local_type INT, sort_seq INT,
                real_sender_id INT, create_time INT, message_content TEXT,
                status INT, upload_status INT, download_status INT, source BLOB, packed_info_data BLOB
             );
             INSERT INTO \"{tbl_bob}\" VALUES (77, 9001, 49, 1700000000000, 2, 1700000000, '<msg><appmsg><title>report.txt</title><totallen>30</totallen></appmsg></msg>', 2, 0, 0, X'', X'');"
        ),
    );
    let msg_enc = build_encrypted_db(&std::fs::read(&msg_plain_p).unwrap(), &key, &salt);
    let msg_db = db_storage.join("message/message_0.db");
    std::fs::write(&msg_db, msg_enc).unwrap();

    let dbs = wx_db_explorer::paths::db_files(&acct_dir);
    let mut keys = HashMap::new();
    keys.insert("session/session.db".to_string(), key);
    keys.insert("message/message_0.db".to_string(), key);

    let ctx = Ctx::from_parts(
        "acct_1".to_string(),
        acct_dir.clone(),
        vec![],
        "wxid_me".to_string(),
        dbs,
        keys,
        Store::from_dir(tmp.0.join("cache")),
    );
    state.install_ctx(ctx, None).await;

    // 3. Now /healthz is ready=true and /v1/sessions returns wxid_bob
    let (st_h2, body_h2) = http_get(addr, "/healthz").await;
    assert_eq!(st_h2, 200);
    let h2: serde_json::Value = serde_json::from_slice(&body_h2).unwrap();
    assert_eq!(h2["ready"], true);

    let (st_s2, body_s2) = http_get(addr, "/v1/sessions").await;
    assert_eq!(st_s2, 200, "body: {}", String::from_utf8_lossy(&body_s2));
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&body_s2).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["username"], "wxid_bob");

    // 4. Stream in-memory file attachment over /v1/media/file/wxid_bob/77
    let (st_m, body_m) = http_get(addr, "/v1/media/file/wxid_bob/77").await;
    assert_eq!(st_m, 200);
    assert_eq!(body_m, b"hello from wx-db-service media");

    // 5. POST /v1/reload with missing config returns 503 cleanly rather than panicking
    let (st_r, _) = http_post(addr, "/v1/reload").await;
    assert_eq!(st_r, 503);
}

#[tokio::test]
async fn inotify_wal_append_triggers_delta_extractor_and_sse_and_fresh_read() {
    let tmp = TempDir::new("wx_svc_sse");
    let acct_dir = tmp.0.join("acct_sse");
    let db_storage = acct_dir.join("db_storage");
    std::fs::create_dir_all(db_storage.join("session")).unwrap();
    std::fs::create_dir_all(db_storage.join("message")).unwrap();
    std::fs::create_dir_all(db_storage.join("general")).unwrap();
    std::fs::create_dir_all(db_storage.join("contact")).unwrap();

    let key = [0x44u8; 32];
    let salt = [0x21u8; 16];

    // session/session.db
    let sess_plain = tmp.0.join("sess.db");
    create_plain_sqlite(
        &sess_plain,
        "CREATE TABLE SessionTable (
            username TEXT, type INT, unread_count INT,
            unread_first_msg_srv_id INT, unread_first_pat_msg_local_id INT,
            unread_first_pat_msg_sort_seq INT, is_hidden INT,
            summary TEXT, draft TEXT, status INT,
            last_timestamp INT, sort_timestamp INT,
            last_clear_unread_timestamp INT, last_msg_locald_id INT,
            last_msg_type INT, last_msg_sub_type INT,
            last_msg_sender TEXT, last_sender_display_name TEXT,
            last_msg_ext_type INT
        );
        INSERT INTO SessionTable (username, is_hidden, unread_count, summary, last_timestamp, sort_timestamp, last_msg_sender)
        VALUES ('wxid_alice', 0, 0, 'hi', 1700001000, 1700001000, 'wxid_alice');",
    );
    std::fs::write(
        db_storage.join("session/session.db"),
        build_encrypted_db(&std::fs::read(&sess_plain).unwrap(), &key, &salt),
    )
    .unwrap();

    // message/message_0.db (initial seed message)
    let tbl_alice = format!("Msg_{:x}", Md5::digest(b"wxid_alice"));
    let msg_plain = tmp.0.join("msg.db");
    create_plain_sqlite(
        &msg_plain,
        &format!(
            "CREATE TABLE Name2Id (user_name TEXT);
             INSERT INTO Name2Id VALUES ('wxid_me'), ('wxid_alice');
             CREATE TABLE \"{tbl_alice}\" (
                local_id INT, server_id INT, local_type INT, sort_seq INT,
                real_sender_id INT, create_time INT, message_content TEXT,
                status INT, upload_status INT, download_status INT, source BLOB
             );
             INSERT INTO \"{tbl_alice}\" VALUES (1, 100, 1, 1700001000000, 2, 1700001000, 'seed_hello', 2, 0, 0, X'');"
        ),
    );
    let msg_before_bytes = std::fs::read(&msg_plain).unwrap();
    std::fs::write(
        db_storage.join("message/message_0.db"),
        build_encrypted_db(&msg_before_bytes, &key, &salt),
    )
    .unwrap();

    // general/general.db & contact/contact.db
    let gen_plain = tmp.0.join("gen.db");
    create_plain_sqlite(
        &gen_plain,
        "CREATE TABLE FMessageTable (
            user_name_ TEXT, type_ INT, timestamp_ INT, encrypt_user_name_ TEXT,
            content_ TEXT, is_sender_ INT, ticket_ TEXT, scene_ INT,
            fmessage_detail_buf_ BLOB, remark_ TEXT, label_ids_ TEXT
        );",
    );
    let gen_before_bytes = std::fs::read(&gen_plain).unwrap();
    std::fs::write(
        db_storage.join("general/general.db"),
        build_encrypted_db(&gen_before_bytes, &key, &salt),
    )
    .unwrap();

    let contact_plain = tmp.0.join("contact.db");
    create_plain_sqlite(
        &contact_plain,
        "CREATE TABLE contact (
            id INT, username TEXT, local_type INT, alias TEXT, encrypt_username TEXT,
            flag INT, verify_flag INT, remark TEXT, nick_name TEXT,
            big_head_url TEXT, small_head_url TEXT, pin_yin_initial TEXT,
            quan_pin TEXT, head_img_md5 TEXT, description TEXT, extra_buffer BLOB,
            delete_flag INT
        );
        CREATE TABLE ticket_info (id INT, ticket TEXT);
        CREATE TABLE stranger (
            id INT, username TEXT, local_type INT, alias TEXT, encrypt_username TEXT,
            flag INT, verify_flag INT, remark TEXT, nick_name TEXT,
            big_head_url TEXT, small_head_url TEXT, extra_buffer BLOB
        );
        CREATE TABLE stranger_ticket_info (id INT, ticket TEXT);",
    );
    std::fs::write(
        db_storage.join("contact/contact.db"),
        build_encrypted_db(&std::fs::read(&contact_plain).unwrap(), &key, &salt),
    )
    .unwrap();

    let state = ServiceState::new(ServiceConfig {
        watch_debounce_ms: 50,
        watch_ceiling_ms: 200,
        fallback_sweep_secs: 20,
        ..Default::default()
    });
    let dbs = wx_db_explorer::paths::db_files(&acct_dir);
    let mut keys = HashMap::new();
    for rel in [
        "session/session.db",
        "message/message_0.db",
        "general/general.db",
        "contact/contact.db",
    ] {
        keys.insert(rel.to_string(), key);
    }
    let ctx = Ctx::from_parts(
        "acct_sse".to_string(),
        acct_dir.clone(),
        vec![],
        "wxid_me".to_string(),
        dbs,
        keys,
        Store::from_dir(tmp.0.join("cache")),
    );
    state.install_ctx(ctx, None).await;

    let shutdown = Arc::new(Notify::new());
    let w_state = state.clone();
    let w_shutdown = shutdown.clone();
    tokio::spawn(async move {
        run_watcher_loop(w_state, w_shutdown).await;
    });

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = build_router(state.clone());
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // Give watcher a moment to seed and arm inotify watches
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Subscribe to /v1/events/all over real HTTP TCP stream
    let mut sse_stream = TcpStream::connect(addr).await.unwrap();
    sse_stream
        .write_all(b"GET /v1/events/all HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut reader = BufReader::new(sse_stream);
    let mut hdr_line = String::new();
    loop {
        hdr_line.clear();
        reader.read_line(&mut hdr_line).await.unwrap();
        if hdr_line == "\r\n" || hdr_line.is_empty() {
            break;
        }
    }

    // Mutate plain message DB -> compute changed pages -> write message_0.db-wal!
    {
        let c = Connection::open(&msg_plain).unwrap();
        c.execute(
            &format!(
                "INSERT INTO \"{tbl_alice}\" VALUES (2, 200, 1, 1700001005000, 2, 1700001005, 'live_wal_ping', 2, 0, 0, X'')"
            ),
            [],
        )
        .unwrap();
    }
    let msg_after_bytes = std::fs::read(&msg_plain).unwrap();
    let mut changed_msg_pages = Vec::new();
    let page_count = (msg_after_bytes.len() + PAGE_SZ - 1) / PAGE_SZ;
    for pg in 1..=page_count {
        let s = (pg - 1) * PAGE_SZ;
        let b_slice = msg_before_bytes.get(s..s + PAGE_SZ);
        let a_slice = &msg_after_bytes[s..(s + PAGE_SZ).min(msg_after_bytes.len())];
        if b_slice != Some(a_slice) {
            changed_msg_pages.push(pg);
        }
    }
    let msg_wal = build_wal_from_pages(
        &msg_after_bytes,
        &changed_msg_pages,
        page_count as u32,
        &key,
        &salt,
        (0x1010, 0x2020),
    );
    std::fs::write(db_storage.join("message/message_0.db-wal"), msg_wal).unwrap();

    // Mutate plain general DB -> write general.db-wal with new friend request!
    {
        let c = Connection::open(&gen_plain).unwrap();
        c.execute(
            "INSERT INTO FMessageTable VALUES ('wxid_newreq', 37, 1700002000, 'v3_req@stranger', 'hi add me', 0, 'v4_tk', 3, X'', '', '')",
            [],
        )
        .unwrap();
    }
    let gen_after_bytes = std::fs::read(&gen_plain).unwrap();
    let mut changed_gen_pages = Vec::new();
    let gen_pages = (gen_after_bytes.len() + PAGE_SZ - 1) / PAGE_SZ;
    for pg in 1..=gen_pages {
        let s = (pg - 1) * PAGE_SZ;
        let b_slice = gen_before_bytes.get(s..s + PAGE_SZ);
        let a_slice = &gen_after_bytes[s..(s + PAGE_SZ).min(gen_after_bytes.len())];
        if b_slice != Some(a_slice) {
            changed_gen_pages.push(pg);
        }
    }
    let gen_wal = build_wal_from_pages(
        &gen_after_bytes,
        &changed_gen_pages,
        gen_pages as u32,
        &key,
        &salt,
        (0x3030, 0x4040),
    );
    std::fs::write(db_storage.join("general/general.db-wal"), gen_wal).unwrap();

    // Read SSE stream until both `message` and `friend_request` events arrive (timeout 4s)
    let mut saw_msg = false;
    let mut saw_fr = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    let mut current_ev = String::new();
    while !(saw_msg && saw_fr) {
        let mut line = String::new();
        let read_res = tokio::time::timeout_at(deadline, reader.read_line(&mut line)).await;
        assert!(read_res.is_ok(), "timed out waiting for SSE events (saw_msg={saw_msg}, saw_fr={saw_fr})");
        let n = read_res.unwrap().unwrap();
        assert!(n > 0, "SSE stream closed unexpectedly");
        let trimmed = line.trim();
        if let Some(ev) = trimmed.strip_prefix("event:") {
            current_ev = ev.trim().to_string();
        } else if let Some(data) = trimmed.strip_prefix("data:") {
            if current_ev == "message" && data.contains("live_wal_ping") {
                saw_msg = true;
            } else if current_ev == "friend_request" && data.contains("wxid_newreq") {
                saw_fr = true;
            }
        }
    }
    assert!(saw_msg);
    assert!(saw_fr);

    // Also test `?fresh=true` read-after-write directly against a newly appended WAL message without waiting for watcher
    {
        let c = Connection::open(&msg_plain).unwrap();
        c.execute(
            &format!(
                "INSERT INTO \"{tbl_alice}\" VALUES (3, 300, 1, 1700001009000, 2, 1700001009, 'fresh_only_msg', 2, 0, 0, X'')"
            ),
            [],
        )
        .unwrap();
    }
    let msg_fresh_bytes = std::fs::read(&msg_plain).unwrap();
    let fresh_pages = (msg_fresh_bytes.len() + PAGE_SZ - 1) / PAGE_SZ;
    let changed_fresh: Vec<usize> = (1..=fresh_pages).collect();
    let fresh_wal = build_wal_from_pages(
        &msg_fresh_bytes,
        &changed_fresh,
        fresh_pages as u32,
        &key,
        &salt,
        (0x5050, 0x6060),
    );
    std::fs::write(db_storage.join("message/message_0.db-wal"), fresh_wal).unwrap();

    let (st_f, body_f) = http_get(addr, "/v1/messages?chat=wxid_alice&limit=10&fresh=true").await;
    assert_eq!(st_f, 200);
    let msgs: Vec<serde_json::Value> = serde_json::from_slice(&body_f).unwrap();
    assert_eq!(msgs[0]["content"], "fresh_only_msg");

    shutdown.notify_waiters();
}

#[tokio::test]
async fn uds_socket_serves_healthz() {
    let tmp = TempDir::new("wx_svc_uds");
    let sock_path = tmp.0.join("wx-db.sock");
    let state = ServiceState::new(ServiceConfig::default());
    let app = build_router(state);
    let listener = UnixListener::bind(&sock_path).unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let mut client = UnixStream::connect(&sock_path).await.unwrap();
    client
        .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut raw = Vec::new();
    client.read_to_end(&mut raw).await.unwrap();
    let resp = String::from_utf8_lossy(&raw);
    assert!(resp.starts_with("HTTP/1.1 200 OK"));
    assert!(resp.contains("\"waiting_for_wechat\""));
}

#[tokio::test]
async fn swagger_and_openapi_endpoints_serve_complete_spec() {
    let state = ServiceState::new(ServiceConfig::default());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = build_router(state);
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // 1. /swagger serves interactive Swagger UI page with fallback & spec links
    let (st_sw, body_sw) = http_get(addr, "/swagger").await;
    assert_eq!(st_sw, 200);
    let sw_html = String::from_utf8_lossy(&body_sw);
    assert!(sw_html.contains("/v1/openapi.json"));
    assert!(sw_html.contains("/v1/openapi.yaml"));

    // 2. /v1/openapi.yaml parses cleanly and covers every route in server.rs
    let (st_yaml, body_yaml) = http_get(addr, "/v1/openapi.yaml").await;
    assert_eq!(st_yaml, 200);
    let yaml_doc: serde_yaml::Value = serde_yaml::from_slice(&body_yaml).unwrap();
    assert_eq!(yaml_doc["openapi"], "3.0.3");

    // 3. /v1/openapi.json returns JSON parity with openapi.yaml
    let (st_json, body_json) = http_get(addr, "/v1/openapi.json").await;
    assert_eq!(st_json, 200);
    let json_doc: serde_json::Value = serde_json::from_slice(&body_json).unwrap();
    assert_eq!(json_doc["openapi"], "3.0.3");

    let paths = json_doc["paths"].as_object().expect("OpenAPI paths object");
    for expected in [
        "/",
        "/ui",
        "/swagger",
        "/v1/openapi.json",
        "/v1/openapi.yaml",
        "/healthz",
        "/v1/accounts",
        "/v1/accounts/{account}/activate",
        "/v1/accounts/switch",
        "/v1/doctor",
        "/v1/reload",
        "/v1/sessions",
        "/v1/ui-unread",
        "/v1/messages",
        "/v1/messages/changes",
        "/v1/contacts",
        "/v1/groups",
        "/v1/groups/{group}",
        "/v1/groups/{group}/members",
        "/v1/labels",
        "/v1/friend-requests",
        "/v1/favorites",
        "/v1/moments",
        "/v1/moments/{tid}",
        "/v1/moments/interactions",
        "/v1/media/{kind}/{chat}/{local_id}",
        "/v1/events/messages",
        "/v1/events/friend-requests",
        "/v1/events/all",
    ] {
        assert!(paths.contains_key(expected), "openapi.yaml missing path {expected}");
    }
}

#[tokio::test]
async fn native_multi_account_discovery_routing_activation_and_concurrent_sse() {
    let tmp = TempDir::new("wx_svc_multi");
    let root_dir = tmp.0.join("xwechat_files");

    let build_acct = |acct_name: &str, wxid: &str, peer: &str, seed_text: &str, key: [u8; 32], salt: [u8; 16]| {
        let acct_dir = root_dir.join(acct_name);
        let db_storage = acct_dir.join("db_storage");
        std::fs::create_dir_all(db_storage.join("session")).unwrap();
        std::fs::create_dir_all(db_storage.join("message")).unwrap();

        let sess_plain = tmp.0.join(format!("{acct_name}_sess.db"));
        create_plain_sqlite(
            &sess_plain,
            &format!(
                "CREATE TABLE SessionTable (
                    username TEXT, type INT, unread_count INT,
                    unread_first_msg_srv_id INT, unread_first_pat_msg_local_id INT,
                    unread_first_pat_msg_sort_seq INT, is_hidden INT,
                    summary TEXT, draft TEXT, status INT,
                    last_timestamp INT, sort_timestamp INT,
                    last_clear_unread_timestamp INT, last_msg_locald_id INT,
                    last_msg_type INT, last_msg_sub_type INT,
                    last_msg_sender TEXT, last_sender_display_name TEXT,
                    last_msg_ext_type INT
                );
                INSERT INTO SessionTable (username, is_hidden, unread_count, summary, last_timestamp, sort_timestamp, last_msg_sender)
                VALUES ('{peer}', 0, 1, '{seed_text}', 1700001000, 1700001000, '{peer}');"
            ),
        );
        std::fs::write(
            db_storage.join("session/session.db"),
            build_encrypted_db(&std::fs::read(&sess_plain).unwrap(), &key, &salt),
        )
        .unwrap();

        let tbl_peer = format!("Msg_{:x}", Md5::digest(peer.as_bytes()));
        let msg_plain = tmp.0.join(format!("{acct_name}_msg.db"));
        create_plain_sqlite(
            &msg_plain,
            &format!(
                "CREATE TABLE Name2Id (user_name TEXT);
                 INSERT INTO Name2Id VALUES ('{wxid}'), ('{peer}');
                 CREATE TABLE \"{tbl_peer}\" (
                    local_id INT, server_id INT, local_type INT, sort_seq INT,
                    real_sender_id INT, create_time INT, message_content TEXT,
                    status INT, upload_status INT, download_status INT, source BLOB
                 );
                 INSERT INTO \"{tbl_peer}\" VALUES (1, 100, 1, 1700001000000, 2, 1700001000, '{seed_text}', 2, 0, 0, X'');"
            ),
        );
        let msg_before_bytes = std::fs::read(&msg_plain).unwrap();
        std::fs::write(
            db_storage.join("message/message_0.db"),
            build_encrypted_db(&msg_before_bytes, &key, &salt),
        )
        .unwrap();

        let dbs = wx_db_explorer::paths::db_files(&acct_dir);
        let mut keys = HashMap::new();
        keys.insert("session/session.db".to_string(), key);
        keys.insert("message/message_0.db".to_string(), key);
        let ctx = Ctx::from_parts(
            acct_name.to_string(),
            acct_dir.clone(),
            vec![],
            wxid.to_string(),
            dbs,
            keys,
            Store::from_dir(tmp.0.join(format!("cache_{acct_name}"))),
        );
        (ctx, acct_dir, db_storage, msg_plain, msg_before_bytes, tbl_peer)
    };

    let key_a = [0x11u8; 32];
    let salt_a = [0x21u8; 16];
    let key_b = [0x22u8; 32];
    let salt_b = [0x31u8; 16];

    let (ctx_a, _, db_a, msg_plain_a, msg_before_a, tbl_a) =
        build_acct("alpha_1111", "alpha", "wxid_peer_a", "hello_from_alpha", key_a, salt_a);
    let (ctx_b, _, db_b, msg_plain_b, msg_before_b, tbl_b) =
        build_acct("beta_2222", "beta", "wxid_peer_b", "hello_from_beta", key_b, salt_b);

    let state = ServiceState::new(ServiceConfig {
        watch_debounce_ms: 50,
        watch_ceiling_ms: 200,
        fallback_sweep_secs: 20,
        ..Default::default()
    });
    state.install_ctx(ctx_a, None).await;
    state.install_ctx(ctx_b, None).await;

    let shutdown = Arc::new(Notify::new());
    let w_state = state.clone();
    let w_shutdown = shutdown.clone();
    tokio::spawn(async move {
        run_watcher_loop(w_state, w_shutdown).await;
    });

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = build_router(state.clone());
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // 1. /v1/accounts lists both accounts, with beta_2222 currently active
    let (st_accts, body_accts) = http_get(addr, "/v1/accounts").await;
    assert_eq!(st_accts, 200);
    let accts_json: serde_json::Value = serde_json::from_slice(&body_accts).unwrap();
    assert_eq!(accts_json["active_account"], "beta_2222");
    assert_eq!(accts_json["accounts"].as_array().unwrap().len(), 2);

    // 2. ?account= overrides active account cleanly on every endpoint
    let (st_sa, body_sa) = http_get(addr, "/v1/sessions?account=alpha").await;
    assert_eq!(st_sa, 200);
    let sess_a: Vec<serde_json::Value> = serde_json::from_slice(&body_sa).unwrap();
    assert_eq!(sess_a[0]["username"], "wxid_peer_a");

    let (st_sb, body_sb) = http_get(addr, "/v1/sessions").await;
    assert_eq!(st_sb, 200);
    let sess_b: Vec<serde_json::Value> = serde_json::from_slice(&body_sb).unwrap();
    assert_eq!(sess_b[0]["username"], "wxid_peer_b");

    // 3. Unknown ?account= returns 404 NOT_FOUND
    let (st_miss, _) = http_get(addr, "/v1/sessions?account=no_such_user").await;
    assert_eq!(st_miss, 404);

    // 4. POST /v1/accounts/alpha/activate switches default active account
    let (st_act, body_act) = http_post(addr, "/v1/accounts/alpha/activate").await;
    assert_eq!(st_act, 200);
    let act_json: serde_json::Value = serde_json::from_slice(&body_act).unwrap();
    assert_eq!(act_json["account"], "alpha_1111");
    assert_eq!(act_json["active"], true);

    let (st_def, body_def) = http_get(addr, "/v1/sessions").await;
    assert_eq!(st_def, 200);
    let sess_def: Vec<serde_json::Value> = serde_json::from_slice(&body_def).unwrap();
    assert_eq!(sess_def[0]["username"], "wxid_peer_a");

    // 5. Concurrent multi-account watchers + SSE ?account= filtering
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut sse_beta = TcpStream::connect(addr).await.unwrap();
    sse_beta
        .write_all(b"GET /v1/events/all?account=beta HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut reader_beta = BufReader::new(sse_beta);
    loop {
        let mut hdr = String::new();
        reader_beta.read_line(&mut hdr).await.unwrap();
        if hdr == "\r\n" || hdr.is_empty() {
            break;
        }
    }

    // Write a new WAL message on BOTH alpha and beta simultaneously!
    for (msg_plain, msg_before, db_dir, tbl, key, salt, text) in [
        (&msg_plain_a, &msg_before_a, &db_a, &tbl_a, &key_a, &salt_a, "alpha_wal_msg"),
        (&msg_plain_b, &msg_before_b, &db_b, &tbl_b, &key_b, &salt_b, "beta_wal_msg"),
    ] {
        {
            let c = Connection::open(msg_plain).unwrap();
            c.execute(
                &format!(
                    "INSERT INTO \"{tbl}\" VALUES (2, 200, 1, 1700001005000, 2, 1700001005, '{text}', 2, 0, 0, X'')"
                ),
                [],
            )
            .unwrap();
        }
        let after = std::fs::read(msg_plain).unwrap();
        let pages = (after.len() + PAGE_SZ - 1) / PAGE_SZ;
        let mut changed = Vec::new();
        for pg in 1..=pages {
            let s = (pg - 1) * PAGE_SZ;
            if msg_before.get(s..s + PAGE_SZ) != Some(&after[s..(s + PAGE_SZ).min(after.len())]) {
                changed.push(pg);
            }
        }
        let wal = build_wal_from_pages(&after, &changed, pages as u32, key, salt, (0x7070, 0x8080));
        std::fs::write(db_dir.join("message/message_0.db-wal"), wal).unwrap();
    }

    // Beta-filtered SSE stream must receive beta_wal_msg with account="beta_2222", never alpha_wal_msg
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    let mut current_ev = String::new();
    let mut saw_beta = false;
    while !saw_beta {
        let mut line = String::new();
        let res = tokio::time::timeout_at(deadline, reader_beta.read_line(&mut line)).await;
        assert!(res.is_ok(), "timed out waiting for beta SSE event");
        assert!(res.unwrap().unwrap() > 0);
        let trimmed = line.trim();
        if let Some(ev) = trimmed.strip_prefix("event:") {
            current_ev = ev.trim().to_string();
        } else if let Some(data) = trimmed.strip_prefix("data:") {
            assert!(!data.contains("alpha_wal_msg"), "beta SSE leaked alpha event: {data}");
            if current_ev == "message" && data.contains("beta_wal_msg") {
                let v: serde_json::Value = serde_json::from_str(data.trim()).unwrap();
                assert_eq!(v["account"], "beta_2222");
                assert_eq!(v["wxid"], "beta");
                // Also verify backward-compatible DbEvent deserialization
                let _: wx_db_types::DbEvent = serde_json::from_str(data.trim()).unwrap();
                saw_beta = true;
            }
        }
    }
    assert!(saw_beta);

    shutdown.notify_waiters();
}
