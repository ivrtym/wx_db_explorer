//! Decryption cache with stamp reuse and incremental WAL merging.

use crate::crypto::{decrypt_file, merge_wal, KEY_SZ, PAGE_SZ, WAL_FRAME_SZ, WAL_HEADER_SZ};
use crate::paths::cache_root;
use anyhow::{anyhow, Result};
use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use std::fs;
use std::io;
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

#[derive(Serialize, Deserialize)]
struct Stamp {
    version: u32,
    mtime: u64,
    size: u64,
    wal_mtime: u64,
    wal_size: u64,
    wal_salt: [u8; 8],
    /// Applied WAL frame index; -1 = WAL merge failed on this round (base snapshot only).
    applied: i64,
}

const STAMP_VERSION: u32 = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnsureStrategy {
    CacheHit,
    IncrementalWal,
    FullDecrypt,
}

#[derive(Debug, Clone)]
pub struct EnsureOutcome {
    pub path: PathBuf,
    pub strategy: EnsureStrategy,
    pub applied_frames: i64,
}

fn mtime_of(p: &Path) -> u64 {
    fs::metadata(p)
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_nanos().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

fn size_of(p: &Path) -> u64 {
    fs::metadata(p).map(|m| m.len()).unwrap_or(0)
}

fn read_wal_salt(wal: &Path) -> [u8; 8] {
    let mut salt = [0u8; 8];
    if let Ok(f) = fs::File::open(wal) {
        let _ = f.read_exact_at(&mut salt, 16);
    }
    salt
}

pub struct Store {
    dir: PathBuf,
}

#[derive(PartialEq, Eq)]
struct SourceFile {
    device: u64,
    inode: u64,
    len: u64,
    modified: SystemTime,
}

fn source_file(path: &Path) -> io::Result<SourceFile> {
    let metadata = fs::metadata(path)?;
    Ok(SourceFile {
        device: metadata.dev(),
        inode: metadata.ino(),
        len: metadata.len(),
        modified: metadata.modified()?,
    })
}

fn snapshot_source(src: &Path, wal: &Path) -> io::Result<(SourceFile, Option<SourceFile>)> {
    let main = source_file(src)?;
    let wal = match source_file(wal) {
        Ok(meta) => Some(meta),
        Err(err) if err.kind() == io::ErrorKind::NotFound => None,
        Err(err) => return Err(err),
    };
    Ok((main, wal))
}

fn snapshot_wal_frames(wal: &Path, size: u64) -> Result<u64> {
    if size == 0 {
        return Ok(0);
    }
    let frame_bytes = size
        .checked_sub(WAL_HEADER_SZ)
        .ok_or_else(|| anyhow!("source database WAL has an incomplete header"))?;
    let frames = frame_bytes / WAL_FRAME_SZ;
    let tail = (frame_bytes % WAL_FRAME_SZ) as usize;
    if tail == 0 {
        return Ok(frames);
    }

    // WCDB retains preallocated WAL bytes across checkpoints; stale salt tails are safe to skip.
    const SALT_END: usize = 16;
    if tail >= SALT_END {
        let file = fs::File::open(wal)?;
        let mut header_salt = [0u8; 8];
        let mut tail_header = [0u8; SALT_END];
        file.read_exact_at(&mut header_salt, 16)?;
        file.read_exact_at(&mut tail_header, WAL_HEADER_SZ + frames * WAL_FRAME_SZ)?;
        if tail_header[8..] != header_salt {
            return Ok(frames);
        }
    }
    Err(anyhow!("source database WAL has an incomplete frame"))
}

impl Store {
    pub fn new(account: &str) -> Self {
        Store {
            dir: cache_root().join("db").join(account),
        }
    }

    pub fn from_dir(dir: PathBuf) -> Self {
        Self { dir }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn stamped_path(&self, rel: &str) -> PathBuf {
        self.dir.join(rel.replace('/', "__"))
    }

    fn temp_name(&self, dst: &Path, tag: &str) -> PathBuf {
        let n = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0);
        dst.with_extension(format!("{}.{}.{}.tmp", std::process::id(), n, tag))
    }

    /// Remove cached stamp for `rel` so the next `ensure` re-evaluates/refreshes.
    pub fn invalidate(&self, rel: &str) {
        let dst = self.stamped_path(rel);
        let stamp_path = append_suffix(&dst, ".stamp");
        let _ = fs::remove_file(&stamp_path);
    }

    /// Open a fresh snapshot for consumers requiring read-after-write consistency (`?fresh=true`).
    pub fn open_current(&self, src: &Path, rel: &str, key: &[u8; KEY_SZ]) -> Result<Connection> {
        fs::create_dir_all(&self.dir)?;
        let wal = crate::paths::wal_sidecar(src);
        let before = snapshot_source(src, &wal)?;
        if before.0.len == 0 || before.0.len % PAGE_SZ as u64 != 0 {
            return Err(anyhow!(
                "source database is empty or has a partial page: {}",
                rel
            ));
        }
        let wal_frames = match &before.1 {
            Some(meta) => snapshot_wal_frames(&wal, meta.len)?,
            None => 0,
        };

        let stem = self.temp_name(&self.stamped_path(rel), "live");
        let main = append_suffix(&stem, ".main.db");
        let wal_copy = append_suffix(&stem, ".main.db-wal");
        let result = (|| -> Result<Connection> {
            decrypt_file(src, &main, key)?;
            if wal_frames > 0 {
                fs::copy(&wal, &wal_copy)?;
                merge_wal(&main, &wal_copy, key, 0)?;
            }
            let after = snapshot_source(src, &wal)?;
            if after != before {
                return Err(anyhow!(
                    "source database changed while snapshotting: {}",
                    rel
                ));
            }
            if !quick_check(&main)? {
                return Err(anyhow!("snapshot failed quick_check: {}", rel));
            }

            let file = fs::File::open(&main)?;
            let mut opts = fs::OpenOptions::new();
            opts.read(true).write(true).create_new(true).mode(0o600);
            let snapshot_path = append_suffix(&stem, ".open.db");
            let mut dst = opts.open(&snapshot_path)?;
            let mut buf = vec![0u8; 64 * 1024];
            let mut src_file = file;
            loop {
                let n = io::Read::read(&mut src_file, &mut buf)?;
                if n == 0 {
                    break;
                }
                io::Write::write_all(&mut dst, &buf[..n])?;
            }
            io::Write::flush(&mut dst)?;
            drop(dst);
            let conn = open_ro(&snapshot_path);
            let _ = fs::remove_file(&snapshot_path);
            cleanup_sidecars(&snapshot_path);
            conn
        })();

        let _ = fs::remove_file(&main);
        let _ = fs::remove_file(&wal_copy);
        cleanup_sidecars(&main);
        result
    }

    /// Ensure plaintext snapshot exists and is up to date (with incremental WAL merge when only `-wal` grows).
    pub fn ensure(&self, src: &Path, rel: &str, key: &[u8; KEY_SZ]) -> Result<PathBuf> {
        Ok(self.ensure_detailed(src, rel, key, false)?.path)
    }

    /// Same as [`ensure`], returning which strategy ran (`CacheHit` / `IncrementalWal` / `FullDecrypt`).
    pub fn ensure_detailed(
        &self,
        src: &Path,
        rel: &str,
        key: &[u8; KEY_SZ],
        force_full: bool,
    ) -> Result<EnsureOutcome> {
        fs::create_dir_all(&self.dir)?;
        let dst = self.stamped_path(rel);
        let stamp_path = append_suffix(&dst, ".stamp");
        let wal = crate::paths::wal_sidecar(src);
        let mtime = mtime_of(src);
        let size = size_of(src);
        let wal_exists = wal.exists();
        let wal_mtime = if wal_exists { mtime_of(&wal) } else { 0 };
        let wal_size = if wal_exists { size_of(&wal) } else { 0 };
        let wal_salt = if wal_exists && wal_size >= WAL_HEADER_SZ {
            read_wal_salt(&wal)
        } else {
            [0u8; 8]
        };
        let wal_frames = if wal_exists && wal_size > WAL_HEADER_SZ {
            ((wal_size - WAL_HEADER_SZ) / WAL_FRAME_SZ) as i64
        } else {
            0
        };

        let existing_stamp = if !force_full && dst.exists() {
            fs::read_to_string(&stamp_path)
                .ok()
                .and_then(|t| serde_json::from_str::<Stamp>(&t).ok())
                .filter(|st| st.version == STAMP_VERSION)
        } else {
            None
        };

        if let Some(ref st) = existing_stamp {
            if st.mtime == mtime
                && st.size == size
                && st.wal_mtime == wal_mtime
                && st.wal_size == wal_size
            {
                return Ok(EnsureOutcome {
                    path: dst,
                    strategy: EnsureStrategy::CacheHit,
                    applied_frames: st.applied,
                });
            }

            // Incremental WAL fast path: base `.db` is unchanged, salt matches, WAL grew monotonically.
            if st.mtime == mtime
                && st.size == size
                && st.applied >= 0
                && st.wal_salt == wal_salt
                && wal_exists
                && wal_size >= st.wal_size
                && wal_frames >= st.applied
            {
                if let Some(applied) =
                    self.try_incremental_wal(&dst, &wal, key, st.applied as usize)
                {
                    let new_st = Stamp {
                        version: STAMP_VERSION,
                        mtime,
                        size,
                        wal_mtime,
                        wal_size,
                        wal_salt,
                        applied,
                    };
                    let _ = fs::write(
                        &stamp_path,
                        serde_json::to_string(&new_st).unwrap_or_default(),
                    );
                    return Ok(EnsureOutcome {
                        path: dst,
                        strategy: EnsureStrategy::IncrementalWal,
                        applied_frames: applied,
                    });
                }
            }
        }

        self.cleanup_stale_temps();

        let tmp = self.temp_name(&dst, "main");
        let mut last_err = None;
        for _ in 0..4 {
            match decrypt_file(src, &tmp, key) {
                Ok(()) => match quick_check(&tmp) {
                    Ok(true) => {
                        let (best, applied) = self.try_merge_wal(&tmp, &wal, key);
                        if best != tmp {
                            fs::rename(&best, &dst)?;
                            let _ = fs::remove_file(&tmp);
                            cleanup_sidecars(&best);
                        } else {
                            fs::rename(&tmp, &dst)?;
                        }
                        cleanup_sidecars(&tmp);
                        let st = Stamp {
                            version: STAMP_VERSION,
                            mtime,
                            size,
                            wal_mtime,
                            wal_size,
                            wal_salt,
                            applied,
                        };
                        let _ = fs::write(&stamp_path, serde_json::to_string(&st).unwrap_or_default());
                        return Ok(EnsureOutcome {
                            path: dst,
                            strategy: EnsureStrategy::FullDecrypt,
                            applied_frames: applied,
                        });
                    }
                    Ok(false) => last_err = Some("decrypted db failed quick_check".to_string()),
                    Err(e) => last_err = Some(e.to_string()),
                },
                Err(e) => last_err = Some(e.to_string()),
            }
            let _ = fs::remove_file(&tmp);
            std::thread::sleep(std::time::Duration::from_millis(350));
        }
        if dst.exists() && quick_check(&dst).unwrap_or(false) {
            return Ok(EnsureOutcome {
                path: dst,
                strategy: EnsureStrategy::CacheHit,
                applied_frames: -1,
            });
        }
        Err(anyhow!(
            "database decrypt failed ({}): {}",
            rel,
            last_err.unwrap_or_else(|| "unknown reason".into())
        ))
    }

    fn cleanup_stale_temps(&self) {
        if let Ok(rd) = fs::read_dir(&self.dir) {
            for e in rd.flatten() {
                let p = e.path();
                let name = p.file_name().and_then(|s| s.to_str()).unwrap_or("");
                if name.contains(".tmp")
                    && p.metadata()
                        .ok()
                        .and_then(|m| m.modified().ok())
                        .and_then(|t| t.elapsed().ok())
                        .map(|d| d.as_secs() > 600)
                        .unwrap_or(false)
                {
                    let _ = fs::remove_file(&p);
                }
            }
        }
    }

    /// Apply only WAL frames `[from_frame..]` onto a staging copy of `dst` and atomically swap.
    /// Uses O(1) schema/header verification rather than full-DB `PRAGMA quick_check` on every WAL delta;
    /// any torn WAL frame falls back cleanly to full decrypt + `quick_check`.
    fn try_incremental_wal(
        &self,
        dst: &Path,
        wal: &Path,
        key: &[u8; KEY_SZ],
        from_frame: usize,
    ) -> Option<i64> {
        let staged = self.temp_name(dst, "incwal");
        let ok = (|| -> Result<i64> {
            let wal_len = size_of(wal);
            snapshot_wal_frames(wal, wal_len)?;
            fs::copy(dst, &staged)?;
            let frames = merge_wal(&staged, wal, key, from_frame)?;
            if !fast_header_ok(&staged)? {
                return Err(anyhow!("incremental WAL merge failed header/schema check"));
            }
            fs::rename(&staged, dst)?;
            cleanup_sidecars(dst);
            Ok(frames as i64)
        })();
        if ok.is_err() {
            let _ = fs::remove_file(&staged);
            cleanup_sidecars(&staged);
        }
        ok.ok()
    }

    /// Merge full WAL (`from_frame = 0`), falling back to base snapshot on failure.
    fn try_merge_wal(&self, main: &Path, wal: &Path, key: &[u8; KEY_SZ]) -> (PathBuf, i64) {
        if !wal.exists() || size_of(wal) <= WAL_HEADER_SZ {
            return (main.to_path_buf(), 0);
        }
        let merged = self.temp_name(main, "merged");
        let snap = self.temp_name(main, "walsrc");
        if fs::copy(main, &merged).is_err() || fs::copy(wal, &snap).is_err() {
            let _ = fs::remove_file(&merged);
            let _ = fs::remove_file(&snap);
            return (main.to_path_buf(), -1);
        }
        let mut applied = -1i64;
        for _ in 0..3 {
            if fs::copy(main, &merged).is_err() {
                break;
            }
            if let Ok(frames) = merge_wal(&merged, &snap, key, 0) {
                if quick_check(&merged).unwrap_or(false) {
                    applied = frames as i64;
                    break;
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(300));
        }
        let _ = fs::remove_file(&snap);
        if applied >= 0 {
            (merged, applied)
        } else {
            let _ = fs::remove_file(&merged);
            (main.to_path_buf(), -1)
        }
    }
}

/// Open read-only with `?immutable=1` so SQLite creates no sidecars in cache dir.
pub fn open_ro(path: &Path) -> Result<Connection> {
    let mut uri = String::from("file:");
    for ch in path.to_string_lossy().chars() {
        match ch {
            '%' => uri.push_str("%25"),
            '?' => uri.push_str("%3F"),
            '#' => uri.push_str("%23"),
            ' ' => uri.push_str("%20"),
            c => uri.push(c),
        }
    }
    uri.push_str("?immutable=1");
    Ok(Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )?)
}

pub fn append_suffix(p: &Path, suffix: &str) -> PathBuf {
    let mut s = p.as_os_str().to_os_string();
    s.push(suffix);
    PathBuf::from(s)
}

/// O(1) SQLite header + schema sanity check used on the hot incremental WAL path.
fn fast_header_ok(path: &Path) -> Result<bool> {
    let conn = open_ro(path)?;
    let ver: Result<i64, _> = conn.query_row("PRAGMA schema_version", [], |r| r.get(0));
    Ok(ver.is_ok())
}

pub fn quick_check(path: &Path) -> Result<bool> {
    let conn = open_ro(path)?;
    let mut stmt = conn.prepare("PRAGMA quick_check")?;
    let mut rows = stmt.query([])?;
    let mut ok = true;
    while let Some(row) = rows.next()? {
        let line: String = row.get(0)?;
        for part in line.lines() {
            let p = part.trim();
            if p.is_empty() || p == "ok" || p == "*** in database main ***" {
                continue;
            }
            if p.starts_with("Page ") && p.ends_with(": never used") {
                continue;
            }
            ok = false;
        }
    }
    Ok(ok)
}

fn cleanup_sidecars(base: &Path) {
    for suf in ["-shm", "-wal", ".tmp-shm", ".tmp-wal"] {
        let _ = fs::remove_file(append_suffix(base, suf));
    }
}

#[cfg(test)]
mod snapshot_tests {
    use super::*;
    use crate::crypto::{encrypt_page_for_test, WAL_FRAME_HDR_SZ};

    fn test_dir(tag: &str) -> PathBuf {
        let id = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("wx_store_{tag}_{}_{id}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn empty_sqlite_page1() -> [u8; PAGE_SZ] {
        let mut page = [0u8; PAGE_SZ];
        page[..16].copy_from_slice(b"SQLite format 3\0");
        page[16..18].copy_from_slice(&(PAGE_SZ as u16).to_be_bytes());
        page[18..24].copy_from_slice(&[1, 1, crate::crypto::RESERVE_SZ as u8, 64, 32, 32]);
        for (offset, value) in [(24, 1u32), (28, 1), (40, 1), (44, 4), (56, 1), (92, 1)] {
            page[offset..offset + 4].copy_from_slice(&value.to_be_bytes());
        }
        page[100] = 13;
        page[105..107]
            .copy_from_slice(&((PAGE_SZ - crate::crypto::RESERVE_SZ) as u16).to_be_bytes());
        page
    }

    #[test]
    fn incremental_wal_matches_full_decryption_byte_for_byte() {
        let dir = test_dir("inc_wal");
        let store_inc = Store::from_dir(dir.join("cache_inc"));
        let store_full = Store::from_dir(dir.join("cache_full"));
        let source = dir.join("msg.db");
        let wal_path = crate::paths::wal_sidecar(&source);
        let key = [7u8; KEY_SZ];
        let rel = "message/message_0.db";

        let p1 = empty_sqlite_page1();
        fs::write(&source, encrypt_page_for_test(&key, &p1, 1)).unwrap();

        // Build WAL with 1 frame first
        let salt = [0x42u8; 8];
        let mut p2_v1 = [0u8; PAGE_SZ];
        p2_v1[0] = 13;
        p2_v1[200..208].copy_from_slice(b"FRAME_01");
        let mut wal_bytes = vec![0u8; WAL_HEADER_SZ as usize];
        wal_bytes[16..24].copy_from_slice(&salt);
        let mut fh1 = [0u8; WAL_FRAME_HDR_SZ as usize];
        fh1[0..4].copy_from_slice(&2u32.to_be_bytes());
        fh1[8..16].copy_from_slice(&salt);
        wal_bytes.extend_from_slice(&fh1);
        wal_bytes.extend_from_slice(&encrypt_page_for_test(&key, &p2_v1, 2));
        fs::write(&wal_path, &wal_bytes).unwrap();

        let first = store_inc.ensure_detailed(&source, rel, &key, false).unwrap();
        assert_eq!(first.strategy, EnsureStrategy::FullDecrypt);
        assert_eq!(first.applied_frames, 1);

        let hit = store_inc.ensure_detailed(&source, rel, &key, false).unwrap();
        assert_eq!(hit.strategy, EnsureStrategy::CacheHit);

        // Append frame 2 without touching main DB mtime/size
        let mut p2_v2 = [0u8; PAGE_SZ];
        p2_v2[0] = 13;
        p2_v2[200..208].copy_from_slice(b"FRAME_02");
        let mut fh2 = [0u8; WAL_FRAME_HDR_SZ as usize];
        fh2[0..4].copy_from_slice(&2u32.to_be_bytes());
        fh2[8..16].copy_from_slice(&salt);
        wal_bytes.extend_from_slice(&fh2);
        wal_bytes.extend_from_slice(&encrypt_page_for_test(&key, &p2_v2, 2));
        fs::write(&wal_path, &wal_bytes).unwrap();

        let inc = store_inc.ensure_detailed(&source, rel, &key, false).unwrap();
        assert_eq!(inc.strategy, EnsureStrategy::IncrementalWal);
        assert_eq!(inc.applied_frames, 2);

        let full = store_full.ensure_detailed(&source, rel, &key, true).unwrap();
        assert_eq!(full.strategy, EnsureStrategy::FullDecrypt);
        assert_eq!(fs::read(&inc.path).unwrap(), fs::read(&full.path).unwrap());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn open_current_returns_a_queryable_snapshot_and_rejects_an_incomplete_wal() {
        let dir = test_dir("cur");
        let store = Store { dir: dir.clone() };
        let source = dir.join("source.db");
        let key = [7u8; KEY_SZ];
        let page = empty_sqlite_page1();
        fs::write(&source, encrypt_page_for_test(&key, &page, 1)).unwrap();

        let rel = "contact/contact.db";
        let conn = store.open_current(&source, rel, &key).unwrap();
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM sqlite_schema", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 0);
        let wal_path = crate::paths::wal_sidecar(&source);
        fs::write(&wal_path, [0; WAL_HEADER_SZ as usize + 1]).unwrap();
        assert!(store.open_current(&source, rel, &key).is_err());
        drop(conn);
        let _ = fs::remove_dir_all(&dir);
    }
}
