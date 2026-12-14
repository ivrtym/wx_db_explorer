//! 图片密钥发现与缓存：缓存文件、`cfgDword` 派生、`/proc/<pid>/mem` 探针验证。

use anyhow::Result;
use md5::Digest;
use std::fs;
use std::path::{Path, PathBuf};

use super::dat::{aes_ecb_decrypt, align16, derive_xor_from_tail, image_magic_ok, V2_MAGIC};

/// 找一张 V2 样本（用于验证候选密钥）。
pub fn find_probe(account_dir: &Path) -> Option<PathBuf> {
    let base = account_dir.join("msg").join("attach");
    let mut stack = vec![base];
    while let Some(d) = stack.pop() {
        let Ok(rd) = fs::read_dir(&d) else { continue };
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
                continue;
            }
            if p.extension().and_then(|s| s.to_str()) != Some("dat") {
                continue;
            }
            if let Ok(head) = read_head(&p, 31) {
                if head.len() >= 31 && head[..6] == V2_MAGIC {
                    let aes_size = u32::from_le_bytes(head[6..10].try_into().unwrap());
                    if aes_size >= 16 {
                        return Some(p);
                    }
                }
            }
        }
    }
    None
}

fn read_head(p: &Path, n: usize) -> Result<Vec<u8>> {
    use std::io::Read;
    let mut f = fs::File::open(p)?;
    let mut buf = vec![0u8; n];
    let got = f.read(&mut buf)?;
    buf.truncate(got);
    Ok(buf)
}

/// 用候选 key 试解探针首块，命中图片魔数即通过。
pub fn key_matches(key: &[u8; 16], dat: &Path) -> bool {
    let Ok(head) = read_head(dat, 64) else {
        return false;
    };
    if head.len() < 31 || head[..6] != V2_MAGIC {
        return false;
    }
    let aes_size = u32::from_le_bytes(head[6..10].try_into().unwrap());
    let blk = align16(aes_size);
    let Some(enc) = head.get(15..15 + blk.min(64 - 15)) else {
        return false;
    };
    if enc.len() < 16 {
        return false;
    }
    let enc = &enc[..enc.len() - enc.len() % 16];
    match aes_ecb_decrypt(key, enc) {
        Ok(pt) => image_magic_ok(&pt),
        Err(_) => false,
    }
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct ImageKey {
    pub aes_key: String,
    pub xor_key: Option<u8>,
}

/// 全局/旧版图片密钥缓存路径（仅作兼容回退）。
pub fn key_cache_file() -> PathBuf {
    crate::paths::cache_root().join("image_key.json")
}

/// 按账号隔离的图片密钥缓存路径：`~/.local/share/wx_db_explorer/accounts/<account>/image_key.json`。
pub fn key_cache_file_for(account: &str) -> PathBuf {
    crate::paths::cache_root()
        .join("accounts")
        .join(account)
        .join("image_key.json")
}

pub fn load_cached_key_for(account: Option<&str>) -> Option<ImageKey> {
    let mut candidates = Vec::new();
    if let Some(acct) = account.filter(|s| !s.is_empty()) {
        candidates.push(key_cache_file_for(acct));
    }
    candidates.push(key_cache_file());
    candidates.push(crate::paths::legacy_cache_root().join("image_key.json"));
    candidates.push(crate::paths::user_home().join(".local/share/wechatauto/image_key.json"));

    for p in candidates {
        let Ok(text) = fs::read_to_string(&p) else {
            continue;
        };
        if let Ok(k) = serde_json::from_str::<ImageKey>(&text) {
            if k.aes_key.len() >= 16 {
                return Some(k);
            }
        }
    }
    None
}

pub fn load_cached_key() -> Option<ImageKey> {
    load_cached_key_for(None)
}

pub fn save_cached_key_for(account: Option<&str>, k: &ImageKey) {
    let p = match account.filter(|s| !s.is_empty()) {
        Some(acct) => key_cache_file_for(acct),
        None => key_cache_file(),
    };
    if let Some(d) = p.parent() {
        let _ = fs::create_dir_all(d);
    }
    if let Ok(text) = serde_json::to_string_pretty(k) {
        let tmp = p.with_extension("json.tmp");
        if fs::write(&tmp, text).is_ok() {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600));
            }
            let _ = fs::rename(&tmp, &p);
        }
    }
}

pub fn save_cached_key(k: &ImageKey) {
    save_cached_key_for(None, k);
}

/// 内存里扫描 16 位十六进制串，用探针验证出图片 AES key。
pub fn scan_key(probe: &Path) -> Option<[u8; 16]> {
    let pids = crate::proc::find_pids();
    let mut seen: std::collections::HashSet<[u8; 16]> = std::collections::HashSet::new();
    for pid in pids {
        let regions = crate::proc::readable_regions(pid);
        let mut mem = match std::fs::File::open(format!("/proc/{pid}/mem")) {
            Ok(f) => f,
            Err(_) => continue,
        };
        for (start, end) in regions {
            let mut addr = start;
            const CHUNK: usize = 8 * 1024 * 1024;
            while addr < end {
                let want = CHUNK.min((end - addr) as usize);
                let Some(buf) = crate::proc::read_at(&mut mem, addr, want) else {
                    addr += want as u64;
                    continue;
                };
                let mut i = 0;
                while i < buf.len() {
                    if !buf[i].is_ascii_hexdigit() {
                        i += 1;
                        continue;
                    }
                    let s = i;
                    while i < buf.len() && buf[i].is_ascii_hexdigit() {
                        i += 1;
                    }
                    let run = &buf[s..i];
                    if run.len() >= 16 {
                        for w in run.windows(16) {
                            let mut key = [0u8; 16];
                            key.copy_from_slice(w);
                            if !seen.insert(key) {
                                continue;
                            }
                            if key_matches(&key, probe) {
                                return Some(key);
                            }
                            if seen.len() > 400_000 {
                                return None;
                            }
                        }
                    }
                }
                addr += want as u64;
            }
        }
    }
    None
}

/// 解析图片 key：按账号缓存 → 内存扫描。
pub fn detect_image_key_for(
    account: Option<&str>,
    probe: &Path,
    refresh: bool,
) -> Option<ImageKey> {
    if !refresh {
        if let Some(k) = load_cached_key_for(account) {
            let aes = ascii_key(&k.aes_key)?;
            if key_matches(&aes, probe) {
                return Some(k);
            }
        }
    }
    let aes = scan_key(probe)?;
    let xor = fs::read(probe).ok().and_then(|d| derive_xor_from_tail(&d));
    let k = ImageKey {
        aes_key: String::from_utf8_lossy(&aes).to_string(),
        xor_key: xor,
    };
    save_cached_key_for(account, &k);
    Some(k)
}

/// 解析图片 key：缓存 → 内存扫描。
pub fn detect_image_key(probe: &Path, refresh: bool) -> Option<ImageKey> {
    detect_image_key_for(None, probe, refresh)
}

/// 由 cfgDword 派生图片密钥：`aes = MD5(str(cfgDword) + wxid)[:16]`，`xor = cfgDword & 0xFF`。
pub fn derive_from_cfg_dword(cfg_dword: u32, wxid: &str) -> ([u8; 16], u8) {
    let seed = format!("{}{}", cfg_dword, wxid);
    let hex = format!("{:x}", md5::Md5::digest(seed.as_bytes()));
    let mut aes = [0u8; 16];
    aes.copy_from_slice(&hex.as_bytes()[..16]);
    (aes, (cfg_dword & 0xFF) as u8)
}

/// 解析图片密钥：按账号缓存 → cfgDword 派生（不需要打开图片）。
pub fn resolve_key_for(
    account: Option<&str>,
    cfg_dwords: &[u32],
    wxid: &str,
    probe: &Path,
) -> Option<ImageKey> {
    if let Some(k) = load_cached_key_for(account) {
        if let Some(a) = ascii_key(&k.aes_key) {
            if key_matches(&a, probe) {
                return Some(k);
            }
        }
    }
    for d in cfg_dwords {
        let (aes, xor) = derive_from_cfg_dword(*d, wxid);
        if key_matches(&aes, probe) {
            let k = ImageKey {
                aes_key: String::from_utf8_lossy(&aes).to_string(),
                xor_key: Some(xor),
            };
            save_cached_key_for(account, &k);
            return Some(k);
        }
    }
    None
}

/// 解析图片密钥：缓存 → cfgDword 派生（不需要打开图片）。
pub fn resolve_key(cfg_dwords: &[u32], wxid: &str, probe: &Path) -> Option<ImageKey> {
    resolve_key_for(None, cfg_dwords, wxid, probe)
}

/// 在 Config 对象附近暴力找 cfgDword（按账号隔离缓存）：读 1KB 窗口，逐 4 字节尝试派生并用探针验证。
pub fn scan_cfg_dword_for(
    cache_account: Option<&str>,
    probe: &Path,
    wxid: &str,
    account: &str,
) -> Option<ImageKey> {
    use std::fs::File;
    for pid in crate::proc::find_pids() {
        let Ok(ex) = crate::keys::extract(pid) else {
            continue;
        };
        let Ok(mut mem) = File::open(format!("/proc/{pid}/mem")) else {
            continue;
        };
        for cfg in ex.cfgs {
            let Some(win) = crate::proc::read_at(&mut mem, cfg, 0x400) else {
                continue;
            };
            for off in (0..win.len().saturating_sub(4)).step_by(4) {
                let d = u32::from_le_bytes(win[off..off + 4].try_into().unwrap());
                if d == 0 {
                    continue;
                }
                for who in [wxid, account] {
                    let (aes, xor) = derive_from_cfg_dword(d, who);
                    if key_matches(&aes, probe) {
                        let k = ImageKey {
                            aes_key: String::from_utf8_lossy(&aes).to_string(),
                            xor_key: Some(xor),
                        };
                        save_cached_key_for(cache_account.or(Some(account)), &k);
                        return Some(k);
                    }
                }
            }
        }
    }
    None
}

/// 在 Config 对象附近暴力找 cfgDword：读 1KB 窗口，逐 4 字节尝试派生并用探针验证。
pub fn scan_cfg_dword(probe: &Path, wxid: &str, account: &str) -> Option<ImageKey> {
    scan_cfg_dword_for(Some(account), probe, wxid, account)
}

pub fn ascii_key(s: &str) -> Option<[u8; 16]> {
    let b = s.as_bytes();
    if b.len() != 16 {
        return None;
    }
    let mut k = [0u8; 16];
    k.copy_from_slice(b);
    Some(k)
}
