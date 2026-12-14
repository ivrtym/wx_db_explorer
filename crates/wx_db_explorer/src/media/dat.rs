//! `.dat` 图片解密与容器/MIME 嗅探（pure in-memory）。

use anyhow::{anyhow, Result};

pub const V1_MAGIC: [u8; 6] = [0x07, 0x08, 0x05, 0x56, 0x02, 0x05];
pub const V2_MAGIC: [u8; 6] = [0x07, 0x08, 0x56, 0x32, 0x08, 0x07];
const FOOTER_MAX: usize = 64;

/// 三档副本的优先级：原件 > 微信下发的那份 > 预览图。
pub const TIER_ORDER: [&str; 3] = ["original", "mid", "thumb"];

pub(crate) fn align16(n: u32) -> usize {
    if n % 16 == 0 {
        n as usize + 16
    } else {
        ((n as usize + 15) / 16) * 16
    }
}

/// 从文件尾部反推单字节 XOR key（JPEG 以 `FF D9` 结尾；允许尾部有页脚）。
pub fn derive_xor_from_tail(data: &[u8]) -> Option<u8> {
    if data.len() < 2 {
        return None;
    }
    let tail = &data[data.len().saturating_sub(2 + FOOTER_MAX)..];
    for off in 0..tail.len().saturating_sub(1) {
        let a = tail[tail.len() - 2 - off];
        let b = tail[tail.len() - 1 - off];
        let key = a ^ 0xFF;
        if b ^ key == 0xD9 {
            return Some(key);
        }
    }
    None
}

/// AES-128-ECB 解密（NoPadding），返回全部明文块。
pub(crate) fn aes_ecb_decrypt(key: &[u8; 16], enc: &[u8]) -> Result<Vec<u8>> {
    use aes::cipher::{BlockDecrypt, KeyInit};
    let cipher = aes::Aes128::new_from_slice(key).map_err(|e| anyhow!("AES key: {e}"))?;
    let mut out = Vec::with_capacity(enc.len());
    for chunk in enc.chunks_exact(16) {
        let mut block = aes::cipher::Block::<aes::Aes128>::clone_from_slice(chunk);
        cipher.decrypt_block(&mut block);
        out.extend_from_slice(&block);
    }
    Ok(out)
}

fn unpad_pkcs7(mut v: Vec<u8>) -> Vec<u8> {
    if let Some(&pad) = v.last() {
        let p = pad as usize;
        if (1..=16).contains(&p) && v.len() >= p && v[v.len() - p..].iter().all(|&b| b == pad) {
            v.truncate(v.len() - p);
        }
    }
    v
}

pub(crate) fn image_magic_ok(b: &[u8]) -> bool {
    b.starts_with(&[0xFF, 0xD8, 0xFF])
        || b.starts_with(b"\x89PNG")
        || b.starts_with(b"GIF8")
        || b.starts_with(b"RIFF")
        || b.starts_with(b"wxgf")
}

/// 解密 V2 `.dat`。
pub fn decrypt_v2(data: &[u8], aes: &[u8; 16], xor: u8) -> Result<Vec<u8>> {
    if data.len() < 31 {
        return Err(anyhow!("V2 文件过短"));
    }
    let aes_size = u32::from_le_bytes(data[6..10].try_into().unwrap());
    let xor_size = u32::from_le_bytes(data[10..14].try_into().unwrap()) as usize;
    let blk = align16(aes_size);
    let off = 15;
    if off + blk > data.len() {
        return Err(anyhow!("V2 AES 段越界"));
    }
    let head = aes_ecb_decrypt(aes, &data[off..off + blk])?;
    let head = unpad_pkcs7(head);
    let mid_end = data.len().saturating_sub(xor_size);
    let mut out = Vec::with_capacity(data.len());
    out.extend_from_slice(&head);
    if mid_end > off + blk {
        out.extend_from_slice(&data[off + blk..mid_end]);
    }
    if xor_size > 0 && xor_size <= data.len() {
        for b in &data[mid_end..] {
            out.push(b ^ xor);
        }
    }
    Ok(trim_footer(out))
}

/// 按图片结束标记裁掉尾部页脚（JPEG / PNG / GIF）。
pub fn trim_footer(mut v: Vec<u8>) -> Vec<u8> {
    let end: &[u8] = if v.starts_with(&[0xFF, 0xD8, 0xFF]) {
        &[0xFF, 0xD9]
    } else if v.starts_with(b"\x89PNG") {
        &[0xAE, 0x42, 0x60, 0x82]
    } else if v.starts_with(b"GIF8") {
        b";"
    } else {
        return v;
    };
    if v.ends_with(end) {
        return v;
    }
    if let Some(pos) = v.windows(end.len()).rposition(|w| w == end) {
        let cut = pos + end.len();
        if v.len() - cut <= FOOTER_MAX {
            v.truncate(cut);
        }
    }
    v
}

/// 缓存容器（朋友圈 Sns）可能是图片也可能是 mp4。
pub fn container_ext(bytes: &[u8]) -> &'static str {
    if bytes.len() >= 12 && &bytes[4..8] == b"ftyp" {
        return "mp4";
    }
    image_ext(bytes)
}

pub fn image_ext(bytes: &[u8]) -> &'static str {
    if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        "jpg"
    } else if bytes.starts_with(b"\x89PNG") {
        "png"
    } else if bytes.starts_with(b"GIF8") {
        "gif"
    } else if bytes.starts_with(b"RIFF") {
        "webp"
    } else {
        "bin"
    }
}

pub fn mime_for_image_ext(ext: &str) -> &'static str {
    match ext {
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "mp4" => "video/mp4",
        _ => "application/octet-stream",
    }
}

pub fn mime_for_filename(name: &str) -> &'static str {
    let ext = name.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    match ext.as_str() {
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "mp4" => "video/mp4",
        "silk" => "audio/silk",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "pdf" => "application/pdf",
        "txt" | "log" | "csv" | "md" => "text/plain; charset=utf-8",
        "json" => "application/json",
        "zip" => "application/zip",
        _ => "application/octet-stream",
    }
}

/// 解密任意 `.dat`（V2 / V1 / 早期纯异或）。
pub fn decrypt_dat(data: &[u8], aes: Option<&[u8; 16]>, xor: Option<u8>) -> Result<Vec<u8>> {
    if data.len() > 6 && data[..6] == V2_MAGIC {
        let key = aes.ok_or_else(|| anyhow!("缺少图片 AES key"))?;
        let x = xor
            .or_else(|| derive_xor_from_tail(data))
            .ok_or_else(|| anyhow!("无法从尾部反推 XOR key"))?;
        return decrypt_v2(data, key, x);
    }
    if data.len() > 22 && data[..6] == V1_MAGIC {
        let x = xor
            .or_else(|| derive_xor_from_tail(data))
            .ok_or_else(|| anyhow!("无法从尾部反推 XOR key"))?;
        let body = &data[22..];
        let mut out = Vec::with_capacity(body.len());
        for b in body {
            out.push(b ^ x);
        }
        return Ok(trim_footer(out));
    }
    // 早期纯异或（无签名）
    for cand in [0x88u8, 0x30, 0xFF, 0xE9] {
        let out: Vec<u8> = data.iter().map(|b| b ^ cand).collect();
        if image_magic_ok(&out) {
            return Ok(trim_footer(out));
        }
    }
    Err(anyhow!("无法识别的图片加密格式"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn align_rules() {
        assert_eq!(align16(16), 32);
        assert_eq!(align16(17), 32);
        assert_eq!(align16(31), 32);
        assert_eq!(align16(32), 48);
    }

    #[test]
    fn xor_from_jpeg_tail() {
        let mut data = vec![0u8; 40];
        data[38] = 0xFF ^ 0x12;
        data[39] = 0xD9 ^ 0x12;
        assert_eq!(derive_xor_from_tail(&data), Some(0x12));
    }

    #[test]
    fn v2_roundtrip() {
        use aes::cipher::{BlockEncrypt, KeyInit};
        let key = [0x11u8; 16];
        let aes_size: u32 = 16;
        let xor: u8 = 0x5A;
        let mut head = vec![0xFF, 0xD8, 0xFF, 0xE0];
        head.extend_from_slice(&[0u8; 12]);
        head.extend_from_slice(&[0x10u8; 16]);
        let cipher = aes::Aes128::new_from_slice(&key).unwrap();
        let mut enc = Vec::new();
        for chunk in head.chunks_exact(16) {
            let mut b = aes::cipher::Block::<aes::Aes128>::clone_from_slice(chunk);
            cipher.encrypt_block(&mut b);
            enc.extend_from_slice(&b);
        }
        let mid = b"MIDDLE-RAW".to_vec();
        let tail_plain = b"TAIL-FFD9".to_vec();
        let tail: Vec<u8> = tail_plain.iter().map(|b| b ^ xor).collect();

        let mut dat = Vec::new();
        dat.extend_from_slice(&V2_MAGIC);
        dat.extend_from_slice(&aes_size.to_le_bytes());
        dat.extend_from_slice(&(tail.len() as u32).to_le_bytes());
        dat.push(0x01);
        dat.extend_from_slice(&enc);
        dat.extend_from_slice(&mid);
        dat.extend_from_slice(&tail);

        let out = decrypt_v2(&dat, &key, xor).unwrap();
        assert!(out.starts_with(&[0xFF, 0xD8, 0xFF]));
        assert!(out.windows(10).any(|w| w == b"MIDDLE-RAW"));
        assert!(out.ends_with(b"TAIL-FFD9"));
    }
}
