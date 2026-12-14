//! Protobuf wire primitives and WCDB zstd decompression helpers.

use anyhow::{anyhow, Result};

const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireValue<'a> {
    Varint(u64),
    Fixed64(u64),
    Bytes(&'a [u8]),
    Fixed32(u32),
}

fn read_varint(buf: &[u8], pos: &mut usize) -> Result<u64> {
    let mut val = 0u64;
    let mut shift = 0u32;
    while *pos < buf.len() {
        let b = buf[*pos];
        *pos += 1;
        if shift >= 64 {
            return Err(anyhow!("protobuf varint overflow"));
        }
        val |= ((b & 0x7f) as u64) << shift;
        if (b & 0x80) == 0 {
            return Ok(val);
        }
        shift += 7;
    }
    Err(anyhow!("truncated protobuf varint"))
}

pub fn parse_pb(buf: &[u8]) -> Result<Vec<(u32, WireValue<'_>)>> {
    let mut pos = 0usize;
    let mut out = Vec::new();
    while pos < buf.len() {
        let tag = read_varint(buf, &mut pos)?;
        let field_no = u32::try_from(tag >> 3).map_err(|_| anyhow!("field number overflow"))?;
        if field_no == 0 {
            return Err(anyhow!("invalid protobuf field number 0"));
        }
        let wire_type = (tag & 0x07) as u8;
        match wire_type {
            0 => {
                let v = read_varint(buf, &mut pos)?;
                out.push((field_no, WireValue::Varint(v)));
            }
            1 => {
                if pos + 8 > buf.len() {
                    return Err(anyhow!("truncated protobuf fixed64"));
                }
                let v = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
                pos += 8;
                out.push((field_no, WireValue::Fixed64(v)));
            }
            2 => {
                let len = read_varint(buf, &mut pos)? as usize;
                if pos.checked_add(len).map_or(true, |end| end > buf.len()) {
                    return Err(anyhow!("truncated protobuf length-delimited field"));
                }
                out.push((field_no, WireValue::Bytes(&buf[pos..pos + len])));
                pos += len;
            }
            5 => {
                if pos + 4 > buf.len() {
                    return Err(anyhow!("truncated protobuf fixed32"));
                }
                let v = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap());
                pos += 4;
                out.push((field_no, WireValue::Fixed32(v)));
            }
            other => return Err(anyhow!("unsupported protobuf wire type {other}")),
        }
    }
    Ok(out)
}

pub fn lossy_utf8(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(s) => s.to_string(),
        Err(_) => String::from_utf8_lossy(bytes).into_owned(),
    }
}

pub fn decode_text_or_zstd(raw: &[u8]) -> Result<String> {
    if raw.is_empty() {
        return Ok(String::new());
    }
    if raw.starts_with(&ZSTD_MAGIC) {
        let decompressed = zstd::stream::decode_all(std::io::Cursor::new(raw))?;
        return Ok(lossy_utf8(&decompressed));
    }
    Ok(lossy_utf8(raw))
}
