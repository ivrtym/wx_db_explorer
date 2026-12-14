//! Protobuf decoders for `contact.extra_buffer`, `chat_room.ext_buffer`, and `FMessageTable`.

use super::wire::{lossy_utf8, parse_pb, WireValue};
use anyhow::Result;
use wx_db_types::{
    ChatRoomExt, ChatRoomMemberDisplay, ContactExtra, FMessageDetail, FMessageDetailItem,
};

pub fn decode_contact_extra(blob: &[u8]) -> Result<ContactExtra> {
    let mut out = ContactExtra::default();
    if blob.is_empty() {
        return Ok(out);
    }
    for (fno, val) in parse_pb(blob)? {
        let present = match (fno, val) {
            (2, WireValue::Varint(v)) => {
                out.sex = v as i64;
                v != 0
            }
            (4, WireValue::Bytes(b)) if !b.is_empty() => {
                out.signature = lossy_utf8(b);
                true
            }
            (5, WireValue::Bytes(b)) if !b.is_empty() => {
                out.country = lossy_utf8(b);
                true
            }
            (6, WireValue::Bytes(b)) if !b.is_empty() => {
                out.province = lossy_utf8(b);
                true
            }
            (7, WireValue::Bytes(b)) if !b.is_empty() => {
                out.city = lossy_utf8(b);
                true
            }
            (8, WireValue::Varint(v)) => {
                out.add_scene = v as i64;
                v != 0
            }
            (9, WireValue::Bytes(b)) if !b.is_empty() => {
                out.verify_info = lossy_utf8(b);
                true
            }
            (17, WireValue::Varint(v)) => {
                out.flag_17 = v as i64;
                v != 0
            }
            (18, WireValue::Varint(v)) => {
                out.flag_18 = v as i64;
                v != 0
            }
            (27, WireValue::Bytes(sub)) if !sub.is_empty() => {
                if let Ok(sub_fields) = parse_pb(sub) {
                    for (sf, sv) in sub_fields {
                        match (sf, sv) {
                            (1, WireValue::Varint(v)) => out.sns_bg_flag = v as i64,
                            (2, WireValue::Bytes(b)) if !b.is_empty() => {
                                out.sns_bg_url = lossy_utf8(b);
                            }
                            (3, WireValue::Varint(v)) => out.sns_bg_object_id = v,
                            (4, WireValue::Varint(v)) => out.sns_flag = v as i64,
                            (5, WireValue::Varint(v)) => out.sns_flag_ex = v as i64,
                            _ => {}
                        }
                    }
                }
                true
            }
            (41, WireValue::Varint(v)) => {
                out.updated_at = v as i64;
                v != 0
            }
            (_, WireValue::Varint(v)) => v != 0 && v != u32::MAX as u64,
            (_, WireValue::Bytes(b)) => !b.is_empty(),
            (_, WireValue::Fixed32(v)) => v != 0,
            (_, WireValue::Fixed64(v)) => v != 0,
        };
        if present && !out.present_tags.contains(&fno) {
            out.present_tags.push(fno);
        }
    }
    out.present_tags.sort_unstable();
    Ok(out)
}

pub fn decode_chatroom_ext(blob: &[u8]) -> Result<ChatRoomExt> {
    let mut out = ChatRoomExt::default();
    if blob.is_empty() {
        return Ok(out);
    }
    for (fno, val) in parse_pb(blob)? {
        match (fno, val) {
            (1, WireValue::Bytes(sub)) if !sub.is_empty() => {
                let mut m = ChatRoomMemberDisplay::default();
                for (sf, sv) in parse_pb(sub)? {
                    match (sf, sv) {
                        (1, WireValue::Bytes(b)) => m.username = lossy_utf8(b),
                        (2, WireValue::Bytes(b)) => m.display_name = lossy_utf8(b),
                        (3, WireValue::Varint(v)) => m.flag = v as i64,
                        (4, WireValue::Bytes(b)) => m.inviter = lossy_utf8(b),
                        _ => {}
                    }
                }
                if !m.username.is_empty() {
                    out.members.push(m);
                }
            }
            (3, WireValue::Varint(v)) => out.field_3 = v as i64,
            (4, WireValue::Varint(v)) => out.field_4 = v as i64,
            _ => {}
        }
    }
    Ok(out)
}

pub fn decode_fmessage_detail(blob: &[u8]) -> Result<FMessageDetail> {
    let mut out = FMessageDetail::default();
    if blob.is_empty() {
        return Ok(out);
    }
    for (fno, val) in parse_pb(blob)? {
        match (fno, val) {
            (1, WireValue::Bytes(sub)) if !sub.is_empty() => {
                if let Ok(sub_fields) = parse_pb(sub) {
                    let mut item = FMessageDetailItem::default();
                    for (sf, sv) in sub_fields {
                        match (sf, sv) {
                            (1, WireValue::Varint(v)) => item.server_id = v as i64,
                            (2, WireValue::Bytes(b)) if !b.is_empty() => {
                                item.content = lossy_utf8(b);
                            }
                            (3, WireValue::Varint(v)) => item.timestamp = v as i64,
                            (4, WireValue::Varint(v)) => item.is_sender = v != 0,
                            _ => {}
                        }
                    }
                    if !item.content.is_empty() || item.timestamp > 0 || item.server_id != 0 {
                        out.items.push(item);
                    }
                }
            }
            (2, WireValue::Varint(v)) => out.flag_2 = v as i64,
            (3, WireValue::Varint(v)) => out.flag_3 = v as i64,
            (4, WireValue::Varint(v)) => out.flag_4 = v as i64,
            _ => {}
        }
    }
    Ok(out)
}
