//! Message, Favorite, and FriendRequest XML payload decoders.

use super::wire::decode_text_or_zstd;
use anyhow::Result;
use wx_db_types::{
    FavoriteXmlMeta, FriendRequestXml, GroupInviteMeta, MessageSourceInfo, MessageXmlMeta,
    ReferMessageMeta, WeAppMeta,
};

fn xml_tag<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    let open = format!("<{name}>");
    let open_attr = format!("<{name} ");
    let close = format!("</{name}>");
    let body_start = if let Some(i) = xml.find(&open) {
        i + open.len()
    } else if let Some(i) = xml.find(&open_attr) {
        let gt = xml[i..].find('>')?;
        i + gt + 1
    } else {
        return None;
    };
    let end = xml[body_start..].find(&close)? + body_start;
    Some(&xml[body_start..end])
}

fn xml_unescape_basic(s: &str) -> String {
    let trimmed = s
        .trim()
        .strip_prefix("<![CDATA[")
        .and_then(|rest| rest.strip_suffix("]]>"))
        .unwrap_or(s.trim());
    trimmed
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
}


/// 解码 `Msg_<md5>.source`（支持明文 XML 或 zstd 压缩帧）。
pub fn decode_message_source(raw: &[u8]) -> Result<MessageSourceInfo> {
    let text = decode_text_or_zstd(raw)?;
    let mut info = MessageSourceInfo {
        raw_xml: text.trim().to_string(),
        ..Default::default()
    };
    if let Some(at_raw) = xml_tag(&info.raw_xml, "atuserlist") {
        info.at_users = xml_unescape_basic(at_raw)
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
    }
    info.silence = xml_tag(&info.raw_xml, "silence").and_then(|v| v.trim().parse::<i64>().ok());
    info.member_count =
        xml_tag(&info.raw_xml, "membercount").and_then(|v| v.trim().parse::<i64>().ok());
    if let Some(al) = xml_tag(&info.raw_xml, "alnode") {
        info.alnode_fr = xml_tag(al, "fr").map(xml_unescape_basic);
    }
    Ok(info)
}

/// 引用消息结构（`<refermsg>`）。

/// 判定一条消息是否属于群聊邀请卡片（`group_invite`）或群内入群/确认系统通知（`group_invite_notice`）。
pub fn classify_group_invite(
    type_code: i64,
    content: &str,
    xml_meta: Option<&MessageXmlMeta>,
) -> (Option<String>, Option<GroupInviteMeta>) {
    let base_type = if type_code > 0xFFFF {
        type_code & 0xFFFF_FFFF
    } else {
        type_code
    };
    if base_type == 49 {
        let parsed;
        let meta = match xml_meta {
            Some(m) => Some(m),
            None if content.trim_start().starts_with('<') => {
                parsed = decode_message_xml(content.as_bytes()).ok();
                parsed.as_ref()
            }
            None => None,
        };
        if let Some(m) = meta {
            let is_invite_url = m.url.contains("addchatroombyinvite")
                || m.url.contains("addopenimchatroombyinvite");
            if m.appmsg_type == Some(5) && (is_invite_url || m.title.trim() == "邀请你加入群聊")
            {
                let (inviter, group_name) = parse_invite_card_desc(&m.description);
                return (
                    Some("group_invite".to_string()),
                    Some(GroupInviteMeta {
                        scene: "invite_card".to_string(),
                        inviter,
                        group_name,
                        url: m.url.clone(),
                        is_openim: m.url.contains("addopenimchatroombyinvite"),
                    }),
                );
            }
        }
    }
    if base_type == 10000 {
        let text = if let Some(start) = content.find("<sysmsg") {
            xml_tag(&content[start..], "template")
                .map(xml_unescape_basic)
                .unwrap_or_else(|| content[start..].to_string())
        } else {
            content.to_string()
        };
        let is_join_notice = text.contains("加入了群聊")
            || text.contains("加入群聊")
            || text.contains("进群需要群主");
        if is_join_notice {
            let inviter = extract_leading_quoted(&text);
            return (
                Some("group_invite_notice".to_string()),
                Some(GroupInviteMeta {
                    scene: "system_notice".to_string(),
                    inviter,
                    group_name: String::new(),
                    url: String::new(),
                    is_openim: false,
                }),
            );
        }
    }
    (None, None)
}

fn trim_quotes(s: &str) -> String {
    s.trim()
        .trim_matches(|c| matches!(c, '"' | '“' | '”' | '\''))
        .trim()
        .to_string()
}

fn parse_invite_card_desc(desc: &str) -> (String, String) {
    let Some((before, after)) = desc.split_once("邀请你加入群聊") else {
        return (String::new(), String::new());
    };
    let inviter = trim_quotes(before);
    let group_part = after
        .split_once("，进入")
        .or_else(|| after.split_once(","))
        .map(|(g, _)| g)
        .unwrap_or(after);
    (inviter, trim_quotes(group_part))
}

fn extract_leading_quoted(text: &str) -> String {
    let trimmed = text.trim();
    for (open, close) in [('"', '"'), ('“', '”')] {
        if let Some(rest) = trimmed.strip_prefix(open) {
            if let Some((name, _)) = rest.split_once(close) {
                if !name.starts_with('$') {
                    return name.trim().to_string();
                }
            }
        }
    }
    String::new()
}

fn xml_tags_all<'a>(xml: &'a str, name: &str) -> Vec<&'a str> {
    let open = format!("<{name}>");
    let open_attr = format!("<{name} ");
    let close = format!("</{name}>");
    let mut out = Vec::new();
    let mut rest = xml;
    while !rest.is_empty() {
        let next_plain = rest.find(&open).map(|i| (i, false));
        let next_attr = rest.find(&open_attr).map(|i| (i, true));
        let picked = match (next_plain, next_attr) {
            (Some(a), Some(b)) => Some(if a.0 <= b.0 { a } else { b }),
            (Some(a), None) | (None, Some(a)) => Some(a),
            (None, None) => None,
        };
        let Some((idx, has_attr)) = picked else {
            break;
        };
        let body_start = if has_attr {
            let Some(gt) = rest[idx..].find('>') else {
                break;
            };
            idx + gt + 1
        } else {
            idx + open.len()
        };
        let Some(end_rel) = rest[body_start..].find(&close) else {
            break;
        };
        let body_end = body_start + end_rel;
        out.push(&rest[body_start..body_end]);
        rest = &rest[body_end + close.len()..];
    }
    out
}

fn extract_weapp_block(scope: &str, fallback_username: &str, fallback_appid: &str) -> Option<WeAppMeta> {
    let block = xml_tag(scope, "weappinfo")
        .or_else(|| xml_tag(scope, "appbranditem"));
    let Some(b) = block else {
        if fallback_appid.is_empty() && fallback_username.is_empty() {
            return None;
        }
        return Some(WeAppMeta {
            username: fallback_username.to_string(),
            appid: fallback_appid.to_string(),
            ..Default::default()
        });
    };
    let username = xml_tag(b, "username")
        .map(xml_unescape_basic)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| fallback_username.to_string());
    let appid = xml_tag(b, "appid")
        .map(xml_unescape_basic)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| fallback_appid.to_string());
    let pagepath = xml_tag(b, "pagepath").map(xml_unescape_basic).unwrap_or_default();
    let sourcedisplayname = xml_tag(b, "sourcedisplayname")
        .or_else(|| xml_tag(scope, "sourcedisplayname"))
        .map(xml_unescape_basic)
        .unwrap_or_default();
    let icon_url = xml_tag(b, "weappiconurl")
        .or_else(|| xml_tag(b, "iconurl"))
        .map(xml_unescape_basic)
        .unwrap_or_default();
    let version = xml_tag(b, "version").and_then(|v| v.trim().parse::<i64>().ok());
    if username.is_empty() && appid.is_empty() && pagepath.is_empty() && sourcedisplayname.is_empty() {
        return None;
    }
    Some(WeAppMeta {
        username,
        appid,
        pagepath,
        sourcedisplayname,
        icon_url,
        version,
    })
}

/// 解码消息正文 `<msg>` / `<appmsg>` / `<refermsg>` / `<weappinfo>` XML（支持 zstd 压缩正文）。

pub fn decode_message_xml(raw: &[u8]) -> Result<MessageXmlMeta> {
    let text = decode_text_or_zstd(raw)?;
    let mut out = MessageXmlMeta::default();
    let app_scope = xml_tag(&text, "appmsg").unwrap_or(&text);

    out.appmsg_type = xml_tag(app_scope, "type").and_then(|v| v.trim().parse::<i64>().ok());
    if let Some(t) = xml_tag(app_scope, "title") {
        out.title = xml_unescape_basic(t);
    }
    if let Some(d) = xml_tag(app_scope, "des") {
        out.description = xml_unescape_basic(d);
    }
    if let Some(u) = xml_tag(app_scope, "url") {
        out.url = xml_unescape_basic(u);
    }
    if let Some(ai) = xml_tag(&text, "appinfo") {
        if let Some(an) = xml_tag(ai, "appname") {
            out.app_name = xml_unescape_basic(an);
        }
    }
    out.file_size = xml_tag(app_scope, "totallen").and_then(|v| v.trim().parse::<u64>().ok());
    if let Some(m) = xml_tag(app_scope, "md5") {
        out.md5 = xml_unescape_basic(m);
    }
    if let Some(rf) = xml_tag(app_scope, "refermsg") {
        out.refer = Some(ReferMessageMeta {
            refer_type: xml_tag(rf, "type").and_then(|v| v.trim().parse::<i64>().ok()),
            svrid: xml_tag(rf, "svrid").map(xml_unescape_basic).unwrap_or_default(),
            from_usr: xml_tag(rf, "fromusr")
                .map(xml_unescape_basic)
                .unwrap_or_default(),
            chat_usr: xml_tag(rf, "chatusr")
                .map(xml_unescape_basic)
                .unwrap_or_default(),
            display_name: xml_tag(rf, "displayname")
                .map(xml_unescape_basic)
                .unwrap_or_default(),
            content: xml_tag(rf, "content")
                .map(xml_unescape_basic)
                .unwrap_or_default(),
        });
    }
    let fallback_brand = xml_tag(app_scope, "sourceusername")
        .map(xml_unescape_basic)
        .unwrap_or_default();
    out.weapp = extract_weapp_block(app_scope, &fallback_brand, "");
    Ok(out)
}

/// 解码 `favorite.db` 中的 `<favitem>` XML 结构（支持 zstd 压缩与明文）。

pub fn decode_favorite_xml(raw: &[u8]) -> Result<FavoriteXmlMeta> {
    let text = decode_text_or_zstd(raw)?;
    let mut out = FavoriteXmlMeta::default();
    let fav_scope = xml_tag(&text, "favitem").unwrap_or(&text);

    if let Some(idx) = text.find("<favitem ") {
        if let Some(gt) = text[idx..].find('>') {
            out.fav_type = xml_attr(&text[idx..idx + gt + 1], "type")
                .and_then(|v| v.trim().parse::<i64>().ok());
        }
    }

    let first_data = xml_tag(fav_scope, "dataitem").unwrap_or("");
    out.title = xml_tag(fav_scope, "title")
        .or_else(|| xml_tag(first_data, "datatitle"))
        .map(xml_unescape_basic)
        .unwrap_or_default();
    out.description = xml_tag(fav_scope, "desc")
        .or_else(|| xml_tag(first_data, "datadesc"))
        .map(xml_unescape_basic)
        .unwrap_or_default();
    out.url = xml_tag(fav_scope, "link")
        .or_else(|| xml_tag(fav_scope, "url"))
        .map(xml_unescape_basic)
        .unwrap_or_default();

    let src_block = xml_tag(fav_scope, "source").unwrap_or("");
    out.source_username = xml_tag(src_block, "fromusr")
        .or_else(|| xml_tag(src_block, "realchatname"))
        .map(xml_unescape_basic)
        .unwrap_or_default();
    out.source_id = xml_tag(src_block, "sourceid")
        .map(xml_unescape_basic)
        .unwrap_or_default();
    let brand_id = xml_tag(src_block, "brandid")
        .map(xml_unescape_basic)
        .unwrap_or_default();
    let mut fallback_appid = xml_tag(src_block, "appid")
        .map(xml_unescape_basic)
        .unwrap_or_default();
    if fallback_appid.is_empty() {
        if let Some(star) = xml_tag(fav_scope, "starbizkey").map(xml_unescape_basic) {
            if let Some(rest) = star.strip_prefix("weapp_") {
                if let Some((aid, _)) = rest.split_once('_') {
                    fallback_appid = aid.to_string();
                }
            }
        }
    }
    out.weapp = extract_weapp_block(fav_scope, &brand_id, &fallback_appid);

    if let Some(tag_scope) = xml_tag(fav_scope, "taglist") {
        for t in xml_tags_all(tag_scope, "tag") {
            let clean = xml_unescape_basic(t);
            if !clean.is_empty() && !out.tags.contains(&clean) {
                out.tags.push(clean);
            }
        }
    }
    Ok(out)
}

/// `fmessage` 好友验证请求 XML 结构化字段。

fn xml_attr(xml: &str, attr: &str) -> Option<String> {
    for quote in ['"', '\''] {
        let pat = format!("{attr}={quote}");
        if let Some(idx) = xml.find(&pat) {
            let start = idx + pat.len();
            if let Some(end_rel) = xml[start..].find(quote) {
                return Some(xml_unescape_basic(&xml[start..start + end_rel]));
            }
        }
    }
    None
}

/// 解析 `Msg_<md5("fmessage")>` 验证通知 XML（支持明文与 zstd）。
pub fn decode_friend_request_xml(raw: &[u8]) -> Result<FriendRequestXml> {
    let text = decode_text_or_zstd(raw)?;
    let scope = xml_tag(&text, "msg")
        .or_else(|| text.find("<msg ").map(|i| &text[i..]))
        .unwrap_or(&text);
    Ok(FriendRequestXml {
        from_username: xml_attr(scope, "fromusername").unwrap_or_default(),
        encrypt_username: xml_attr(scope, "encryptusername").unwrap_or_default(),
        from_nickname: xml_attr(scope, "fromnickname").unwrap_or_default(),
        alias: xml_attr(scope, "alias").unwrap_or_default(),
        content: xml_attr(scope, "content")
            .or_else(|| xml_tag(scope, "content").map(xml_unescape_basic))
            .unwrap_or_default(),
        scene: xml_attr(scope, "scene").and_then(|v| v.trim().parse::<i64>().ok()),
        ticket: xml_attr(scope, "ticket").unwrap_or_default(),
        big_head_url: xml_attr(scope, "bigheadimgurl").unwrap_or_default(),
        small_head_url: xml_attr(scope, "smallheadimgurl").unwrap_or_default(),
    })
}


#[cfg(test)]
mod tests {
    use super::super::records::*;
    use super::super::wire::parse_pb;
    use super::*;
    use wx_db_types::{ChatRoomExt, ContactExtra, FMessageDetail};

    fn push_varint(buf: &mut Vec<u8>, mut v: u64) {
        loop {
            let b = (v & 0x7f) as u8;
            v >>= 7;
            if v == 0 {
                buf.push(b);
                break;
            }
            buf.push(b | 0x80);
        }
    }

    fn push_pb_varint(buf: &mut Vec<u8>, fno: u32, v: u64) {
        push_varint(buf, ((fno as u64) << 3) | 0);
        push_varint(buf, v);
    }

    fn push_pb_bytes(buf: &mut Vec<u8>, fno: u32, data: &[u8]) {
        push_varint(buf, ((fno as u64) << 3) | 2);
        push_varint(buf, data.len() as u64);
        buf.extend_from_slice(data);
    }

    #[test]
    fn contact_extra_decodes_known_tags_and_skips_unknown() {
        let mut sns = Vec::new();
        push_pb_varint(&mut sns, 1, 1);
        push_pb_bytes(&mut sns, 2, b"https://example.com/bg.jpg");
        push_pb_varint(&mut sns, 3, 14109199057107096242);
        push_pb_varint(&mut sns, 4, 7297);
        push_pb_varint(&mut sns, 5, 72);

        let mut pb = Vec::new();
        push_pb_varint(&mut pb, 2, 1);
        push_pb_bytes(&mut pb, 4, "测试签名".as_bytes());
        push_pb_bytes(&mut pb, 5, b"CN");
        push_pb_bytes(&mut pb, 6, b"Guangdong");
        push_pb_bytes(&mut pb, 7, b"Shenzhen");
        push_pb_varint(&mut pb, 8, 14);
        push_pb_bytes(&mut pb, 9, b"VerifiedOrg");
        push_pb_bytes(&mut pb, 27, &sns);
        push_pb_varint(&mut pb, 41, 1795307193);
        push_pb_varint(&mut pb, 99, 123);

        let extra = decode_contact_extra(&pb).unwrap();
        assert_eq!(extra.sex, 1);
        assert_eq!(extra.signature, "测试签名");
        assert_eq!(extra.country, "CN");
        assert_eq!(extra.province, "Guangdong");
        assert_eq!(extra.city, "Shenzhen");
        assert_eq!(extra.add_scene, 14);
        assert_eq!(extra.verify_info, "VerifiedOrg");
        assert_eq!(extra.sns_bg_flag, 1);
        assert_eq!(extra.sns_bg_url, "https://example.com/bg.jpg");
        assert_eq!(extra.sns_bg_object_id, 14109199057107096242);
        assert_eq!(extra.sns_flag, 7297);
        assert_eq!(extra.sns_flag_ex, 72);
        assert_eq!(extra.updated_at, 1795307193);
        assert!(extra.present_tags.contains(&99));
    }

    #[test]
    fn chatroom_ext_decodes_member_display_names() {
        let mut m1 = Vec::new();
        push_pb_bytes(&mut m1, 1, b"wxid_alice");
        push_pb_bytes(&mut m1, 2, "群昵称A".as_bytes());
        push_pb_varint(&mut m1, 3, 1);
        push_pb_bytes(&mut m1, 4, b"wxid_inviter");

        let mut m2 = Vec::new();
        push_pb_bytes(&mut m2, 1, b"wxid_bob");
        push_pb_varint(&mut m2, 3, 1);
        push_pb_bytes(&mut m2, 4, b"wxid_owner");

        let mut pb = Vec::new();
        push_pb_bytes(&mut pb, 1, &m1);
        push_pb_bytes(&mut pb, 1, &m2);
        push_pb_varint(&mut pb, 3, 10005);
        push_pb_varint(&mut pb, 4, 10005);

        let ext = decode_chatroom_ext(&pb).unwrap();
        assert_eq!(ext.members.len(), 2);
        assert_eq!(ext.members[0].username, "wxid_alice");
        assert_eq!(ext.members[0].display_name, "群昵称A");
        assert_eq!(ext.members[0].inviter, "wxid_inviter");
        assert_eq!(ext.members[1].username, "wxid_bob");
        assert_eq!(ext.members[1].display_name, "");
        assert_eq!(ext.members[1].inviter, "wxid_owner");
        assert_eq!(ext.field_3, 10005);
        assert_eq!(ext.field_4, 10005);
    }

    #[test]
    fn message_source_and_xml_support_plain_and_zstd() {
        let src_xml = b"<msgsource><atuserlist>wxid_a,wxid_b</atuserlist><silence>1</silence><membercount>5</membercount><alnode><fr>2</fr></alnode></msgsource>";
        let compressed = zstd::stream::encode_all(std::io::Cursor::new(&src_xml[..]), 3).unwrap();
        let src = decode_message_source(&compressed).unwrap();
        assert_eq!(src.at_users, vec!["wxid_a", "wxid_b"]);
        assert_eq!(src.silence, Some(1));
        assert_eq!(src.member_count, Some(5));
        assert_eq!(src.alnode_fr.as_deref(), Some("2"));

        let msg_xml = br#"<msg><appmsg><type>57</type><title>Hello</title><des>Desc</des><url>https://example.com/?a=1&amp;b=2</url><refermsg><type>1</type><svrid>1001</svrid><fromusr>wxid_a</fromusr><displayname>Alice</displayname><content><![CDATA[orig & text]]></content></refermsg></appmsg><appinfo><appname>DemoApp</appname></appinfo></msg>"#;
        let meta = decode_message_xml(msg_xml).unwrap();
        assert_eq!(meta.appmsg_type, Some(57));
        assert_eq!(meta.title, "Hello");
        assert_eq!(meta.description, "Desc");
        assert_eq!(meta.url, "https://example.com/?a=1&b=2");
        assert_eq!(meta.app_name, "DemoApp");
        let r = meta.refer.unwrap();
        assert_eq!(r.svrid, "1001");
        assert_eq!(r.from_usr, "wxid_a");
        assert_eq!(r.display_name, "Alice");
        assert_eq!(r.content, "orig & text");
    }

    #[test]
    fn decode_empty_and_truncated_guards() {
        assert_eq!(decode_contact_extra(&[]).unwrap(), ContactExtra::default());
        assert_eq!(decode_chatroom_ext(&[]).unwrap(), ChatRoomExt::default());
        assert_eq!(decode_fmessage_detail(&[]).unwrap(), FMessageDetail::default());
        assert!(parse_pb(&[0x12, 0x05, 0x01]).is_err());

        let fr = r#"<msg fromusername="wxid_req1" encryptusername="v3_abc@stranger" fromnickname="Bob" alias="bob_wx" content="我是Bob" scene="30" ticket="v4_xyz" bigheadimgurl="https://wx.qlogo.cn/b" smallheadimgurl="https://wx.qlogo.cn/s" />"#.as_bytes();
        let parsed = decode_friend_request_xml(fr).unwrap();
        assert_eq!(parsed.from_username, "wxid_req1");
        assert_eq!(parsed.encrypt_username, "v3_abc@stranger");
        assert_eq!(parsed.from_nickname, "Bob");
        assert_eq!(parsed.content, "我是Bob");
        assert_eq!(parsed.scene, Some(30));
        assert_eq!(parsed.ticket, "v4_xyz");
    }

    #[test]
    fn decode_fmessage_detail_parses_exchange_history() {
        let mut msg_out = Vec::new();
        msg_out.extend_from_slice(&[0x08, 0x00]); // field 1: svr_id = 0
        let out_txt = "我是\"test666\"的明珠囚瑕".as_bytes();
        msg_out.push(0x12);
        push_varint(&mut msg_out, out_txt.len() as u64);
        msg_out.extend_from_slice(out_txt);
        msg_out.push(0x18);
        push_varint(&mut msg_out, 1796284421);
        msg_out.extend_from_slice(&[0x20, 0x01]); // is_sender = 1

        let mut msg_in = Vec::new();
        msg_in.push(0x08);
        push_varint(&mut msg_in, 6273405380813273438);
        let in_txt = "我是谁还不是通天代".as_bytes();
        msg_in.push(0x12);
        push_varint(&mut msg_in, in_txt.len() as u64);
        msg_in.extend_from_slice(in_txt);
        msg_in.push(0x18);
        push_varint(&mut msg_in, 1796284542);
        msg_in.extend_from_slice(&[0x20, 0x00]); // is_sender = 0

        let mut pb = Vec::new();
        for item in [&msg_out, &msg_in] {
            pb.push(0x0a);
            push_varint(&mut pb, item.len() as u64);
            pb.extend_from_slice(item);
        }
        pb.extend_from_slice(&[0x10, 0x01, 0x18, 0x00, 0x20, 0x00]);

        let detail = decode_fmessage_detail(&pb).unwrap();
        assert_eq!(detail.flag_2, 1);
        assert_eq!(detail.items.len(), 2);
        assert!(detail.items[0].is_sender);
        assert_eq!(detail.items[0].content, "我是\"test666\"的明珠囚瑕");
        assert_eq!(detail.items[0].timestamp, 1796284421);
        assert!(!detail.items[1].is_sender);
        assert_eq!(detail.items[1].server_id, 6273405380813273438);
        assert_eq!(detail.items[1].content, "我是谁还不是通天代");
        assert_eq!(detail.items[1].timestamp, 1796284542);
    }

    #[test]
    fn classify_group_invite_handles_cards_and_system_notices() {
        let card_xml = r#"<msg><appmsg><title><![CDATA[邀请你加入群聊]]></title><des><![CDATA["张三"邀请你加入群聊"项目群"，进入可查看详情。]]></des><type>5</type><url><![CDATA[https://support.weixin.qq.com/cgi-bin/mmsupport-bin/addchatroombyinvite?ticket=abc]]></url></appmsg></msg>"#;
        let meta = decode_message_xml(card_xml.as_bytes()).unwrap();
        let (sk, gi) = classify_group_invite(21474836529, card_xml, Some(&meta));
        assert_eq!(sk.as_deref(), Some("group_invite"));
        let gi = gi.unwrap();
        assert_eq!(gi.scene, "invite_card");
        assert_eq!(gi.inviter, "张三");
        assert_eq!(gi.group_name, "项目群");
        assert!(!gi.is_openim);

        let sys = "52621866558@chatroom:\n<sysmsg type=\"sysmsgtemplate\"><sysmsgtemplate><content_template><template><![CDATA[你邀请\"$names$\"加入了群聊]]></template></content_template></sysmsgtemplate></sysmsg>";
        let (sk2, gi2) = classify_group_invite(10000, sys, None);
        assert_eq!(sk2.as_deref(), Some("group_invite_notice"));
        assert_eq!(gi2.unwrap().scene, "system_notice");

        let normal_link = r#"<msg><appmsg><title>Article</title><des>Desc</des><type>5</type><url>https://mp.weixin.qq.com/s/xyz</url></appmsg></msg>"#;
        let m2 = decode_message_xml(normal_link.as_bytes()).unwrap();
        assert_eq!(classify_group_invite(21474836529, normal_link, Some(&m2)), (None, None));
    }

    #[test]
    fn decode_weapp_message_and_favorite_xml_work() {
        let fav_xml = r#"<favitem type="19"><title>AI 助手</title><desc>描述</desc><source sourcetype="1008"><fromusr>wxid_u</fromusr><brandid>gh_abc@app</brandid></source><appbranditem><username>gh_abc@app</username><appid>wx123456</appid><pagepath>pages/mine/index.html?id=1</pagepath><sourcedisplayname>示例小程序</sourcedisplayname><version>5</version></appbranditem><taglist><tag>兴载</tag><tag>测试</tag></taglist></favitem>"#;
        let parsed = decode_favorite_xml(fav_xml.as_bytes()).unwrap();
        assert_eq!(parsed.fav_type, Some(19));
        assert_eq!(parsed.title, "AI 助手");
        assert_eq!(parsed.tags, vec!["兴载", "测试"]);
        let w = parsed.weapp.unwrap();
        assert_eq!(w.appid, "wx123456");
        assert_eq!(w.username, "gh_abc@app");
        assert_eq!(w.pagepath, "pages/mine/index.html?id=1");
        assert_eq!(w.sourcedisplayname, "示例小程序");
        assert_eq!(w.version, Some(5));

        let msg_weapp = r#"<msg><appmsg><title>CardTitle</title><type>33</type><weappinfo><username>gh_abc@app</username><appid>wx123456</appid><pagepath>pages/index</pagepath></weappinfo></appmsg></msg>"#;
        let m = decode_message_xml(msg_weapp.as_bytes()).unwrap();
        assert_eq!(m.appmsg_type, Some(33));
        assert_eq!(m.weapp.as_ref().unwrap().appid, "wx123456");
        assert_eq!(m.weapp.as_ref().unwrap().pagepath, "pages/index");
    }
}
