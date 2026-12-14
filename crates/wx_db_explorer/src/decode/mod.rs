//! WeChat 4.x binary protobuf and XML payload decoders.

pub mod records;
pub mod wire;
pub mod xml;

pub use records::{decode_chatroom_ext, decode_contact_extra, decode_fmessage_detail};
pub use wire::{decode_text_or_zstd, lossy_utf8, parse_pb, WireValue};
pub use wx_db_types::{
    ChatRoomExt, ChatRoomMemberDisplay, ContactExtra, FMessageDetail, FMessageDetailItem,
    FavoriteXmlMeta, FriendRequestXml, GroupInviteMeta, MessageSourceInfo, MessageXmlMeta,
    ReferMessageMeta, WeAppMeta,
};
pub use xml::{
    classify_group_invite, decode_favorite_xml, decode_friend_request_xml, decode_message_source,
    decode_message_xml,
};
