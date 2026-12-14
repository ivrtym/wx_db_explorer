//! 本地媒体：密钥发现、`.dat` 解密、三档副本定位与内存/落盘导出。

pub mod dat;
pub mod export;
pub mod probe;

pub use dat::{
    container_ext, decrypt_dat, decrypt_v2, derive_xor_from_tail, image_ext, mime_for_filename,
    mime_for_image_ext, trim_footer, TIER_ORDER, V1_MAGIC, V2_MAGIC,
};
pub use export::{
    export_file, export_file_bytes, export_image_bytes, export_media_bytes, export_video,
    export_video_bytes, export_voice, export_voice_bytes, extract_hex32, extract_md5, file_meta,
    find_media_row, image_files, ExportedMedia, MediaRow,
};
pub use probe::{
    ascii_key, derive_from_cfg_dword, detect_image_key, detect_image_key_for, find_probe,
    key_cache_file, key_cache_file_for, key_matches, load_cached_key, load_cached_key_for,
    resolve_key, resolve_key_for, save_cached_key, save_cached_key_for, scan_cfg_dword,
    scan_cfg_dword_for, scan_key, ImageKey,
};
