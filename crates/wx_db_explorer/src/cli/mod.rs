//! CLI 参数解析与命令分发入口。

pub mod fmt;
pub mod media_cmds;
pub mod read_cmds;
pub mod sync_cmds;

use anyhow::Result;
use clap::{Parser, Subcommand};
use std::path::PathBuf;
use wx_db_explorer::Ctx;

#[derive(Parser)]
#[command(
    name = "wx_db_explorer",
    version,
    about = "微信 4.x 本地数据库探索器（读取 / 媒体 / 朋友圈 / 采集）"
)]
pub struct Cli {
    /// 显式指定 xwechat_files 根目录
    #[arg(long, global = true)]
    pub db_dir: Option<PathBuf>,
    /// 账号目录名（默认取最新的）
    #[arg(long, global = true)]
    pub account: Option<String>,
    /// 密钥缓存文件（默认 ~/.local/share/wx_db_explorer/accounts/<account>/keys.json）
    #[arg(long, global = true)]
    pub keys_file: Option<PathBuf>,
    /// 输出 JSON
    #[arg(long, global = true)]
    pub json: bool,
    #[command(subcommand)]
    pub cmd: Cmd,
}

#[derive(Subcommand)]
pub enum Cmd {
    /// 列出检测到的所有微信账号目录与激活顺序
    Accounts,
    /// 环境自检：账号 / 库数量 / 可用密钥 / 缺失项
    Doctor,
    /// 会话列表
    Sessions {
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    /// 某个会话的消息（跨分片）
    Messages {
        chat: String,
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
    /// 搜索联系人（空串 = 全部，最多 limit 条）
    Contacts {
        #[arg(long, default_value = "")]
        search: String,
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    /// 群列表
    Groups,
    /// 群成员（传群 wxid，如 xxx@chatroom）
    Members { group: String },
    /// 标签列表
    Labels,
    /// 收藏条目列表（来自 `favorite/favorite.db`，含小程序卡片元数据）
    Favorites {
        #[arg(long)]
        kind: Option<String>,
        #[arg(long, default_value = "")]
        search: String,
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    /// 增量采集（断点续采）：messages / moments / interactions / contacts / groups / members / labels / sessions
    Collect {
        dataset: String,
        #[arg(long)]
        chat: Option<String>,
        #[arg(long)]
        all: bool,
        #[arg(long)]
        since: Option<i64>,
        #[arg(long)]
        until: Option<i64>,
        #[arg(long)]
        out: Option<PathBuf>,
        #[arg(long)]
        state: Option<PathBuf>,
        #[arg(long, default_value_t = 500)]
        batch: usize,
        #[arg(long)]
        full: bool,
        #[arg(long)]
        kinds: Option<String>,
        #[arg(long)]
        update: bool,
    },
    /// 准实时监听新消息（JSONL 事件），`--once` 只轮询一次
    Tail {
        #[arg(long)]
        chat: Option<String>,
        #[arg(long)]
        all: bool,
        #[arg(long)]
        state: Option<PathBuf>,
        #[arg(long, default_value_t = 1.0)]
        interval: f64,
        #[arg(long)]
        once: bool,
        #[arg(long, default_value_t = 200)]
        limit: usize,
        #[arg(long)]
        kinds: Option<String>,
    },
    /// 朋友圈时间线
    Moments {
        #[arg(long, default_value_t = 20)]
        limit: usize,
        #[arg(long)]
        me: bool,
        #[arg(long)]
        keyword: Option<String>,
    },
    /// 朋友圈互动通知（他人对我的赞/评论）
    Interactions {
        #[arg(long, default_value_t = 20)]
        limit: usize,
        #[arg(long)]
        unread: bool,
    },
    /// 导出一条朋友圈的本地缓存媒体
    MomentMedia {
        #[arg(allow_hyphen_values = true)]
        tid: i64,
        #[arg(long)]
        out: Option<PathBuf>,
        #[arg(long)]
        fetch: bool,
        #[arg(long, default_value = "all")]
        kind: String,
    },
    /// 导出语音/视频/文件（按消息类型分发）
    Media {
        chat: String,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long)]
        out: Option<PathBuf>,
        #[arg(long, default_value = "all")]
        kind: String,
    },
    /// 直接解密一个本地 .dat（不依赖消息库）
    DecryptDat {
        path: PathBuf,
        #[arg(long)]
        out: Option<PathBuf>,
    },
    /// 检测/刷新图片密钥（优先 cfgDword 派生，无需打开图片）
    ImageKey {
        #[arg(long)]
        refresh: bool,
    },
    /// 解密并导出某个会话的图片
    Images {
        chat: String,
        #[arg(long, default_value_t = 20)]
        limit: usize,
        #[arg(long)]
        out: Option<PathBuf>,
        #[arg(long, default_value = "best")]
        tier: String,
    },
    /// 导出某个会话的消息为 JSON
    Export {
        chat: String,
        #[arg(long)]
        out: Option<PathBuf>,
        #[arg(long, default_value_t = 1000)]
        limit: usize,
    },
}

fn load_ctx(cli: &Cli) -> Result<Ctx> {
    let (ctx, err) = wx_db_explorer::open_ctx(
        cli.db_dir.as_deref(),
        cli.account.as_deref(),
        cli.keys_file.as_deref(),
    )?;
    if let Some(e) = err {
        eprintln!("[wx_db_explorer] 密钥提示：{e}");
    }
    Ok(ctx)
}

pub fn run() -> Result<()> {
    let cli = Cli::parse();
    if let Cmd::Accounts = cli.cmd {
        return read_cmds::cmd_accounts(cli.db_dir.as_deref(), cli.json);
    }
    let ctx = load_ctx(&cli)?;

    match cli.cmd {
        Cmd::Accounts => unreachable!(),
        Cmd::Doctor => read_cmds::cmd_doctor(&ctx, cli.json),
        Cmd::Sessions { limit } => read_cmds::cmd_sessions(&ctx, limit, cli.json),
        Cmd::Messages { chat, limit } => read_cmds::cmd_messages(&ctx, &chat, limit, cli.json),
        Cmd::Contacts { search, limit } => {
            read_cmds::cmd_contacts(&ctx, &search, limit, cli.json)
        }
        Cmd::Groups => read_cmds::cmd_groups(&ctx, cli.json),
        Cmd::Members { group } => read_cmds::cmd_members(&ctx, &group, cli.json),
        Cmd::Labels => read_cmds::cmd_labels(&ctx, cli.json),
        Cmd::Favorites {
            kind,
            search,
            limit,
        } => read_cmds::cmd_favorites(&ctx, kind.as_deref(), &search, limit, cli.json),
        Cmd::Export { chat, out, limit } => {
            read_cmds::cmd_export(&ctx, &chat, out.as_deref(), limit)
        }
        Cmd::Collect {
            dataset,
            chat,
            all,
            since,
            until,
            out,
            state,
            batch,
            full,
            kinds,
            update,
        } => sync_cmds::cmd_collect(
            &ctx, &dataset, chat, all, since, until, out, state, batch, full, kinds, update,
        ),
        Cmd::Tail {
            chat,
            all,
            state,
            interval,
            once,
            limit,
            kinds,
        } => sync_cmds::cmd_tail(&ctx, chat, all, state, interval, once, limit, kinds),
        Cmd::Moments { limit, me, keyword } => {
            media_cmds::cmd_moments(&ctx, limit, me, keyword.as_deref(), cli.json)
        }
        Cmd::Interactions { limit, unread } => {
            media_cmds::cmd_interactions(&ctx, limit, unread, cli.json)
        }
        Cmd::MomentMedia {
            tid,
            out,
            fetch,
            kind,
        } => media_cmds::cmd_moment_media(&ctx, tid, out, fetch, &kind),
        Cmd::Media {
            chat,
            limit,
            out,
            kind,
        } => media_cmds::cmd_media(&ctx, &chat, limit, out, &kind),
        Cmd::DecryptDat { path, out } => media_cmds::cmd_decrypt_dat(&ctx, &path, out.as_deref()),
        Cmd::ImageKey { refresh } => media_cmds::cmd_image_key(&ctx, refresh, cli.json),
        Cmd::Images {
            chat,
            limit,
            out,
            tier,
        } => media_cmds::cmd_images(&ctx, &chat, limit, out, &tier),
    }
}
