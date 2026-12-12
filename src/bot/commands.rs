use crate::db::quotes::QuoteSettings;
use crate::render::{QuoteBackdrop, QuoteBubbleStyle};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(usize)]
pub enum BotCommand {
    Start,
    Help,
    Commands,
    Stat,
    Me,
    Top,
    Toxic,
    NofuckChallenge,
    NofuckHardcore,
    Rating,
    RatingCommands,
    RatingSwitch,
    RatingMute,
    Anek,
    AiAnek,
    Gif,
    Gfi,
    GifOff,
    Sfi,
    Sif,
    Quote,
    QuoteSave,
    QuoteDelete,
    QuotePack,
    QuotePosition,
    QuoteTop,
    QuoteSettings,
    Service,
    Changelog,
    ChangelogPost,
    ChangelogStatus,
    Cooldown,
}

impl BotCommand {
    pub const ALL: [Self; 32] = [
        Self::Start,
        Self::Help,
        Self::Commands,
        Self::Stat,
        Self::Me,
        Self::Top,
        Self::Toxic,
        Self::NofuckChallenge,
        Self::NofuckHardcore,
        Self::Rating,
        Self::RatingCommands,
        Self::RatingSwitch,
        Self::RatingMute,
        Self::Anek,
        Self::AiAnek,
        Self::Gif,
        Self::Gfi,
        Self::GifOff,
        Self::Sfi,
        Self::Sif,
        Self::Quote,
        Self::QuoteSave,
        Self::QuoteDelete,
        Self::QuotePack,
        Self::QuotePosition,
        Self::QuoteTop,
        Self::QuoteSettings,
        Self::Service,
        Self::Changelog,
        Self::ChangelogPost,
        Self::ChangelogStatus,
        Self::Cooldown,
    ];

    pub fn metric_name(&self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::Help => "help",
            Self::Service => "service",
            Self::Changelog => "changelog",
            Self::ChangelogPost => "changelog_post",
            Self::ChangelogStatus => "changelog_status",
            Self::Commands => "commands",
            Self::Stat => "stat",
            Self::Me => "me",
            Self::Top => "top",
            Self::Toxic => "toxic",
            Self::NofuckChallenge => "nofuck_challenge",
            Self::NofuckHardcore => "nofuck_hardcore",
            Self::Rating => "rating",
            Self::RatingCommands => "rating_commands",
            Self::RatingSwitch => "rating_switch",
            Self::RatingMute => "rating_mute",
            Self::Anek => "anek",
            Self::AiAnek => "ia",
            Self::Gif => "gif",
            Self::Gfi => "gfi",
            Self::GifOff => "gif_off",
            Self::Sfi => "sfi",
            Self::Sif => "sif",
            Self::Quote => "q",
            Self::QuoteSave => "qs",
            Self::QuoteDelete => "qd",
            Self::QuotePack => "qpack",
            Self::QuotePosition => "qpos",
            Self::QuoteTop => "qtop",
            Self::QuoteSettings => "qsettings",
            Self::Cooldown => "cooldown",
        }
    }

    /// Parse a command token (with or without leading `/`, ASCII or Cyrillic alias).
    pub fn parse_name(raw: &str) -> Option<Self> {
        let lower = raw.trim().trim_start_matches('/').to_lowercase();
        let kind = match lower.as_str() {
            "start" => Self::Start,
            "help" => Self::Help,
            "service" => Self::Service,
            "changelog" => Self::Changelog,
            "changelog_post" => Self::ChangelogPost,
            "changelog_status" => Self::ChangelogStatus,
            "commands" => Self::Commands,
            "stat" => Self::Stat,
            "me" => Self::Me,
            "top" => Self::Top,
            "toxic" => Self::Toxic,
            "nofuck_challenge" => Self::NofuckChallenge,
            "nofuck_hardcore" => Self::NofuckHardcore,
            "rating" => Self::Rating,
            "rating_commands" => Self::RatingCommands,
            "rating_switch" => Self::RatingSwitch,
            "rating_mute" => Self::RatingMute,
            "anek" | "anekdot" | "анек" | "анекдот" => Self::Anek,
            "ia" | "ianek" | "iianek" | "iianekdot" | "иа" | "ианек" | "иианек" | "иианекдот" => {
                Self::AiAnek
            }
            "gif" => Self::Gif,
            "gfi" => Self::Gfi,
            "gif_off" => Self::GifOff,
            "sfi" => Self::Sfi,
            "sif" => Self::Sif,
            "q" => Self::Quote,
            "qs" => Self::QuoteSave,
            "qd" => Self::QuoteDelete,
            "qpack" => Self::QuotePack,
            "qpos" => Self::QuotePosition,
            "qtop" | "stickertop" | "top_stickers" => Self::QuoteTop,
            "qsettings" => Self::QuoteSettings,
            "cooldown" | "cd" | "кулдаун" => Self::Cooldown,
            _ => return None,
        };
        Some(kind)
    }

    /// Canonical cooldown bucket key so aliases and media pairs share cooldowns
    /// (`/commands` -> `/help`, `/gfi` -> `/gif`, `/sif` -> `/sfi`).
    pub fn cooldown_key(self) -> Self {
        match self {
            Self::Commands => Self::Help,
            Self::Gfi => Self::Gif,
            Self::Sif => Self::Sfi,
            other => other,
        }
    }

    /// Whether default command cooldowns apply unless overridden in `[cooldowns.commands]`.
    pub fn has_default_cooldown(self) -> bool {
        matches!(
            self,
            Self::Help
                | Self::Commands
                | Self::Service
                | Self::Changelog
                | Self::Stat
                | Self::Me
                | Self::Top
                | Self::Toxic
                | Self::NofuckChallenge
                | Self::Rating
                | Self::RatingCommands
                | Self::Anek
                | Self::AiAnek
                | Self::Gif
                | Self::Gfi
                | Self::Sfi
                | Self::Sif
                | Self::Quote
                | Self::QuoteTop
                | Self::Cooldown
        )
    }

    /// Group-only commands that silently ignore DM invocations.
    pub fn is_silently_ignored_in_dm(self) -> bool {
        matches!(
            self,
            Self::Gif
                | Self::Gfi
                | Self::GifOff
                | Self::Sfi
                | Self::Sif
                | Self::RatingSwitch
                | Self::RatingMute
                | Self::NofuckHardcore
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedCommand {
    pub kind: BotCommand,
    pub args: String,
}

/// Unified command parser supporting ASCII and Cyrillic (/анек, /иа) commands,
/// plus optional `@bot_username` suffix filtering.
pub fn parse_command(text: &str, bot_username: &str) -> Option<ParsedCommand> {
    let trimmed = text.trim();
    let without_slash = trimmed.strip_prefix('/')?;
    if without_slash.is_empty() {
        return None;
    }

    let mut split = without_slash.splitn(2, char::is_whitespace);
    let head = split.next()?.trim();
    let args = split.next().unwrap_or("").trim().to_owned();

    let (cmd_raw, mention) = match head.split_once('@') {
        Some((c, m)) => (c, Some(m)),
        None => (head, None),
    };

    if let Some(m) = mention
        && !bot_username.is_empty()
        && !m.eq_ignore_ascii_case(bot_username)
    {
        return None;
    }

    let kind = BotCommand::parse_name(cmd_raw)?;

    Some(ParsedCommand { kind, args })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuoteFlagOutput {
    Sticker,
    PngDocument,
    BackdropPhoto,
    StoryPhoto,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QuoteFlags {
    /// Positive => target message + below; Negative => target message + above.
    pub count: i32,
    pub include_reply: bool,
    pub include_media: bool,
    pub text_only: bool,
    pub smart_crop: bool,
    pub output_mode: QuoteFlagOutput,
    pub style: QuoteBubbleStyle,
    pub backdrop: QuoteBackdrop,
}

/// Parse `/q` command flags:
/// - `N` / `-N` (multi-message forward/backward)
/// - `r` / `reply` or `nr` / `noreply` / `no_reply`
/// - `m` / `media`
/// - `t` / `text` (text only, force disable media)
/// - `c` / `crop`
/// - `p` / `png` (transparent PNG document)
/// - `i` / `img` (photo card on decorative backdrop)
/// - `s` / `stories` (9:16 vertical Telegram Stories photo)
/// - `webp` / `sticker` (force WebP sticker)
/// - `glass` / `classic` (bubble style override)
/// - `aurora` / `mesh` / `doodle` (backdrop override)
/// - Compact combinations like `rp`, `rmc`, `is`, `nrt`
pub fn parse_quote_flags(args: &str, defaults: &QuoteSettings, max_messages: usize) -> QuoteFlags {
    let default_output = if defaults.output_format.eq_ignore_ascii_case("png") {
        QuoteFlagOutput::PngDocument
    } else if defaults.output_format.eq_ignore_ascii_case("img")
        || defaults.output_format.eq_ignore_ascii_case("image")
    {
        QuoteFlagOutput::BackdropPhoto
    } else {
        QuoteFlagOutput::Sticker
    };

    let mut flags = QuoteFlags {
        count: 1,
        include_reply: defaults.include_reply,
        include_media: defaults.include_media,
        text_only: false,
        smart_crop: defaults.smart_crop,
        output_mode: default_output,
        style: QuoteBubbleStyle::from_db(&defaults.bubble_style),
        backdrop: QuoteBackdrop::from_db(&defaults.backdrop_style),
    };

    let max_n = (max_messages as i32).max(1);

    for raw in args.split_whitespace() {
        let tok = raw.trim().to_lowercase();
        if tok.is_empty() {
            continue;
        }
        if let Ok(n) = tok.parse::<i32>()
            && n != 0
        {
            flags.count = n.clamp(-max_n, max_n);
            continue;
        }
        match tok.as_str() {
            "r" | "reply" => flags.include_reply = true,
            "nr" | "noreply" | "no_reply" => flags.include_reply = false,
            "m" | "media" => {
                flags.include_media = true;
                flags.text_only = false;
            }
            "t" | "text" => {
                flags.text_only = true;
                flags.include_media = false;
                flags.smart_crop = false;
            }
            "c" | "crop" => {
                flags.include_media = true;
                flags.text_only = false;
                flags.smart_crop = true;
            }
            "p" | "png" => flags.output_mode = QuoteFlagOutput::PngDocument,
            "i" | "img" | "image" => flags.output_mode = QuoteFlagOutput::BackdropPhoto,
            "s" | "story" | "stories" => flags.output_mode = QuoteFlagOutput::StoryPhoto,
            "webp" | "sticker" => flags.output_mode = QuoteFlagOutput::Sticker,
            "glass" => flags.style = QuoteBubbleStyle::Glass,
            "classic" => flags.style = QuoteBubbleStyle::Classic,
            "aurora" => flags.backdrop = QuoteBackdrop::Aurora,
            "mesh" => flags.backdrop = QuoteBackdrop::Mesh,
            "doodle" => flags.backdrop = QuoteBackdrop::Doodle,
            other => {
                let compact = other.strip_prefix("nr").unwrap_or(other);
                if other.len() >= 2
                    && other.len() <= 6
                    && compact
                        .chars()
                        .all(|c| matches!(c, 'r' | 'm' | 'c' | 'p' | 'i' | 't' | 's'))
                {
                    if compact.len() != other.len() {
                        flags.include_reply = false;
                    }
                    for c in compact.chars() {
                        match c {
                            'r' => flags.include_reply = true,
                            'm' => {
                                flags.include_media = true;
                                flags.text_only = false;
                            }
                            't' => {
                                flags.text_only = true;
                                flags.include_media = false;
                                flags.smart_crop = false;
                            }
                            'c' => {
                                flags.include_media = true;
                                flags.text_only = false;
                                flags.smart_crop = true;
                            }
                            'p' => flags.output_mode = QuoteFlagOutput::PngDocument,
                            'i' => flags.output_mode = QuoteFlagOutput::BackdropPhoto,
                            's' => flags.output_mode = QuoteFlagOutput::StoryPhoto,
                            _ => {}
                        }
                    }
                }
            }
        }
    }

    flags
}

pub fn parse_batch_count(args: &str) -> i64 {
    args.split_whitespace()
        .next()
        .and_then(|s| s.parse::<i64>().ok())
        .map(|n| n.clamp(1, 12))
        .unwrap_or(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ascii_cyrillic_emoji_and_mentions() {
        assert_eq!(
            parse_command("/анек", "mybot"),
            Some(ParsedCommand {
                kind: BotCommand::Anek,
                args: String::new()
            })
        );
        assert_eq!(
            parse_command("/иа про Rust и кота", "mybot"),
            Some(ParsedCommand {
                kind: BotCommand::AiAnek,
                args: "про Rust и кота".into()
            })
        );
        assert!(parse_command("/🔥", "mybot").is_none());
        assert!(parse_command("/hot", "mybot").is_none());
        assert!(parse_command("/rule", "mybot").is_none());
        assert_eq!(
            parse_command("/stat@mybot", "mybot"),
            Some(ParsedCommand {
                kind: BotCommand::Stat,
                args: String::new()
            })
        );
        assert_eq!(parse_command("/stat@other_bot", "mybot"), None);
        assert_eq!(
            parse_command("/qpack rename #2 Лучшие перлы", "mybot"),
            Some(ParsedCommand {
                kind: BotCommand::QuotePack,
                args: "rename #2 Лучшие перлы".into()
            })
        );
        assert_eq!(
            parse_command("/qpos 1", "mybot"),
            Some(ParsedCommand {
                kind: BotCommand::QuotePosition,
                args: "1".into()
            })
        );
    }

    #[test]
    fn parses_quote_flags_and_combos() {
        let defaults = QuoteSettings::default_for(1, 2.0);
        let f = parse_quote_flags("-3 rmc p", &defaults, 10);
        assert_eq!(f.count, -3);
        assert!(f.include_reply);
        assert!(f.include_media);
        assert!(f.smart_crop);
        assert_eq!(f.output_mode, QuoteFlagOutput::PngDocument);

        let text_story = parse_quote_flags("t s mesh", &defaults, 10);
        assert!(text_story.text_only);
        assert!(!text_story.include_media);
        assert_eq!(text_story.output_mode, QuoteFlagOutput::StoryPhoto);
        assert_eq!(text_story.backdrop, QuoteBackdrop::Mesh);

        let img_classic = parse_quote_flags("i classic", &defaults, 10);
        assert_eq!(img_classic.output_mode, QuoteFlagOutput::BackdropPhoto);
        assert_eq!(img_classic.style, QuoteBubbleStyle::Classic);

        let clamped = parse_quote_flags("99 s2.5", &defaults, 10);
        assert_eq!(clamped.count, 10);
        assert_eq!(clamped.output_mode, QuoteFlagOutput::Sticker);
        assert!(clamped.include_reply);
        assert!(clamped.include_media);

        for arg in ["nr", "noreply", "no_reply"] {
            assert!(!parse_quote_flags(arg, &defaults, 10).include_reply);
        }
        let no_reply_text = parse_quote_flags("nrt", &defaults, 10);
        assert!(!no_reply_text.include_reply);
        assert!(no_reply_text.text_only);
        for (arg, output) in [
            ("nrp", QuoteFlagOutput::PngDocument),
            ("nri", QuoteFlagOutput::BackdropPhoto),
            ("nrs", QuoteFlagOutput::StoryPhoto),
        ] {
            let flags = parse_quote_flags(arg, &defaults, 10);
            assert!(!flags.include_reply);
            assert_eq!(flags.output_mode, output);
        }
    }
}
