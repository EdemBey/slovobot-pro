use chrono::{Duration, Utc};
use sqlx::PgPool;
use teloxide::net::Download;
use teloxide::payloads::{
    SendChatActionSetters, SendDocumentSetters, SendMessageSetters, SendPhotoSetters,
    SendStickerSetters,
};
use teloxide::prelude::*;
use teloxide::types::{
    Chat, ChatAction, ChatKind, ChatMemberKind, InputFile, LinkPreviewOptions, MessageEntity,
    MessageEntityKind, MessageId, ParseMode, PollType, ReplyParameters, ThreadId,
};
use tracing::{debug, warn};
use unicode_segmentation::UnicodeSegmentation;

use crate::bot::{AppBot, AppState};
use crate::db::archive;
use crate::error::AppResult;
use crate::features::text::escape_html;
use crate::observability::Metrics;
use crate::render::{PollOptionCard, QuoteEntity, QuoteEntityKind, QuoteSpecialCard};

/// Safe per-chunk ceiling (Telegram enforces 4096 UTF-16 code units for text messages).
const MAX_TELEGRAM_HTML_UTF16: usize = 3950;
/// Long command output (jokes, tops, ratings, stats, changelog) longer than this collapses
/// into a Telegram expandable blockquote so it does not flood the chat.
const EXPANDABLE_HTML_MAX_CHARS: usize = 600;
const EXPANDABLE_HTML_MAX_LINES: usize = 10;
const EXPANDABLE_BLOCKQUOTE_OPEN: &str = "<blockquote expandable>";
const EXPANDABLE_BLOCKQUOTE_CLOSE: &str = "</blockquote>";
const EXPANDABLE_WRAPPER_UTF16: usize =
    EXPANDABLE_BLOCKQUOTE_OPEN.len() + EXPANDABLE_BLOCKQUOTE_CLOSE.len();

/// Send an HTML text message preserving Telegram Forum `message_thread_id`,
/// splitting cleanly on line boundaries when exceeding Telegram's 4096-char limit,
/// and retrying without thread_id if Telegram rejects General topic thread_id == 1.
pub async fn send_html(
    bot: &AppBot,
    metrics: &Metrics,
    chat_id: ChatId,
    thread_id: Option<ThreadId>,
    reply_to: Option<teloxide::types::MessageId>,
    html: &str,
) -> AppResult<Message> {
    let chunks = split_telegram_html(html, MAX_TELEGRAM_HTML_UTF16);
    send_html_chunks(bot, metrics, chat_id, thread_id, reply_to, &chunks).await
}

/// Like [`send_html`] for long command output (jokes, tops, ratings, stats, changelog):
/// collapses it into `<blockquote expandable>` above the thresholds and prepends
/// `<b>{title}:</b>` when the message does not already start with its own single-line
/// `<b>...</b>` heading. Short messages are sent unchanged without the title.
pub async fn send_html_with_collapse_title(
    bot: &AppBot,
    metrics: &Metrics,
    chat_id: ChatId,
    thread_id: Option<ThreadId>,
    reply_to: Option<teloxide::types::MessageId>,
    html: &str,
    collapse_title: Option<&str>,
) -> AppResult<Message> {
    let chunks =
        format_telegram_html_chunks_with_title(html, collapse_title, MAX_TELEGRAM_HTML_UTF16);
    send_html_chunks(bot, metrics, chat_id, thread_id, reply_to, &chunks).await
}

async fn send_html_chunks(
    bot: &AppBot,
    metrics: &Metrics,
    chat_id: ChatId,
    thread_id: Option<ThreadId>,
    reply_to: Option<teloxide::types::MessageId>,
    chunks: &[String],
) -> AppResult<Message> {
    let mut last_msg = None;
    for (idx, chunk) in chunks.iter().enumerate() {
        let r_to = if idx == 0 { reply_to } else { None };
        let msg = send_html_single(bot, metrics, chat_id, thread_id, r_to, chunk, true).await?;
        last_msg = Some(msg);
    }
    Ok(last_msg.expect("HTML splitting always yields at least 1 chunk"))
}

async fn send_html_single(
    bot: &AppBot,
    metrics: &Metrics,
    chat_id: ChatId,
    thread_id: Option<ThreadId>,
    reply_to: Option<teloxide::types::MessageId>,
    html: &str,
    allow_topic_fallback: bool,
) -> AppResult<Message> {
    let no_preview = LinkPreviewOptions {
        is_disabled: true,
        url: None,
        prefer_small_media: false,
        prefer_large_media: false,
        show_above_text: false,
    };

    let build = |tid: Option<ThreadId>| {
        let mut req = bot
            .send_message(chat_id, html)
            .parse_mode(ParseMode::Html)
            .link_preview_options(no_preview.clone());
        if let Some(t) = tid {
            req = req.message_thread_id(t);
        }
        if let Some(r) = reply_to {
            req = req.reply_parameters(ReplyParameters::new(r).allow_sending_without_reply());
        }
        req
    };

    match build(thread_id).await {
        Ok(m) => Ok(m),
        Err(err)
            if thread_id.is_some_and(|id| allow_topic_fallback || id.0.0 == 1)
                && is_thread_not_found(&err) =>
        {
            metrics.record_telegram_error(&err);
            debug!(error = %err, "retrying send_message without message_thread_id");
            Ok(build(None).await?)
        }
        Err(err) => Err(err.into()),
    }
}

#[derive(Clone, Copy)]
pub enum EventNotice {
    Reputation,
    ReputationRejected,
    Toxic,
    ToxicRejected,
    NoFuck,
    GifVote,
    StickerVote,
}

impl EventNotice {
    fn name(self) -> &'static str {
        match self {
            Self::Reputation => "reputation",
            Self::ReputationRejected => "reputation_rejected",
            Self::Toxic => "toxic",
            Self::ToxicRejected => "toxic_rejected",
            Self::NoFuck => "nofuck",
            Self::GifVote => "gif_vote",
            Self::StickerVote => "sticker_vote",
        }
    }
}

/// Longest excerpt of the rated post quoted in a reputation notice.
const RATING_QUOTE_MAX_GRAPHEMES: usize = 200;
const RATING_QUOTE_MAX_LINES: usize = 4;

/// Quote the start of the rated post as plain text, without carrying over Telegram
/// entities or turning a username in the post into another notification, then link
/// to the post when Telegram can open it by URL. Media without a caption gets only
/// the link.
pub(super) fn append_rating_context(
    html: &mut String,
    chat: &Chat,
    message_id: MessageId,
    text: Option<&str>,
) {
    if let Some(text) = text.map(str::trim).filter(|s| !s.is_empty()) {
        // Cut on grapheme boundaries before escaping so emoji and entities stay whole.
        let text = text.replace('@', "＠");
        let mut excerpt = String::new();
        let mut lines = 1;
        let mut cut = false;
        for (count, grapheme) in text.graphemes(true).enumerate() {
            let line_break = matches!(grapheme, "\n" | "\r\n");
            if count == RATING_QUOTE_MAX_GRAPHEMES
                || (line_break && lines == RATING_QUOTE_MAX_LINES)
            {
                cut = true;
                break;
            }
            lines += usize::from(line_break);
            excerpt.push_str(grapheme);
        }
        html.push_str("\n<blockquote>");
        html.push_str(&escape_html(excerpt.trim_end()));
        if cut {
            html.push('…');
        }
        html.push_str("</blockquote>");
    }
    if message_id.0 > 0
        && chat.is_supergroup()
        && let Some(url) = Message::url_of(chat.id, chat.username(), message_id)
    {
        html.push_str(&format!(
            "\n<a href=\"{}\">к сообщению</a>",
            escape_html(url.as_str())
        ));
    }
}

pub async fn send_event_notice(
    bot: &AppBot,
    state: &AppState,
    chat_id: ChatId,
    thread_id: Option<ThreadId>,
    reply_to: impl Into<Option<MessageId>>,
    kind: EventNotice,
    text: &str,
) -> AppResult<()> {
    let sent = send_html_single(
        bot,
        &state.metrics,
        chat_id,
        thread_id,
        reply_to.into(),
        text,
        false,
    )
    .await?;
    let actual_thread = sent.thread_id.map_or(1, |id| id.0.0);
    if sent.id.0 <= 0 || thread_id.is_some_and(|id| id.0.0 > 1 && id.0.0 != actual_thread) {
        return Ok(());
    }
    let thread_id = actual_thread.max(1);
    // Keep the newest ID even if two send requests return in reverse order.
    sqlx::query(
        "WITH previous AS (
             INSERT INTO bot_event_notices AS n (chat_id, thread_id, kind, message_id)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (chat_id, thread_id, kind) DO UPDATE SET
                 message_id = GREATEST(n.message_id, EXCLUDED.message_id),
                 sent_at = CASE WHEN n.message_id < EXCLUDED.message_id THEN EXCLUDED.sent_at ELSE n.sent_at END
             RETURNING OLD.message_id AS id, OLD.sent_at
         )
         INSERT INTO bot_event_notice_deletions (chat_id, message_id, expires_at)
         SELECT $1, LEAST(id, $4), (CASE WHEN id < $4 THEN sent_at ELSE NOW() END) + INTERVAL '48 hours'
         FROM previous WHERE id <> $4
           AND (id > $4 OR sent_at > NOW() - INTERVAL '48 hours')
         ON CONFLICT DO NOTHING",
    )
    .bind(chat_id.0)
    .bind(thread_id)
    .bind(kind.name())
    .bind(sent.id.0)
    .execute(state.db.pool())
    .await?;
    delete_event_notices(bot, &state.metrics, state.db.pool(), Some(chat_id)).await?;
    Ok(())
}

pub async fn delete_event_notices(
    bot: &AppBot,
    metrics: &Metrics,
    pool: &PgPool,
    chat: Option<ChatId>,
) -> AppResult<()> {
    let chat_id = chat.map(|id| id.0);
    if chat_id.is_none() {
        sqlx::query("DELETE FROM bot_event_notice_deletions WHERE expires_at <= NOW()")
            .execute(pool)
            .await?;
    }
    let pending = sqlx::query_as::<_, (i64, i32)>(
        "WITH due AS (
             SELECT chat_id, message_id FROM bot_event_notice_deletions
             WHERE next_attempt_at <= NOW() AND expires_at > NOW()
               AND ($1::BIGINT IS NULL OR chat_id = $1)
             ORDER BY next_attempt_at LIMIT $2 FOR UPDATE SKIP LOCKED
         )
         UPDATE bot_event_notice_deletions d SET next_attempt_at = NOW() + INTERVAL '1 minute'
         FROM due WHERE (d.chat_id, d.message_id) = (due.chat_id, due.message_id)
         RETURNING d.chat_id, d.message_id",
    )
    .bind(chat_id)
    .bind(if chat_id.is_some() { 1_i64 } else { 10 })
    .fetch_all(pool)
    .await?;
    for (chat_id, message_id) in pending {
        let Ok(deleted) = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            bot.delete_message(ChatId(chat_id), MessageId(message_id)),
        )
        .await
        else {
            continue;
        };
        match deleted {
            Ok(_)
            | Err(teloxide::RequestError::Api(
                teloxide::ApiError::MessageToDeleteNotFound
                | teloxide::ApiError::MessageCantBeDeleted,
            )) => {
                sqlx::query(
                    "DELETE FROM bot_event_notice_deletions WHERE chat_id = $1 AND message_id = $2",
                )
                .bind(chat_id)
                .bind(message_id)
                .execute(pool)
                .await?;
            }
            Err(error) => {
                metrics.record_telegram_error(&error);
                warn!(chat_id, message_id, "could not remove older bot notice");
            }
        }
    }
    Ok(())
}

/// Best-effort chat action feedback (e.g., `Typing`, `ChooseSticker`) for slow/backgrounded commands.
pub async fn send_chat_action(
    bot: &AppBot,
    metrics: &Metrics,
    chat_id: ChatId,
    thread_id: Option<ThreadId>,
    action: ChatAction,
) {
    let mut req = bot.send_chat_action(chat_id, action);
    if let Some(tid) = thread_id {
        req = req.message_thread_id(tid);
    }
    if let Err(err) = req.await {
        metrics.record_telegram_error(&err);
        if thread_id.is_some()
            && is_thread_not_found(&err)
            && let Err(err) = bot.send_chat_action(chat_id, action).await
        {
            metrics.record_telegram_error(&err);
        }
    }
}

fn visible_html_stats(html: &str) -> (usize, usize) {
    let trimmed = html.trim_matches('\n');
    if trimmed.is_empty() {
        return (0, 0);
    }

    let mut chars = 0usize;
    let mut lines = 1usize;
    let mut iter = trimmed.chars();
    while let Some(ch) = iter.next() {
        match ch {
            '<' => {
                for tag_ch in iter.by_ref() {
                    if tag_ch == '>' {
                        break;
                    }
                }
            }
            '&' => {
                let mut lookahead = iter.clone();
                let mut closed = false;
                for (entity_len, entity_ch) in lookahead.by_ref().enumerate() {
                    if entity_ch == ';' && entity_len > 0 {
                        closed = true;
                        break;
                    }
                    if !(entity_ch.is_ascii_alphanumeric() || entity_ch == '#') || entity_len >= 10
                    {
                        break;
                    }
                }
                if closed {
                    iter = lookahead;
                }
                chars += 1;
            }
            '\n' => {
                lines += 1;
                chars += 1;
            }
            _ => {
                chars += 1;
            }
        }
    }
    (chars, lines)
}

fn has_block_tag(html: &str) -> bool {
    let lower = html.to_ascii_lowercase();
    lower.contains("<blockquote") || lower.contains("<pre")
}

fn should_collapse_html(html: &str) -> bool {
    if has_block_tag(html) {
        return false;
    }
    let (chars, lines) = visible_html_stats(html);
    chars > EXPANDABLE_HTML_MAX_CHARS || lines > EXPANDABLE_HTML_MAX_LINES
}

fn split_leading_bold_header(html: &str) -> Option<(&str, &str)> {
    let (header, rest) = html.split_once("\n\n")?;
    let header = header.trim_matches('\n');
    let body = rest.trim_matches('\n');
    if body.is_empty()
        || header.contains('\n')
        || !header.starts_with("<b>")
        || !header.ends_with("</b>")
        || header.matches("<b>").count() != 1
        || header.matches("</b>").count() != 1
    {
        return None;
    }
    Some((header, body))
}

/// Format an HTML message for Telegram: split on line boundaries within `max_utf16` and wrap
/// long messages (> 600 visible chars or > 10 lines) in `<blockquote expandable>` so they do not
/// flood the chat. A single-line leading `<b>...</b>` heading is kept above the collapsed quote.
pub fn format_telegram_html_chunks(html: &str, max_utf16: usize) -> Vec<String> {
    format_telegram_html_chunks_with_title(html, None, max_utf16)
}

/// Like [`format_telegram_html_chunks`], but when the message is collapsed and does not already
/// have a leading `<b>...</b>` heading, places `<b>{collapse_title}:</b>` above the quote.
pub fn format_telegram_html_chunks_with_title(
    html: &str,
    collapse_title: Option<&str>,
    max_utf16: usize,
) -> Vec<String> {
    let max_utf16 = max_utf16.max(64);
    if !should_collapse_html(html) || max_utf16 <= EXPANDABLE_WRAPPER_UTF16 + 16 {
        return split_telegram_html(html, max_utf16);
    }

    let headed = if let Some((header, body)) = split_leading_bold_header(html) {
        Some((std::borrow::Cow::Borrowed(header), body))
    } else {
        collapse_title
            .map(|t| t.trim().trim_end_matches(':').trim_end())
            .filter(|t| !t.is_empty())
            .map(|title| {
                (
                    std::borrow::Cow::Owned(format!("<b>{}:</b>", escape_html(title))),
                    html.trim_matches('\n'),
                )
            })
    };

    if let Some((header, body)) = headed {
        let header_prefix_u16 = header.encode_utf16().count() + 1;
        let chunk_budget = max_utf16.saturating_sub(EXPANDABLE_WRAPPER_UTF16 + header_prefix_u16);
        if chunk_budget >= 64 {
            return split_telegram_html(body, chunk_budget)
                .into_iter()
                .enumerate()
                .map(|(idx, chunk)| {
                    let trimmed = chunk.trim_matches('\n');
                    let wrapped = if trimmed.is_empty() {
                        String::new()
                    } else {
                        format!(
                            "{EXPANDABLE_BLOCKQUOTE_OPEN}{trimmed}{EXPANDABLE_BLOCKQUOTE_CLOSE}"
                        )
                    };
                    if idx == 0 {
                        format!("{header}\n{wrapped}")
                    } else {
                        wrapped
                    }
                })
                .filter(|chunk| !chunk.is_empty())
                .collect();
        }
    }

    let trimmed_all = html.trim_matches('\n');
    let chunk_budget = max_utf16 - EXPANDABLE_WRAPPER_UTF16;
    split_telegram_html(trimmed_all, chunk_budget)
        .into_iter()
        .filter_map(|chunk| {
            let trimmed = chunk.trim_matches('\n');
            if trimmed.is_empty() {
                None
            } else {
                Some(format!(
                    "{EXPANDABLE_BLOCKQUOTE_OPEN}{trimmed}{EXPANDABLE_BLOCKQUOTE_CLOSE}"
                ))
            }
        })
        .collect()
}

/// Split an HTML message into chunks whose UTF-16 length does not exceed `max_utf16`,
/// preferring newline boundaries so inline HTML tags stay balanced.
pub fn split_telegram_html(html: &str, max_utf16: usize) -> Vec<String> {
    let max_utf16 = max_utf16.max(64);
    // UTF-16 length is always <= UTF-8 byte length, so short messages skip scanning altogether.
    if html.len() <= max_utf16 || html.encode_utf16().count() <= max_utf16 {
        return vec![html.to_owned()];
    }

    let mut chunks: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut current_u16 = 0usize;

    for line in html.split('\n') {
        let line_u16 = line.encode_utf16().count();
        let sep_u16 = usize::from(!current.is_empty());

        if current_u16 + sep_u16 + line_u16 <= max_utf16 {
            if !current.is_empty() {
                current.push('\n');
                current_u16 += 1;
            }
            current.push_str(line);
            current_u16 += line_u16;
            continue;
        }

        if !current.is_empty() {
            chunks.push(std::mem::take(&mut current));
            current_u16 = 0;
        }

        if line_u16 <= max_utf16 {
            current.push_str(line);
            current_u16 = line_u16;
        } else {
            // Single oversized line: split on char boundaries while avoiding breaking inside `<...>` tags.
            let mut in_tag = false;
            for ch in line.chars() {
                let ch_u16 = ch.len_utf16();
                if ch == '<' {
                    in_tag = true;
                }
                if !in_tag && current_u16 + ch_u16 > max_utf16 && !current.is_empty() {
                    chunks.push(std::mem::take(&mut current));
                    current_u16 = 0;
                }
                current.push(ch);
                current_u16 += ch_u16;
                if ch == '>' {
                    in_tag = false;
                }
            }
        }
    }

    if !current.is_empty() || chunks.is_empty() {
        chunks.push(current);
    }
    chunks
}

pub async fn send_webp_sticker(
    bot: &AppBot,
    metrics: &Metrics,
    chat_id: ChatId,
    thread_id: Option<ThreadId>,
    reply_to: Option<teloxide::types::MessageId>,
    bytes: Vec<u8>,
) -> AppResult<Message> {
    let build = |tid: Option<ThreadId>, data: Vec<u8>| {
        let mut req = bot.send_sticker(chat_id, InputFile::memory(data).file_name("quote.webp"));
        if let Some(t) = tid {
            req = req.message_thread_id(t);
        }
        if let Some(r) = reply_to {
            req = req.reply_parameters(ReplyParameters::new(r).allow_sending_without_reply());
        }
        req
    };

    match build(thread_id, bytes.clone()).await {
        Ok(m) => Ok(m),
        Err(err) if thread_id.is_some() && is_thread_not_found(&err) => {
            metrics.record_telegram_error(&err);
            Ok(build(None, bytes).await?)
        }
        Err(err) => Err(err.into()),
    }
}

pub async fn send_png_document(
    bot: &AppBot,
    metrics: &Metrics,
    chat_id: ChatId,
    thread_id: Option<ThreadId>,
    reply_to: Option<teloxide::types::MessageId>,
    bytes: Vec<u8>,
) -> AppResult<Message> {
    let build = |tid: Option<ThreadId>, data: Vec<u8>| {
        let mut req = bot.send_document(chat_id, InputFile::memory(data).file_name("quote.png"));
        if let Some(t) = tid {
            req = req.message_thread_id(t);
        }
        if let Some(r) = reply_to {
            req = req.reply_parameters(ReplyParameters::new(r).allow_sending_without_reply());
        }
        req
    };

    match build(thread_id, bytes.clone()).await {
        Ok(m) => Ok(m),
        Err(err) if thread_id.is_some() && is_thread_not_found(&err) => {
            metrics.record_telegram_error(&err);
            Ok(build(None, bytes).await?)
        }
        Err(err) => Err(err.into()),
    }
}

pub async fn send_png_photo(
    bot: &AppBot,
    metrics: &Metrics,
    chat_id: ChatId,
    thread_id: Option<ThreadId>,
    reply_to: Option<teloxide::types::MessageId>,
    bytes: Vec<u8>,
) -> AppResult<Message> {
    let build = |tid: Option<ThreadId>, data: Vec<u8>| {
        let mut req = bot.send_photo(chat_id, InputFile::memory(data).file_name("quote.png"));
        if let Some(t) = tid {
            req = req.message_thread_id(t);
        }
        if let Some(r) = reply_to {
            req = req.reply_parameters(ReplyParameters::new(r).allow_sending_without_reply());
        }
        req
    };

    match build(thread_id, bytes.clone()).await {
        Ok(m) => Ok(m),
        Err(err) if thread_id.is_some() && is_thread_not_found(&err) => {
            metrics.record_telegram_error(&err);
            Ok(build(None, bytes).await?)
        }
        Err(err) => Err(err.into()),
    }
}

pub fn is_thread_not_found(err: &teloxide::RequestError) -> bool {
    let msg = err.to_string().to_lowercase();
    msg.contains("message thread not found") || msg.contains("topic_closed")
}

pub fn chat_type_str(chat: &teloxide::types::Chat) -> &'static str {
    match &chat.kind {
        ChatKind::Private(_) => "private",
        ChatKind::Public(pub_chat) => match pub_chat.kind {
            teloxide::types::PublicChatKind::Group => "group",
            teloxide::types::PublicChatKind::Supergroup(_) => "supergroup",
            teloxide::types::PublicChatKind::Channel(_) => "channel",
        },
    }
}

pub fn is_group_chat(chat: &teloxide::types::Chat) -> bool {
    !chat.is_private()
}

pub fn is_forum_chat(chat: &teloxide::types::Chat) -> bool {
    match &chat.kind {
        ChatKind::Public(pub_chat) => match &pub_chat.kind {
            teloxide::types::PublicChatKind::Supergroup(sg) => sg.is_forum,
            _ => false,
        },
        ChatKind::Private(_) => false,
    }
}

/// Telegram's synthetic user ID used when an anonymous group administrator posts as the group.
pub const GROUP_ANONYMOUS_BOT_ID: u64 = 1_087_968_824;

/// Maximum media file size downloaded from Telegram Bot API (10 MiB).
const MAX_TELEGRAM_DOWNLOAD_BYTES: usize = 10 * 1024 * 1024;

/// Check if user is an administrator or owner in a group chat (always true in private DM).
pub async fn is_chat_admin(
    bot: &AppBot,
    metrics: &Metrics,
    chat_id: ChatId,
    user_id: UserId,
) -> bool {
    if chat_id.0 > 0 {
        return true;
    }
    match bot.get_chat_member(chat_id, user_id).await {
        Ok(member) => matches!(
            member.kind,
            ChatMemberKind::Owner(_) | ChatMemberKind::Administrator(_)
        ),
        Err(err) => {
            metrics.record_telegram_error(&err);
            false
        }
    }
}

/// Fail-closed administrator authorization check for a Telegram `Message`.
/// Rejects messages where `msg.from` is `None` (e.g., linked channel posts),
/// permits genuine anonymous admins posting as this exact group, and verifies
/// membership via `getChatMember` for regular users.
pub async fn is_message_from_chat_admin(bot: &AppBot, metrics: &Metrics, msg: &Message) -> bool {
    let chat_id = msg.chat.id;
    if chat_id.0 > 0 {
        return true;
    }
    let Some(user) = msg.from.as_ref() else {
        return false;
    };
    if user.id.0 == GROUP_ANONYMOUS_BOT_ID
        && msg.sender_chat.as_ref().map(|c| c.id) == Some(chat_id)
    {
        return true;
    }
    is_chat_admin(bot, metrics, chat_id, user.id).await
}

/// Resolve and cache Telegram admin custom_title / role badge ("владелец" / "админ") for QuotLy bubbles.
pub async fn resolve_role_badge(
    bot: &AppBot,
    pool: &PgPool,
    metrics: &Metrics,
    chat_id: i64,
    user_id: i64,
) -> Option<String> {
    if chat_id > 0 {
        return None;
    }
    if let Ok(Some(member)) = archive::get_chat_member(pool, chat_id, user_id).await
        && let Some(checked) = member.admin_checked_at
        && Utc::now() - checked < Duration::minutes(10)
    {
        return member.tg_admin_title;
    }

    let Ok(uid) = u64::try_from(user_id) else {
        return None;
    };
    let (is_admin, title) = match bot.get_chat_member(ChatId(chat_id), UserId(uid)).await {
        Ok(cm) => match cm.kind {
            ChatMemberKind::Owner(o) => {
                let badge = o
                    .custom_title
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| "владелец".to_owned());
                (true, Some(badge))
            }
            ChatMemberKind::Administrator(a) => {
                let badge = a
                    .custom_title
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| "админ".to_owned());
                (true, Some(badge))
            }
            _ => (false, None),
        },
        Err(err) => {
            metrics.record_telegram_error(&err);
            return None;
        }
    };

    let _ =
        archive::update_member_admin_info(pool, chat_id, user_id, is_admin, title.as_deref()).await;
    title
}

struct BoundedWriter {
    buf: Vec<u8>,
    limit: usize,
}

impl BoundedWriter {
    fn with_capacity(cap: usize, limit: usize) -> Self {
        Self {
            buf: Vec::with_capacity(cap.min(limit)),
            limit,
        }
    }
}

impl tokio::io::AsyncWrite for BoundedWriter {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        data: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if self.buf.len().saturating_add(data.len()) > self.limit {
            return std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "downloaded file exceeds size limit",
            )));
        }
        self.buf.extend_from_slice(data);
        std::task::Poll::Ready(Ok(data.len()))
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

pub async fn download_file_bytes(
    bot: &AppBot,
    metrics: &Metrics,
    file_id: &str,
) -> Option<Vec<u8>> {
    download_file_bytes_limited(bot, metrics, file_id, MAX_TELEGRAM_DOWNLOAD_BYTES).await
}

pub async fn download_file_bytes_limited(
    bot: &AppBot,
    metrics: &Metrics,
    file_id: &str,
    max_bytes: usize,
) -> Option<Vec<u8>> {
    let file = bot
        .get_file(teloxide::types::FileId(file_id.to_owned()))
        .await
        .inspect_err(|err| metrics.record_telegram_error(err))
        .ok()?;
    if (file.size as usize) > max_bytes {
        debug!(size = file.size, "skipping oversized Telegram file");
        return None;
    }
    let mut writer = BoundedWriter::with_capacity(file.size as usize, max_bytes);
    bot.inner()
        .download_file(&file.path, &mut writer)
        .await
        .inspect_err(|err| {
            if let teloxide::DownloadError::Network(err) = err {
                metrics.record_telegram_error(&teloxide::RequestError::Network(err.clone()));
            }
        })
        .ok()?;
    Some(writer.buf)
}

/// Convert a slice of Telegram `MessageEntity` items into serializable `QuoteEntity` items.
pub fn convert_message_entities(list: &[MessageEntity]) -> Vec<QuoteEntity> {
    let mut out = Vec::with_capacity(list.len());
    for ent in list {
        let kind = match &ent.kind {
            MessageEntityKind::Bold => QuoteEntityKind::Bold,
            MessageEntityKind::Italic => QuoteEntityKind::Italic,
            MessageEntityKind::Underline => QuoteEntityKind::Underline,
            MessageEntityKind::Strikethrough => QuoteEntityKind::Strikethrough,
            MessageEntityKind::Code => QuoteEntityKind::Code,
            MessageEntityKind::Pre { .. } => QuoteEntityKind::Pre,
            MessageEntityKind::Spoiler => QuoteEntityKind::Spoiler,
            MessageEntityKind::Blockquote | MessageEntityKind::ExpandableBlockquote => {
                QuoteEntityKind::Blockquote
            }
            MessageEntityKind::Mention
            | MessageEntityKind::Hashtag
            | MessageEntityKind::Cashtag
            | MessageEntityKind::BotCommand
            | MessageEntityKind::Url
            | MessageEntityKind::Email
            | MessageEntityKind::PhoneNumber
            | MessageEntityKind::TextLink { .. }
            | MessageEntityKind::TextMention { .. } => QuoteEntityKind::Link,
            MessageEntityKind::CustomEmoji { custom_emoji_id } => {
                QuoteEntityKind::CustomEmoji(custom_emoji_id.0.clone())
            }
        };
        out.push(QuoteEntity {
            offset_utf16: ent.offset,
            length_utf16: ent.length,
            kind,
        });
    }
    out
}

/// Convert Telegram `MessageEntity` list from a `Message` into serializable `QuoteEntity` items.
pub fn extract_quote_entities(msg: &Message) -> Vec<QuoteEntity> {
    let raw = msg.entities().or_else(|| msg.caption_entities());
    match raw {
        Some(list) => convert_message_entities(list),
        None => Vec::new(),
    }
}

/// Extract structured rich-card metadata for special message types (polls, voice, audio,
/// video notes, contacts, locations, venues, documents, giveaways, stories, and service events).
pub fn extract_special_card(msg: &Message) -> Option<QuoteSpecialCard> {
    if let Some(poll) = msg.poll() {
        return Some(QuoteSpecialCard::Poll {
            question: poll.question.clone(),
            is_quiz: matches!(poll.poll_type, PollType::Quiz),
            is_closed: poll.is_closed,
            total_voters: poll.total_voter_count,
            options: poll
                .options
                .iter()
                .map(|o| PollOptionCard {
                    text: o.text.clone(),
                    voter_count: o.voter_count,
                })
                .collect(),
        });
    }
    if let Some(voice) = msg.voice() {
        let seed = voice.file.unique_id.0.bytes().fold(
            u64::from(voice.duration.seconds()).wrapping_add(17),
            |acc, b| acc.wrapping_mul(31).wrapping_add(u64::from(b)),
        );
        return Some(QuoteSpecialCard::Voice {
            duration_secs: voice.duration.seconds(),
            seed,
        });
    }
    if let Some(audio) = msg.audio() {
        let title = audio
            .title
            .clone()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| audio.file_name.clone().filter(|s| !s.trim().is_empty()))
            .unwrap_or_else(|| "Аудиозапись".to_owned());
        return Some(QuoteSpecialCard::Audio {
            title,
            performer: audio.performer.clone(),
            duration_secs: audio.duration.seconds(),
            thumbnail_file_id: audio.thumbnail.as_ref().map(|t| t.file.id.0.clone()),
        });
    }
    if let Some(vn) = msg.video_note() {
        return Some(QuoteSpecialCard::VideoNote {
            duration_secs: vn.duration.seconds(),
        });
    }
    if let Some(contact) = msg.contact() {
        let name = match contact.last_name.as_deref() {
            Some(last) if !last.trim().is_empty() => format!("{} {last}", contact.first_name),
            _ => contact.first_name.clone(),
        };
        return Some(QuoteSpecialCard::Contact {
            name,
            phone: contact.phone_number.clone(),
        });
    }
    if let Some(venue) = msg.venue() {
        return Some(QuoteSpecialCard::Location {
            latitude: venue.location.latitude,
            longitude: venue.location.longitude,
            title: Some(venue.title.clone()),
            address: Some(venue.address.clone()),
        });
    }
    if let Some(loc) = msg.location() {
        return Some(QuoteSpecialCard::Location {
            latitude: loc.latitude,
            longitude: loc.longitude,
            title: None,
            address: None,
        });
    }
    if let Some(doc) = msg.document() {
        return Some(QuoteSpecialCard::Document {
            file_name: doc
                .file_name
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "Файл".to_owned()),
            size_bytes: doc.file.size,
            mime: doc.mime_type.as_ref().map(|m| m.to_string()),
            thumbnail_file_id: doc.thumbnail.as_ref().map(|t| t.file.id.0.clone()),
        });
    }
    if let Some(gw) = msg.giveaway() {
        return Some(QuoteSpecialCard::Giveaway {
            title: format!("Розыгрыш · {} поб.", gw.winner_count),
            subtitle: format!("Итоги {}", gw.winners_selection_date.format("%d.%m.%Y")),
        });
    }
    if let Some(gww) = msg.giveaway_winners() {
        return Some(QuoteSpecialCard::Giveaway {
            title: "Победители розыгрыша".to_owned(),
            subtitle: format!("Победителей: {}", gww.winner_count),
        });
    }
    if let Some(gwc) = msg.giveaway_completed() {
        return Some(QuoteSpecialCard::Giveaway {
            title: "Розыгрыш завершен".to_owned(),
            subtitle: format!("Победителей: {}", gwc.winner_count),
        });
    }
    if let Some(story) = msg.story() {
        let chat_title = story
            .chat
            .title()
            .or_else(|| story.chat.first_name())
            .unwrap_or("Telegram")
            .to_owned();
        return Some(QuoteSpecialCard::Story { chat_title });
    }

    // Service messages (rendered as centered glass pills)
    if let Some(pinned) = msg.pinned_message() {
        let snippet = pinned
            .regular_message()
            .and_then(|m| m.text().or_else(|| m.caption()))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| {
                let short: String = s.chars().take(40).collect();
                if s.chars().count() > 40 {
                    format!("Закреплено: «{short}…»")
                } else {
                    format!("Закреплено: «{short}»")
                }
            })
            .unwrap_or_else(|| "Закреплено сообщение".to_owned());
        return Some(QuoteSpecialCard::Service { text: snippet });
    }
    if let Some(title) = msg.new_chat_title() {
        return Some(QuoteSpecialCard::Service {
            text: format!("Название группы изменено на «{title}»"),
        });
    }
    if msg.new_chat_photo().is_some() {
        return Some(QuoteSpecialCard::Service {
            text: "Фото группы обновлено".to_owned(),
        });
    }
    if msg.is_delete_chat_photo() {
        return Some(QuoteSpecialCard::Service {
            text: "Фото группы удалено".to_owned(),
        });
    }
    if let Some(members) = msg.new_chat_members() {
        let names: Vec<String> = members
            .iter()
            .take(4)
            .map(|u| u.first_name.clone())
            .collect();
        let text = if names.is_empty() {
            "Новые участники в группе".to_owned()
        } else {
            format!("В группе: {}", names.join(", "))
        };
        return Some(QuoteSpecialCard::Service { text });
    }
    if let Some(left) = msg.left_chat_member() {
        return Some(QuoteSpecialCard::Service {
            text: format!("{} покидает группу", left.first_name),
        });
    }
    if let Some(ftc) = msg.forum_topic_created() {
        return Some(QuoteSpecialCard::Service {
            text: format!("Создана тема «{}»", ftc.name),
        });
    }
    if let Some(fte) = msg.forum_topic_edited() {
        let text = match fte.name.as_deref() {
            Some(n) if !n.trim().is_empty() => format!("Тема переименована в «{n}»"),
            _ => "Значок темы изменен".to_owned(),
        };
        return Some(QuoteSpecialCard::Service { text });
    }
    if msg.forum_topic_closed().is_some() {
        return Some(QuoteSpecialCard::Service {
            text: "Тема закрыта".to_owned(),
        });
    }
    if msg.forum_topic_reopened().is_some() {
        return Some(QuoteSpecialCard::Service {
            text: "Тема снова открыта".to_owned(),
        });
    }
    if msg.general_forum_topic_hidden().is_some() {
        return Some(QuoteSpecialCard::Service {
            text: "Тема «General» скрыта".to_owned(),
        });
    }
    if msg.general_forum_topic_unhidden().is_some() {
        return Some(QuoteSpecialCard::Service {
            text: "Тема «General» снова показана".to_owned(),
        });
    }
    if let Some(boost) = msg.boost_added() {
        return Some(QuoteSpecialCard::Service {
            text: format!("Группа получила буст (+{})", boost.boost_count),
        });
    }
    if msg.video_chat_started().is_some() {
        return Some(QuoteSpecialCard::Service {
            text: "Видеочат начат".to_owned(),
        });
    }
    if msg.video_chat_ended().is_some() {
        return Some(QuoteSpecialCard::Service {
            text: "Видеочат завершен".to_owned(),
        });
    }
    if let Some(vcs) = msg.video_chat_scheduled() {
        return Some(QuoteSpecialCard::Service {
            text: format!(
                "Видеочат запланирован на {}",
                vcs.start_date.format("%d.%m %H:%M UTC")
            ),
        });
    }

    None
}

/// Extract UTF-8 byte ranges for code/pre/url entities so profanity detection skips code blocks and URLs.
pub fn extract_profanity_skip_ranges(text: &str, entities: &[QuoteEntity]) -> Vec<(usize, usize)> {
    let map = crate::render::painter::build_utf16_offset_map(text);
    let max_u16 = map.len().saturating_sub(1);
    let mut ranges = Vec::new();
    for ent in entities {
        if matches!(
            ent.kind,
            QuoteEntityKind::Code | QuoteEntityKind::Pre | QuoteEntityKind::Link
        ) {
            let s = map[ent.offset_utf16.min(max_u16)];
            let e = map[ent
                .offset_utf16
                .saturating_add(ent.length_utf16)
                .min(max_u16)];
            if s < e {
                ranges.push((s, e));
            }
        }
    }
    ranges
}

/// Extract normalized media type + (file_id, file_unique_id) for archival & media pool indexing.
pub fn extract_media_info(msg: &Message) -> (&'static str, Option<String>, Option<String>) {
    if let Some(photos) = msg.photo() {
        if let Some(best) = photos.last() {
            return (
                "photo",
                Some(best.file.id.0.clone()),
                Some(best.file.unique_id.0.clone()),
            );
        }
        return ("photo", None, None);
    }
    if let Some(anim) = msg.animation() {
        return (
            "animation",
            Some(anim.file.id.0.clone()),
            Some(anim.file.unique_id.0.clone()),
        );
    }
    if let Some(sticker) = msg.sticker() {
        // For quote rendering, prefer static thumbnail for animated/video stickers
        let fid = if sticker.is_animated() || sticker.is_video() {
            sticker
                .thumbnail
                .as_ref()
                .map(|t| t.file.id.0.clone())
                .unwrap_or_else(|| sticker.file.id.0.clone())
        } else {
            sticker.file.id.0.clone()
        };
        return ("sticker", Some(fid), Some(sticker.file.unique_id.0.clone()));
    }
    if let Some(video) = msg.video() {
        let fid = video
            .thumbnail
            .as_ref()
            .map(|t| t.file.id.0.clone())
            .unwrap_or_else(|| video.file.id.0.clone());
        return ("video", Some(fid), Some(video.file.unique_id.0.clone()));
    }
    if let Some(vn) = msg.video_note() {
        let fid = vn
            .thumbnail
            .as_ref()
            .map(|t| t.file.id.0.clone())
            .unwrap_or_else(|| vn.file.id.0.clone());
        return ("video_note", Some(fid), Some(vn.file.unique_id.0.clone()));
    }
    if let Some(voice) = msg.voice() {
        return (
            "voice",
            Some(voice.file.id.0.clone()),
            Some(voice.file.unique_id.0.clone()),
        );
    }
    if let Some(audio) = msg.audio() {
        return (
            "audio",
            Some(audio.file.id.0.clone()),
            Some(audio.file.unique_id.0.clone()),
        );
    }
    if let Some(doc) = msg.document() {
        return (
            "document",
            Some(doc.file.id.0.clone()),
            Some(doc.file.unique_id.0.clone()),
        );
    }
    if msg.poll().is_some() {
        return ("poll", None, None);
    }
    if msg.contact().is_some() {
        return ("contact", None, None);
    }
    if msg.venue().is_some() || msg.location().is_some() {
        return ("location", None, None);
    }
    if msg.story().is_some() {
        return ("story", None, None);
    }
    if msg.giveaway().is_some()
        || msg.giveaway_winners().is_some()
        || msg.giveaway_completed().is_some()
    {
        return ("giveaway", None, None);
    }
    ("text", None, None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rating_context_links_only_to_addressable_messages() {
        let public: Chat = serde_json::from_value(serde_json::json!({
            "id": -1001234567183_i64, "type": "supergroup", "username": "sample_chat"
        }))
        .unwrap();
        let mut notice = "Оценка".to_owned();
        append_rating_context(&mut notice, &public, MessageId(37), Some("  \n"));
        assert_eq!(
            notice,
            "Оценка\n<a href=\"https://t.me/sample_chat/37\">к сообщению</a>"
        );

        let group: Chat = serde_json::from_value(serde_json::json!({
            "id": -123456, "type": "group", "title": "Группа"
        }))
        .unwrap();
        for (chat, id) in [(&group, 37), (&public, 0)] {
            let mut notice = "Оценка".to_owned();
            append_rating_context(&mut notice, chat, MessageId(id), None);
            assert_eq!(notice, "Оценка");
        }

        let mut notice = "Оценка".to_owned();
        append_rating_context(
            &mut notice,
            &public,
            MessageId(37),
            Some(" Пост для @name "),
        );
        assert_eq!(
            notice,
            "Оценка\n<blockquote>Пост для ＠name</blockquote>\n<a href=\"https://t.me/sample_chat/37\">к сообщению</a>"
        );
    }

    #[test]
    fn long_rating_context_is_cut_without_splitting_emoji_or_entities() {
        let chat: Chat = serde_json::from_value(serde_json::json!({
            "id": -123456, "type": "group", "title": "Группа"
        }))
        .unwrap();
        let mut notice = "Оценка".to_owned();
        let text = "👩‍💻&".repeat(800);
        append_rating_context(&mut notice, &chat, MessageId(37), Some(&text));
        let excerpt = notice
            .strip_prefix("Оценка\n<blockquote>")
            .unwrap()
            .strip_suffix("…</blockquote>")
            .unwrap();
        assert_eq!(excerpt, "👩‍💻&amp;".repeat(100));

        let mut notice = "Оценка".to_owned();
        append_rating_context(
            &mut notice,
            &chat,
            MessageId(37),
            Some("1\n2\r\n3\n4\n5\n6"),
        );
        assert_eq!(notice, "Оценка\n<blockquote>1\n2\r\n3\n4…</blockquote>");

        let mut notice = "Оценка".to_owned();
        append_rating_context(&mut notice, &chat, MessageId(37), Some("1\n2\n3\n4"));
        assert_eq!(notice, "Оценка\n<blockquote>1\n2\n3\n4</blockquote>");
    }

    #[test]
    fn splits_long_html_on_line_boundaries_within_utf16_limit() {
        let mut big = String::from("<b>Топ-100</b>\n\n");
        for i in 1..=100 {
            big.push_str(&format!("{i}. Программирование 🚀 ({})\n", 1000 - i));
        }
        let chunks = split_telegram_html(&big, 500);
        assert!(chunks.len() > 2);
        for c in &chunks {
            assert!(
                c.encode_utf16().count() <= 500,
                "chunk exceeded UTF-16 limit"
            );
        }
        assert_eq!(chunks.join("\n"), big);
    }

    #[test]
    fn keeps_short_messages_unwrapped_and_counts_visible_html_only() {
        let short_toxic = "Токсик чата: Иван 🙊";
        assert_eq!(
            format_telegram_html_chunks(short_toxic, MAX_TELEGRAM_HTML_UTF16),
            vec![short_toxic]
        );

        let at_limit_lines = ["строка"; EXPANDABLE_HTML_MAX_LINES].join("\n");
        assert_eq!(
            format_telegram_html_chunks(&at_limit_lines, MAX_TELEGRAM_HTML_UTF16),
            vec![at_limit_lines]
        );

        let exact_limit_with_tags = format!(
            "<b>{}</b> <a href=\"https://www.anekdot.ru/id/123456/\">.</a>",
            "&lt;".repeat(EXPANDABLE_HTML_MAX_CHARS - 2)
        );
        let chunks = format_telegram_html_chunks(&exact_limit_with_tags, MAX_TELEGRAM_HTML_UTF16);
        assert_eq!(chunks, vec![exact_limit_with_tags]);
    }

    #[test]
    fn collapses_long_plain_messages_like_jokes_by_chars_or_lines() {
        let long_joke = format!(
            "{} <a href=\"https://www.anekdot.ru/id/42/\">.</a>",
            "а".repeat(EXPANDABLE_HTML_MAX_CHARS + 1)
        );
        let chunks = format_telegram_html_chunks(&long_joke, MAX_TELEGRAM_HTML_UTF16);
        assert_eq!(chunks.len(), 1);
        assert!(chunks[0].starts_with("<blockquote expandable>"));
        assert!(
            chunks[0].ends_with("<a href=\"https://www.anekdot.ru/id/42/\">.</a></blockquote>")
        );

        let over_limit_lines = ["— Привет"; EXPANDABLE_HTML_MAX_LINES + 1].join("\n");
        let chunks = format_telegram_html_chunks(&over_limit_lines, MAX_TELEGRAM_HTML_UTF16);
        assert_eq!(chunks.len(), 1);
        assert_eq!(
            chunks[0],
            format!("<blockquote expandable>{over_limit_lines}</blockquote>")
        );
    }

    #[test]
    fn keeps_leading_bold_header_outside_expandable_blockquote() {
        let mut rating = String::from("<b>Рейтинг чата</b>\n\n");
        for i in 1..=10 {
            rating.push_str(&format!("{i}. Участник {i} — {}\n", 100 - i));
        }
        let chunks = format_telegram_html_chunks(&rating, MAX_TELEGRAM_HTML_UTF16);
        assert_eq!(chunks.len(), 1);
        assert!(chunks[0].starts_with("<b>Рейтинг чата</b>\n<blockquote expandable>1. Участник 1"));
        assert!(chunks[0].ends_with("10. Участник 10 — 90</blockquote>"));
    }

    #[test]
    fn never_double_wraps_existing_blockquote_or_pre() {
        let existing = format!(
            "<blockquote expandable>{}</blockquote>",
            "а".repeat(EXPANDABLE_HTML_MAX_CHARS + 50)
        );
        assert_eq!(
            format_telegram_html_chunks(&existing, MAX_TELEGRAM_HTML_UTF16),
            vec![existing]
        );

        let pre = format!("<pre>{}</pre>", "x\n".repeat(20));
        assert_eq!(
            format_telegram_html_chunks(&pre, MAX_TELEGRAM_HTML_UTF16),
            vec![pre]
        );
    }

    #[test]
    fn multi_chunk_collapsible_messages_keep_balanced_tags_within_utf16_limit() {
        let mut big_top = String::from("<b>Топ-100 слов чата</b>\n\n");
        for i in 1..=100 {
            big_top.push_str(&format!("{i}. Программирование 🚀 ({})\n", 1000 - i));
        }
        let chunks = format_telegram_html_chunks(&big_top, 500);
        assert!(chunks.len() > 2);
        assert!(chunks[0].starts_with("<b>Топ-100 слов чата</b>\n<blockquote expandable>"));
        for (idx, chunk) in chunks.iter().enumerate() {
            assert!(
                chunk.encode_utf16().count() <= 500,
                "chunk {idx} exceeded UTF-16 limit"
            );
            assert_eq!(chunk.matches("<blockquote expandable>").count(), 1);
            assert_eq!(chunk.matches("</blockquote>").count(), 1);
            assert!(chunk.ends_with("</blockquote>"));
        }
    }

    #[test]
    fn adds_collapse_title_only_when_collapsed_and_escapes_html() {
        let short_joke = "Короткий анекдот.";
        assert_eq!(
            format_telegram_html_chunks_with_title(
                short_joke,
                Some("Анекдот:"),
                MAX_TELEGRAM_HTML_UTF16
            ),
            vec![short_joke]
        );

        let long_joke = "а".repeat(EXPANDABLE_HTML_MAX_CHARS + 10);
        let chunks = format_telegram_html_chunks_with_title(
            &long_joke,
            Some("Анекдот <1>"),
            MAX_TELEGRAM_HTML_UTF16,
        );
        assert_eq!(
            chunks,
            vec![format!(
                "<b>Анекдот &lt;1&gt;:</b>\n<blockquote expandable>{long_joke}</blockquote>"
            )]
        );

        let with_own_header = format!(
            "<b>Свой заголовок</b>\n\n{}",
            "б".repeat(EXPANDABLE_HTML_MAX_CHARS + 20)
        );
        let chunks = format_telegram_html_chunks_with_title(
            &with_own_header,
            Some("Fallback"),
            MAX_TELEGRAM_HTML_UTF16,
        );
        assert!(chunks[0].starts_with("<b>Свой заголовок</b>\n<blockquote expandable>"));
    }
}
