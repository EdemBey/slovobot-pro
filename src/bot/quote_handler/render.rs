use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use futures_util::stream::{self, StreamExt};
use image::RgbaImage;
use teloxide::prelude::*;
use teloxide::types::{CustomEmojiId, MessageOrigin, ThreadId};
use tracing::{debug, warn};

use crate::bot::commands::{QuoteFlagOutput, parse_quote_flags};
use crate::bot::telegram::{
    convert_message_entities, download_file_bytes, download_file_bytes_limited, extract_media_info,
    extract_quote_entities, extract_special_card, is_forum_chat, resolve_role_badge, send_html,
    send_png_document, send_png_photo, send_webp_sticker,
};
use crate::bot::{AppBot, AppState};
use crate::db::archive::{self, ArchivedMessage, UserRow};
use crate::db::quotes;
use crate::error::AppResult;
use crate::features::stats::effective_reply_parent;
use crate::render::assets::{
    AVATAR_CACHE_MAX_EDGE, CEMOJI_CACHE_MAX_EDGE, CachedImageLookup, decode_and_cap_rgba_async,
    decode_quote_attachment,
};
use crate::render::{
    PartialQuoteMode, QuoteBubbleInput, QuoteBubbleStyle, QuoteEntity, QuoteEntityKind,
    QuoteOutputFormat, QuoteRenderJob, QuoteReplyPreview, QuoteSpecialCard, QuotedFragment,
};

pub(super) const QUOTE_BUSY: &str = "Бот уже готовит цитаты. Попробуйте через несколько секунд.";
const MAX_QUOTE_PREVIEWS: usize = 20;
const MAX_QUOTE_PREVIEW_EDGE: u32 = 768;
const MAX_DOCUMENT_IMAGE_BYTES: usize = 4 * 1024 * 1024;
const MAX_ATTACHMENT_THUMBNAIL_BYTES: usize = 1024 * 1024;

fn image_document_hint(name: &str, mime: Option<&str>) -> bool {
    match mime {
        Some("image/jpeg" | "image/png" | "image/webp") => true,
        None | Some("application/octet-stream") => Path::new(name)
            .extension()
            .and_then(|ext| ext.to_str())
            .is_some_and(|ext| {
                matches!(
                    ext.to_ascii_lowercase().as_str(),
                    "jpg" | "jpeg" | "png" | "webp"
                )
            }),
        _ => false,
    }
}

/// Any picture sent as a file, decodable or not. Its Telegram thumbnail and its own
/// content both show the same image, so a rendered preview already represents it.
fn is_image_file(name: &str, mime: Option<&str>) -> bool {
    match mime {
        Some(mime) if mime.starts_with("image/") => true,
        None | Some("application/octet-stream") => Path::new(name)
            .extension()
            .and_then(|ext| ext.to_str())
            .is_some_and(|ext| {
                matches!(
                    ext.to_ascii_lowercase().as_str(),
                    "jpg"
                        | "jpeg"
                        | "png"
                        | "webp"
                        | "gif"
                        | "bmp"
                        | "heic"
                        | "heif"
                        | "avif"
                        | "tif"
                        | "tiff"
                )
            }),
        _ => false,
    }
}

type PreviewFile = (String, Option<usize>);

fn preview_file(
    message: &ArchivedMessage,
    special: Option<&QuoteSpecialCard>,
) -> Option<PreviewFile> {
    match special {
        Some(QuoteSpecialCard::Document {
            thumbnail_file_id,
            file_name,
            mime,
            size_bytes,
        }) => thumbnail_file_id
            .clone()
            .map(|id| (id, Some(MAX_ATTACHMENT_THUMBNAIL_BYTES)))
            .or_else(|| {
                if !image_document_hint(file_name, mime.as_deref())
                    || (*size_bytes as usize) > MAX_DOCUMENT_IMAGE_BYTES
                {
                    return None;
                }
                Some((message.file_id.clone()?, Some(MAX_DOCUMENT_IMAGE_BYTES)))
            }),
        Some(QuoteSpecialCard::Audio {
            thumbnail_file_id, ..
        }) => thumbnail_file_id
            .clone()
            .map(|id| (id, Some(MAX_ATTACHMENT_THUMBNAIL_BYTES))),
        _ if has_quote_preview(&message.media_type) => Some((message.file_id.clone()?, None)),
        _ => None,
    }
}

fn parse_special_card(message: &ArchivedMessage) -> Option<QuoteSpecialCard> {
    message
        .special_payload
        .as_ref()
        .and_then(|value| serde_json::from_value(value.clone()).ok())
        .or_else(|| {
            (message.media_type == "document").then(|| QuoteSpecialCard::Document {
                file_name: "Файл".to_owned(),
                size_bytes: 0,
                mime: None,
                thumbnail_file_id: None,
            })
        })
}

fn has_quote_preview(media_type: &str) -> bool {
    matches!(
        media_type,
        "photo" | "sticker" | "video" | "video_note" | "animation"
    )
}

/// Handle `/q` command in group or DM.
pub async fn handle_quote_command(
    bot: &AppBot,
    state: &AppState,
    msg: &Message,
    args: &str,
) -> AppResult<()> {
    let chat_id = msg.chat.id;
    let thread_id = msg.thread_id;

    let Some(replied) = msg.reply_to_message() else {
        let messages = &state.cfg.messages;
        let intro = if msg.chat.is_private() {
            &messages.quote_private_intro
        } else {
            &messages.quote_group_intro
        };
        let hint = format!("{intro}\n{}", messages.quote_examples);
        send_html(bot, &state.metrics, chat_id, thread_id, Some(msg.id), &hint).await?;
        return Ok(());
    };

    let Ok(_permit) = state.renderer.try_admit() else {
        return send_html(
            bot,
            &state.metrics,
            chat_id,
            thread_id,
            Some(msg.id),
            QUOTE_BUSY,
        )
        .await
        .map(|_| ());
    };

    let settings =
        quotes::get_or_default_settings(state.db.pool(), chat_id.0, state.cfg.quotes.default_scale)
            .await?;
    let flags = parse_quote_flags(args, &settings, state.cfg.quotes.max_messages);
    let filter_by_thread = is_forum_chat(&msg.chat);

    let count = flags.count.unsigned_abs() as usize;
    let mut archived_list = if count == 1 {
        archive::get_message(state.db.pool(), chat_id.0, replied.id.0)
            .await?
            .into_iter()
            .collect()
    } else {
        let pool = state.db.pool();
        let thread_id = replied.thread_id.map(|t| t.0.0);
        let limit = count as i64;
        if flags.count > 0 {
            archive::get_messages_forward(
                pool,
                chat_id.0,
                replied.id.0,
                filter_by_thread,
                thread_id,
                limit,
            )
            .await?
        } else {
            archive::get_messages_backward(
                pool,
                chat_id.0,
                replied.id.0,
                filter_by_thread,
                thread_id,
                limit,
            )
            .await?
        }
    };
    if !archived_list
        .iter()
        .any(|row| row.message_id == replied.id.0)
    {
        let target = message_to_archived(replied);
        if flags.count > 0 {
            archived_list.insert(0, target);
        } else {
            archived_list.push(target);
            archived_list.reverse();
        }

        let mut keys = HashSet::new();
        archived_list.retain(|row| {
            let key = row.bubble_key().map(str::to_owned);
            if keys.len() < count {
                keys.insert(key);
                true
            } else {
                keys.contains(&key)
            }
        });
        if flags.count < 0 {
            archived_list.reverse();
        }
    }

    if (replied.document().is_some() || replied.audio().is_some())
        && let Some(row) = archived_list
            .iter_mut()
            .find(|row| row.message_id == replied.id.0)
    {
        row.special_payload = message_to_archived(replied).special_payload;
    }

    let partial_mode = PartialQuoteMode::from_db(&settings.partial_quote_mode);
    let first_quote_override = if flags.count.abs() == 1 && partial_mode != PartialQuoteMode::Off {
        msg.quote().filter(|q| !q.text.trim().is_empty()).map(|q| {
            (
                partial_mode,
                QuotedFragment {
                    text: q.text.clone(),
                    entities: convert_message_entities(&q.entities),
                },
            )
        })
    } else {
        None
    };

    let single_album_auto = flags.count.abs() == 1
        && !flags.text_only
        && archived_list
            .first()
            .and_then(|m| m.media_group_id.as_deref())
            .is_some();

    let bubbles = hydrate_bubbles(
        bot,
        state,
        &archived_list,
        HydrateOptions {
            include_reply: flags.include_reply,
            include_media: flags.include_media,
            text_only: flags.text_only,
            allow_album_collage: !flags.text_only && (flags.include_media || single_album_auto),
            fetch_albums_from_db: true,
            show_role_badge: settings.show_role_badge,
            show_topic_badge: settings.show_topic_badge,
            first_quote_override,
        },
    )
    .await;

    let output_format = match flags.output_mode {
        QuoteFlagOutput::Sticker => QuoteOutputFormat::WebpSticker {
            exact_512_edge: false,
        },
        QuoteFlagOutput::PngDocument => QuoteOutputFormat::PngImage,
        QuoteFlagOutput::BackdropPhoto => QuoteOutputFormat::BackdropPhoto {
            backdrop: flags.backdrop,
        },
        QuoteFlagOutput::StoryPhoto => QuoteOutputFormat::StoryPhoto {
            backdrop: flags.backdrop,
        },
    };

    render_and_send_quote(
        bot,
        state,
        chat_id,
        thread_id,
        Some(msg.id),
        bubbles,
        flags.style,
        output_format,
        settings.show_role_badge,
        settings.show_topic_badge,
        flags.smart_crop,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn render_and_send_quote(
    bot: &AppBot,
    state: &AppState,
    chat_id: ChatId,
    thread_id: Option<ThreadId>,
    reply_to: Option<teloxide::types::MessageId>,
    bubbles: Vec<QuoteBubbleInput>,
    style: QuoteBubbleStyle,
    output_format: QuoteOutputFormat,
    show_role_badge: bool,
    show_topic_badge: bool,
    smart_crop: bool,
) -> AppResult<()> {
    let twemoji_texts = collect_twemoji_texts(&bubbles);
    let twemoji_map = state
        .assets
        .prefetch_twemojis_for_texts(twemoji_texts)
        .await;

    let started = Instant::now();
    let job = QuoteRenderJob {
        messages: bubbles,
        scale: state.cfg.quotes.default_scale.clamp(1.0, 4.0),
        style,
        output_format,
        show_role_badge,
        show_topic_badge,
        smart_crop,
        twemoji_map,
    };

    let rendered = match state.renderer.render(job).await {
        Ok(r) => {
            state
                .metrics
                .record_quote_render_ms(started.elapsed().as_millis() as u64);
            r
        }
        Err(err) => {
            state.metrics.record_quote_render_failure();
            warn!(target: super::LOG_TARGET, error = %err, "quote render failed");
            let _ = send_html(
                bot,
                &state.metrics,
                chat_id,
                thread_id,
                reply_to,
                "Не удалось сделать цитату. Попробуйте еще раз.",
            )
            .await
            .inspect_err(|err| state.metrics.record_app_error(err));
            return Ok(());
        }
    };

    match rendered.format {
        QuoteOutputFormat::PngImage => {
            send_png_document(
                bot,
                &state.metrics,
                chat_id,
                thread_id,
                reply_to,
                rendered.bytes,
            )
            .await?;
        }
        QuoteOutputFormat::BackdropPhoto { .. } | QuoteOutputFormat::StoryPhoto { .. } => {
            send_png_photo(
                bot,
                &state.metrics,
                chat_id,
                thread_id,
                reply_to,
                rendered.bytes,
            )
            .await?;
        }
        QuoteOutputFormat::WebpSticker { .. } => {
            send_webp_sticker(
                bot,
                &state.metrics,
                chat_id,
                thread_id,
                reply_to,
                rendered.bytes,
            )
            .await?;
        }
    }
    Ok(())
}

pub(super) fn collect_twemoji_texts(bubbles: &[QuoteBubbleInput]) -> Vec<&str> {
    let mut texts: Vec<&str> = Vec::new();
    for b in bubbles {
        texts.push(b.sender_name.as_str());
        texts.push(b.text.as_str());
        if let Some(ref topic) = b.topic_name {
            texts.push(topic.as_str());
        }
        if let Some(ref rep) = b.reply {
            texts.push(rep.snippet.as_str());
        }
        if let Some(ref frag) = b.quoted_fragment {
            texts.push(frag.text.as_str());
        }
        if let Some(ref spec) = b.special {
            match spec {
                QuoteSpecialCard::Poll {
                    question, options, ..
                } => {
                    texts.push(question.as_str());
                    for opt in options {
                        texts.push(opt.text.as_str());
                    }
                }
                QuoteSpecialCard::Service { text } => texts.push(text.as_str()),
                QuoteSpecialCard::Audio {
                    title, performer, ..
                } => {
                    texts.push(title.as_str());
                    if let Some(p) = performer {
                        texts.push(p.as_str());
                    }
                }
                QuoteSpecialCard::Giveaway { title, subtitle } => {
                    texts.push(title.as_str());
                    texts.push(subtitle.as_str());
                }
                QuoteSpecialCard::Location { title, address, .. } => {
                    if let Some(t) = title {
                        texts.push(t.as_str());
                    }
                    if let Some(a) = address {
                        texts.push(a.as_str());
                    }
                }
                QuoteSpecialCard::Story { chat_title } => texts.push(chat_title.as_str()),
                QuoteSpecialCard::Contact { name, .. } => texts.push(name.as_str()),
                QuoteSpecialCard::Document { file_name, .. } => texts.push(file_name.as_str()),
                QuoteSpecialCard::Voice { .. } | QuoteSpecialCard::VideoNote { .. } => {}
            }
        }
    }
    texts
}

pub(super) struct HydrateOptions {
    pub(super) include_reply: bool,
    pub(super) include_media: bool,
    pub(super) text_only: bool,
    pub(super) allow_album_collage: bool,
    pub(super) fetch_albums_from_db: bool,
    pub(super) show_role_badge: bool,
    pub(super) show_topic_badge: bool,
    pub(super) first_quote_override: Option<(PartialQuoteMode, QuotedFragment)>,
}

struct BubbleSource {
    primary: ArchivedMessage,
    album_file_ids: Vec<PreviewFile>,
    quoted_override: Option<(PartialQuoteMode, QuotedFragment)>,
}

async fn collapse_album_sources(
    pool: &sqlx::PgPool,
    items: &[ArchivedMessage],
    opts: &HydrateOptions,
) -> Vec<BubbleSource> {
    let mut out = Vec::with_capacity(items.len());
    let mut seen_groups: HashSet<String> = HashSet::new();

    for msg in items {
        if let Ok(mgid) = msg.bubble_key() {
            if !seen_groups.insert(mgid.to_owned()) {
                continue;
            }
            let mut album_rows: Vec<ArchivedMessage> = if opts.fetch_albums_from_db {
                archive::get_album_messages(pool, msg.chat_id, mgid, 10)
                    .await
                    .unwrap_or_default()
            } else {
                Vec::new()
            };

            // Merge in-memory items from the same media_group_id (covers DM forwards and unarchived items)
            for cand in items {
                if cand.media_group_id.as_deref() == Some(mgid)
                    && !album_rows.iter().any(|r| r.message_id == cand.message_id)
                {
                    album_rows.push(cand.clone());
                }
            }
            album_rows.sort_by_key(|r| r.message_id);

            let mut primary = album_rows.first().cloned().unwrap_or_else(|| msg.clone());

            // Caption in Telegram albums can live on any item (usually the first)
            if primary.text.as_deref().is_none_or(|t| t.trim().is_empty())
                && let Some(with_text) = album_rows
                    .iter()
                    .find(|r| r.text.as_deref().is_some_and(|t| !t.trim().is_empty()))
            {
                primary.text = with_text.text.clone();
                primary.entities = with_text.entities.clone();
            }

            let mut album_file_ids = Vec::new();
            if opts.allow_album_collage {
                for r in &album_rows {
                    let special = parse_special_card(r);
                    if let Some(file) = preview_file(r, special.as_ref())
                        && !album_file_ids.contains(&file)
                    {
                        album_file_ids.push(file);
                    }
                }
            }
            // Only treat as a collage when 2+ media items exist
            if album_file_ids.len() < 2 {
                album_file_ids.clear();
            }

            out.push(BubbleSource {
                primary,
                album_file_ids,
                quoted_override: None,
            });
        } else {
            out.push(BubbleSource {
                primary: msg.clone(),
                album_file_ids: Vec::new(),
                quoted_override: None,
            });
        }
    }

    if let Some(first) = out.first_mut() {
        first.quoted_override = opts.first_quote_override.clone();
    }

    out
}

/// Batch DB queries and concurrently hydrate avatars, custom emojis, role badges, Forum topics,
/// special cards, and media/albums across all bubbles in a single parallel wave.
pub(super) async fn hydrate_bubbles(
    bot: &AppBot,
    state: &AppState,
    items: &[ArchivedMessage],
    opts: HydrateOptions,
) -> Vec<QuoteBubbleInput> {
    if items.is_empty() {
        return Vec::new();
    }

    let pool = state.db.pool();
    let sources = collapse_album_sources(pool, items, &opts).await;
    if sources.is_empty() {
        return Vec::new();
    }

    // 1. Parse entities & special cards once per bubble source
    let parsed_entities: Vec<Vec<QuoteEntity>> = sources
        .iter()
        .map(|src| {
            src.primary
                .entities
                .as_ref()
                .and_then(|v| serde_json::from_value::<Vec<QuoteEntity>>(v.clone()).ok())
                .unwrap_or_default()
        })
        .collect();

    let parsed_specials: Vec<_> = sources
        .iter()
        .map(|src| parse_special_card(&src.primary))
        .collect();

    // 2. Batch-fetch reply parent messages (1 DB round-trip per chat)
    let mut reply_parents: HashMap<(i64, i32), ArchivedMessage> = HashMap::new();
    if opts.include_reply {
        let mut by_chat: HashMap<i64, Vec<i32>> = HashMap::new();
        for src in &sources {
            if let Some(pid) = effective_reply_parent(&src.primary) {
                by_chat.entry(src.primary.chat_id).or_default().push(pid);
            }
        }
        for (cid, mut pids) in by_chat {
            pids.sort_unstable();
            pids.dedup();
            if let Ok(rows) = archive::get_messages_by_ids(pool, cid, &pids).await {
                for r in rows {
                    reply_parents.insert((r.chat_id, r.message_id), r);
                }
            }
        }
    }

    // 2b. Batch-fetch Forum topic titles (1 DB round-trip per chat)
    let mut topic_names: HashMap<(i64, i32), String> = HashMap::new();
    if opts.show_topic_badge {
        let mut by_chat: HashMap<i64, Vec<i32>> = HashMap::new();
        for src in &sources {
            if src.primary.chat_id < 0
                && src.primary.is_topic_message
                && let Some(tid) = src.primary.message_thread_id
            {
                by_chat.entry(src.primary.chat_id).or_default().push(tid);
            }
        }
        for (cid, mut tids) in by_chat {
            tids.sort_unstable();
            tids.dedup();
            if let Ok(map) = archive::get_forum_topics_map(pool, cid, &tids).await {
                for (tid, name) in map {
                    topic_names.insert((cid, tid), name);
                }
            }
        }
    }

    // 3. Batch-fetch all referenced users (items + reply parents) in 1 DB query
    let mut user_ids: Vec<i64> = Vec::new();
    for src in &sources {
        if src.primary.forward_origin.is_none()
            && let Some(uid) = src.primary.user_id
        {
            user_ids.push(uid);
        }
    }
    for parent in reply_parents.values() {
        if parent.forward_origin.is_none()
            && let Some(uid) = parent.user_id
        {
            user_ids.push(uid);
        }
    }
    user_ids.sort_unstable();
    user_ids.dedup();
    let users_map = archive::get_users_map(pool, &user_ids)
        .await
        .unwrap_or_default();

    let identities: Vec<(i64, String, Option<i64>)> = sources
        .iter()
        .map(|src| resolve_sender_identity_cached(&users_map, &src.primary))
        .collect();

    let avatar_uids: Vec<i64> = identities
        .iter()
        .filter_map(|(_, _, uid)| *uid)
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();

    let role_targets: Vec<(i64, i64)> = if opts.show_role_badge {
        sources
            .iter()
            .filter(|src| src.primary.chat_id < 0 && src.primary.forward_origin.is_none())
            .filter_map(|src| src.primary.user_id.map(|uid| (src.primary.chat_id, uid)))
            .collect::<HashSet<_>>()
            .into_iter()
            .collect()
    } else {
        Vec::new()
    };

    let mut all_cemoji_ids: HashSet<String> = parsed_entities
        .iter()
        .flat_map(|list| list.iter())
        .filter_map(|ent| match &ent.kind {
            QuoteEntityKind::CustomEmoji(id) => Some(id.clone()),
            _ => None,
        })
        .collect();
    for src in &sources {
        if let Some((_, ref frag)) = src.quoted_override {
            for ent in &frag.entities {
                if let QuoteEntityKind::CustomEmoji(id) = &ent.kind {
                    all_cemoji_ids.insert(id.clone());
                }
            }
        }
    }

    // Collect single media, album items, and VideoNote circular thumbnails (unless /q t text-only)
    let primary_previews: Vec<Option<PreviewFile>> = sources
        .iter()
        .zip(&parsed_specials)
        .map(|(src, special)| {
            let video_note = src.primary.media_type == "video_note";
            (!opts.text_only && (opts.include_media || (src.primary.chat_id < 0 && video_note)))
                .then(|| preview_file(&src.primary, special.as_ref()))
                .flatten()
        })
        .collect();
    let mut seen_media = HashSet::new();
    let mut media_file_ids = Vec::new();
    if !opts.text_only {
        'previews: for index in 0..MAX_QUOTE_PREVIEWS {
            for (src, primary_preview) in sources.iter().zip(&primary_previews) {
                let file = if src.album_file_ids.is_empty() && index == 0 {
                    primary_preview.clone()
                } else {
                    src.album_file_ids.get(index).cloned()
                };
                if let Some(file) = file
                    && seen_media.insert(file.clone())
                {
                    media_file_ids.push(file);
                    if media_file_ids.len() == MAX_QUOTE_PREVIEWS {
                        break 'previews;
                    }
                }
            }
        }
    }

    // 4. Run all 4 network/cache hydration waves concurrently
    let avatars_fut = async {
        let fetched: Vec<(i64, Option<Arc<RgbaImage>>)> = stream::iter(avatar_uids)
            .map(|uid| async move { (uid, fetch_user_avatar(bot, state, uid).await) })
            .buffer_unordered(2)
            .collect()
            .await;
        let mut map = HashMap::with_capacity(fetched.len());
        for (uid, img) in fetched {
            if let Some(img) = img {
                map.insert(uid, img);
            }
        }
        map
    };

    let roles_fut = async {
        let fetched: Vec<((i64, i64), Option<String>)> = stream::iter(role_targets)
            .map(|(cid, uid)| async move {
                (
                    (cid, uid),
                    resolve_role_badge(bot, pool, &state.metrics, cid, uid).await,
                )
            })
            .buffer_unordered(8)
            .collect()
            .await;
        let mut map = HashMap::with_capacity(fetched.len());
        for (k, badge) in fetched {
            if let Some(badge) = badge {
                map.insert(k, badge);
            }
        }
        map
    };

    let cemojis_fut = fetch_custom_emojis_batch(bot, state, all_cemoji_ids);

    let media_fut = async {
        let fetched: Vec<(PreviewFile, Option<Arc<RgbaImage>>)> = stream::iter(media_file_ids)
            .map(|file| async move {
                let (fid, limit) = &file;
                let image = if let Some(limit) = limit {
                    match download_file_bytes_limited(bot, &state.metrics, fid, *limit).await {
                        Some(bytes) => decode_quote_attachment(bytes, MAX_QUOTE_PREVIEW_EDGE).await,
                        None => None,
                    }
                } else {
                    match download_file_bytes(bot, &state.metrics, fid).await {
                        Some(bytes) => {
                            decode_and_cap_rgba_async(bytes, Some(MAX_QUOTE_PREVIEW_EDGE)).await
                        }
                        None => None,
                    }
                };
                (file, image.map(Arc::new))
            })
            .buffer_unordered(1)
            .collect()
            .await;
        let mut map = HashMap::with_capacity(fetched.len());
        for (fid, img) in fetched {
            if let Some(img) = img {
                map.insert(fid, img);
            }
        }
        map
    };

    let (avatars_map, roles_map, cemojis_map, media_map) =
        tokio::join!(avatars_fut, roles_fut, cemojis_fut, media_fut);

    // 5. Assemble bubbles in original message order
    let mut bubbles = Vec::with_capacity(sources.len());
    for (
        (((src, mut entities), mut special), (sender_id, sender_name, avatar_uid)),
        primary_preview,
    ) in sources
        .into_iter()
        .zip(parsed_entities)
        .zip(parsed_specials)
        .zip(identities)
        .zip(primary_previews)
    {
        let msg = &src.primary;
        let role_badge = if opts.show_role_badge && msg.chat_id < 0 && msg.forward_origin.is_none()
        {
            msg.user_id
                .and_then(|uid| roles_map.get(&(msg.chat_id, uid)).cloned())
        } else {
            None
        };

        let topic_name = if opts.show_topic_badge && msg.chat_id < 0 && msg.is_topic_message {
            msg.message_thread_id
                .and_then(|tid| topic_names.get(&(msg.chat_id, tid)).cloned())
        } else {
            None
        };

        let avatar_rgba = avatar_uid.and_then(|uid| avatars_map.get(&uid).cloned());

        let reply = if opts.include_reply {
            effective_reply_parent(msg)
                .and_then(|pid| reply_parents.get(&(msg.chat_id, pid)))
                .map(|parent| {
                    let (pid, pname, _) = resolve_sender_identity_cached(&users_map, parent);
                    let snippet = parent
                        .text
                        .clone()
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or_else(|| media_placeholder_label(&parent.media_type).to_owned());
                    QuoteReplyPreview {
                        author_id: pid,
                        author_name: pname,
                        snippet,
                    }
                })
        } else {
            None
        };

        let album_media: Vec<Arc<RgbaImage>> = if !opts.text_only && !src.album_file_ids.is_empty()
        {
            src.album_file_ids
                .iter()
                .filter_map(|file| media_map.get(file).cloned())
                .collect()
        } else {
            Vec::new()
        };

        let media_rgba = if album_media.len() < 2 {
            primary_preview
                .as_ref()
                .and_then(|file| media_map.get(file).cloned())
        } else {
            None
        };

        // A picture sent as a file is already rendered as embedded media (from its
        // Telegram thumbnail or its own content); the document card below it would
        // only repeat the picture. Other files keep their card next to a thumbnail.
        if document_card_duplicates_media(media_rgba.is_some(), special.as_ref()) {
            special = None;
        }

        // For `/q t` (text-only), suppress special card when plain text exists
        if opts.text_only && msg.text.as_deref().is_some_and(|t| !t.trim().is_empty()) {
            special = None;
        }

        let mut quoted_fragment = None;
        let mut text = match msg.text.as_deref() {
            Some(t) if !t.trim().is_empty() => t.to_owned(),
            _ if !album_media.is_empty() || media_rgba.is_some() || special.is_some() => {
                String::new()
            }
            _ => media_placeholder_label(&msg.media_type).to_owned(),
        };

        // Apply Telegram highlighted partial quote (`Message.quote()`)
        if let Some((mode, frag)) = src.quoted_override {
            match mode {
                PartialQuoteMode::Framed => {
                    quoted_fragment = Some(frag);
                    text.clear();
                    entities.clear();
                }
                PartialQuoteMode::Plain => {
                    text = frag.text;
                    entities = frag.entities;
                }
                PartialQuoteMode::Off => {}
            }
        }

        let mut custom_emojis = HashMap::new();
        for ent in &entities {
            if let QuoteEntityKind::CustomEmoji(id) = &ent.kind
                && let Some(img) = cemojis_map.get(id)
            {
                custom_emojis.insert(id.clone(), Arc::clone(img));
            }
        }
        if let Some(ref frag) = quoted_fragment {
            for ent in &frag.entities {
                if let QuoteEntityKind::CustomEmoji(id) = &ent.kind
                    && let Some(img) = cemojis_map.get(id)
                {
                    custom_emojis.insert(id.clone(), Arc::clone(img));
                }
            }
        }

        bubbles.push(QuoteBubbleInput {
            sender_id,
            sender_name,
            role_badge,
            topic_name,
            avatar_rgba,
            text,
            entities,
            quoted_fragment,
            reply,
            media_rgba,
            album_media,
            special,
            custom_emojis,
        });
    }

    bubbles
}

/// The painter draws a rendered preview as a large media block above the special
/// card, and the document card never draws a thumbnail itself. For a picture sent
/// as a file that preview already is the picture (its Telegram thumbnail or the
/// decoded file), so the card below would duplicate it. Returns true when the card
/// should be dropped. Non-image files (PDF, video, archives) keep the card next to
/// their thumbnail because it names the file and its type, and every card stays when
/// no media was rendered, since it is then the file's only representation.
pub(super) fn document_card_duplicates_media(
    media_rendered: bool,
    special: Option<&QuoteSpecialCard>,
) -> bool {
    media_rendered
        && matches!(
            special,
            Some(QuoteSpecialCard::Document { file_name, mime, .. })
                if is_image_file(file_name, mime.as_deref())
        )
}

fn resolve_sender_identity_cached(
    users_map: &HashMap<i64, UserRow>,
    msg: &ArchivedMessage,
) -> (i64, String, Option<i64>) {
    if let Some(fwd) = msg.forward_origin.as_ref()
        && let Some(name) = fwd.get("sender_name").and_then(|v| v.as_str())
    {
        let fid = fwd
            .get("sender_id")
            .and_then(|v| v.as_i64())
            .unwrap_or_else(|| {
                name.bytes().fold(17i64, |acc, b| {
                    acc.wrapping_mul(31).wrapping_add(i64::from(b))
                })
            });
        let avatar_uid = fwd.get("avatar_user_id").and_then(|v| v.as_i64());
        return (fid, name.to_owned(), avatar_uid);
    }

    if let Some(uid) = msg.user_id {
        if let Some(u) = users_map.get(&uid) {
            return (uid, u.display_name(), Some(uid));
        }
        let fallback = msg
            .sender_name_cache
            .clone()
            .unwrap_or_else(|| format!("User {uid}"));
        return (uid, fallback, Some(uid));
    }

    let cid = msg.sender_chat_id.unwrap_or(msg.chat_id);
    let name = msg
        .sender_name_cache
        .clone()
        .unwrap_or_else(|| "Канал".to_owned());
    (cid, name, None)
}

async fn fetch_user_avatar(bot: &AppBot, state: &AppState, user_id: i64) -> Option<Arc<RgbaImage>> {
    let key = user_id.to_string();
    match state
        .assets
        .lookup_cached_image("avatars", &key, Some(AVATAR_CACHE_MAX_EDGE))
        .await
    {
        CachedImageLookup::Hit(img) => return Some(img),
        CachedImageLookup::NegativeHit => return None,
        CachedImageLookup::Miss => {}
    }

    let uid = u64::try_from(user_id).ok()?;
    let Ok(photos) = bot
        .get_user_profile_photos(UserId(uid))
        .limit(1)
        .await
        .inspect_err(|err| state.metrics.record_telegram_error(err))
    else {
        return None;
    };
    let Some(sizes) = photos.photos.first() else {
        // User has no profile photo: negative-cache in RAM so we skip repeated Telegram calls
        state.assets.put_negative_ram("avatars", &key).await;
        return None;
    };
    let Some(chosen) = sizes
        .iter()
        .find(|p| p.width >= 160)
        .or_else(|| sizes.last())
    else {
        state.assets.put_negative_ram("avatars", &key).await;
        return None;
    };
    let bytes = download_file_bytes(bot, &state.metrics, &chosen.file.id.0).await?;
    state
        .assets
        .put_cached_raw_image("avatars", &key, bytes, Some(AVATAR_CACHE_MAX_EDGE))
        .await
}

async fn fetch_custom_emojis_batch(
    bot: &AppBot,
    state: &AppState,
    ids: HashSet<String>,
) -> HashMap<String, Arc<RgbaImage>> {
    if ids.is_empty() {
        return HashMap::new();
    }

    let mut out = HashMap::with_capacity(ids.len());
    let mut missing = Vec::new();
    for id in ids {
        match state
            .assets
            .lookup_cached_image("cemoji", &id, Some(CEMOJI_CACHE_MAX_EDGE))
            .await
        {
            CachedImageLookup::Hit(img) => {
                out.insert(id, img);
            }
            CachedImageLookup::NegativeHit => {}
            CachedImageLookup::Miss => missing.push(CustomEmojiId(id)),
        }
    }

    if !missing.is_empty() {
        // Telegram limits getCustomEmojiStickers to 200 IDs per call
        for chunk in missing.chunks(200) {
            match bot.get_custom_emoji_stickers(chunk.to_vec()).await {
                Ok(stickers) => {
                    let targets: Vec<(String, String)> = stickers
                        .into_iter()
                        .filter_map(|st| {
                            let cid = st.custom_emoji_id()?.0.clone();
                            let fid = if st.is_animated() || st.is_video() {
                                st.thumbnail.as_ref().map(|t| t.file.id.0.clone())
                            } else {
                                Some(st.file.id.0.clone())
                            }?;
                            Some((cid, fid))
                        })
                        .collect();

                    let downloaded: Vec<(String, Option<Arc<RgbaImage>>)> = stream::iter(targets)
                        .map(|(cid, fid)| async move {
                            let img = match download_file_bytes(bot, &state.metrics, &fid).await {
                                Some(bytes) => {
                                    state
                                        .assets
                                        .put_cached_raw_image(
                                            "cemoji",
                                            &cid,
                                            bytes,
                                            Some(CEMOJI_CACHE_MAX_EDGE),
                                        )
                                        .await
                                }
                                None => None,
                            };
                            (cid, img)
                        })
                        .buffer_unordered(2)
                        .collect()
                        .await;

                    for (cid, img) in downloaded {
                        if let Some(img) = img {
                            out.insert(cid, img);
                        }
                    }
                }
                Err(err) => {
                    state.metrics.record_telegram_error(&err);
                    debug!(
                        target: super::LOG_TARGET,
                        error = %err,
                        "failed to fetch custom emoji stickers"
                    );
                }
            }
        }
    }

    out
}

pub fn message_to_archived(msg: &Message) -> ArchivedMessage {
    let (media_type, file_id, file_unique_id) = extract_media_info(msg);
    let text = msg.text().or_else(|| msg.caption()).map(str::to_owned);
    let entities = extract_quote_entities(msg);
    let entities_json = if entities.is_empty() {
        None
    } else {
        serde_json::to_value(&entities).ok()
    };
    let forward_origin = extract_forward_json(msg);
    let sender_name = msg
        .from
        .as_ref()
        .map(|u| match &u.last_name {
            Some(l) if !l.trim().is_empty() => format!("{} {}", u.first_name, l),
            _ => u.first_name.clone(),
        })
        .or_else(|| {
            msg.sender_chat
                .as_ref()
                .and_then(|c| c.title().map(str::to_owned))
        });

    let media_group_id = msg.media_group_id().map(|g| g.0.clone());
    let special_payload = extract_special_card(msg).and_then(|c| serde_json::to_value(c).ok());

    ArchivedMessage {
        id: 0,
        chat_id: msg.chat.id.0,
        message_id: msg.id.0,
        message_thread_id: msg.thread_id.map(|t| t.0.0),
        user_id: msg.from.as_ref().map(|u| u.id.0 as i64),
        sender_chat_id: msg.sender_chat.as_ref().map(|c| c.id.0),
        sender_name_cache: sender_name,
        reply_to_message_id: msg.reply_to_message().map(|r| r.id.0),
        forward_origin,
        text,
        entities: entities_json,
        media_type: media_type.to_owned(),
        file_id,
        file_unique_id,
        media_group_id,
        special_payload,
        is_topic_message: msg.is_topic_message,
        created_at: msg.date,
    }
}

pub fn extract_forward_json(msg: &Message) -> Option<serde_json::Value> {
    let origin = msg.forward_origin()?;
    let val = match origin {
        MessageOrigin::User { sender_user, .. } => {
            let name = match &sender_user.last_name {
                Some(l) if !l.trim().is_empty() => format!("{} {}", sender_user.first_name, l),
                _ => sender_user.first_name.clone(),
            };
            serde_json::json!({
                "kind": "user",
                "sender_id": sender_user.id.0 as i64,
                "avatar_user_id": sender_user.id.0 as i64,
                "sender_name": name,
            })
        }
        MessageOrigin::HiddenUser {
            sender_user_name, ..
        } => {
            serde_json::json!({
                "kind": "hidden_user",
                "sender_name": sender_user_name,
            })
        }
        MessageOrigin::Chat {
            sender_chat,
            author_signature,
            ..
        } => {
            let name = author_signature
                .clone()
                .or_else(|| sender_chat.title().map(str::to_owned))
                .unwrap_or_else(|| "Чат".to_owned());
            serde_json::json!({
                "kind": "chat",
                "sender_id": sender_chat.id.0,
                "sender_name": name,
            })
        }
        MessageOrigin::Channel {
            chat,
            author_signature,
            ..
        } => {
            let name = chat
                .title()
                .map(str::to_owned)
                .or_else(|| author_signature.clone())
                .unwrap_or_else(|| "Канал".to_owned());
            serde_json::json!({
                "kind": "channel",
                "sender_id": chat.id.0,
                "sender_name": name,
            })
        }
    };
    Some(val)
}

fn media_placeholder_label(media_type: &str) -> &'static str {
    match media_type {
        "photo" => "[Фото]",
        "video" => "[Видео]",
        "animation" => "[GIF]",
        "sticker" => "[Стикер]",
        "voice" => "[Голосовое сообщение]",
        "video_note" => "[Кружочек]",
        "audio" => "[Аудио]",
        "document" => "[Файл]",
        "poll" => "[Опрос]",
        "contact" => "[Контакт]",
        "location" => "[Геолокация]",
        "venue" => "[Место]",
        "giveaway" => "[Розыгрыш]",
        "story" => "[История]",
        "service" => "[Событие]",
        _ => "[Сообщение]",
    }
}

#[cfg(test)]
mod preview_tests {
    use super::*;

    #[tokio::test]
    async fn document_previews_only_decode_supported_raster_formats() {
        let raster = image::DynamicImage::new_rgba8(2, 2);
        let mut bytes = std::io::Cursor::new(Vec::new());
        raster
            .write_to(&mut bytes, image::ImageFormat::Png)
            .unwrap();
        assert!(
            decode_quote_attachment(bytes.into_inner(), 768)
                .await
                .is_some()
        );

        let mut bytes = std::io::Cursor::new(Vec::new());
        raster
            .write_to(&mut bytes, image::ImageFormat::Gif)
            .unwrap();
        assert!(
            decode_quote_attachment(bytes.into_inner(), 768)
                .await
                .is_none()
        );
        assert!(!image_document_hint("book.pdf", Some("application/pdf")));
        assert!(!image_document_hint("book.png", Some("application/pdf")));
        assert!(image_document_hint(
            "photo.PNG",
            Some("application/octet-stream")
        ));
    }
}
