use std::sync::atomic::Ordering;
use std::time::Instant;

use chrono::{DateTime, Utc};
use rand::RngExt;
use teloxide::prelude::*;
use teloxide::types::{
    Chat, MessageEntityKind, MessageId, MessageReactionUpdated, ReactionType, ThreadId, User,
};
use tracing::{Instrument, Span, field, info_span, warn};

use crate::bot::commands::parse_command;
use crate::bot::quote_handler::{enqueue_dm_forwarded_quote, extract_forward_json};
use crate::bot::telegram::{
    EventNotice, append_rating_context, chat_type_str, extract_media_info,
    extract_profanity_skip_ranges, extract_quote_entities, extract_special_card, is_forum_chat,
    is_group_chat, send_event_notice,
};
use crate::bot::{AppBot, AppState, ChatMeta, UserMeta};
use crate::db::archive::{self, EditedMessage, NewMessage};
use crate::db::media_pool;
use crate::db::nofuck;
use crate::db::quotes;
use crate::db::rep;
use crate::db::stats::{self as db_stats, CounterIncrement};
use crate::db::toxic;
use crate::error::AppResult;
use crate::features::profanity::contains_profanity;
use crate::features::reputation::{format_rep_outcome, match_rep_emoji, match_rep_trigger};
use crate::features::text::{count_emojis, escape_html, format_ru_duration, tokenize_words};
use crate::features::toxic::{format_passive_outcome, is_toxic_reply_trigger};
use crate::observability::{HandlerKind, UpdateKind, record_span_error};
use crate::render::QuoteEntity;

use super::commands::{dispatch_command, handle_toxic_nomination};
use super::lifecycle::{handle_chat_migration, retry_bot_membership_with_lock};
use super::{
    format_user_label, get_cached_rating_enabled, get_cached_rep_triggers, update_span,
    user_display_name, user_mention,
};

pub async fn handle_message(bot: AppBot, msg: Message, state: AppState) -> ResponseResult<()> {
    state.metrics.record_update(UpdateKind::Message);
    let span = update_span("message", Some(&msg.chat));
    async {
        if let Err(err) = process_message(&bot, &msg, &state).await {
            record_span_error(&err);
            state
                .metrics
                .record_handler_error(HandlerKind::Message, &err);
            warn!(
                target: super::LOG_TARGET,
                error = %err,
                chat_id = msg.chat.id.0,
                msg_id = msg.id.0,
                "error handling incoming message"
            );
        }
        Ok(())
    }
    .instrument(span)
    .await
}

pub async fn handle_edited_message(
    bot: AppBot,
    msg: Message,
    state: AppState,
) -> ResponseResult<()> {
    state.metrics.record_update(UpdateKind::EditedMessage);
    let span = update_span("edited_message", Some(&msg.chat));
    async {
        if let Err(err) = process_edited_message(&bot, &msg, &state).await {
            record_span_error(&err);
            state
                .metrics
                .record_handler_error(HandlerKind::EditedMessage, &err);
            warn!(
                target: super::LOG_TARGET,
                error = %err,
                chat_id = msg.chat.id.0,
                msg_id = msg.id.0,
                "error handling message edit"
            );
        }
        Ok(())
    }
    .instrument(span)
    .await
}

async fn process_message(bot: &AppBot, msg: &Message, state: &AppState) -> AppResult<()> {
    // 0. Handle Telegram group -> supergroup chat_id migration BEFORE ingesting the message!
    if let Some(new_chat_id) = msg.migrate_to_chat_id() {
        handle_chat_migration(state, msg.chat.id.0, new_chat_id.0).await?;
        return Ok(());
    }
    if let Some(old_chat_id) = msg.migrate_from_chat_id() {
        handle_chat_migration(state, old_chat_id.0, msg.chat.id.0).await?;
    }

    let chat_id = msg.chat.id;
    let thread_id = msg.thread_id;
    let is_group = is_group_chat(&msg.chat);
    let text_opt = msg.text().or_else(|| msg.caption());
    let entities = extract_quote_entities(msg);

    // 1. Always ingest message metadata & analytics idempotently in 1 DB round-trip
    ingest_message(msg, text_opt, &entities, None, state).await?;

    if let Some(text) = text_opt {
        check_nofuck_violation(bot, msg, text, &entities, state).await?;
    }

    // 3. DM forwarded messages -> debounced multi-bubble quote sticker!
    if !is_group && msg.forward_origin().is_some() {
        return enqueue_dm_forwarded_quote(bot.clone(), state.clone(), msg).await;
    }

    // 4. Unified command dispatch (ASCII + Cyrillic /анек /иа)
    if let Some(text) = text_opt
        && let Some(cmd) = parse_command(text, &state.bot_username)
    {
        return dispatch_command(bot, state, msg, cmd.kind, &cmd.args).await;
    }

    // 5. Group non-command reply triggers: media rating (+/-), toxic nomination, reputation, passive toxic RNG
    if is_group
        && let (Some(actor), Some(replied)) = (msg.from.as_ref(), msg.reply_to_message())
        && !actor.is_bot
    {
        // Ignore Telegram Forum's implicit topic-root pointer
        if msg.is_topic_message && Some(replied.id.0) == msg.thread_id.map(|t| t.0.0) {
            return Ok(());
        }

        if let Some(text) = text_opt {
            // 5a. Rating a bot-sent GIF or sticker with "+" / "-"
            if replied.from.as_ref().map(|u| u.id.0 as i64) == Some(state.bot_user_id) {
                let t = text.trim();
                let vote = match t {
                    "+" | "👍" => Some(1i16),
                    "-" | "👎" => Some(-1i16),
                    _ => None,
                };
                if let Some(v) = vote
                    && let Some(outcome) = media_pool::vote_on_sent_media(
                        state.db.pool(),
                        chat_id.0,
                        replied.id.0,
                        actor.id.0 as i64,
                        v,
                        state.cfg.storage.gif_approval_score,
                    )
                    .await?
                {
                    let status_ru = media_rating_status(&outcome.pool_kind, &outcome.new_status);
                    let kind = if outcome.pool_kind == "gif" {
                        EventNotice::GifVote
                    } else {
                        EventNotice::StickerVote
                    };
                    let _ = send_event_notice(
                        bot,
                        state,
                        chat_id,
                        thread_id,
                        msg.id,
                        kind,
                        &format!("{status_ru} (рейтинг: {})", outcome.score),
                    )
                    .await
                    .inspect_err(|err| state.metrics.record_app_error(err));
                    return Ok(());
                }
            }

            // 5b. Toxic plain-text trigger: reply "Токсик" / "Токсик."
            if is_toxic_reply_trigger(text) {
                if let Some(target) = replied.from.as_ref() {
                    if target.is_bot {
                        return Ok(());
                    }
                    return handle_toxic_nomination(bot, state, msg, actor, target).await;
                }
                return Ok(());
            }

            // 5c. Reputation reply triggers (+ / -, -10..10, custom words & emojis)
            if let Some(target) = replied.from.as_ref()
                && !target.is_bot
                && target.id != actor.id
            {
                let triggers = get_cached_rep_triggers(state, chat_id.0).await?;
                if let Some((delta, matched_trigger)) =
                    match_rep_trigger(text, &triggers, state.cfg.reputation.max_delta)
                {
                    let outcome = rep::apply_reputation_change(
                        state.db.pool(),
                        chat_id.0,
                        actor.id.0 as i64,
                        target.id.0 as i64,
                        msg.id.0,
                        delta,
                        &matched_trigger,
                        &state.cfg.reputation,
                        Utc::now(),
                    )
                    .await?;
                    report_rating(
                        bot,
                        state,
                        RatingContext {
                            chat: &msg.chat,
                            thread_id,
                            reply_to: msg.id,
                            rated_id: replied.id,
                            rated_text: replied.text().or_else(|| replied.caption()),
                        },
                        actor,
                        target,
                        outcome,
                    )
                    .await?;
                }
            }
        }
    }

    Ok(())
}

pub async fn handle_message_reaction(
    bot: AppBot,
    reaction: MessageReactionUpdated,
    state: AppState,
) -> ResponseResult<()> {
    state.metrics.record_update(UpdateKind::MessageReaction);
    async {
        if let Err(err) = process_message_reaction(&bot, &reaction, &state).await {
            record_span_error(&err);
            state
                .metrics
                .record_handler_error(HandlerKind::MessageReaction, &err);
            warn!(
                chat_id = reaction.chat.id.0,
                msg_id = reaction.message_id.0,
                error_kind = err.kind_str(),
                "error handling message reaction"
            );
        }
        Ok(())
    }
    .instrument(update_span("message_reaction", Some(&reaction.chat)))
    .await
}

pub async fn handle_message_reaction_count(
    reaction: teloxide::types::MessageReactionCountUpdated,
    state: AppState,
) -> ResponseResult<()> {
    state
        .gif_cleanup
        .keep(reaction.chat.id, reaction.message_id);
    Ok(())
}

async fn process_message_reaction(
    bot: &AppBot,
    reaction: &MessageReactionUpdated,
    state: &AppState,
) -> AppResult<()> {
    if !reaction.new_reaction.is_empty() || !reaction.old_reaction.is_empty() {
        state
            .gif_cleanup
            .keep(reaction.chat.id, reaction.message_id);
    }
    let Some(actor) = reaction.user().filter(|actor| !actor.is_bot) else {
        return Ok(());
    };
    if !is_group_chat(&reaction.chat) {
        return Ok(());
    }
    let added = reaction
        .new_reaction
        .iter()
        .filter_map(|kind| match kind {
            ReactionType::Emoji { emoji } if !reaction.old_reaction.contains(kind) => {
                Some(emoji.as_str())
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    if added.is_empty() {
        return Ok(());
    }
    let chat_id = reaction.chat.id;
    let triggers = get_cached_rep_triggers(state, chat_id.0).await?;
    let Some((delta, trigger)) = added
        .into_iter()
        .find_map(|emoji| match_rep_emoji(emoji, &triggers))
    else {
        return Ok(());
    };
    let pool = state.db.pool();
    let Some(rated) = sqlx::query_as::<_, ReactionTarget>(
        "SELECT u.user_id, u.first_name, u.last_name, u.username, m.message_thread_id, m.text
         FROM messages m JOIN users u ON u.user_id = m.user_id
         WHERE m.chat_id = $1 AND m.message_id = $2 AND m.sender_chat_id IS NULL
         AND NOT m.migrated_history AND NOT u.is_bot AND u.user_id <> $3",
    )
    .bind(chat_id.0)
    .bind(reaction.message_id.0)
    .bind(actor.id.0 as i64)
    .fetch_optional(pool)
    .await?
    else {
        return Ok(());
    };
    let target = User {
        id: UserId(rated.user_id as u64),
        first_name: rated.first_name,
        last_name: rated.last_name,
        username: rated.username,
        is_bot: false,
        language_code: None,
        is_premium: false,
        added_to_attachment_menu: false,
    };
    archive::upsert_user(
        pool,
        actor.id.0 as i64,
        actor.username.as_deref(),
        &actor.first_name,
        actor.last_name.as_deref(),
        false,
    )
    .await?;
    let outcome = rep::apply_reaction_reputation_change(
        pool,
        chat_id.0,
        actor.id.0 as i64,
        rated.user_id,
        reaction.message_id.0,
        delta,
        trigger,
        &state.cfg.reputation,
        Utc::now(),
    )
    .await?;
    if let Some(outcome) = outcome {
        report_rating(
            bot,
            state,
            RatingContext {
                chat: &reaction.chat,
                thread_id: rated.message_thread_id.map(|id| ThreadId(MessageId(id))),
                reply_to: reaction.message_id,
                rated_id: reaction.message_id,
                rated_text: rated.text.as_deref(),
            },
            actor,
            &target,
            outcome,
        )
        .await?;
    }
    Ok(())
}

#[derive(sqlx::FromRow)]
struct ReactionTarget {
    user_id: i64,
    first_name: String,
    last_name: Option<String>,
    username: Option<String>,
    message_thread_id: Option<i32>,
    text: Option<String>,
}

struct RatingContext<'a> {
    chat: &'a Chat,
    thread_id: Option<ThreadId>,
    // Rejections and passive toxic events still reply to the triggering message.
    reply_to: MessageId,
    rated_id: MessageId,
    rated_text: Option<&'a str>,
}

async fn report_rating(
    bot: &AppBot,
    state: &AppState,
    context: RatingContext<'_>,
    actor: &User,
    target: &User,
    outcome: rep::RepChangeOutcome,
) -> AppResult<()> {
    state
        .metrics
        .rep_changes_total
        .fetch_add(1, Ordering::Relaxed);
    let chat_id = context.chat.id;
    let thread_id = context.thread_id;
    let target_id = target.id.0 as i64;
    if get_cached_rating_enabled(state, chat_id.0).await? {
        let muted = rep::is_rating_muted(state.db.pool(), chat_id.0, target_id).await?;
        let target_label = if muted {
            user_display_name(target)
        } else {
            format_user_label(target)
        };
        // Telegram also detects @mentions inside a user's display name.
        let giver = user_display_name(actor).replace('@', "＠");
        if let Some(mut text) = format_rep_outcome(&giver, &target_label, &outcome) {
            let (kind, reply_to) = if matches!(outcome, rep::RepChangeOutcome::Applied { .. }) {
                append_rating_context(
                    &mut text,
                    context.chat,
                    context.rated_id,
                    context.rated_text,
                );
                (EventNotice::Reputation, None)
            } else {
                (EventNotice::ReputationRejected, Some(context.reply_to))
            };
            let _ = send_event_notice(bot, state, chat_id, thread_id, reply_to, kind, &text)
                .await
                .inspect_err(|err| state.metrics.record_app_error(err));
        }
    }
    if !matches!(outcome, rep::RepChangeOutcome::Applied { delta, .. } if delta < 0) {
        return Ok(());
    }

    let actor_id = actor.id.0 as i64;
    if let Some(cached_holder) = state.toxic_holders.get(&chat_id.0)
        && cached_holder != Some(target_id)
    {
        return Ok(());
    }

    let (roll_knockoff, roll_contagion) = {
        let mut rng = rand::rng();
        (
            rng.random_range(0u16..10_000),
            rng.random_range(0u16..10_000),
        )
    };

    // Roll RNG before hitting PostgreSQL on cache miss (skips ~89% of replies outright)
    let could_knockoff = roll_knockoff < state.cfg.toxic.knockoff_bps;
    let could_contagion = roll_contagion < state.cfg.toxic.contagion_bps;
    if !could_knockoff && !could_contagion {
        return Ok(());
    }

    let passive = toxic::try_passive_toxic_interaction(
        state.db.pool(),
        chat_id.0,
        actor_id,
        target_id,
        roll_knockoff,
        roll_contagion,
        &state.cfg.toxic,
        Utc::now(),
    )
    .await?;

    match &passive {
        toxic::PassiveToxicOutcome::KnockedOff { .. } => {
            state.toxic_holders.insert(chat_id.0, None);
        }
        toxic::PassiveToxicOutcome::Contagion { new_toxic_id, .. } => {
            state.toxic_holders.insert(chat_id.0, Some(*new_toxic_id));
        }
        toxic::PassiveToxicOutcome::None => {}
    }

    if let Some(text) = format_passive_outcome(
        &user_mention(actor),
        &user_mention(target),
        &passive,
        &state.cfg.toxic,
    ) {
        state
            .metrics
            .toxic_events_total
            .fetch_add(1, Ordering::Relaxed);
        let _ = send_event_notice(
            bot,
            state,
            chat_id,
            thread_id,
            context.reply_to,
            EventNotice::Toxic,
            &text,
        )
        .await
        .inspect_err(|err| state.metrics.record_app_error(err));
    }
    Ok(())
}

fn media_rating_status(pool_kind: &str, status: &str) -> &'static str {
    match (pool_kind == "gif", status) {
        (true, "approved") => "Гифка одобрена ✅",
        (true, "banned") => "Гифка скрыта из пула 🚫",
        (true, _) => "Гифка оценена",
        (false, "approved") => "Стикер одобрен ✅",
        (false, "banned") => "Стикер скрыт из пула 🚫",
        (false, _) => "Стикер оценен",
    }
}

async fn check_nofuck_violation(
    bot: &AppBot,
    msg: &Message,
    text: &str,
    entities: &[QuoteEntity],
    state: &AppState,
) -> AppResult<()> {
    let chat_id = msg.chat.id;
    let thread_id = msg.thread_id;
    let Some(user) = msg.from.as_ref().filter(|user| !user.is_bot) else {
        return Ok(());
    };
    let uid = user.id.0 as i64;
    if !is_group_chat(&msg.chat) {
        return Ok(());
    }
    if !state.active_nofuck.contains(&(chat_id.0, uid))
        || msg.forward_origin().is_some()
        || is_slash_command(msg, text)
        || !contains_profanity(text, &extract_profanity_skip_ranges(text, entities))
    {
        return Ok(());
    }

    let violation = nofuck::record_violation(
        state.db.pool(),
        chat_id.0,
        uid,
        msg.date,
        msg.edit_date().copied(),
        Utc::now(),
    )
    .await?;
    if let Some(violation) = violation {
        state.active_nofuck.remove(&(chat_id.0, uid));
        state
            .metrics
            .nofuck_violations_total
            .fetch_add(1, Ordering::Relaxed);
        let label = format_user_label(user);
        let dur = format_ru_duration(violation.streak_secs);
        let record_note = if violation.is_new_record && violation.streak_secs >= 60 {
            "\nНовый личный рекорд! 🏆"
        } else {
            ""
        };
        let alert = format!(
            "{} нарушил условия вызова «Без мата» ⚡️\n\
                 Результат: {} без нецензурной лексики.{record_note}\n\n\
                 Рейтинги /nofuck_challenge обновлены ✨",
            escape_html(&label),
            dur,
        );
        let _ = send_event_notice(
            bot,
            state,
            chat_id,
            thread_id,
            msg.id,
            EventNotice::NoFuck,
            &alert,
        )
        .await
        .inspect_err(|err| state.metrics.record_app_error(err));
    }
    Ok(())
}

fn is_slash_command(msg: &Message, text: &str) -> bool {
    let trimmed = text.trim_start();
    if !trimmed.starts_with('/') {
        return false;
    }
    let offset = text[..text.len() - trimmed.len()].encode_utf16().count();
    parse_command(text, "").is_some()
        || msg
            .entities()
            .or_else(|| msg.caption_entities())
            .is_some_and(|entities| {
                entities.iter().any(|entity| {
                    entity.offset == offset && matches!(entity.kind, MessageEntityKind::BotCommand)
                })
            })
}

async fn process_edited_message(bot: &AppBot, msg: &Message, state: &AppState) -> AppResult<()> {
    let text_opt = msg.text().or_else(|| msg.caption());
    let entities = extract_quote_entities(msg);
    let edited_at = msg.edit_date().copied().unwrap_or_else(Utc::now);

    ingest_message(msg, text_opt, &entities, Some(edited_at), state).await?;
    if let Some(text) = text_opt {
        check_nofuck_violation(bot, msg, text, &entities, state).await?;
    }
    Ok(())
}

async fn ingest_message(
    msg: &Message,
    text: Option<&str>,
    entities: &[QuoteEntity],
    edited_at: Option<DateTime<Utc>>,
    state: &AppState,
) -> AppResult<()> {
    if let Some(replied) = msg.reply_to_message() {
        state.gif_cleanup.keep(msg.chat.id, replied.id);
    }
    let started = Instant::now();
    let span = info_span!(
        "db.ingest",
        otel.kind = "client",
        db.system = "postgresql",
        db.operation = if edited_at.is_some() {
            "update"
        } else {
            "insert"
        },
        telegram.media_type = field::Empty,
        error.kind = field::Empty,
    );
    async {
        let result = persist_message(msg, text, entities, edited_at, state).await;
        state
            .metrics
            .record_db_ingest_duration_ms(started.elapsed().as_millis() as u64);
        if let Err(err) = &result {
            record_span_error(err);
        }
        result
    }
    .instrument(span)
    .await
}

async fn persist_message(
    msg: &Message,
    text: Option<&str>,
    entities: &[QuoteEntity],
    edited_at: Option<DateTime<Utc>>,
    state: &AppState,
) -> AppResult<()> {
    let (media_type, file_id, file_unique_id) = extract_media_info(msg);
    Span::current().record("telegram.media_type", media_type);
    let pool = state.db.pool();
    let chat_id = msg.chat.id.0;
    if state.pending_bot_memberships.contains_key(&chat_id) {
        retry_bot_membership_with_lock(state, chat_id, None).await?;
    }

    // Dirty-checked chat metadata upsert (skips steady-state redundant writes)
    let chat_meta = ChatMeta {
        chat_type: chat_type_str(&msg.chat),
        title: msg.chat.title().map(str::to_owned),
        username: msg.chat.username().map(str::to_owned),
        is_forum: is_forum_chat(&msg.chat),
    };
    let heal_inactive_bot_status = !msg
        .left_chat_member()
        .is_some_and(|user| user.id.0 as i64 == state.bot_user_id)
        && msg.migrate_to_chat_id().is_none();
    let chat_dirty = state
        .known_chats
        .get(&chat_id)
        .is_none_or(|prev| prev != chat_meta);
    if chat_dirty {
        let active_participants = archive::upsert_chat(
            pool,
            chat_id,
            chat_meta.chat_type,
            chat_meta.title.as_deref(),
            chat_meta.username.as_deref(),
            chat_meta.is_forum,
            heal_inactive_bot_status,
        )
        .await?;
        for user_id in active_participants {
            state.active_nofuck.insert((chat_id, user_id));
        }
    }
    if !heal_inactive_bot_status {
        state.known_chats.invalidate(&chat_id);
    } else if chat_dirty {
        state.known_chats.insert(chat_id, chat_meta);
    }

    let mut sender_name_cache = None;
    if let Some(user) = msg.from.as_ref() {
        let uid = user.id.0 as i64;
        let user_meta = UserMeta {
            username: user.username.clone(),
            first_name: user.first_name.clone(),
            last_name: user.last_name.clone(),
            is_bot: user.is_bot,
        };
        let user_dirty = state
            .known_users
            .get(&uid)
            .is_none_or(|prev| prev != user_meta);
        if user_dirty {
            archive::upsert_user(
                pool,
                uid,
                user_meta.username.as_deref(),
                &user_meta.first_name,
                user_meta.last_name.as_deref(),
                user_meta.is_bot,
            )
            .await?;
            state.known_users.insert(uid, user_meta);
        }
        sender_name_cache = Some(user_display_name(user));
    } else if let Some(sc) = msg.sender_chat.as_ref() {
        sender_name_cache = sc.title().map(str::to_owned);
    }

    let entities_json = if entities.is_empty() {
        None
    } else {
        serde_json::to_value(entities).ok()
    };
    let forward_origin = extract_forward_json(msg);
    let special_payload = extract_special_card(msg).and_then(|c| serde_json::to_value(c).ok());
    let media_group_id = msg.media_group_id().map(|g| g.0.as_str());

    let new_msg = NewMessage {
        chat_id,
        message_id: msg.id.0,
        message_thread_id: msg.thread_id.map(|t| t.0.0),
        user_id: msg.from.as_ref().map(|u| u.id.0 as i64),
        sender_chat_id: msg.sender_chat.as_ref().map(|c| c.id.0),
        sender_name_cache: sender_name_cache.as_deref(),
        reply_to_message_id: msg.reply_to_message().map(|r| r.id.0),
        forward_origin,
        text,
        entities: entities_json,
        media_type,
        file_id: file_id.as_deref(),
        file_unique_id: file_unique_id.as_deref(),
        media_group_id,
        special_payload,
        is_topic_message: msg.is_topic_message,
        created_at: msg.date,
    };

    if let Some(edited_at) = edited_at {
        let edit = EditedMessage {
            message: new_msg,
            edited_at,
        };
        return archive::apply_message_edit(pool, &edit).await;
    }

    // Capture Forum topic names whenever topics are created or renamed
    if let Some(ftc) = msg.forum_topic_created() {
        let tid = msg.thread_id.map(|t| t.0.0).unwrap_or(msg.id.0);
        let _ = archive::upsert_forum_topic(pool, chat_id, tid, &ftc.name).await;
    } else if let Some(fte) = msg.forum_topic_edited()
        && let Some(name) = fte.name.as_deref()
        && let Some(tid) = msg.thread_id.map(|t| t.0.0)
    {
        let _ = archive::upsert_forum_topic(pool, chat_id, tid, name).await;
    }

    // Prepare analytics for non-bot users and commit atomically with message insert (1 round-trip, idempotent)
    let user_id_for_stats = msg
        .from
        .as_ref()
        .filter(|u| !u.is_bot)
        .map(|u| u.id.0 as i64);

    let (tokens, inc) = if user_id_for_stats.is_some() {
        let (tokens, word_count, char_count, emoji_count, is_command) = match text {
            Some(t) => {
                let is_cmd = t.trim_start().starts_with('/');
                let (toks, wc) = if is_cmd {
                    (std::collections::BTreeMap::new(), 0)
                } else {
                    tokenize_words(t, state.cfg.analytics.min_word_len)
                };
                (toks, wc, t.chars().count() as i64, count_emojis(t), is_cmd)
            }
            None => (std::collections::BTreeMap::new(), 0, 0, 0, false),
        };
        let inc = CounterIncrement {
            word_count,
            char_count,
            emoji_count,
            is_command,
            media_type: media_type.to_owned(),
            is_reply: msg.reply_to_message().is_some(),
            is_forward: msg.forward_origin().is_some(),
        };
        (tokens, inc)
    } else {
        (
            std::collections::BTreeMap::new(),
            CounterIncrement::default(),
        )
    };

    let inserted =
        db_stats::ingest_message_and_analytics(pool, &new_msg, user_id_for_stats, &inc, &tokens)
            .await?;

    if inserted {
        state
            .metrics
            .messages_archived_total
            .fetch_add(1, Ordering::Relaxed);

        // Index GIFs & stickers from groups into the per-chat/shared media pool (only on first insert)
        if let Some(uid) = user_id_for_stats
            && is_group_chat(&msg.chat)
        {
            if let Some(anim) = msg.animation() {
                let _ = media_pool::index_media(
                    pool,
                    "gif",
                    &anim.file.unique_id.0,
                    &anim.file.id.0,
                    chat_id,
                    Some(uid),
                )
                .await;
            } else if let Some(st) = msg.sticker() {
                let _ = media_pool::index_media(
                    pool,
                    "sticker",
                    &st.file.unique_id.0,
                    &st.file.id.0,
                    chat_id,
                    Some(uid),
                )
                .await;
                let _ = quotes::record_sticker_usage(
                    pool,
                    chat_id,
                    &st.file.unique_id.0,
                    &st.file.id.0,
                    st.set_name.as_deref(),
                    st.emoji.as_deref(),
                    st.is_animated(),
                    st.is_video(),
                )
                .await;
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::media_rating_status;

    #[test]
    fn media_rating_uses_the_gender_of_the_media() {
        for (pool_kind, status, expected) in [
            ("gif", "approved", "Гифка одобрена ✅"),
            ("gif", "banned", "Гифка скрыта из пула 🚫"),
            ("gif", "pending", "Гифка оценена"),
            ("sticker", "approved", "Стикер одобрен ✅"),
            ("sticker", "banned", "Стикер скрыт из пула 🚫"),
            ("sticker", "pending", "Стикер оценен"),
        ] {
            assert_eq!(media_rating_status(pool_kind, status), expected);
        }
    }
}
