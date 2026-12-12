mod commands;
mod ingest;
mod lifecycle;

pub use ingest::{
    handle_edited_message, handle_message, handle_message_reaction, handle_message_reaction_count,
};
pub use lifecycle::{PendingBotMembership, handle_my_chat_member};

use std::sync::Arc;
use std::time::Instant;

use teloxide::prelude::*;
use tracing::instrument::WithSubscriber;
use tracing::{Instrument, Span, field, info_span, warn};

use crate::bot::quote_handler::{
    handle_qpack_callback, handle_qsettings_callback, handle_qtop_callback,
};
use crate::bot::telegram::{chat_type_str, is_forum_chat};
use crate::bot::{AppBot, AppState};
use crate::config::ChatCooldownSettings;
use crate::db::cooldowns as db_cooldowns;
use crate::db::media_pool;
use crate::db::rep::{self, ChatRepTriggers};
use crate::error::AppResult;
use crate::observability::{HandlerKind, UpdateKind, record_span_error};

// Keep tracing filters on the original module target.
const LOG_TARGET: &str = module_path!();

pub async fn handle_callback_query(
    bot: AppBot,
    q: CallbackQuery,
    state: AppState,
) -> ResponseResult<()> {
    state.metrics.record_update(UpdateKind::CallbackQuery);
    let span = update_span("callback_query", q.regular_message().map(|msg| &msg.chat));
    async {
        let data = q.data.as_deref().unwrap_or("");
        let res = if data.starts_with("qpack:") {
            handle_qpack_callback(&bot, &state, &q).await
        } else if data.starts_with("qtop:") {
            handle_qtop_callback(&bot, &state, &q).await
        } else {
            handle_qsettings_callback(&bot, &state, &q).await
        };
        if let Err(err) = res {
            record_span_error(&err);
            state
                .metrics
                .record_handler_error(HandlerKind::CallbackQuery, &err);
            warn!(error = %err, "error handling callback query");
        }
        Ok(())
    }
    .instrument(span)
    .await
}

fn update_span(kind: &'static str, chat: Option<&teloxide::types::Chat>) -> Span {
    info_span!(
        "tg.update",
        otel.kind = "server",
        telegram.update_kind = kind,
        telegram.chat_type = chat.map_or("unknown", chat_type_str),
        telegram.is_forum = chat.is_some_and(is_forum_chat),
        error.kind = field::Empty,
    )
}

fn spawn_heavy_command<F>(
    state: &AppState,
    chat_id: i64,
    msg_id: i32,
    started: &mut Option<Instant>,
    fut: F,
) where
    F: std::future::Future<Output = AppResult<()>> + Send + 'static,
{
    let span = Span::current();
    span.record("slovobot.offloaded", true);
    let started = started
        .take()
        .expect("a command dispatches at most one future");
    let metrics = Arc::clone(&state.metrics);
    state.tasks.spawn(
        async move {
            async move {
                let result = fut.await;
                metrics.record_command_duration_ms(started.elapsed().as_millis() as u64);
                if let Err(err) = result {
                    record_span_error(&err);
                    metrics.record_handler_error(HandlerKind::OffloadedCommand, &err);
                    warn!(error = %err, chat_id, msg_id, "error handling offloaded command");
                }
            }
            .instrument(span)
            .await;
        }
        .with_current_subscriber(),
    );
}

async fn get_cached_rep_triggers(
    state: &AppState,
    chat_id: i64,
) -> AppResult<Arc<ChatRepTriggers>> {
    if let Some(cached) = state.rep_triggers.get(&chat_id) {
        return Ok(cached);
    }
    let loaded = Arc::new(rep::get_chat_triggers(state.db.pool(), chat_id).await?);
    state.rep_triggers.insert(chat_id, Arc::clone(&loaded));
    Ok(loaded)
}

async fn get_cached_rating_enabled(state: &AppState, chat_id: i64) -> AppResult<bool> {
    if let Some(cached) = state.rating_enabled.get(&chat_id) {
        return Ok(cached);
    }
    let enabled = rep::is_rating_enabled(state.db.pool(), chat_id).await?;
    state.rating_enabled.insert(chat_id, enabled);
    Ok(enabled)
}

async fn get_cached_gif_enabled(state: &AppState, chat_id: i64) -> AppResult<bool> {
    if let Some(cached) = state.gif_enabled.get(&chat_id) {
        return Ok(cached);
    }
    let enabled = media_pool::is_gif_enabled(state.db.pool(), chat_id).await?;
    state.gif_enabled.insert(chat_id, enabled);
    Ok(enabled)
}

async fn get_cached_chat_cooldowns(
    state: &AppState,
    chat_id: i64,
) -> AppResult<Arc<ChatCooldownSettings>> {
    if let Some(cached) = state.chat_cooldowns.get(&chat_id) {
        return Ok(cached);
    }
    let loaded = Arc::new(db_cooldowns::get_chat_cooldowns(state.db.pool(), chat_id).await?);
    state.chat_cooldowns.insert(chat_id, Arc::clone(&loaded));
    Ok(loaded)
}

fn user_display_name(u: &teloxide::types::User) -> String {
    match &u.last_name {
        Some(l) if !l.trim().is_empty() => format!("{} {}", u.first_name, l),
        _ => u.first_name.clone(),
    }
}

fn user_mention(u: &teloxide::types::User) -> String {
    match &u.username {
        Some(un) if !un.trim().is_empty() => format!("@{un}"),
        _ => user_display_name(u),
    }
}

fn format_user_label(u: &teloxide::types::User) -> String {
    match &u.username {
        Some(un) if !un.trim().is_empty() => format!("{} [@{un}]", user_display_name(u)),
        _ => user_display_name(u),
    }
}
