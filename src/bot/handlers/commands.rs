use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use chrono::Utc;
use rand::RngExt;
use teloxide::payloads::{SendAnimationSetters, SendStickerSetters};
use teloxide::prelude::*;
use teloxide::types::{ChatAction, InputFile, ReplyParameters};
use tracing::{Instrument, debug, field, info_span, warn};

use crate::bot::commands::{BotCommand, parse_batch_count};
use crate::bot::cooldowns::{
    CooldownCommandAction, CooldownNoticeAction, CooldownTargetUser, format_chat_cooldown_notice,
    format_cooldown_settings, format_dm_cooldown_notice, min_self_cooldown_secs,
    parse_cooldown_args,
};
use crate::bot::quote_handler::{
    handle_qsettings_command, handle_quote_command, handle_quote_delete, handle_quote_pack_command,
    handle_quote_position, handle_quote_save, handle_sticker_top_command,
};
use crate::bot::telegram::{
    EventNotice, is_group_chat, is_message_from_chat_admin, is_thread_not_found, send_chat_action,
    send_event_notice, send_html, send_html_with_collapse_title,
};
use crate::bot::{AppBot, AppState, releases};
use crate::config::{ChatCooldownSettings, CommandCooldownOverride};
use crate::db::archive;
use crate::db::cooldowns as db_cooldowns;
use crate::db::media_pool;
use crate::db::nofuck::{self, ChallengeStartOutcome};
use crate::db::rep;
use crate::db::stats as db_stats;
use crate::db::toxic;
use crate::error::AppResult;
use crate::features::jokes::{self, AiJokeOutcome, AnekRequest};
use crate::features::reputation::{
    RatingCommandsAction, format_leaderboard, format_triggers_message, parse_rating_commands_args,
};
use crate::features::stats::{
    format_chat_stat, format_top_words, format_user_chat_me, format_user_dm_me,
};
use crate::features::text::{escape_html, format_ru_duration, format_ru_duration_accusative};
use crate::features::toxic::format_nomination_outcome;
use crate::observability::record_span_error;

use super::{
    get_cached_chat_cooldowns, get_cached_gif_enabled, get_cached_rep_triggers,
    spawn_heavy_command, user_display_name, user_mention,
};

const AI_UPSTREAM_ERROR_REPLIES: &[&str] = &[
    "ИИ решил устроить глобальный шатдаун, лишь бы не придумывать этот анекдот.",
    "Нейросеть увидела запрос и выдернула вилку из розетки. Попробуйте позже.",
    "ИИ притворился, что его нет дома. Постучите еще раз попозже.",
    "Нейросеть ушла на перекур вместо того, чтобы шутить. Попробуйте чуть позже.",
    "Нейросеть предпочла упасть, но не рассказывать этот анекдот. Попробуйте еще раз.",
];

pub(super) async fn dispatch_command(
    bot: &AppBot,
    state: &AppState,
    msg: &Message,
    cmd: BotCommand,
    args: &str,
) -> AppResult<()> {
    let mut started = Some(Instant::now());
    state.metrics.record_command(&cmd);
    let span = info_span!(
        "tg.command",
        otel.kind = "internal",
        slovobot.command = cmd.metric_name(),
        slovobot.offloaded = false,
        error.kind = field::Empty,
    );
    async {
        let result = Box::pin(run_command(bot, state, msg, cmd, args, &mut started)).await;
        // The offloaded future owns the start time once it has been dispatched.
        if let Some(started) = started {
            state
                .metrics
                .record_command_duration_ms(started.elapsed().as_millis() as u64);
        }
        if let Err(err) = &result {
            record_span_error(err);
        }
        result
    }
    .instrument(span)
    .await
}

async fn run_command(
    bot: &AppBot,
    state: &AppState,
    msg: &Message,
    cmd: BotCommand,
    args: &str,
    started: &mut Option<Instant>,
) -> AppResult<()> {
    let chat_id = msg.chat.id;
    let thread_id = msg.thread_id;
    let is_group = is_group_chat(&msg.chat);

    let skip_cooldown = (!is_group && cmd.is_silently_ignored_in_dm())
        || (cmd == BotCommand::Cooldown && !args.trim().is_empty());
    if !skip_cooldown {
        let chat_settings = if is_group {
            Some(get_cached_chat_cooldowns(state, chat_id.0).await?)
        } else {
            None
        };
        let user_id = msg
            .from
            .as_ref()
            .map(|u| u.id.0 as i64)
            .unwrap_or(chat_id.0);
        if let Err(rejection) = state.command_cooldowns.check_and_record(
            &state.cfg.cooldowns,
            chat_settings.as_deref(),
            chat_id.0,
            user_id,
            cmd,
        ) {
            Box::pin(handle_cooldown_rejection(
                bot, state, msg, cmd, is_group, user_id, rejection,
            ))
            .await?;
            return Ok(());
        }
    }

    match cmd {
        BotCommand::Start => {
            if is_group {
                send_html(
                    bot,
                    &state.metrics,
                    chat_id,
                    thread_id,
                    Some(msg.id),
                    "Готов к работе. Статистика, репутация, токсик, цитаты <code>/q</code> и анекдоты уже работают.\nСписок команд: /commands",
                )
                .await?;
            } else if args.eq_ignore_ascii_case("me") {
                return handle_me_command(bot, state, msg).await;
            } else {
                send_html(
                    bot,
                    &state.metrics,
                    chat_id,
                    None,
                    Some(msg.id),
                    &state.cfg.messages.private_help,
                )
                .await?;
            }
        }
        BotCommand::Help | BotCommand::Commands => {
            let text = if is_group {
                &state.cfg.messages.group_help
            } else {
                &state.cfg.messages.private_help
            };
            send_html(bot, &state.metrics, chat_id, thread_id, Some(msg.id), text).await?;
        }
        BotCommand::Service => {
            send_html(
                bot,
                &state.metrics,
                chat_id,
                thread_id,
                Some(msg.id),
                if is_group {
                    &state.cfg.messages.group_service
                } else {
                    &state.cfg.messages.private_service
                },
            )
            .await?;
        }
        BotCommand::ChangelogPost | BotCommand::ChangelogStatus => {
            let text = if !is_group {
                state.cfg.messages.release_group_only.as_str()
            } else if cmd == BotCommand::ChangelogStatus {
                match releases::subscription_enabled(state.db.pool(), chat_id).await? {
                    true => state.cfg.messages.release_enabled.as_str(),
                    false => state.cfg.messages.release_disabled.as_str(),
                }
            } else if !is_message_from_chat_admin(bot, &state.metrics, msg).await {
                state.cfg.messages.release_admin_only.as_str()
            } else if !args.is_empty() {
                state.cfg.messages.release_usage.as_str()
            } else {
                match releases::toggle_subscription(state.db.pool(), chat_id, msg.id).await? {
                    Some(true) => state.cfg.messages.release_subscribed.as_str(),
                    Some(false) => state.cfg.messages.release_disabled.as_str(),
                    None => return Ok(()),
                }
            };
            send_html(bot, &state.metrics, chat_id, thread_id, Some(msg.id), text).await?;
        }
        BotCommand::Changelog => {
            send_html_with_collapse_title(
                bot,
                &state.metrics,
                chat_id,
                thread_id,
                Some(msg.id),
                &releases::changelog_reply(),
                Some("Последние релизы"),
            )
            .await?;
        }
        BotCommand::Stat => {
            if !is_group {
                send_html(
                    bot,
                    &state.metrics,
                    chat_id,
                    None,
                    Some(msg.id),
                    "Команда /stat работает только в группах. В ЛС используйте /me и /top.",
                )
                .await?;
                return Ok(());
            }
            let bot_c = bot.clone();
            let state_c = state.clone();
            let msg_id = msg.id;
            spawn_heavy_command(state, chat_id.0, msg_id.0, started, async move {
                let rank = match state_c.chat_ranks.get(&chat_id.0) {
                    Some(r) => r,
                    None => {
                        let r =
                            db_stats::get_chat_activity_rank(state_c.db.pool(), chat_id.0).await?;
                        state_c.chat_ranks.insert(chat_id.0, r);
                        r
                    }
                };
                let summary =
                    db_stats::get_chat_stats_with_rank(state_c.db.pool(), chat_id.0, Some(rank))
                        .await?;
                send_html_with_collapse_title(
                    &bot_c,
                    &state_c.metrics,
                    chat_id,
                    thread_id,
                    Some(msg_id),
                    &format_chat_stat(&summary),
                    None,
                )
                .await?;
                Ok(())
            });
        }
        BotCommand::Me => {
            handle_me_command(bot, state, msg).await?;
        }
        BotCommand::Top => {
            if is_group {
                let words = db_stats::get_chat_top_words(state.db.pool(), chat_id.0, 100).await?;
                let title = format!("Топ-100 слов чата {}", msg.chat.title().unwrap_or(""));
                send_html_with_collapse_title(
                    bot,
                    &state.metrics,
                    chat_id,
                    thread_id,
                    Some(msg.id),
                    &format_top_words(&title, &words),
                    None,
                )
                .await?;
            } else if let Some(user) = msg.from.as_ref() {
                let words =
                    db_stats::get_user_top_words(state.db.pool(), user.id.0 as i64, 100).await?;
                send_html_with_collapse_title(
                    bot,
                    &state.metrics,
                    chat_id,
                    None,
                    Some(msg.id),
                    &format_top_words("Топ-100 ваших самых частых слов", &words),
                    None,
                )
                .await?;
            }
        }
        BotCommand::Toxic => {
            if !is_group {
                send_html(
                    bot,
                    &state.metrics,
                    chat_id,
                    None,
                    Some(msg.id),
                    "Команда /toxic работает только в группах.",
                )
                .await?;
                return Ok(());
            }
            // If used as a reply, treat `/toxic` reply as nomination just like "Токсик."
            if let (Some(actor), Some(replied)) = (msg.from.as_ref(), msg.reply_to_message())
                && !(msg.is_topic_message && Some(replied.id.0) == msg.thread_id.map(|t| t.0.0))
                && let Some(target) = replied.from.as_ref()
                && !target.is_bot
            {
                return handle_toxic_nomination(bot, state, msg, actor, target).await;
            }
            let curr = toxic::get_toxic_state(state.db.pool(), chat_id.0).await?;
            let holder = curr.and_then(|s| s.current_user_id);
            state.toxic_holders.insert(chat_id.0, holder);
            let reply = match holder {
                Some(uid) => {
                    let mention = match archive::get_user(state.db.pool(), uid).await? {
                        Some(u) => u.mention_label(),
                        None => format!("id:{uid}"),
                    };
                    format!("Токсик чата: {} 🙊", escape_html(&mention))
                }
                None => {
                    "Сейчас в чате нет токсика 😇\nОтветьте на сообщение словом «Токсик», чтобы назначить первого."
                        .to_owned()
                }
            };
            send_html(
                bot,
                &state.metrics,
                chat_id,
                thread_id,
                Some(msg.id),
                &reply,
            )
            .await?;
        }
        BotCommand::NofuckChallenge => {
            if !is_group {
                send_html(
                    bot,
                    &state.metrics,
                    chat_id,
                    None,
                    Some(msg.id),
                    "Вызов «Без мата» работает только в группах (уведомления приходят в чат, без спама в ЛС).",
                )
                .await?;
                return Ok(());
            }
            let Some(user) = msg.from.as_ref() else {
                return Ok(());
            };
            let uid = user.id.0 as i64;
            let now = Utc::now();
            let outcome = nofuck::start_or_status(state.db.pool(), chat_id.0, uid, now).await?;
            state.active_nofuck.insert((chat_id.0, uid));
            let board = nofuck::get_leaderboard(state.db.pool(), chat_id.0, 15).await?;

            let mut text = match outcome {
                ChallengeStartOutcome::Started { best_secs, .. } => {
                    if best_secs > 0 {
                        format!(
                            "Вы начали новую серию в вызове «Без мата» 👮‍♂️\n\
                             Ваш лучший результат: {}.\n\
                             Удачи 😉",
                            format_ru_duration(best_secs)
                        )
                    } else {
                        "Вы начали новую серию в вызове «Без мата» 👮‍♂️\nУдачи 😉".to_owned()
                    }
                }
                ChallengeStartOutcome::AlreadyActive {
                    current_secs,
                    best_secs,
                } => {
                    format!(
                        "Ваш вызов «Без мата» активен 👮‍♂️\n\
                         Текущая серия: {}\n\
                         Лучший результат: {}",
                        format_ru_duration(current_secs),
                        format_ru_duration(best_secs)
                    )
                }
            };

            if !board.is_empty() {
                text.push_str("\n\n<b>Без мата 👮‍♂️</b>\n");
                for (i, entry) in board.iter().enumerate() {
                    let dur = format_ru_duration(entry.effective_best_secs(now));
                    let marker = if entry.active { "🟢" } else { "⚪" };
                    text.push_str(&format!(
                        "{}. {marker} {} : {} ({})\n",
                        i + 1,
                        escape_html(&entry.display_name()),
                        dur,
                        entry.attempts
                    ));
                }
            }
            send_html_with_collapse_title(
                bot,
                &state.metrics,
                chat_id,
                thread_id,
                Some(msg.id),
                &text,
                Some("Без мата"),
            )
            .await?;
        }
        BotCommand::Rating => {
            if !is_group {
                send_html(
                    bot,
                    &state.metrics,
                    chat_id,
                    None,
                    Some(msg.id),
                    "Команда /rating работает только в группах.",
                )
                .await?;
                return Ok(());
            }
            let entries = rep::get_rating_leaderboard(state.db.pool(), chat_id.0, 25).await?;
            let title = msg.chat.title().unwrap_or("чата");
            send_html_with_collapse_title(
                bot,
                &state.metrics,
                chat_id,
                thread_id,
                Some(msg.id),
                &format_leaderboard(title, &entries),
                None,
            )
            .await?;
        }
        BotCommand::RatingSwitch => {
            if !is_group {
                return Ok(());
            }
            if !is_message_from_chat_admin(bot, &state.metrics, msg).await {
                send_html(
                    bot,
                    &state.metrics,
                    chat_id,
                    thread_id,
                    Some(msg.id),
                    "Переключать уведомления о репутации могут только администраторы чата.",
                )
                .await?;
                return Ok(());
            }
            let enabled = rep::toggle_rating_switch(state.db.pool(), chat_id.0).await?;
            state.rating_enabled.insert(chat_id.0, enabled);
            let reply = if enabled {
                "Уведомления об изменении репутации включены 🔔"
            } else {
                "Уведомления об изменении репутации выключены 🔕 (баллы продолжают начисляться)."
            };
            send_html(bot, &state.metrics, chat_id, thread_id, Some(msg.id), reply).await?;
        }
        BotCommand::NofuckHardcore => {
            if !is_group {
                return Ok(());
            }
            if !is_message_from_chat_admin(bot, &state.metrics, msg).await {
                send_html(
                    bot,
                    &state.metrics,
                    chat_id,
                    thread_id,
                    Some(msg.id),
                    "Переключать хардкор-режим «Без мата» могут только администраторы чата.",
                )
                .await?;
                return Ok(());
            }
            let enabled = nofuck::toggle_hardcore(state.db.pool(), chat_id.0).await?;
            let reply = if enabled {
                "Хардкор-режим «Без мата» включён 💀 Мат в правке прерывает серию, даже если сообщение отправлено до её начала."
            } else {
                "Хардкор-режим «Без мата» выключен. Правки сообщений, отправленных до начала серии, её не прерывают."
            };
            send_html(bot, &state.metrics, chat_id, thread_id, Some(msg.id), reply).await?;
        }
        BotCommand::RatingMute => {
            if !is_group {
                return Ok(());
            }
            let Some(u) = msg.from.as_ref() else {
                return Ok(());
            };
            let muted = rep::toggle_rating_mute(state.db.pool(), chat_id.0, u.id.0 as i64).await?;
            let reply = if muted {
                "Теперь бот не будет упоминать вас через @ при изменении репутации."
            } else {
                "Упоминания при изменении репутации снова включены."
            };
            send_html(bot, &state.metrics, chat_id, thread_id, Some(msg.id), reply).await?;
        }
        BotCommand::RatingCommands => {
            if !is_group {
                return Ok(());
            }
            let action = parse_rating_commands_args(args);
            match action {
                RatingCommandsAction::Show => {
                    let triggers = get_cached_rep_triggers(state, chat_id.0).await?;
                    send_html(
                        bot,
                        &state.metrics,
                        chat_id,
                        thread_id,
                        Some(msg.id),
                        &format_triggers_message(&triggers, false),
                    )
                    .await?;
                }
                RatingCommandsAction::InvalidUsage => {
                    let triggers = get_cached_rep_triggers(state, chat_id.0).await?;
                    send_html(
                        bot,
                        &state.metrics,
                        chat_id,
                        thread_id,
                        Some(msg.id),
                        &format!(
                            "Неверный формат команды.\n\n{}",
                            format_triggers_message(&triggers, false)
                        ),
                    )
                    .await?;
                }
                RatingCommandsAction::Edit {
                    is_emoji,
                    delta,
                    op,
                    items,
                } => {
                    if !is_message_from_chat_admin(bot, &state.metrics, msg).await {
                        send_html(
                            bot,
                            &state.metrics,
                            chat_id,
                            thread_id,
                            Some(msg.id),
                            "Менять команды и эмодзи рейтинга могут только администраторы чата.",
                        )
                        .await?;
                        return Ok(());
                    }
                    let updated = rep::edit_chat_triggers(
                        state.db.pool(),
                        chat_id.0,
                        is_emoji,
                        delta,
                        op,
                        &items,
                    )
                    .await?;
                    state
                        .rep_triggers
                        .insert(chat_id.0, Arc::new(updated.clone()));
                    send_html(
                        bot,
                        &state.metrics,
                        chat_id,
                        thread_id,
                        Some(msg.id),
                        &format_triggers_message(&updated, true),
                    )
                    .await?;
                }
                RatingCommandsAction::Reset { delta } => {
                    if !is_message_from_chat_admin(bot, &state.metrics, msg).await {
                        send_html(
                            bot,
                            &state.metrics,
                            chat_id,
                            thread_id,
                            Some(msg.id),
                            "Менять команды и эмодзи рейтинга могут только администраторы чата.",
                        )
                        .await?;
                        return Ok(());
                    }
                    let updated =
                        rep::reset_chat_triggers(state.db.pool(), chat_id.0, delta).await?;
                    state
                        .rep_triggers
                        .insert(chat_id.0, Arc::new(updated.clone()));
                    send_html(
                        bot,
                        &state.metrics,
                        chat_id,
                        thread_id,
                        Some(msg.id),
                        &format_triggers_message(&updated, true),
                    )
                    .await?;
                }
            }
        }
        BotCommand::Anek => {
            let request = jokes::parse_anek_request(args);
            if request == AnekRequest::QueryTooLong {
                send_html(
                    bot,
                    &state.metrics,
                    chat_id,
                    thread_id,
                    Some(msg.id),
                    "Введите тему длиной до 120 символов.",
                )
                .await?;
                return Ok(());
            }
            let bot_c = bot.clone();
            let state_c = state.clone();
            let msg_id = msg.id;
            spawn_heavy_command(state, chat_id.0, msg_id.0, started, async move {
                send_chat_action(
                    &bot_c,
                    &state_c.metrics,
                    chat_id,
                    thread_id,
                    ChatAction::Typing,
                )
                .await;
                let is_search = matches!(request, AnekRequest::Search(_));
                let (reply, title): (std::borrow::Cow<str>, Option<&str>) =
                    match jokes::get_anekdot(
                        state_c.db.pool(),
                        &state_c.http,
                        &state_c.metrics,
                        &state_c.tasks,
                        &state_c.anek_searches,
                        &state_c.anekdot_base_url,
                        request,
                    )
                    .await
                    {
                        Ok(Some(joke)) => {
                            (jokes::format_anekdot_html(&joke).into(), Some("Анекдот:"))
                        }
                        Ok(None) if is_search => {
                            ("По этой теме анекдотов не нашлось.".into(), None)
                        }
                        Ok(None) => (
                            "Не удалось загрузить анекдот. Попробуйте чуть позже.".into(),
                            None,
                        ),
                        Err(err) => {
                            record_span_error(&err);
                            warn!(error_kind = err.kind_str(), "failed to get anekdot");
                            (
                                "Не удалось загрузить анекдот. Попробуйте чуть позже.".into(),
                                None,
                            )
                        }
                    };
                send_html_with_collapse_title(
                    &bot_c,
                    &state_c.metrics,
                    chat_id,
                    thread_id,
                    Some(msg_id),
                    &reply,
                    title,
                )
                .await?;
                Ok(())
            });
        }
        BotCommand::AiAnek => {
            let uid = msg
                .from
                .as_ref()
                .map(|u| u.id.0 as i64)
                .unwrap_or(chat_id.0);
            state
                .metrics
                .llm_requests_total
                .fetch_add(1, Ordering::Relaxed);
            let bot_c = bot.clone();
            let state_c = state.clone();
            let msg_id = msg.id;
            let topic = args.to_owned();
            spawn_heavy_command(state, chat_id.0, msg_id.0, started, async move {
                send_chat_action(
                    &bot_c,
                    &state_c.metrics,
                    chat_id,
                    thread_id,
                    ChatAction::Typing,
                )
                .await;
                match jokes::generate_ai_joke(
                    &state_c.llm_http,
                    &state_c.cfg.llm,
                    &state_c.llm_cooldowns,
                    uid,
                    Some(&topic),
                )
                .await
                {
                    AiJokeOutcome::Joke(j) => {
                        send_html_with_collapse_title(
                            &bot_c,
                            &state_c.metrics,
                            chat_id,
                            thread_id,
                            Some(msg_id),
                            &escape_html(&j),
                            Some("ИИ-анекдот"),
                        )
                        .await?;
                    }
                    AiJokeOutcome::NotConfigured => {
                        send_html(
                            &bot_c,
                            &state_c.metrics,
                            chat_id,
                            thread_id,
                            Some(msg_id),
                            "Разработчик зажал денег на нейросеть. Пока остается только бесплатный /anek.",
                        )
                        .await?;
                    }
                    AiJokeOutcome::Cooldown(secs) => {
                        send_html(
                            &bot_c,
                            &state_c.metrics,
                            chat_id,
                            thread_id,
                            Some(msg_id),
                            &format!(
                                "Подождите еще {} перед следующим ИИ-анекдотом. ⏳",
                                format_ru_duration_accusative(secs as i64)
                            ),
                        )
                        .await?;
                    }
                    AiJokeOutcome::UpstreamError(err) => {
                        state_c
                            .metrics
                            .llm_errors_total
                            .fetch_add(1, Ordering::Relaxed);
                        warn!(target: super::LOG_TARGET, error = %err, "LLM joke request failed");
                        let reply = AI_UPSTREAM_ERROR_REPLIES
                            [rand::rng().random_range(0..AI_UPSTREAM_ERROR_REPLIES.len())];
                        send_html(
                            &bot_c,
                            &state_c.metrics,
                            chat_id,
                            thread_id,
                            Some(msg_id),
                            reply,
                        )
                        .await?;
                    }
                }
                Ok(())
            });
        }
        BotCommand::Gif | BotCommand::Gfi => {
            if !is_group {
                return Ok(());
            }
            if !get_cached_gif_enabled(state, chat_id.0).await? {
                send_html(
                    bot,
                    &state.metrics,
                    chat_id,
                    thread_id,
                    Some(msg.id),
                    "Гифки отключены в этом чате.",
                )
                .await?;
                return Ok(());
            }
            let approved_only = matches!(cmd, BotCommand::Gif);
            let count = parse_batch_count(args);
            let bot_c = bot.clone();
            let state_c = state.clone();
            let msg_id = msg.id;
            spawn_heavy_command(state, chat_id.0, msg_id.0, started, async move {
                let pool_scope = (!state_c.cfg.storage.is_global_media_pool()).then_some(chat_id.0);
                let items =
                    media_pool::fetch_gifs(state_c.db.pool(), pool_scope, approved_only, count)
                        .await?;
                if items.is_empty() {
                    let empty_msg = if approved_only {
                        "Одобренных гифок пока нет. Используйте /gfi и оцените понравившиеся ответом «+»."
                    } else {
                        "Гифок для голосования пока нет. Отправьте пару GIF в чат, чтобы пополнить пул."
                    };
                    send_html(
                        &bot_c,
                        &state_c.metrics,
                        chat_id,
                        thread_id,
                        Some(msg_id),
                        empty_msg,
                    )
                    .await?;
                    return Ok(());
                }
                // Send sequentially (Telegram Bot API forbids animations in sendMediaGroup) with gentle pacing
                let mut cleanup = state_c
                    .gif_cleanup
                    .begin(&bot_c, &state_c, chat_id, items.len())
                    .await;
                for (idx, item) in items.iter().enumerate() {
                    if idx > 0 {
                        tokio::time::sleep(Duration::from_millis(220)).await;
                    }
                    let mut req = bot_c.send_animation(
                        chat_id,
                        InputFile::file_id(teloxide::types::FileId(item.file_id.clone())),
                    );
                    if let Some(tid) = thread_id {
                        req = req.message_thread_id(tid);
                    }
                    if idx == 0 {
                        req = req.reply_parameters(
                            ReplyParameters::new(msg_id).allow_sending_without_reply(),
                        );
                    }
                    let sent = match req.await {
                        Ok(m) => Some(m),
                        Err(err) if thread_id.is_some() && is_thread_not_found(&err) => {
                            state_c.metrics.record_telegram_error(&err);
                            bot_c
                                .send_animation(
                                    chat_id,
                                    InputFile::file_id(teloxide::types::FileId(
                                        item.file_id.clone(),
                                    )),
                                )
                                .await
                                .inspect_err(|err| state_c.metrics.record_telegram_error(err))
                                .ok()
                        }
                        Err(err) => {
                            state_c.metrics.record_telegram_error(&err);
                            debug!(
                                target: super::LOG_TARGET,
                                error = %err,
                                media_id = item.id,
                                "failed to send gif from pool"
                            );
                            None
                        }
                    };
                    if let Some(m) = sent {
                        if let Some(batch) = &mut cleanup {
                            batch.record(&m);
                        }
                        let _ = media_pool::record_bot_sent_media(
                            state_c.db.pool(),
                            chat_id.0,
                            m.id.0,
                            item.id,
                        )
                        .await;
                    }
                }
                if let Some(batch) = cleanup {
                    batch.schedule(bot_c, &state_c);
                }
                Ok(())
            });
        }
        BotCommand::GifOff => {
            if !is_group {
                return Ok(());
            }
            if !is_message_from_chat_admin(bot, &state.metrics, msg).await {
                send_html(
                    bot,
                    &state.metrics,
                    chat_id,
                    thread_id,
                    Some(msg.id),
                    "Управлять гифками могут только администраторы чата.",
                )
                .await?;
                return Ok(());
            }
            let enabled = media_pool::toggle_gif_enabled(state.db.pool(), chat_id.0).await?;
            state.gif_enabled.insert(chat_id.0, enabled);
            let reply = if enabled {
                "Гифки в этом чате снова включены 🎬"
            } else {
                "Гифки в этом чате отключены 🚫"
            };
            send_html(bot, &state.metrics, chat_id, thread_id, Some(msg.id), reply).await?;
        }
        BotCommand::Sfi | BotCommand::Sif => {
            if !is_group {
                return Ok(());
            }
            let frequent = matches!(cmd, BotCommand::Sif);
            let count = parse_batch_count(args);
            let bot_c = bot.clone();
            let state_c = state.clone();
            let msg_id = msg.id;
            spawn_heavy_command(state, chat_id.0, msg_id.0, started, async move {
                let pool_scope = (!state_c.cfg.storage.is_global_media_pool()).then_some(chat_id.0);
                let items =
                    media_pool::fetch_stickers(state_c.db.pool(), pool_scope, frequent, count)
                        .await?;
                if items.is_empty() {
                    send_html(
                        &bot_c,
                        &state_c.metrics,
                        chat_id,
                        thread_id,
                        Some(msg_id),
                        "Подходящих стикеров пока нет. Отправляйте стикеры в чат, чтобы пополнить пул.",
                    )
                    .await?;
                    return Ok(());
                }
                for (idx, item) in items.iter().enumerate() {
                    if idx > 0 {
                        tokio::time::sleep(Duration::from_millis(220)).await;
                    }
                    let mut req = bot_c.send_sticker(
                        chat_id,
                        InputFile::file_id(teloxide::types::FileId(item.file_id.clone())),
                    );
                    if let Some(tid) = thread_id {
                        req = req.message_thread_id(tid);
                    }
                    let sent = match req.await {
                        Ok(m) => Some(m),
                        Err(err) if thread_id.is_some() && is_thread_not_found(&err) => {
                            state_c.metrics.record_telegram_error(&err);
                            bot_c
                                .send_sticker(
                                    chat_id,
                                    InputFile::file_id(teloxide::types::FileId(
                                        item.file_id.clone(),
                                    )),
                                )
                                .await
                                .inspect_err(|err| state_c.metrics.record_telegram_error(err))
                                .ok()
                        }
                        Err(err) => {
                            state_c.metrics.record_telegram_error(&err);
                            debug!(
                                target: super::LOG_TARGET,
                                error = %err,
                                media_id = item.id,
                                "failed to send sticker from pool"
                            );
                            None
                        }
                    };
                    if let Some(m) = sent {
                        let _ = media_pool::record_bot_sent_media(
                            state_c.db.pool(),
                            chat_id.0,
                            m.id.0,
                            item.id,
                        )
                        .await;
                    }
                }
                Ok(())
            });
        }
        BotCommand::Quote => {
            let bot_c = bot.clone();
            let state_c = state.clone();
            let msg_c = msg.clone();
            let args_c = args.to_owned();
            spawn_heavy_command(state, chat_id.0, msg.id.0, started, async move {
                if msg_c.reply_to_message().is_some() {
                    send_chat_action(
                        &bot_c,
                        &state_c.metrics,
                        chat_id,
                        thread_id,
                        ChatAction::UploadPhoto,
                    )
                    .await;
                }
                handle_quote_command(&bot_c, &state_c, &msg_c, &args_c).await
            });
        }
        BotCommand::QuoteSave => {
            let bot_c = bot.clone();
            let state_c = state.clone();
            let msg_c = msg.clone();
            let args_c = args.to_owned();
            spawn_heavy_command(state, chat_id.0, msg.id.0, started, async move {
                if msg_c.reply_to_message().is_some() {
                    send_chat_action(
                        &bot_c,
                        &state_c.metrics,
                        chat_id,
                        thread_id,
                        ChatAction::UploadPhoto,
                    )
                    .await;
                }
                handle_quote_save(&bot_c, &state_c, &msg_c, &args_c).await
            });
        }
        BotCommand::QuoteDelete => {
            let bot_c = bot.clone();
            let state_c = state.clone();
            let msg_c = msg.clone();
            spawn_heavy_command(state, chat_id.0, msg.id.0, started, async move {
                handle_quote_delete(&bot_c, &state_c, &msg_c).await
            });
        }
        BotCommand::QuotePack => {
            let bot_c = bot.clone();
            let state_c = state.clone();
            let msg_c = msg.clone();
            let args_c = args.to_owned();
            spawn_heavy_command(state, chat_id.0, msg.id.0, started, async move {
                handle_quote_pack_command(&bot_c, &state_c, &msg_c, &args_c).await
            });
        }
        BotCommand::QuotePosition => {
            let bot_c = bot.clone();
            let state_c = state.clone();
            let msg_c = msg.clone();
            let args_c = args.to_owned();
            spawn_heavy_command(state, chat_id.0, msg.id.0, started, async move {
                handle_quote_position(&bot_c, &state_c, &msg_c, &args_c).await
            });
        }
        BotCommand::QuoteTop => {
            let bot_c = bot.clone();
            let state_c = state.clone();
            let msg_c = msg.clone();
            let args_c = args.to_owned();
            spawn_heavy_command(state, chat_id.0, msg.id.0, started, async move {
                handle_sticker_top_command(&bot_c, &state_c, &msg_c, &args_c).await
            });
        }
        BotCommand::QuoteSettings => {
            handle_qsettings_command(bot, state, msg).await?;
        }
        BotCommand::Cooldown => {
            Box::pin(handle_cooldown_command(bot, state, msg, args)).await?;
        }
    }

    Ok(())
}

async fn handle_cooldown_rejection(
    bot: &AppBot,
    state: &AppState,
    msg: &Message,
    cmd: BotCommand,
    is_group: bool,
    user_id: i64,
    rejection: crate::bot::cooldowns::CooldownRejection,
) -> AppResult<()> {
    let chat_id = msg.chat.id;
    let thread_id = msg.thread_id;
    match rejection.action {
        CooldownNoticeAction::ChatAutoDelete => {
            let user_label = msg
                .from
                .as_ref()
                .map(user_mention)
                .unwrap_or_else(|| "Участник".to_owned());
            let reply = format_chat_cooldown_notice(&user_label, cmd, rejection.hit);
            let sent = send_html(
                bot,
                &state.metrics,
                chat_id,
                thread_id,
                Some(msg.id),
                &reply,
            )
            .await?;
            let remaining_secs = match rejection.hit {
                crate::bot::cooldowns::CooldownHit::User { remaining_secs }
                | crate::bot::cooldowns::CooldownHit::Global { remaining_secs } => remaining_secs,
            };
            let configured_delay = state.cfg.cooldowns.notice_delete_secs;
            if configured_delay > 0 && sent.id.0 > 0 {
                // Don't leave the notice hanging long after the cooldown has already expired.
                let delay_secs = configured_delay.min(remaining_secs.max(2));
                let bot_del = bot.clone();
                let shutdown = state.shutdown.clone();
                let sent_id = sent.id;
                state.tasks.spawn(async move {
                    tokio::select! {
                        () = tokio::time::sleep(Duration::from_secs(delay_secs)) => {
                            let _ = bot_del.delete_message(chat_id, sent_id).await;
                        }
                        () = shutdown.cancelled() => {}
                    }
                });
            }
        }
        CooldownNoticeAction::DmOnly => {
            if is_group && user_id > 0 {
                let chat_title = msg.chat.title().unwrap_or("чате");
                let dm_text = format_dm_cooldown_notice(chat_title, cmd, rejection.hit);
                if let Err(err) =
                    send_html(bot, &state.metrics, ChatId(user_id), None, None, &dm_text).await
                {
                    debug!(
                        target: super::LOG_TARGET,
                        user_id,
                        error = %err,
                        "could not deliver cooldown warning in DM"
                    );
                }
            }
        }
        CooldownNoticeAction::Silent => {}
    }
    Ok(())
}

async fn handle_cooldown_command(
    bot: &AppBot,
    state: &AppState,
    msg: &Message,
    args: &str,
) -> AppResult<()> {
    let chat_id = msg.chat.id;
    let thread_id = msg.thread_id;
    if !is_group_chat(&msg.chat) {
        send_html(
            bot,
            &state.metrics,
            chat_id,
            None,
            Some(msg.id),
            "Команда /cooldown работает только в группах.",
        )
        .await?;
        return Ok(());
    }
    let replied_user = msg
        .reply_to_message()
        .filter(|r| !(msg.is_topic_message && Some(r.id.0) == msg.thread_id.map(|t| t.0.0)))
        .and_then(|r| r.from.as_ref())
        .filter(|u| !u.is_bot);
    let action = parse_cooldown_args(args, replied_user.is_some());
    match action {
        CooldownCommandAction::Show => {
            let chat_cd = get_cached_chat_cooldowns(state, chat_id.0).await?;
            let labels = load_cooldown_user_labels(state, &chat_cd).await?;
            let text = format_cooldown_settings(&state.cfg.cooldowns, &chat_cd, &labels, false);
            send_html(bot, &state.metrics, chat_id, thread_id, Some(msg.id), &text).await?;
        }
        CooldownCommandAction::InvalidUsage => {
            send_html(
                bot,
                &state.metrics,
                chat_id,
                thread_id,
                Some(msg.id),
                "Использование:\n\
                 <code>/cooldown</code> — показать текущие кулдауны\n\
                 <code>/cooldown user 15</code> — личный кулдаун (0 = выкл, можно 2m / 1h)\n\
                 <code>/cooldown global 5</code> — общий кулдаун в чате\n\
                 <code>/cooldown gif 30 10</code> — личный и общий для команды (0 0 = выкл)\n\
                 <code>/cooldown @ник 60</code> или <code>/cooldown @ник gif 120</code> — персонально для участника (или ответом <code>/cooldown 60</code>)\n\
                 <code>/cooldown reset [команда|@ник]</code> — сбросить к умолчанию",
            )
            .await?;
        }
        edit_action => {
            let is_admin = is_message_from_chat_admin(bot, &state.metrics, msg).await;
            let mut updated = (*get_cached_chat_cooldowns(state, chat_id.0).await?).clone();

            if !is_admin {
                let sender_uid = msg.from.as_ref().map(|u| u.id.0 as i64);
                match &edit_action {
                    CooldownCommandAction::SetTargetUser {
                        target,
                        cmd: target_cmd,
                        secs,
                    } => {
                        let target_uid =
                            resolve_cooldown_target(state, msg, chat_id.0, replied_user, target)
                                .await?;
                        let Some(uid) = sender_uid.filter(|&s| target_uid == Some(s)) else {
                            send_html(
                                bot,
                                &state.metrics,
                                chat_id,
                                thread_id,
                                Some(msg.id),
                                "Настраивать кулдауны могут только администраторы чата. Вы можете изменить только свой личный кулдаун: <code>/cooldown self 60</code>",
                            )
                            .await?;
                            return Ok(());
                        };

                        let floor = min_self_cooldown_secs(
                            &state.cfg.cooldowns,
                            &updated,
                            uid,
                            *target_cmd,
                        );
                        if *secs <= floor {
                            let floor_label = if floor == 0 {
                                "0 секунд".to_owned()
                            } else {
                                format_ru_duration(floor as i64)
                            };
                            send_html(
                                bot,
                                &state.metrics,
                                chat_id,
                                thread_id,
                                Some(msg.id),
                                &format!(
                                    "Личный кулдаун не может быть ниже минимума чата/админа ({floor_label}). Чтобы вернуть стандарт после самоограничения, используйте <code>/cooldown reset self</code>."
                                ),
                            )
                            .await?;
                            return Ok(());
                        }

                        let entry = updated.self_users.entry(uid).or_default();
                        match target_cmd {
                            Some(c) => {
                                entry.commands.insert(c.metric_name().to_owned(), *secs);
                            }
                            None => {
                                entry.default_secs = Some(*secs);
                            }
                        }
                    }
                    CooldownCommandAction::ResetTargetUser {
                        target,
                        cmd: target_cmd,
                    } => {
                        let target_uid =
                            resolve_cooldown_target(state, msg, chat_id.0, replied_user, target)
                                .await?;
                        let Some(uid) = sender_uid.filter(|&s| target_uid == Some(s)) else {
                            send_html(
                                bot,
                                &state.metrics,
                                chat_id,
                                thread_id,
                                Some(msg.id),
                                "Настраивать кулдауны могут только администраторы чата. Вы можете сбросить только свое самоограничение: <code>/cooldown reset self</code>",
                            )
                            .await?;
                            return Ok(());
                        };

                        let removed = match target_cmd {
                            Some(c) => {
                                if let Some(entry) = updated.self_users.get_mut(&uid) {
                                    let had = entry.commands.remove(c.metric_name()).is_some();
                                    if entry.is_empty() {
                                        updated.self_users.remove(&uid);
                                    }
                                    had
                                } else {
                                    false
                                }
                            }
                            None => updated.self_users.remove(&uid).is_some(),
                        };
                        if !removed {
                            send_html(
                                bot,
                                &state.metrics,
                                chat_id,
                                thread_id,
                                Some(msg.id),
                                "У вас нет активного самоограничения. Снимать лимиты чата или администратора могут только администраторы чата.",
                            )
                            .await?;
                            return Ok(());
                        }
                    }
                    _ => {
                        send_html(
                            bot,
                            &state.metrics,
                            chat_id,
                            thread_id,
                            Some(msg.id),
                            "Настраивать кулдауны могут только администраторы чата. Вы можете изменить только свой личный кулдаун: <code>/cooldown self 60</code>",
                        )
                        .await?;
                        return Ok(());
                    }
                }
                db_cooldowns::set_chat_cooldowns(state.db.pool(), chat_id.0, &updated).await?;
                state
                    .chat_cooldowns
                    .insert(chat_id.0, Arc::new(updated.clone()));
                let labels = load_cooldown_user_labels(state, &updated).await?;
                let text = format_cooldown_settings(&state.cfg.cooldowns, &updated, &labels, true);
                send_html(bot, &state.metrics, chat_id, thread_id, Some(msg.id), &text).await?;
                return Ok(());
            }

            match edit_action {
                CooldownCommandAction::SetUser(secs) => {
                    updated.user_secs = Some(secs);
                }
                CooldownCommandAction::SetGlobal(secs) => {
                    updated.global_secs = Some(secs);
                }
                CooldownCommandAction::SetCommand {
                    cmd: target_cmd,
                    user_secs,
                    global_secs,
                } => {
                    let entry = updated
                        .commands
                        .entry(target_cmd.metric_name().to_owned())
                        .or_insert_with(CommandCooldownOverride::default);
                    entry.user_secs = Some(user_secs);
                    if let Some(g) = global_secs {
                        entry.global_secs = Some(g);
                    }
                }
                CooldownCommandAction::SetTargetUser {
                    target,
                    cmd: target_cmd,
                    secs,
                } => {
                    let Some(target_uid) =
                        resolve_cooldown_target(state, msg, chat_id.0, replied_user, &target)
                            .await?
                    else {
                        send_html(
                            bot,
                            &state.metrics,
                            chat_id,
                            thread_id,
                            Some(msg.id),
                            "Не удалось найти этого участника. Он должен написать хотя бы одно сообщение в чате, либо ответьте на его сообщение.",
                        )
                        .await?;
                        return Ok(());
                    };
                    let entry = updated.users.entry(target_uid).or_default();
                    match target_cmd {
                        Some(c) => {
                            entry.commands.insert(c.metric_name().to_owned(), secs);
                        }
                        None => {
                            entry.default_secs = Some(secs);
                        }
                    }
                }
                CooldownCommandAction::ResetAll => {
                    updated = Default::default();
                }
                CooldownCommandAction::ResetCommand(target_cmd) => {
                    updated.commands.remove(target_cmd.metric_name());
                }
                CooldownCommandAction::ResetTargetUser {
                    target,
                    cmd: target_cmd,
                } => {
                    let Some(target_uid) =
                        resolve_cooldown_target(state, msg, chat_id.0, replied_user, &target)
                            .await?
                    else {
                        send_html(
                            bot,
                            &state.metrics,
                            chat_id,
                            thread_id,
                            Some(msg.id),
                            "Не удалось найти этого участника.",
                        )
                        .await?;
                        return Ok(());
                    };
                    match target_cmd {
                        Some(c) => {
                            for map in [&mut updated.users, &mut updated.self_users] {
                                if let Some(entry) = map.get_mut(&target_uid) {
                                    entry.commands.remove(c.metric_name());
                                    if entry.is_empty() {
                                        map.remove(&target_uid);
                                    }
                                }
                            }
                        }
                        None => {
                            updated.users.remove(&target_uid);
                            updated.self_users.remove(&target_uid);
                        }
                    }
                }
                CooldownCommandAction::Show | CooldownCommandAction::InvalidUsage => {
                    unreachable!()
                }
            }
            db_cooldowns::set_chat_cooldowns(state.db.pool(), chat_id.0, &updated).await?;
            state
                .chat_cooldowns
                .insert(chat_id.0, Arc::new(updated.clone()));
            let labels = load_cooldown_user_labels(state, &updated).await?;
            let text = format_cooldown_settings(&state.cfg.cooldowns, &updated, &labels, true);
            send_html(bot, &state.metrics, chat_id, thread_id, Some(msg.id), &text).await?;
        }
    }
    Ok(())
}

async fn resolve_cooldown_target(
    state: &AppState,
    msg: &Message,
    chat_id: i64,
    replied_user: Option<&teloxide::types::User>,
    target: &CooldownTargetUser,
) -> AppResult<Option<i64>> {
    match target {
        CooldownTargetUser::Sender => Ok(msg.from.as_ref().map(|u| u.id.0 as i64)),
        CooldownTargetUser::Replied => Ok(replied_user.map(|u| u.id.0 as i64)),
        CooldownTargetUser::Username(username) => {
            if let Some(sender) = msg.from.as_ref()
                && sender
                    .username
                    .as_deref()
                    .is_some_and(|u| u.eq_ignore_ascii_case(username))
            {
                return Ok(Some(sender.id.0 as i64));
            }
            if let Some(replied) = replied_user
                && replied
                    .username
                    .as_deref()
                    .is_some_and(|u| u.eq_ignore_ascii_case(username))
            {
                return Ok(Some(replied.id.0 as i64));
            }
            Ok(
                archive::find_user_by_username(state.db.pool(), chat_id, username)
                    .await?
                    .map(|u| u.user_id),
            )
        }
    }
}

async fn load_cooldown_user_labels(
    state: &AppState,
    settings: &ChatCooldownSettings,
) -> AppResult<std::collections::HashMap<i64, String>> {
    if settings.users.is_empty() && settings.self_users.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    let mut ids: Vec<i64> = settings
        .users
        .keys()
        .chain(settings.self_users.keys())
        .copied()
        .collect();
    ids.sort_unstable();
    ids.dedup();
    let users = archive::get_users_map(state.db.pool(), &ids).await?;
    Ok(users
        .into_iter()
        .map(|(uid, row)| (uid, row.mention_label()))
        .collect())
}

async fn handle_me_command(bot: &AppBot, state: &AppState, msg: &Message) -> AppResult<()> {
    let chat_id = msg.chat.id;
    let thread_id = msg.thread_id;
    let Some(user) = msg.from.as_ref() else {
        return Ok(());
    };
    if is_group_chat(&msg.chat) {
        match db_stats::get_user_chat_stats(state.db.pool(), chat_id.0, user.id.0 as i64).await? {
            Some(stat) => {
                let html =
                    format_user_chat_me(&user_display_name(user), &stat, &state.bot_username);
                send_html_with_collapse_title(
                    bot,
                    &state.metrics,
                    chat_id,
                    thread_id,
                    Some(msg.id),
                    &html,
                    Some("Моя статистика"),
                )
                .await?;
            }
            None => {
                send_html(
                    bot,
                    &state.metrics,
                    chat_id,
                    thread_id,
                    Some(msg.id),
                    "Информации о вашей активности в этом чате пока недостаточно. Напишите пару сообщений и попробуйте позже 🕓",
                )
                .await?;
            }
        }
    } else {
        let stat = db_stats::get_user_global_stats(state.db.pool(), user.id.0 as i64).await?;
        let html = format_user_dm_me(&user_mention(user), &stat);
        send_html_with_collapse_title(
            bot,
            &state.metrics,
            chat_id,
            None,
            Some(msg.id),
            &html,
            Some("Моя статистика"),
        )
        .await?;
    }
    Ok(())
}

pub(super) async fn handle_toxic_nomination(
    bot: &AppBot,
    state: &AppState,
    msg: &Message,
    actor: &teloxide::types::User,
    target: &teloxide::types::User,
) -> AppResult<()> {
    let roll_backfire = {
        let mut rng = rand::rng();
        rng.random_range(0u16..10_000)
    };
    let outcome = toxic::apply_toxic_nomination(
        state.db.pool(),
        msg.chat.id.0,
        actor.id.0 as i64,
        target.id.0 as i64,
        roll_backfire,
        &state.cfg.toxic,
        Utc::now(),
    )
    .await?;
    state
        .metrics
        .toxic_events_total
        .fetch_add(1, Ordering::Relaxed);

    match &outcome {
        toxic::ToxicNominationOutcome::SelfNominated { .. }
        | toxic::ToxicNominationOutcome::Backfired { .. } => {
            state
                .toxic_holders
                .insert(msg.chat.id.0, Some(actor.id.0 as i64));
        }
        toxic::ToxicNominationOutcome::Assigned { target_id }
        | toxic::ToxicNominationOutcome::Stolen { target_id, .. }
        | toxic::ToxicNominationOutcome::TargetIsAlreadyToxic { target_id } => {
            state.toxic_holders.insert(msg.chat.id.0, Some(*target_id));
        }
        toxic::ToxicNominationOutcome::ActorIsAlreadyToxic => {
            state
                .toxic_holders
                .insert(msg.chat.id.0, Some(actor.id.0 as i64));
        }
        toxic::ToxicNominationOutcome::Cooldown { .. } => {}
    }

    let prev_mention = match &outcome {
        toxic::ToxicNominationOutcome::Stolen { prev_toxic_id, .. } => {
            archive::get_user(state.db.pool(), *prev_toxic_id)
                .await?
                .map(|u| u.mention_label())
        }
        _ => None,
    };

    let reply = format_nomination_outcome(
        &user_mention(actor),
        &user_mention(target),
        prev_mention.as_deref(),
        &outcome,
    );
    let kind = match outcome {
        toxic::ToxicNominationOutcome::ActorIsAlreadyToxic
        | toxic::ToxicNominationOutcome::TargetIsAlreadyToxic { .. }
        | toxic::ToxicNominationOutcome::Cooldown { .. } => EventNotice::ToxicRejected,
        _ => EventNotice::Toxic,
    };
    send_event_notice(bot, state, msg.chat.id, msg.thread_id, msg.id, kind, &reply).await?;
    Ok(())
}
