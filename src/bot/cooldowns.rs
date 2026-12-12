use std::collections::HashMap;
use std::time::{Duration, Instant};

use moka::ops::compute::Op;
use moka::sync::Cache as SyncCache;

use crate::bot::commands::BotCommand;
use crate::config::{ChatCooldownSettings, CooldownsConfig};
use crate::features::text::{escape_html, format_ru_duration, format_ru_duration_accusative};

pub const MAX_COOLDOWN_SECS: u64 = 86_400;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CooldownHit {
    User { remaining_secs: u64 },
    Global { remaining_secs: u64 },
}

/// How to inform the user when a command is blocked by cooldown without spamming the chat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CooldownNoticeAction {
    /// Post one short notice in the chat tagging the user and auto-delete it after a few seconds.
    ChatAutoDelete,
    /// User keeps spamming during the same cooldown window: stay silent in chat, send 1 DM warning.
    DmOnly,
    /// Already warned in both chat and DM (or an identical global notice is already visible in chat).
    Silent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CooldownRejection {
    pub hit: CooldownHit,
    pub action: CooldownNoticeAction,
}

#[derive(Debug, Clone, Copy)]
struct UserNoticeState {
    window_start: Instant,
    limit_secs: u64,
    dm_sent: bool,
}

#[derive(Clone)]
pub struct CommandCooldowns {
    user: SyncCache<(i64, i64, BotCommand), Instant>,
    global: SyncCache<(i64, BotCommand), Instant>,
    user_notices: SyncCache<(i64, i64, BotCommand), UserNoticeState>,
    chat_notices: SyncCache<(i64, BotCommand), Instant>,
}

impl CommandCooldowns {
    pub fn new(cfg: &CooldownsConfig) -> Self {
        // Keep idle TTL large enough for runtime per-chat admin changes (up to 24h).
        let ttl = Duration::from_secs(cfg.max_cooldown_secs().max(MAX_COOLDOWN_SECS));
        Self {
            user: SyncCache::builder()
                .max_capacity(20_000)
                .time_to_idle(ttl)
                .build(),
            global: SyncCache::builder()
                .max_capacity(5_000)
                .time_to_idle(ttl)
                .build(),
            user_notices: SyncCache::builder()
                .max_capacity(20_000)
                .time_to_idle(ttl)
                .build(),
            chat_notices: SyncCache::builder()
                .max_capacity(5_000)
                .time_to_idle(Duration::from_secs(120))
                .build(),
        }
    }

    pub fn user_entry_count(&self) -> usize {
        self.user.entry_count() as usize
    }

    pub fn global_entry_count(&self) -> usize {
        self.global.entry_count() as usize
    }

    /// Check per-user and global (per-chat) cooldowns for `cmd` using global config + per-chat
    /// overrides. When allowed, records timestamps; when blocked, neither cooldown is extended and
    /// an anti-spam [`CooldownNoticeAction`] is chosen.
    pub fn check_and_record(
        &self,
        cfg: &CooldownsConfig,
        chat_settings: Option<&ChatCooldownSettings>,
        chat_id: i64,
        user_id: i64,
        cmd: BotCommand,
    ) -> Result<(), CooldownRejection> {
        self.check_and_record_at(cfg, chat_settings, chat_id, user_id, cmd, Instant::now())
    }

    pub(crate) fn check_and_record_at(
        &self,
        cfg: &CooldownsConfig,
        chat_settings: Option<&ChatCooldownSettings>,
        chat_id: i64,
        user_id: i64,
        cmd: BotCommand,
        now: Instant,
    ) -> Result<(), CooldownRejection> {
        let (user_secs, global_secs) = cfg.limits_for_user(cmd, chat_settings, Some(user_id));
        if user_secs == 0 && global_secs == 0 {
            return Ok(());
        }

        let key = cmd.cooldown_key();

        if user_secs > 0 && global_secs == 0 {
            return match claim_slot(&self.user, (chat_id, user_id, key), user_secs, now) {
                Ok(()) => {
                    self.chat_notices.invalidate(&(chat_id, key));
                    Ok(())
                }
                Err((remaining_secs, window_start)) => Err(self.classify_rejection(
                    cfg,
                    chat_id,
                    user_id,
                    key,
                    CooldownHit::User { remaining_secs },
                    window_start,
                    user_secs,
                    now,
                )),
            };
        }

        if user_secs == 0 {
            return match claim_slot(&self.global, (chat_id, key), global_secs, now) {
                Ok(()) => {
                    self.chat_notices.invalidate(&(chat_id, key));
                    Ok(())
                }
                Err((remaining_secs, window_start)) => Err(self.classify_rejection(
                    cfg,
                    chat_id,
                    user_id,
                    key,
                    CooldownHit::Global { remaining_secs },
                    window_start,
                    global_secs,
                    now,
                )),
            };
        }

        // Check per-user first without touching global so a user spamming their personal
        // cooldown cannot reset the chat-wide cooldown for everyone else.
        // If global is ALSO active with a longer remaining wait (when user_secs < global_secs),
        // report the longer global wait so the user isn't misled by a shorter timer.
        if let Some(prev) = self.user.get(&(chat_id, user_id, key)) {
            let elapsed = now.saturating_duration_since(prev).as_secs();
            if elapsed < user_secs {
                let user_rem = user_secs - elapsed;
                if let Some(g_prev) = self.global.get(&(chat_id, key)) {
                    let g_elapsed = now.saturating_duration_since(g_prev).as_secs();
                    if g_elapsed < global_secs {
                        let global_rem = global_secs - g_elapsed;
                        if global_rem > user_rem {
                            return Err(self.classify_rejection(
                                cfg,
                                chat_id,
                                user_id,
                                key,
                                CooldownHit::Global {
                                    remaining_secs: global_rem,
                                },
                                g_prev,
                                global_secs,
                                now,
                            ));
                        }
                    }
                }
                return Err(self.classify_rejection(
                    cfg,
                    chat_id,
                    user_id,
                    key,
                    CooldownHit::User {
                        remaining_secs: user_rem,
                    },
                    prev,
                    user_secs,
                    now,
                ));
            }
        }

        // Claim the global (per-chat) slot atomically; if blocked, do not penalize this user's
        // personal cooldown.
        if let Err((remaining_secs, window_start)) =
            claim_slot(&self.global, (chat_id, key), global_secs, now)
        {
            return Err(self.classify_rejection(
                cfg,
                chat_id,
                user_id,
                key,
                CooldownHit::Global { remaining_secs },
                window_start,
                global_secs,
                now,
            ));
        }

        self.user.insert((chat_id, user_id, key), now);
        self.chat_notices.invalidate(&(chat_id, key));
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn classify_rejection(
        &self,
        cfg: &CooldownsConfig,
        chat_id: i64,
        user_id: i64,
        key: BotCommand,
        hit: CooldownHit,
        window_start: Instant,
        limit_secs: u64,
        now: Instant,
    ) -> CooldownRejection {
        let mut action = CooldownNoticeAction::Silent;
        let dedup_window_secs = cfg.notice_delete_secs.max(3);

        self.user_notices
            .entry((chat_id, user_id, key))
            .and_compute_with(|maybe_entry| match maybe_entry.map(|e| *e.value()) {
                Some(prev)
                    if prev.window_start == window_start && prev.limit_secs == limit_secs =>
                {
                    if prev.dm_sent {
                        action = CooldownNoticeAction::Silent;
                        Op::Nop
                    } else {
                        action = CooldownNoticeAction::DmOnly;
                        Op::Put(UserNoticeState {
                            window_start,
                            limit_secs,
                            dm_sent: true,
                        })
                    }
                }
                _ => {
                    // First rejection for this user in this cooldown window (or after an admin
                    // changed the limit). For global cooldowns, avoid duplicating an already-
                    // visible chat notice.
                    let allow_chat = match hit {
                        CooldownHit::User { .. } => true,
                        CooldownHit::Global { .. } => {
                            claim_slot(&self.chat_notices, (chat_id, key), dedup_window_secs, now)
                                .is_ok()
                        }
                    };
                    action = if allow_chat {
                        CooldownNoticeAction::ChatAutoDelete
                    } else {
                        CooldownNoticeAction::Silent
                    };
                    Op::Put(UserNoticeState {
                        window_start,
                        limit_secs,
                        dm_sent: false,
                    })
                }
            });

        CooldownRejection { hit, action }
    }
}

fn claim_slot<K>(
    cache: &SyncCache<K, Instant>,
    key: K,
    cooldown_secs: u64,
    now: Instant,
) -> Result<(), (u64, Instant)>
where
    K: std::hash::Hash + Eq + Send + Sync + 'static,
{
    let mut blocked: Option<(u64, Instant)> = None;
    cache.entry(key).and_compute_with(|maybe_entry| {
        if let Some(entry) = maybe_entry {
            let started = *entry.value();
            let elapsed = now.saturating_duration_since(started).as_secs();
            if elapsed < cooldown_secs {
                blocked = Some((cooldown_secs - elapsed, started));
                return Op::Nop;
            }
        }
        Op::Put(now)
    });
    match blocked {
        Some(info) => Err(info),
        None => Ok(()),
    }
}

pub fn format_chat_cooldown_notice(user_label: &str, cmd: BotCommand, hit: CooldownHit) -> String {
    let user = escape_html(user_label);
    let name = cmd.metric_name();
    match hit {
        CooldownHit::User { remaining_secs } => format!(
            "{user}, подождите еще {} перед повторным использованием /{name}. ⏳",
            format_ru_duration_accusative(remaining_secs as i64)
        ),
        CooldownHit::Global { remaining_secs } => format!(
            "{user}, команда /{name} недавно использовалась в чате. Подождите еще {}. ⏳",
            format_ru_duration_accusative(remaining_secs as i64)
        ),
    }
}

pub fn format_dm_cooldown_notice(chat_title: &str, cmd: BotCommand, hit: CooldownHit) -> String {
    let title = escape_html(chat_title);
    let name = cmd.metric_name();
    let remaining_secs = match hit {
        CooldownHit::User { remaining_secs } | CooldownHit::Global { remaining_secs } => {
            remaining_secs
        }
    };
    format!(
        "Не флудите командой /{name} в чате «{title}». Подождите еще {}. ⏳",
        format_ru_duration_accusative(remaining_secs as i64)
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CooldownTargetUser {
    Username(String),
    Replied,
    Sender,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CooldownCommandAction {
    Show,
    SetUser(u64),
    SetGlobal(u64),
    SetCommand {
        cmd: BotCommand,
        user_secs: u64,
        global_secs: Option<u64>,
    },
    SetTargetUser {
        target: CooldownTargetUser,
        cmd: Option<BotCommand>,
        secs: u64,
    },
    ResetAll,
    ResetCommand(BotCommand),
    ResetTargetUser {
        target: CooldownTargetUser,
        cmd: Option<BotCommand>,
    },
    InvalidUsage,
}

/// Parse duration tokens like `0`, `off`, `выкл`, `15`, `15s`, `15с`, `2m`, `2м`, `1h`, `1ч`.
pub fn parse_duration_secs(raw: &str) -> Option<u64> {
    let lower = raw.trim().to_lowercase();
    if matches!(lower.as_str(), "off" | "выкл" | "выключить" | "нет") {
        return Some(0);
    }
    let (num_str, mult) =
        if let Some(n) = lower.strip_suffix('s').or_else(|| lower.strip_suffix('с')) {
            (n, 1u64)
        } else if let Some(n) = lower.strip_suffix('m').or_else(|| lower.strip_suffix('м')) {
            (n, 60u64)
        } else if let Some(n) = lower.strip_suffix('h').or_else(|| lower.strip_suffix('ч')) {
            (n, 3600u64)
        } else {
            (lower.as_str(), 1u64)
        };
    if num_str.is_empty() || !num_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let value = num_str.parse::<u64>().ok()?;
    let total = value.checked_mul(mult)?;
    (total <= MAX_COOLDOWN_SECS).then_some(total)
}

pub fn parse_cooldown_args(args: &str, has_reply_user: bool) -> CooldownCommandAction {
    let tokens: Vec<&str> = args.split_whitespace().collect();
    if tokens.is_empty() {
        return CooldownCommandAction::Show;
    }

    // Reply shorthand: `/cooldown 60` (or `/cooldown 0`) targets the replied user directly.
    if tokens.len() == 1
        && has_reply_user
        && let Some(secs) = parse_duration_secs(tokens[0])
    {
        return CooldownCommandAction::SetTargetUser {
            target: CooldownTargetUser::Replied,
            cmd: None,
            secs,
        };
    }

    let first = tokens[0].to_lowercase();
    match first.as_str() {
        "user" | "юзер" | "личный" | "личн" | "индивидуальный" => {
            if tokens.len() != 2 {
                return CooldownCommandAction::InvalidUsage;
            }
            return parse_duration_secs(tokens[1])
                .map(CooldownCommandAction::SetUser)
                .unwrap_or(CooldownCommandAction::InvalidUsage);
        }
        "global" | "чат" | "общий" | "глобальный" => {
            if tokens.len() != 2 {
                return CooldownCommandAction::InvalidUsage;
            }
            return parse_duration_secs(tokens[1])
                .map(CooldownCommandAction::SetGlobal)
                .unwrap_or(CooldownCommandAction::InvalidUsage);
        }
        "reset" | "сброс" | "сбросить" => {
            if tokens.len() == 1 {
                return if has_reply_user {
                    CooldownCommandAction::ResetTargetUser {
                        target: CooldownTargetUser::Replied,
                        cmd: None,
                    }
                } else {
                    CooldownCommandAction::ResetAll
                };
            }
            if matches!(tokens[1].to_lowercase().as_str(), "self" | "себя" | "себе") {
                return match tokens.len() {
                    2 => CooldownCommandAction::ResetTargetUser {
                        target: CooldownTargetUser::Sender,
                        cmd: None,
                    },
                    3 => BotCommand::parse_name(tokens[2])
                        .map(|c| CooldownCommandAction::ResetTargetUser {
                            target: CooldownTargetUser::Sender,
                            cmd: Some(c.cooldown_key()),
                        })
                        .unwrap_or(CooldownCommandAction::InvalidUsage),
                    _ => CooldownCommandAction::InvalidUsage,
                };
            }
            if let Some(username) = tokens[1].strip_prefix('@').filter(|u| !u.is_empty()) {
                return match tokens.len() {
                    2 => CooldownCommandAction::ResetTargetUser {
                        target: CooldownTargetUser::Username(username.to_owned()),
                        cmd: None,
                    },
                    3 => BotCommand::parse_name(tokens[2])
                        .map(|c| CooldownCommandAction::ResetTargetUser {
                            target: CooldownTargetUser::Username(username.to_owned()),
                            cmd: Some(c.cooldown_key()),
                        })
                        .unwrap_or(CooldownCommandAction::InvalidUsage),
                    _ => CooldownCommandAction::InvalidUsage,
                };
            }
            if tokens.len() == 2 {
                return BotCommand::parse_name(tokens[1])
                    .map(|c| {
                        if has_reply_user {
                            CooldownCommandAction::ResetTargetUser {
                                target: CooldownTargetUser::Replied,
                                cmd: Some(c.cooldown_key()),
                            }
                        } else {
                            CooldownCommandAction::ResetCommand(c.cooldown_key())
                        }
                    })
                    .unwrap_or(CooldownCommandAction::InvalidUsage);
            }
            return CooldownCommandAction::InvalidUsage;
        }
        _ => {}
    }

    // Per-target-user by @username or self: `/cooldown @nick 60`, `/cooldown self gif 120`
    let target_user = if matches!(first.as_str(), "self" | "себя" | "себе") {
        Some(CooldownTargetUser::Sender)
    } else {
        tokens[0]
            .strip_prefix('@')
            .filter(|u| !u.is_empty())
            .map(|u| CooldownTargetUser::Username(u.to_owned()))
    };
    if let Some(target) = target_user {
        return match tokens.len() {
            2 => parse_duration_secs(tokens[1])
                .map(|secs| CooldownCommandAction::SetTargetUser {
                    target,
                    cmd: None,
                    secs,
                })
                .unwrap_or(CooldownCommandAction::InvalidUsage),
            3 => {
                let Some(cmd) = BotCommand::parse_name(tokens[1]).map(BotCommand::cooldown_key)
                else {
                    return CooldownCommandAction::InvalidUsage;
                };
                if cmd == BotCommand::Cooldown {
                    return CooldownCommandAction::InvalidUsage;
                }
                parse_duration_secs(tokens[2])
                    .map(|secs| CooldownCommandAction::SetTargetUser {
                        target,
                        cmd: Some(cmd),
                        secs,
                    })
                    .unwrap_or(CooldownCommandAction::InvalidUsage)
            }
            _ => CooldownCommandAction::InvalidUsage,
        };
    }

    let Some(cmd) = BotCommand::parse_name(tokens[0]).map(BotCommand::cooldown_key) else {
        return CooldownCommandAction::InvalidUsage;
    };
    if cmd == BotCommand::Cooldown {
        return CooldownCommandAction::InvalidUsage;
    }
    match tokens.len() {
        2 => parse_duration_secs(tokens[1])
            .map(|user_secs| CooldownCommandAction::SetCommand {
                cmd,
                user_secs,
                global_secs: None,
            })
            .unwrap_or(CooldownCommandAction::InvalidUsage),
        3 => match (
            parse_duration_secs(tokens[1]),
            parse_duration_secs(tokens[2]),
        ) {
            (Some(user_secs), Some(global_secs)) => CooldownCommandAction::SetCommand {
                cmd,
                user_secs,
                global_secs: Some(global_secs),
            },
            _ => CooldownCommandAction::InvalidUsage,
        },
        _ => CooldownCommandAction::InvalidUsage,
    }
}

/// Floor imposed by chat defaults and admin overrides (ignoring the user's own `self_users`
/// setting). A non-admin may set any self-limit strictly above this floor, and may reset their
/// own `self_users` entry at any time back to this admin/chat baseline.
pub fn min_self_cooldown_secs(
    cfg: &CooldownsConfig,
    chat: &ChatCooldownSettings,
    user_id: i64,
    cmd: Option<BotCommand>,
) -> u64 {
    match cmd {
        Some(c) => {
            let (u, g) = cfg.admin_limits_for_user(c, Some(chat), Some(user_id));
            u.max(g)
        }
        None => {
            let (u, g) = cfg.effective_defaults(Some(chat));
            let admin_self = chat
                .users
                .get(&user_id)
                .and_then(|o| o.default_secs)
                .unwrap_or(0);
            u.max(g).max(admin_self)
        }
    }
}

fn format_secs_label(secs: u64) -> String {
    if secs == 0 {
        "выкл".to_owned()
    } else {
        format_ru_duration(secs as i64)
    }
}

pub fn format_cooldown_settings(
    cfg: &CooldownsConfig,
    chat: &ChatCooldownSettings,
    user_labels: &HashMap<i64, String>,
    updated_banner: bool,
) -> String {
    let (user_secs, global_secs) = cfg.effective_defaults(Some(chat));
    let prefix = if updated_banner {
        "Настройки кулдаунов обновлены.\n\n"
    } else {
        ""
    };

    let mut overrides: Vec<(&str, u64, u64)> = Vec::new();
    for cmd in BotCommand::ALL {
        if cmd != cmd.cooldown_key() || cmd == BotCommand::Cooldown {
            continue;
        }
        let name = cmd.metric_name();
        if chat.commands.contains_key(name) || cfg.commands.contains_key(name) {
            let (u, g) = cfg.limits_for_chat(cmd, Some(chat));
            overrides.push((name, u, g));
        }
    }

    let overrides_block = if overrides.is_empty() {
        String::new()
    } else {
        let mut s = String::from("\n<b>По командам</b>\n");
        for (name, u, g) in overrides {
            s.push_str(&format!(
                "/{name}: личный — {}, общий — {}\n",
                format_secs_label(u),
                format_secs_label(g),
            ));
        }
        s
    };

    let format_user_map = |title: &str, map: &HashMap<i64, crate::config::UserCooldownOverride>| {
        if map.is_empty() {
            return String::new();
        }
        let mut user_entries: Vec<(i64, _)> = map.iter().map(|(&id, v)| (id, v)).collect();
        user_entries.sort_unstable_by_key(|(id, _)| *id);
        let mut s = format!("\n<b>{title}</b>\n");
        for (uid, u_ov) in user_entries {
            let fallback = format!("id:{uid}");
            let label = user_labels
                .get(&uid)
                .map(String::as_str)
                .unwrap_or(&fallback);
            let mut parts: Vec<String> = Vec::new();
            if let Some(secs) = u_ov.default_secs {
                parts.push(format!("все команды — {}", format_secs_label(secs)));
            }
            let mut cmd_list: Vec<(&String, &u64)> = u_ov.commands.iter().collect();
            cmd_list.sort_by_key(|(k, _)| k.as_str());
            for (cname, &secs) in cmd_list {
                parts.push(format!("/{cname} — {}", format_secs_label(secs)));
            }
            if !parts.is_empty() {
                s.push_str(&format!("{}: {}\n", escape_html(label), parts.join(", ")));
            }
        }
        s
    };

    let users_block = format_user_map("По участникам (админ)", &chat.users);
    let self_users_block = format_user_map("Самоограничения", &chat.self_users);

    format!(
        "{prefix}<b>Кулдауны команд</b>\n\n\
         Личный (на участника): {}\n\
         Общий (на чат): {}\n\
         Команды по умолчанию: /anek, /ia, /gif (/gfi), /sfi (/sif), /q, /qtop, /stat, /me, /top, /toxic, /nofuck_challenge, /rating, /help, /service, /changelog\n\
         {overrides_block}{users_block}{self_users_block}\n\
         <b>Для себя</b>\n\
         Увеличить: <code>/cooldown self 60</code> или <code>/cooldown self gif 2m</code>\n\
         Вернуть стандарт: <code>/cooldown reset self</code> (админские лимиты сохраняются)\n\n\
         <b>Управление (админ)</b>\n\
         Личный: <code>/cooldown user 15</code> (или <code>0</code> / <code>2m</code>)\n\
         Общий: <code>/cooldown global 5</code>\n\
         Команда: <code>/cooldown gif 30 10</code> (или <code>0 0</code>)\n\
         Участник: <code>/cooldown @ник 60</code> или <code>/cooldown @ник gif 120</code> (или ответом <code>/cooldown 60</code>)\n\
         Сброс: <code>/cooldown reset</code>, <code>/cooldown reset gif</code>, <code>/cooldown reset @ник</code>",
        format_secs_label(user_secs),
        format_secs_label(global_secs),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::CommandCooldownOverride;

    #[test]
    fn enforces_user_and_global_cooldowns_without_cross_penalizing() {
        let cfg = CooldownsConfig {
            user_secs: 10,
            global_secs: 5,
            notice_delete_secs: 5,
            commands: Default::default(),
        };
        let cds = CommandCooldowns::new(&cfg);
        let t0 = Instant::now();

        // User 1 succeeds at t=0.
        assert_eq!(
            cds.check_and_record_at(&cfg, None, -100, 1, BotCommand::Anek, t0),
            Ok(())
        );

        // User 1 at t=2 hits personal cooldown (8s left) -> 1st time shows auto-delete chat notice.
        assert_eq!(
            cds.check_and_record_at(
                &cfg,
                None,
                -100,
                1,
                BotCommand::Anek,
                t0 + Duration::from_secs(2)
            ),
            Err(CooldownRejection {
                hit: CooldownHit::User { remaining_secs: 8 },
                action: CooldownNoticeAction::ChatAutoDelete,
            })
        );

        // User 1 spams again at t=3 -> no duplicate in chat, escalate to 1 DM warning.
        assert_eq!(
            cds.check_and_record_at(
                &cfg,
                None,
                -100,
                1,
                BotCommand::Anek,
                t0 + Duration::from_secs(3)
            ),
            Err(CooldownRejection {
                hit: CooldownHit::User { remaining_secs: 7 },
                action: CooldownNoticeAction::DmOnly,
            })
        );

        // User 1 spams a 3rd time at t=4 -> complete silence.
        assert_eq!(
            cds.check_and_record_at(
                &cfg,
                None,
                -100,
                1,
                BotCommand::Anek,
                t0 + Duration::from_secs(4)
            ),
            Err(CooldownRejection {
                hit: CooldownHit::User { remaining_secs: 6 },
                action: CooldownNoticeAction::Silent,
            })
        );

        // User 2 at t=2 hits global cooldown (3s left) -> shows chat notice, no user penalty.
        assert_eq!(
            cds.check_and_record_at(
                &cfg,
                None,
                -100,
                2,
                BotCommand::Anek,
                t0 + Duration::from_secs(2)
            ),
            Err(CooldownRejection {
                hit: CooldownHit::Global { remaining_secs: 3 },
                action: CooldownNoticeAction::ChatAutoDelete,
            })
        );

        // User 3 at t=3 hits same global cooldown while User 2's chat notice is still visible -> Silent!
        assert_eq!(
            cds.check_and_record_at(
                &cfg,
                None,
                -100,
                3,
                BotCommand::Anek,
                t0 + Duration::from_secs(3)
            ),
            Err(CooldownRejection {
                hit: CooldownHit::Global { remaining_secs: 2 },
                action: CooldownNoticeAction::Silent,
            })
        );

        // User 1 at t=6 is still blocked by personal cooldown (4s left); global must NOT reset.
        assert_eq!(
            cds.check_and_record_at(
                &cfg,
                None,
                -100,
                1,
                BotCommand::Anek,
                t0 + Duration::from_secs(6)
            ),
            Err(CooldownRejection {
                hit: CooldownHit::User { remaining_secs: 4 },
                action: CooldownNoticeAction::Silent,
            })
        );

        // Admin tightening a limit mid-window triggers a fresh chat notice with the new duration.
        let mut tighter = cfg.clone();
        tighter.user_secs = 60;
        assert_eq!(
            cds.check_and_record_at(
                &tighter,
                None,
                -100,
                1,
                BotCommand::Anek,
                t0 + Duration::from_secs(7)
            ),
            Err(CooldownRejection {
                hit: CooldownHit::User { remaining_secs: 53 },
                action: CooldownNoticeAction::ChatAutoDelete,
            })
        );

        // User 2 at t=6 succeeds because global expired at t=5 and user 2 was never charged.
        assert_eq!(
            cds.check_and_record_at(
                &cfg,
                None,
                -100,
                2,
                BotCommand::Anek,
                t0 + Duration::from_secs(6)
            ),
            Ok(())
        );
        // Opening a new global window at t=6 clears the old chat notice dedup, so User 3 sees a fresh notice at t=7.
        assert_eq!(
            cds.check_and_record_at(
                &cfg,
                None,
                -100,
                3,
                BotCommand::Anek,
                t0 + Duration::from_secs(7)
            ),
            Err(CooldownRejection {
                hit: CooldownHit::Global { remaining_secs: 4 },
                action: CooldownNoticeAction::ChatAutoDelete,
            })
        );

        // Another chat (-200) is completely independent.
        assert_eq!(
            cds.check_and_record_at(
                &cfg,
                None,
                -200,
                1,
                BotCommand::Anek,
                t0 + Duration::from_secs(6)
            ),
            Ok(())
        );
    }

    #[test]
    fn supports_per_chat_settings_overrides_and_alias_buckets() {
        let cfg = CooldownsConfig {
            user_secs: 10,
            global_secs: 5,
            notice_delete_secs: 5,
            commands: Default::default(),
        };
        let mut chat = ChatCooldownSettings {
            user_secs: Some(20),
            global_secs: Some(0),
            commands: Default::default(),
            users: Default::default(),
            self_users: Default::default(),
        };
        chat.commands.insert(
            "gif".to_owned(),
            CommandCooldownOverride {
                user_secs: Some(30),
                global_secs: Some(8),
            },
        );
        let cds = CommandCooldowns::new(&cfg);
        let t0 = Instant::now();

        // /anek uses chat override (20s user, 0s global): User 2 can run immediately.
        assert_eq!(
            cds.check_and_record_at(&cfg, Some(&chat), -100, 1, BotCommand::Anek, t0),
            Ok(())
        );
        assert_eq!(
            cds.check_and_record_at(&cfg, Some(&chat), -100, 2, BotCommand::Anek, t0),
            Ok(())
        );
        assert_eq!(
            cds.check_and_record_at(
                &cfg,
                Some(&chat),
                -100,
                1,
                BotCommand::Anek,
                t0 + Duration::from_secs(5)
            ),
            Err(CooldownRejection {
                hit: CooldownHit::User { remaining_secs: 15 },
                action: CooldownNoticeAction::ChatAutoDelete,
            })
        );

        // /gif and /gfi share the GIF cooldown bucket (30s user, 8s global).
        assert_eq!(
            cds.check_and_record_at(&cfg, Some(&chat), -100, 1, BotCommand::Gif, t0),
            Ok(())
        );
        assert_eq!(
            cds.check_and_record_at(
                &cfg,
                Some(&chat),
                -100,
                1,
                BotCommand::Gfi,
                t0 + Duration::from_secs(2)
            ),
            Err(CooldownRejection {
                hit: CooldownHit::User { remaining_secs: 28 },
                action: CooldownNoticeAction::ChatAutoDelete,
            })
        );
        assert_eq!(
            cds.check_and_record_at(
                &cfg,
                Some(&chat),
                -100,
                2,
                BotCommand::Gfi,
                t0 + Duration::from_secs(3)
            ),
            Err(CooldownRejection {
                hit: CooldownHit::Global { remaining_secs: 5 },
                action: CooldownNoticeAction::ChatAutoDelete,
            })
        );

        // Per-target-user override: user 99 gets 0s -> bypasses both personal and global limits.
        chat.users.insert(
            99,
            crate::config::UserCooldownOverride {
                default_secs: Some(0),
                commands: Default::default(),
            },
        );
        assert_eq!(
            cds.check_and_record_at(
                &cfg,
                Some(&chat),
                -100,
                99,
                BotCommand::Gif,
                t0 + Duration::from_secs(3)
            ),
            Ok(())
        );
        // JSONB round-trip preserves integer user keys.
        let encoded = serde_json::to_string(&chat).unwrap();
        let decoded: ChatCooldownSettings = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, chat);

        // When chat user_secs < global_secs, report the longer global remaining wait upfront.
        let global_heavy = CooldownsConfig {
            user_secs: 5,
            global_secs: 30,
            notice_delete_secs: 5,
            commands: Default::default(),
        };
        let cds2 = CommandCooldowns::new(&global_heavy);
        assert_eq!(
            cds2.check_and_record_at(&global_heavy, None, -300, 1, BotCommand::Anek, t0),
            Ok(())
        );
        assert_eq!(
            cds2.check_and_record_at(
                &global_heavy,
                None,
                -300,
                1,
                BotCommand::Anek,
                t0 + Duration::from_secs(2)
            ),
            Err(CooldownRejection {
                hit: CooldownHit::Global { remaining_secs: 28 },
                action: CooldownNoticeAction::ChatAutoDelete,
            })
        );

        // Explicit per-user override smaller than global (e.g. @vip 3s while global is 30s)
        // lets that user run after their own 3s limit.
        let mut vip_chat = ChatCooldownSettings::default();
        vip_chat.users.insert(
            77,
            crate::config::UserCooldownOverride {
                default_secs: Some(3),
                commands: Default::default(),
            },
        );
        assert_eq!(
            cds2.check_and_record_at(
                &global_heavy,
                Some(&vip_chat),
                -300,
                77,
                BotCommand::Anek,
                t0 + Duration::from_secs(4)
            ),
            Ok(())
        );

        // /commands shares cooldown bucket with /help.
        assert_eq!(
            cds.check_and_record_at(&cfg, Some(&chat), -100, 1, BotCommand::Help, t0),
            Ok(())
        );
        assert_eq!(
            cds.check_and_record_at(
                &cfg,
                Some(&chat),
                -100,
                1,
                BotCommand::Commands,
                t0 + Duration::from_secs(1)
            ),
            Err(CooldownRejection {
                hit: CooldownHit::User { remaining_secs: 19 },
                action: CooldownNoticeAction::ChatAutoDelete,
            })
        );

        // /qs (admin pack management) has no default cooldown.
        assert_eq!(
            cds.check_and_record_at(&cfg, Some(&chat), -100, 1, BotCommand::QuoteSave, t0),
            Ok(())
        );
        assert_eq!(
            cds.check_and_record_at(&cfg, Some(&chat), -100, 1, BotCommand::QuoteSave, t0),
            Ok(())
        );
    }

    #[test]
    fn parses_cooldown_admin_arguments_and_durations() {
        assert_eq!(parse_cooldown_args("", false), CooldownCommandAction::Show);
        assert_eq!(
            parse_cooldown_args("user 15", false),
            CooldownCommandAction::SetUser(15)
        );
        assert_eq!(
            parse_cooldown_args("личный 2м", false),
            CooldownCommandAction::SetUser(120)
        );
        assert_eq!(
            parse_cooldown_args("global выкл", false),
            CooldownCommandAction::SetGlobal(0)
        );
        assert_eq!(
            parse_cooldown_args("/анек 30s 10с", false),
            CooldownCommandAction::SetCommand {
                cmd: BotCommand::Anek,
                user_secs: 30,
                global_secs: Some(10),
            }
        );
        assert_eq!(
            parse_cooldown_args("gfi 1h", false),
            CooldownCommandAction::SetCommand {
                cmd: BotCommand::Gif,
                user_secs: 3600,
                global_secs: None,
            }
        );
        assert_eq!(
            parse_cooldown_args("@vasya 60", false),
            CooldownCommandAction::SetTargetUser {
                target: CooldownTargetUser::Username("vasya".to_owned()),
                cmd: None,
                secs: 60,
            }
        );
        assert_eq!(
            parse_cooldown_args("@vasya gif 2m", false),
            CooldownCommandAction::SetTargetUser {
                target: CooldownTargetUser::Username("vasya".to_owned()),
                cmd: Some(BotCommand::Gif),
                secs: 120,
            }
        );
        assert_eq!(
            parse_cooldown_args("60", true),
            CooldownCommandAction::SetTargetUser {
                target: CooldownTargetUser::Replied,
                cmd: None,
                secs: 60,
            }
        );
        assert_eq!(
            parse_cooldown_args("reset", false),
            CooldownCommandAction::ResetAll
        );
        assert_eq!(
            parse_cooldown_args("reset", true),
            CooldownCommandAction::ResetTargetUser {
                target: CooldownTargetUser::Replied,
                cmd: None,
            }
        );
        assert_eq!(
            parse_cooldown_args("reset @vasya gif", false),
            CooldownCommandAction::ResetTargetUser {
                target: CooldownTargetUser::Username("vasya".to_owned()),
                cmd: Some(BotCommand::Gif),
            }
        );
        assert_eq!(
            parse_cooldown_args("сброс /commands", false),
            CooldownCommandAction::ResetCommand(BotCommand::Help)
        );
        assert_eq!(
            parse_cooldown_args("cooldown 10", false),
            CooldownCommandAction::InvalidUsage
        );
        assert_eq!(
            parse_cooldown_args("self 90", false),
            CooldownCommandAction::SetTargetUser {
                target: CooldownTargetUser::Sender,
                cmd: None,
                secs: 90,
            }
        );
        assert_eq!(
            parse_cooldown_args("себя gif 2м", false),
            CooldownCommandAction::SetTargetUser {
                target: CooldownTargetUser::Sender,
                cmd: Some(BotCommand::Gif),
                secs: 120,
            }
        );
        assert_eq!(
            parse_cooldown_args("reset self", false),
            CooldownCommandAction::ResetTargetUser {
                target: CooldownTargetUser::Sender,
                cmd: None,
            }
        );
        assert_eq!(
            parse_cooldown_args("me 30", false),
            CooldownCommandAction::SetCommand {
                cmd: BotCommand::Me,
                user_secs: 30,
                global_secs: None,
            }
        );
        assert_eq!(
            parse_cooldown_args("user 999999", false),
            CooldownCommandAction::InvalidUsage
        );
    }

    #[test]
    fn formats_chat_and_dm_cooldown_notices_with_user_nick_and_escaping() {
        let chat_msg = format_chat_cooldown_notice(
            "@vasya",
            BotCommand::Anek,
            CooldownHit::User { remaining_secs: 8 },
        );
        assert!(chat_msg.starts_with("@vasya, "));
        assert!(chat_msg.contains("/anek"));
        assert!(chat_msg.contains("8 секунд"));

        let dm_msg = format_dm_cooldown_notice(
            "Чат <1>",
            BotCommand::Gif,
            CooldownHit::Global { remaining_secs: 3 },
        );
        assert!(dm_msg.contains("Чат &lt;1&gt;"));
        assert!(dm_msg.contains("/gif"));
        assert!(dm_msg.contains("3 секунды"));
    }
}
