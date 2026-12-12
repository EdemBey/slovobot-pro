use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::{PgAdvisoryLock, PgAdvisoryLockKey};
use teloxide::RequestError;
use teloxide::types::{ChatId, MessageId};
use tracing::warn;

use crate::bot::telegram::send_html;
use crate::bot::{AppBot, AppState};
use crate::error::{AppError, AppResult};
use crate::features::text::escape_html;

const CHANGELOG: &str = include_str!("../../CHANGELOG.md");
const CHANGELOG_LINK: &str = "<a href=\"https://github.com/websanya/slovobot-pro/blob/main/CHANGELOG.md\">Полный список изменений</a>";

fn version_parts(version: &str) -> Option<[i32; 3]> {
    let mut parts = version.split('.');
    let version = [
        parts.next()?.parse().ok()?,
        parts.next()?.parse().ok()?,
        parts.next()?.parse().ok()?,
    ];
    if parts.next().is_some() {
        return None;
    }
    Some(version)
}

fn releases() -> impl Iterator<Item = (&'static str, &'static str)> {
    CHANGELOG.split("\n## [").skip(1).filter_map(|section| {
        let (heading, notes) = section.split_once('\n')?;
        let (version, _) = heading.split_once(']')?;
        version_parts(version)?;
        Some((version, notes))
    })
}

/// Inline Markdown of a changelog line: `code` spans become `<code>`, the rest is escaped.
fn push_inline(reply: &mut String, text: &str) {
    let mut rest = text;
    while let Some((before, after)) = rest.split_once('`')
        && let Some((literal, tail)) = after.split_once('`')
    {
        reply.push_str(&escape_html(before));
        reply.push_str("<code>");
        reply.push_str(&escape_html(literal));
        reply.push_str("</code>");
        rest = tail;
    }
    reply.push_str(&escape_html(rest));
}

/// Compact notes for `/changelog`: the first five items, each cut to 120 characters.
fn append_notes(reply: &mut String, notes: &str) {
    for note in notes
        .lines()
        .filter_map(|line| line.strip_prefix("- "))
        .take(5)
    {
        let mut chars = note.chars();
        let note: String = chars.by_ref().take(120).collect();
        let end = if chars.next().is_some() { "…" } else { "" };
        reply.push_str("• ");
        push_inline(reply, &note);
        reply.push_str(end);
        reply.push('\n');
    }
    reply.push('\n');
}

/// The whole CHANGELOG section of a release for its announcement post: `###` subheadings
/// in bold, `- ` items as bullets, other text as is, single blank lines between blocks.
/// `send_html` splits a section longer than one Telegram message.
fn append_release_notes(reply: &mut String, notes: &str) {
    let mut started = false;
    let mut gap = false;
    for line in notes.lines().map(str::trim_end) {
        // Blank lines separate blocks; Markdown link definitions are not post content.
        if line.trim().is_empty() || (line.starts_with('[') && line.contains("]: ")) {
            gap = started;
            continue;
        }
        if gap {
            reply.push('\n');
            gap = false;
        }
        started = true;
        if let Some(heading) = line.strip_prefix("### ") {
            reply.push_str("<b>");
            push_inline(reply, heading.trim());
            reply.push_str("</b>\n");
        } else if let Some(item) = line.strip_prefix("- ") {
            reply.push_str("• ");
            push_inline(reply, item);
            reply.push('\n');
        } else {
            push_inline(reply, line.trim_start());
            reply.push('\n');
        }
    }
    reply.push('\n');
}

pub fn changelog_reply() -> String {
    let mut reply = String::new();
    for (version, notes) in releases().take(2) {
        reply.push_str(&format!("<b>v{}</b>\n", escape_html(version)));
        append_notes(&mut reply, notes);
    }
    reply.push_str(CHANGELOG_LINK);
    reply
}

pub async fn subscription_enabled(pool: &PgPool, chat_id: ChatId) -> AppResult<bool> {
    Ok(
        sqlx::query_scalar("SELECT release_notifications FROM chats WHERE chat_id = $1")
            .bind(chat_id.0)
            .fetch_one(pool)
            .await?,
    )
}

pub async fn toggle_subscription(
    pool: &PgPool,
    chat_id: ChatId,
    message_id: MessageId,
) -> AppResult<Option<bool>> {
    let current = current_version()?;
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(chat_id.0)
        .execute(&mut *tx)
        .await?;
    let enabled = sqlx::query_scalar(
        "UPDATE chats
         SET release_notifications = NOT release_notifications,
             release_notification_command_id = $3,
             release_notification_version = CASE WHEN NOT release_notifications
                 THEN GREATEST(release_notification_version, $2) ELSE release_notification_version END
         WHERE chat_id = $1
           AND (release_notification_command_id IS NULL OR release_notification_command_id < $3)
           AND NOT EXISTS (SELECT 1 FROM chat_migrations WHERE old_chat_id = $1)
         RETURNING release_notifications",
    )
    .bind(chat_id.0)
    .bind(&current[..])
    .bind(message_id.0)
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(enabled)
}

fn current_version() -> AppResult<[i32; 3]> {
    version_parts(env!("CARGO_PKG_VERSION"))
        .ok_or_else(|| AppError::Config("release notifications require a stable version".into()))
}

pub async fn announce_releases(bot: &AppBot, state: &AppState) -> AppResult<bool> {
    let pool = state.db.pool();
    let current = current_version()?;
    let subscribed = sqlx::query_as::<_, (i64, Vec<i32>)>(
        "SELECT chat_id, release_notification_version FROM chats
         WHERE release_notifications AND bot_status NOT IN ('left', 'kicked')
         AND release_notification_version < $1 ORDER BY chat_id",
    )
    .bind(&current[..])
    .fetch_all(pool)
    .await?;
    if subscribed.is_empty() {
        return Ok(false);
    }

    let mut pending = releases()
        .filter_map(|(label, notes)| Some((version_parts(label)?, label, notes)))
        .filter(|(version, _, _)| *version <= current)
        .collect::<Vec<_>>();
    pending.sort_unstable_by_key(|(version, _, _)| *version);

    let mut needs_retry = false;
    for (chat_id, mut checkpoint) in subscribed {
        for (version, label, notes) in &pending {
            if state.shutdown.is_cancelled() {
                return Ok(false);
            }
            if &version[..] <= checkpoint.as_slice() {
                continue;
            }
            let mut reply = format!("<b>Словобот v{label}</b>\n\n");
            append_release_notes(&mut reply, notes);
            reply.push_str(&format!("<a href=\"https://github.com/websanya/slovobot-pro/releases/tag/v{label}\">Релиз на GitHub</a> · {CHANGELOG_LINK}"));

            // Use the same key as chat migration so it cannot copy a claim that Telegram rejects
            // for the old group ID. The lock spans the committed claim and the bounded API call.
            let lock = PgAdvisoryLock::with_key(PgAdvisoryLockKey::BigInt(chat_id));
            let mut connection = lock.acquire(pool.acquire().await?).await?;
            let claimed = sqlx::query(
                "UPDATE chats SET release_notification_version = $2
                 WHERE chat_id = $1 AND release_notifications AND bot_status NOT IN ('left', 'kicked')
                 AND release_notification_version = $3",
            )
            .bind(chat_id)
            .bind(&version[..])
            .bind(&checkpoint)
            .execute(&mut *connection)
            .await?;
            if claimed.rows_affected() == 0 {
                connection.release_now().await?;
                needs_retry = true;
                break;
            }
            // Telegram doesn't offer an idempotency key. Keep the claim if delivery is ambiguous.
            let result = tokio::time::timeout(
                Duration::from_secs(10),
                send_html(bot, &state.metrics, ChatId(chat_id), None, None, &reply),
            )
            .await;
            let rejected = matches!(
                &result,
                Ok(Err(AppError::Telegram(
                    RequestError::MigrateToChatId(_) | RequestError::RetryAfter(_)
                )))
            );
            match result {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => {
                    if let AppError::Telegram(error) = &error {
                        state.metrics.record_telegram_error(error);
                    }
                    warn!(
                        chat_id,
                        release = label,
                        error_kind = error.kind_str(),
                        "release notification failed"
                    );
                }
                Err(_) => warn!(chat_id, release = label, "release notification timed out"),
            }
            if rejected {
                sqlx::query(
                    "UPDATE chats SET release_notification_version = $2 WHERE chat_id = $1
                     AND release_notifications AND release_notification_version = $3",
                )
                .bind(chat_id)
                .bind(&checkpoint)
                .bind(&version[..])
                .execute(&mut *connection)
                .await?;
                connection.release_now().await?;
                needs_retry = true;
                break;
            }
            connection.release_now().await?;
            checkpoint = version.to_vec();
        }
    }
    Ok(needs_retry)
}

#[cfg(test)]
mod tests {
    use super::{append_notes, append_release_notes};

    #[test]
    fn release_notes_preserve_inline_code_and_escape_html() {
        let mut reply = String::new();
        append_notes(&mut reply, "- `/changelog_post` & <release>");
        assert_eq!(
            reply,
            "• <code>/changelog_post</code> &amp; &lt;release&gt;\n\n"
        );
    }

    #[test]
    fn release_posts_keep_the_whole_section() {
        let long = "длинный пункт ".repeat(20);
        let notes = format!(
            "\n### Добавлено\n\n- `/changelog` & <b>\n- {long}\n\n- третий\n- четвёртый\n- пятый\n- шестой\nПросто строка.\n\n\n[1.0.0]: https://example.com\n"
        );
        let mut reply = String::new();
        append_release_notes(&mut reply, &notes);
        assert_eq!(
            reply,
            format!(
                "<b>Добавлено</b>\n\n• <code>/changelog</code> &amp; &lt;b&gt;\n• {}\n\n• третий\n• четвёртый\n• пятый\n• шестой\nПросто строка.\n\n",
                long.trim_end()
            )
        );
        assert!(!reply.contains('…'));
    }
}
