use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgPool};

use crate::error::AppResult;

#[derive(Debug, Clone, FromRow, Serialize, Deserialize)]
pub struct UserRow {
    pub user_id: i64,
    pub username: Option<String>,
    pub first_name: String,
    pub last_name: Option<String>,
    pub is_bot: bool,
}

impl UserRow {
    pub fn display_name(&self) -> String {
        match &self.last_name {
            Some(last) if !last.trim().is_empty() => format!("{} {}", self.first_name, last),
            _ => self.first_name.clone(),
        }
    }

    pub fn mention_label(&self) -> String {
        match &self.username {
            Some(u) if !u.trim().is_empty() => format!("@{u}"),
            _ => self.display_name(),
        }
    }
}

#[derive(Debug, Clone, FromRow)]
pub struct ChatMemberRow {
    pub chat_id: i64,
    pub user_id: i64,
    pub is_tg_admin: bool,
    pub tg_admin_title: Option<String>,
    pub admin_checked_at: Option<DateTime<Utc>>,
    pub rating_muted: bool,
}

#[derive(Debug, Clone, FromRow)]
pub struct ArchivedMessage {
    pub id: i64,
    pub chat_id: i64,
    pub message_id: i32,
    pub message_thread_id: Option<i32>,
    pub user_id: Option<i64>,
    pub sender_chat_id: Option<i64>,
    pub sender_name_cache: Option<String>,
    pub reply_to_message_id: Option<i32>,
    pub forward_origin: Option<serde_json::Value>,
    pub text: Option<String>,
    pub entities: Option<serde_json::Value>,
    pub media_type: String,
    pub file_id: Option<String>,
    pub file_unique_id: Option<String>,
    pub media_group_id: Option<String>,
    pub special_payload: Option<serde_json::Value>,
    pub is_topic_message: bool,
    pub created_at: DateTime<Utc>,
}

impl ArchivedMessage {
    pub(crate) fn bubble_key(&self) -> Result<&str, i32> {
        self.media_group_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .ok_or(self.message_id)
    }
}

#[derive(Debug, Clone)]
pub struct NewMessage<'a> {
    pub chat_id: i64,
    pub message_id: i32,
    pub message_thread_id: Option<i32>,
    pub user_id: Option<i64>,
    pub sender_chat_id: Option<i64>,
    pub sender_name_cache: Option<&'a str>,
    pub reply_to_message_id: Option<i32>,
    pub forward_origin: Option<serde_json::Value>,
    pub text: Option<&'a str>,
    pub entities: Option<serde_json::Value>,
    pub media_type: &'a str,
    pub file_id: Option<&'a str>,
    pub file_unique_id: Option<&'a str>,
    pub media_group_id: Option<&'a str>,
    pub special_payload: Option<serde_json::Value>,
    pub is_topic_message: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct EditedMessage<'a> {
    pub message: NewMessage<'a>,
    pub edited_at: DateTime<Utc>,
}

pub async fn upsert_chat(
    pool: &PgPool,
    chat_id: i64,
    chat_type: &str,
    title: Option<&str>,
    username: Option<&str>,
    is_forum: bool,
    heal_inactive_bot_status: bool,
) -> AppResult<Vec<i64>> {
    let active_participants = sqlx::query_scalar(
        r#"
        WITH stored AS (
            INSERT INTO chats (chat_id, chat_type, title, username, is_forum, updated_at)
            VALUES ($1, $2, $3, $4, $5, NOW())
            ON CONFLICT (chat_id) DO UPDATE SET
                chat_type = EXCLUDED.chat_type,
                title = COALESCE(EXCLUDED.title, chats.title),
                username = COALESCE(EXCLUDED.username, chats.username),
                is_forum = EXCLUDED.is_forum,
                bot_status = CASE WHEN $6 AND chats.bot_status IN ('left', 'kicked')
                                  THEN 'active' ELSE chats.bot_status END,
                updated_at = NOW()
            RETURNING $6 AND OLD.bot_status IN ('left', 'kicked') AS healed
        )
        SELECT c.user_id
        FROM nofuck_challenges c, stored
        WHERE stored.healed AND c.chat_id = $1 AND c.active
        "#,
    )
    .bind(chat_id)
    .bind(chat_type)
    .bind(title)
    .bind(username)
    .bind(is_forum)
    .bind(heal_inactive_bot_status)
    .fetch_all(pool)
    .await?;
    Ok(active_participants)
}

#[allow(clippy::too_many_arguments)]
pub async fn update_bot_chat_membership(
    pool: &PgPool,
    chat_id: i64,
    chat_type: &str,
    title: Option<&str>,
    username: Option<&str>,
    is_forum: bool,
    bot_status: &str,
    bot_is_admin: bool,
) -> AppResult<bool> {
    // Use the same lock as chat ID migration so the existence check sees the committed migration.
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(chat_id)
        .execute(&mut *tx)
        .await?;
    let result = sqlx::query(
        r#"
        INSERT INTO chats (
            chat_id, chat_type, title, username, is_forum,
            bot_status, bot_is_admin, bot_status_updated_at, updated_at
        )
        SELECT $1, $2, $3, $4, $5, $6, $7, NOW(), NOW()
        WHERE NOT EXISTS (SELECT 1 FROM chat_migrations WHERE old_chat_id = $1)
        ON CONFLICT (chat_id) DO UPDATE SET
            chat_type = EXCLUDED.chat_type,
            title = COALESCE(EXCLUDED.title, chats.title),
            username = COALESCE(EXCLUDED.username, chats.username),
            is_forum = EXCLUDED.is_forum,
            bot_status = EXCLUDED.bot_status,
            bot_is_admin = EXCLUDED.bot_is_admin,
            bot_status_updated_at = EXCLUDED.bot_status_updated_at,
            updated_at = EXCLUDED.updated_at
        "#,
    )
    .bind(chat_id)
    .bind(chat_type)
    .bind(title)
    .bind(username)
    .bind(is_forum)
    .bind(bot_status)
    .bind(bot_is_admin)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(result.rows_affected() != 0)
}

pub async fn upsert_user(
    pool: &PgPool,
    user_id: i64,
    username: Option<&str>,
    first_name: &str,
    last_name: Option<&str>,
    is_bot: bool,
) -> AppResult<()> {
    sqlx::query(
        r#"
        INSERT INTO users (user_id, username, first_name, last_name, is_bot, updated_at)
        VALUES ($1, $2, $3, $4, $5, NOW())
        ON CONFLICT (user_id) DO UPDATE SET
            username = EXCLUDED.username,
            first_name = EXCLUDED.first_name,
            last_name = EXCLUDED.last_name,
            is_bot = EXCLUDED.is_bot,
            updated_at = NOW()
        "#,
    )
    .bind(user_id)
    .bind(username)
    .bind(first_name)
    .bind(last_name)
    .bind(is_bot)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn touch_chat_member(pool: &PgPool, chat_id: i64, user_id: i64) -> AppResult<()> {
    sqlx::query(
        r#"
        INSERT INTO chat_members (chat_id, user_id, last_seen_at)
        VALUES ($1, $2, NOW())
        ON CONFLICT (chat_id, user_id) DO UPDATE SET
            last_seen_at = NOW()
        "#,
    )
    .bind(chat_id)
    .bind(user_id)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn update_member_admin_info(
    pool: &PgPool,
    chat_id: i64,
    user_id: i64,
    is_admin: bool,
    title: Option<&str>,
) -> AppResult<()> {
    sqlx::query(
        r#"
        INSERT INTO chat_members (chat_id, user_id, is_tg_admin, tg_admin_title, admin_checked_at, last_seen_at)
        VALUES ($1, $2, $3, $4, NOW(), NOW())
        ON CONFLICT (chat_id, user_id) DO UPDATE SET
            is_tg_admin = EXCLUDED.is_tg_admin,
            tg_admin_title = EXCLUDED.tg_admin_title,
            admin_checked_at = NOW()
        "#,
    )
    .bind(chat_id)
    .bind(user_id)
    .bind(is_admin)
    .bind(title)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn get_chat_member(
    pool: &PgPool,
    chat_id: i64,
    user_id: i64,
) -> AppResult<Option<ChatMemberRow>> {
    let row = sqlx::query_as::<_, ChatMemberRow>(
        r#"
        SELECT chat_id, user_id, is_tg_admin, tg_admin_title, admin_checked_at, rating_muted
        FROM chat_members
        WHERE chat_id = $1 AND user_id = $2
        "#,
    )
    .bind(chat_id)
    .bind(user_id)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

pub async fn insert_message(pool: &PgPool, msg: &NewMessage<'_>) -> AppResult<()> {
    sqlx::query(
        r#"
        INSERT INTO messages (
            chat_id, message_id, message_thread_id, user_id, sender_chat_id,
            sender_name_cache, reply_to_message_id, forward_origin, text,
            entities, media_type, file_id, file_unique_id, media_group_id,
            special_payload, is_topic_message, created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
        ON CONFLICT (chat_id, message_id) DO UPDATE SET
            text = COALESCE(EXCLUDED.text, messages.text),
            entities = COALESCE(EXCLUDED.entities, messages.entities),
            file_id = COALESCE(EXCLUDED.file_id, messages.file_id),
            media_group_id = COALESCE(EXCLUDED.media_group_id, messages.media_group_id),
            special_payload = COALESCE(EXCLUDED.special_payload, messages.special_payload)
        "#,
    )
    .bind(msg.chat_id)
    .bind(msg.message_id)
    .bind(msg.message_thread_id)
    .bind(msg.user_id)
    .bind(msg.sender_chat_id)
    .bind(msg.sender_name_cache)
    .bind(msg.reply_to_message_id)
    .bind(&msg.forward_origin)
    .bind(msg.text)
    .bind(&msg.entities)
    .bind(msg.media_type)
    .bind(msg.file_id)
    .bind(msg.file_unique_id)
    .bind(msg.media_group_id)
    .bind(&msg.special_payload)
    .bind(msg.is_topic_message)
    .bind(msg.created_at)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn apply_message_edit(pool: &PgPool, edit: &EditedMessage<'_>) -> AppResult<()> {
    let msg = &edit.message;
    sqlx::query(
        r#"
        INSERT INTO messages (
            chat_id, message_id, message_thread_id, user_id, sender_chat_id,
            sender_name_cache, reply_to_message_id, forward_origin, text,
            entities, media_type, file_id, file_unique_id, media_group_id,
            special_payload, is_topic_message, created_at, edited_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)
        ON CONFLICT (chat_id, message_id) DO UPDATE SET
            text = EXCLUDED.text,
            entities = EXCLUDED.entities,
            media_type = EXCLUDED.media_type,
            file_id = EXCLUDED.file_id,
            file_unique_id = EXCLUDED.file_unique_id,
            special_payload = EXCLUDED.special_payload,
            message_thread_id = CASE WHEN messages.migrated_history THEN EXCLUDED.message_thread_id ELSE messages.message_thread_id END,
            user_id = CASE WHEN messages.migrated_history THEN EXCLUDED.user_id ELSE messages.user_id END,
            sender_chat_id = CASE WHEN messages.migrated_history THEN EXCLUDED.sender_chat_id ELSE messages.sender_chat_id END,
            sender_name_cache = CASE WHEN messages.migrated_history THEN EXCLUDED.sender_name_cache ELSE messages.sender_name_cache END,
            reply_to_message_id = CASE WHEN messages.migrated_history THEN EXCLUDED.reply_to_message_id ELSE messages.reply_to_message_id END,
            forward_origin = CASE WHEN messages.migrated_history THEN EXCLUDED.forward_origin ELSE messages.forward_origin END,
            media_group_id = CASE WHEN messages.migrated_history THEN EXCLUDED.media_group_id ELSE messages.media_group_id END,
            is_topic_message = CASE WHEN messages.migrated_history THEN EXCLUDED.is_topic_message ELSE messages.is_topic_message END,
            created_at = CASE WHEN messages.migrated_history THEN EXCLUDED.created_at ELSE messages.created_at END,
            edited_at = EXCLUDED.edited_at,
            migrated_history = FALSE
        WHERE messages.migrated_history OR messages.edited_at IS NULL OR messages.edited_at <= EXCLUDED.edited_at
        "#,
    )
    .bind(msg.chat_id)
    .bind(msg.message_id)
    .bind(msg.message_thread_id)
    .bind(msg.user_id)
    .bind(msg.sender_chat_id)
    .bind(msg.sender_name_cache)
    .bind(msg.reply_to_message_id)
    .bind(&msg.forward_origin)
    .bind(msg.text)
    .bind(&msg.entities)
    .bind(msg.media_type)
    .bind(msg.file_id)
    .bind(msg.file_unique_id)
    .bind(msg.media_group_id)
    .bind(&msg.special_payload)
    .bind(msg.is_topic_message)
    .bind(msg.created_at)
    .bind(edit.edited_at)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn get_message(
    pool: &PgPool,
    chat_id: i64,
    message_id: i32,
) -> AppResult<Option<ArchivedMessage>> {
    let row = sqlx::query_as::<_, ArchivedMessage>(
        r#"
        SELECT id, chat_id, message_id, message_thread_id, user_id, sender_chat_id,
               sender_name_cache, reply_to_message_id, forward_origin, text, entities,
               media_type, file_id, file_unique_id, media_group_id, special_payload,
               is_topic_message, created_at
        FROM messages
        WHERE chat_id = $1 AND message_id = $2
        "#,
    )
    .bind(chat_id)
    .bind(message_id)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

pub async fn get_messages_forward(
    pool: &PgPool,
    chat_id: i64,
    start_message_id: i32,
    filter_by_thread: bool,
    thread_id: Option<i32>,
    limit: i64,
) -> AppResult<Vec<ArchivedMessage>> {
    let rows = sqlx::query_as::<_, ArchivedMessage>(
        r#"
        WITH candidates AS (
            SELECT messages.*,
                   COALESCE(NULLIF(media_group_id, ''), 'm:' || message_id::TEXT) AS bubble_key
            FROM messages
            WHERE chat_id = $1
              AND message_id >= $2
              AND (NOT $3::BOOLEAN OR message_thread_id IS NOT DISTINCT FROM $4)
            ORDER BY message_id ASC
            LIMIT ($5 * 10 + 10)
        ),
        bubbles AS (
            SELECT bubble_key
            FROM candidates
            GROUP BY bubble_key
            ORDER BY MIN(message_id) ASC
            LIMIT $5
        )
        SELECT candidates.*
        FROM candidates JOIN bubbles USING (bubble_key)
        ORDER BY message_id ASC
        "#,
    )
    .bind(chat_id)
    .bind(start_message_id)
    .bind(filter_by_thread)
    .bind(thread_id)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

pub async fn get_messages_backward(
    pool: &PgPool,
    chat_id: i64,
    end_message_id: i32,
    filter_by_thread: bool,
    thread_id: Option<i32>,
    limit: i64,
) -> AppResult<Vec<ArchivedMessage>> {
    let rows = sqlx::query_as::<_, ArchivedMessage>(
        r#"
        WITH candidates AS (
            SELECT messages.*,
                   COALESCE(NULLIF(media_group_id, ''), 'm:' || message_id::TEXT) AS bubble_key
            FROM messages
            WHERE chat_id = $1
              AND message_id <= $2
              AND (NOT $3::BOOLEAN OR message_thread_id IS NOT DISTINCT FROM $4)
            ORDER BY message_id DESC
            LIMIT ($5 * 10 + 10)
        ),
        bubbles AS (
            SELECT bubble_key
            FROM candidates
            GROUP BY bubble_key
            ORDER BY MAX(message_id) DESC
            LIMIT $5
        )
        SELECT candidates.*
        FROM candidates JOIN bubbles USING (bubble_key)
        ORDER BY message_id ASC
        "#,
    )
    .bind(chat_id)
    .bind(end_message_id)
    .bind(filter_by_thread)
    .bind(thread_id)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

pub async fn get_album_messages(
    pool: &PgPool,
    chat_id: i64,
    media_group_id: &str,
    limit: i64,
) -> AppResult<Vec<ArchivedMessage>> {
    let rows = sqlx::query_as::<_, ArchivedMessage>(
        r#"
        SELECT id, chat_id, message_id, message_thread_id, user_id, sender_chat_id,
               sender_name_cache, reply_to_message_id, forward_origin, text, entities,
               media_type, file_id, file_unique_id, media_group_id, special_payload,
               is_topic_message, created_at
        FROM messages
        WHERE chat_id = $1 AND media_group_id = $2
        ORDER BY message_id ASC
        LIMIT $3
        "#,
    )
    .bind(chat_id)
    .bind(media_group_id)
    .bind(limit.clamp(1, 10))
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

pub async fn upsert_forum_topic(
    pool: &PgPool,
    chat_id: i64,
    thread_id: i32,
    name: &str,
) -> AppResult<()> {
    let clean = name.trim();
    if clean.is_empty() {
        return Ok(());
    }
    sqlx::query(
        r#"
        INSERT INTO forum_topics (chat_id, thread_id, name, updated_at)
        VALUES ($1, $2, $3, NOW())
        ON CONFLICT (chat_id, thread_id) DO UPDATE SET
            name = EXCLUDED.name,
            updated_at = NOW()
        "#,
    )
    .bind(chat_id)
    .bind(thread_id)
    .bind(clean)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn get_forum_topics_map(
    pool: &PgPool,
    chat_id: i64,
    thread_ids: &[i32],
) -> AppResult<HashMap<i32, String>> {
    if thread_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows: Vec<(i32, String)> = sqlx::query_as(
        r#"
        SELECT thread_id, name
        FROM forum_topics
        WHERE chat_id = $1 AND thread_id = ANY($2)
        "#,
    )
    .bind(chat_id)
    .bind(thread_ids)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().collect())
}

pub async fn get_recent_messages(
    pool: &PgPool,
    chat_id: i64,
    since: DateTime<Utc>,
    limit: i64,
) -> AppResult<Vec<ArchivedMessage>> {
    let rows = sqlx::query_as::<_, ArchivedMessage>(
        r#"
        SELECT id, chat_id, message_id, message_thread_id, user_id, sender_chat_id,
               sender_name_cache, reply_to_message_id, forward_origin, text, entities,
               media_type, file_id, file_unique_id, media_group_id, special_payload,
               is_topic_message, created_at
        FROM messages
        WHERE chat_id = $1 AND created_at >= $2
        ORDER BY message_id ASC
        LIMIT $3
        "#,
    )
    .bind(chat_id)
    .bind(since)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

pub async fn get_messages_by_ids(
    pool: &PgPool,
    chat_id: i64,
    ids: &[i32],
) -> AppResult<Vec<ArchivedMessage>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query_as::<_, ArchivedMessage>(
        r#"
        SELECT id, chat_id, message_id, message_thread_id, user_id, sender_chat_id,
               sender_name_cache, reply_to_message_id, forward_origin, text, entities,
               media_type, file_id, file_unique_id, media_group_id, special_payload,
               is_topic_message, created_at
        FROM messages
        WHERE chat_id = $1 AND message_id = ANY($2)
        "#,
    )
    .bind(chat_id)
    .bind(ids)
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

pub async fn get_user(pool: &PgPool, user_id: i64) -> AppResult<Option<UserRow>> {
    let row = sqlx::query_as::<_, UserRow>(
        r#"
        SELECT user_id, username, first_name, last_name, is_bot
        FROM users
        WHERE user_id = $1
        "#,
    )
    .bind(user_id)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

pub async fn get_users_map(pool: &PgPool, user_ids: &[i64]) -> AppResult<HashMap<i64, UserRow>> {
    if user_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = sqlx::query_as::<_, UserRow>(
        r#"
        SELECT user_id, username, first_name, last_name, is_bot
        FROM users
        WHERE user_id = ANY($1)
        "#,
    )
    .bind(user_ids)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|u| (u.user_id, u)).collect())
}

pub async fn find_user_by_username(
    pool: &PgPool,
    chat_id: i64,
    username: &str,
) -> AppResult<Option<UserRow>> {
    let clean = username.trim().trim_start_matches('@');
    if clean.is_empty() {
        return Ok(None);
    }
    let row = sqlx::query_as::<_, UserRow>(
        r#"
        SELECT u.user_id, u.username, u.first_name, u.last_name, u.is_bot
        FROM users u
        LEFT JOIN chat_members cm
          ON cm.user_id = u.user_id AND cm.chat_id = $1
        WHERE LOWER(u.username) = LOWER($2)
        ORDER BY (cm.user_id IS NOT NULL) DESC, u.updated_at DESC
        LIMIT 1
        "#,
    )
    .bind(chat_id)
    .bind(clean)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

pub async fn get_chat_title(pool: &PgPool, chat_id: i64) -> AppResult<Option<String>> {
    let title =
        sqlx::query_scalar::<_, Option<String>>("SELECT title FROM chats WHERE chat_id = $1")
            .bind(chat_id)
            .fetch_optional(pool)
            .await?
            .flatten();
    Ok(title)
}

/// Atomically and idempotently migrate all chat-scoped PostgreSQL state when Telegram upgrades a
/// basic group (`old_chat_id`) to a supergroup (`new_chat_id`).
///
/// Safe even if both `migrate_to_chat_id` and `migrate_from_chat_id` arrive out of order or if
/// early messages in `new_chat_id` already created rows before migration ran.
pub async fn migrate_chat_id(
    pool: &PgPool,
    old_chat_id: i64,
    new_chat_id: i64,
    gif_approval_score: i32,
) -> AppResult<bool> {
    if old_chat_id == new_chat_id {
        return Ok(false);
    }

    let mut tx = pool.begin().await?;
    let (lock_a, lock_b) = if old_chat_id < new_chat_id {
        (old_chat_id, new_chat_id)
    } else {
        (new_chat_id, old_chat_id)
    };
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(lock_a)
        .execute(&mut *tx)
        .await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(lock_b)
        .execute(&mut *tx)
        .await?;

    let already = sqlx::query_scalar::<_, i64>(
        "SELECT new_chat_id FROM chat_migrations WHERE old_chat_id = $1",
    )
    .bind(old_chat_id)
    .fetch_optional(&mut *tx)
    .await?;
    if already.is_some() {
        tx.commit().await?;
        return Ok(false);
    }

    // 1. Copy/merge parent `chats` row BEFORE touching `chat_members` (FK ON DELETE CASCADE)
    sqlx::query(
        r#"
        INSERT INTO chats (
            chat_id, chat_type, title, username, is_forum,
            rating_enabled, gif_enabled, nofuck_hardcore, custom_rep_triggers, command_cooldowns, created_at, updated_at,
            bot_status, bot_is_admin, bot_status_updated_at,
            release_notifications, release_notification_version
        )
        SELECT $2, 'supergroup', title, username, is_forum,
               rating_enabled, gif_enabled, nofuck_hardcore, custom_rep_triggers, command_cooldowns, created_at, NOW(),
               bot_status, bot_is_admin, bot_status_updated_at,
               release_notifications, release_notification_version
        FROM chats
        WHERE chat_id = $1
        ON CONFLICT (chat_id) DO UPDATE SET
            chat_type = 'supergroup',
            title = COALESCE(chats.title, EXCLUDED.title),
            username = COALESCE(chats.username, EXCLUDED.username),
            rating_enabled = EXCLUDED.rating_enabled,
            gif_enabled = EXCLUDED.gif_enabled,
            nofuck_hardcore = EXCLUDED.nofuck_hardcore,
            custom_rep_triggers = chats.custom_rep_triggers OR EXCLUDED.custom_rep_triggers,
            command_cooldowns = COALESCE(chats.command_cooldowns, EXCLUDED.command_cooldowns),
            bot_status = CASE WHEN chats.bot_status_updated_at IS NULL
                              THEN EXCLUDED.bot_status ELSE chats.bot_status END,
            bot_is_admin = CASE WHEN chats.bot_status_updated_at IS NULL
                                THEN EXCLUDED.bot_is_admin ELSE chats.bot_is_admin END,
            bot_status_updated_at = COALESCE(chats.bot_status_updated_at, EXCLUDED.bot_status_updated_at),
            release_notifications = CASE WHEN chats.release_notification_version IS NULL
                                         THEN EXCLUDED.release_notifications ELSE chats.release_notifications END,
            release_notification_version = GREATEST(chats.release_notification_version, EXCLUDED.release_notification_version),
            created_at = LEAST(chats.created_at, EXCLUDED.created_at),
            updated_at = NOW()
        "#,
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .execute(&mut *tx)
    .await?;

    sqlx::query("INSERT INTO chats (chat_id, chat_type) VALUES ($1, 'supergroup') ON CONFLICT (chat_id) DO NOTHING")
        .bind(new_chat_id)
        .execute(&mut *tx)
        .await?;

    // 2. Migrate `chat_members` safely before deleting old `chats` row
    sqlx::query(
        r#"
        INSERT INTO chat_members (
            chat_id, user_id, is_tg_admin, tg_admin_title,
            admin_checked_at, rating_muted, last_seen_at
        )
        SELECT $2, user_id, is_tg_admin, tg_admin_title,
               admin_checked_at, rating_muted, last_seen_at
        FROM chat_members
        WHERE chat_id = $1
        ON CONFLICT (chat_id, user_id) DO UPDATE SET
            is_tg_admin = chat_members.is_tg_admin OR EXCLUDED.is_tg_admin,
            tg_admin_title = COALESCE(chat_members.tg_admin_title, EXCLUDED.tg_admin_title),
            admin_checked_at = GREATEST(chat_members.admin_checked_at, EXCLUDED.admin_checked_at),
            rating_muted = chat_members.rating_muted OR EXCLUDED.rating_muted,
            last_seen_at = GREATEST(chat_members.last_seen_at, EXCLUDED.last_seen_at)
        "#,
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM chat_members WHERE chat_id = $1")
        .bind(old_chat_id)
        .execute(&mut *tx)
        .await?;

    // 3. Preserve sticker packs and quote settings (collision-proof on pack_index)
    let existing_new_max = sqlx::query_scalar::<_, i32>(
        "SELECT COALESCE(MAX(pack_index), 0)::INTEGER FROM sticker_packs WHERE chat_id = $1",
    )
    .bind(new_chat_id)
    .fetch_one(&mut *tx)
    .await?;
    if existing_new_max == 0 {
        sqlx::query("UPDATE sticker_packs SET chat_id = $2 WHERE chat_id = $1")
            .bind(old_chat_id)
            .bind(new_chat_id)
            .execute(&mut *tx)
            .await?;
    } else {
        sqlx::query(
            r#"
            UPDATE sticker_packs
            SET chat_id = $2,
                pack_index = pack_index + $3,
                is_active = FALSE
            WHERE chat_id = $1
            "#,
        )
        .bind(old_chat_id)
        .bind(new_chat_id)
        .bind(existing_new_max)
        .execute(&mut *tx)
        .await?;
    }
    sqlx::query("UPDATE sticker_pack_items SET source_chat_id = $2 WHERE source_chat_id = $1")
        .bind(old_chat_id)
        .bind(new_chat_id)
        .execute(&mut *tx)
        .await?;

    sqlx::query(
        r#"
        INSERT INTO quote_settings (
            scope_id, output_format, scale, include_reply, include_media,
            smart_crop, show_role_badge, sticker_emoji, active_pack_id,
            bubble_style, backdrop_style, partial_quote_mode, show_topic_badge, updated_at
        )
        SELECT $2, output_format, scale, include_reply, include_media,
               smart_crop, show_role_badge, sticker_emoji, active_pack_id,
               bubble_style, backdrop_style, partial_quote_mode, show_topic_badge, updated_at
        FROM quote_settings
        WHERE scope_id = $1
        ON CONFLICT (scope_id) DO NOTHING
        "#,
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM quote_settings WHERE scope_id = $1")
        .bind(old_chat_id)
        .execute(&mut *tx)
        .await?;

    sqlx::query(
        r#"
        INSERT INTO forum_topics (chat_id, thread_id, name, updated_at)
        SELECT $2, thread_id, name, updated_at
        FROM forum_topics
        WHERE chat_id = $1
        ON CONFLICT (chat_id, thread_id) DO UPDATE SET
            name = COALESCE(forum_topics.name, EXCLUDED.name),
            updated_at = GREATEST(forum_topics.updated_at, EXCLUDED.updated_at)
        "#,
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM forum_topics WHERE chat_id = $1")
        .bind(old_chat_id)
        .execute(&mut *tx)
        .await?;

    sqlx::query(
        r#"
        INSERT INTO sticker_usage (
            chat_id, file_unique_id, file_id, set_name, emoji,
            is_animated, is_video, use_count, last_used_at
        )
        SELECT $2, file_unique_id, file_id, set_name, emoji,
               is_animated, is_video, use_count, last_used_at
        FROM sticker_usage
        WHERE chat_id = $1
        ON CONFLICT (chat_id, file_unique_id) DO UPDATE SET
            file_id = EXCLUDED.file_id,
            set_name = COALESCE(sticker_usage.set_name, EXCLUDED.set_name),
            emoji = COALESCE(sticker_usage.emoji, EXCLUDED.emoji),
            use_count = sticker_usage.use_count + EXCLUDED.use_count,
            last_used_at = GREATEST(sticker_usage.last_used_at, EXCLUDED.last_used_at)
        "#,
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM sticker_usage WHERE chat_id = $1")
        .bind(old_chat_id)
        .execute(&mut *tx)
        .await?;

    // 4. Archive & analytics (supergroup message IDs restart at 1, so skip colliding IDs safely)
    sqlx::query(
        r#"
        INSERT INTO messages (
            chat_id, message_id, message_thread_id, user_id, sender_chat_id,
            sender_name_cache, reply_to_message_id, forward_origin, text, entities,
            media_type, file_id, file_unique_id, media_group_id, special_payload,
            is_topic_message, created_at, edited_at, migrated_history
        )
        SELECT $2, message_id, message_thread_id, user_id,
               CASE WHEN sender_chat_id = $1 THEN $2 ELSE sender_chat_id END,
               sender_name_cache, reply_to_message_id, forward_origin, text, entities,
               media_type, file_id, file_unique_id, media_group_id, special_payload,
               is_topic_message, created_at, edited_at, TRUE
        FROM messages
        WHERE chat_id = $1
        ON CONFLICT (chat_id, message_id) DO NOTHING
        "#,
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM messages WHERE chat_id = $1")
        .bind(old_chat_id)
        .execute(&mut *tx)
        .await?;

    sqlx::query(
        r#"
        INSERT INTO word_stats (chat_id, user_id, word, cnt, last_used_at)
        SELECT $2, user_id, word, cnt, last_used_at
        FROM word_stats
        WHERE chat_id = $1
        ON CONFLICT (chat_id, user_id, word) DO UPDATE SET
            cnt = word_stats.cnt + EXCLUDED.cnt,
            last_used_at = GREATEST(word_stats.last_used_at, EXCLUDED.last_used_at)
        "#,
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM word_stats WHERE chat_id = $1")
        .bind(old_chat_id)
        .execute(&mut *tx)
        .await?;

    sqlx::query(
        r#"
        INSERT INTO chat_word_stats (chat_id, word, cnt)
        SELECT $2, word, cnt
        FROM chat_word_stats
        WHERE chat_id = $1
        ON CONFLICT (chat_id, word) DO UPDATE SET
            cnt = chat_word_stats.cnt + EXCLUDED.cnt
        "#,
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM chat_word_stats WHERE chat_id = $1")
        .bind(old_chat_id)
        .execute(&mut *tx)
        .await?;

    sqlx::query(
        r#"
        INSERT INTO user_chat_counters (
            chat_id, user_id, msg_count, word_count, char_count, emoji_count, command_count,
            photo_count, video_count, voice_count, video_note_count, sticker_count, gif_count,
            doc_count, reply_count, forward_count, last_msg_at
        )
        SELECT $2, user_id, msg_count, word_count, char_count, emoji_count, command_count,
               photo_count, video_count, voice_count, video_note_count, sticker_count, gif_count,
               doc_count, reply_count, forward_count, last_msg_at
        FROM user_chat_counters
        WHERE chat_id = $1
        ON CONFLICT (chat_id, user_id) DO UPDATE SET
            msg_count = user_chat_counters.msg_count + EXCLUDED.msg_count,
            word_count = user_chat_counters.word_count + EXCLUDED.word_count,
            char_count = user_chat_counters.char_count + EXCLUDED.char_count,
            emoji_count = user_chat_counters.emoji_count + EXCLUDED.emoji_count,
            command_count = user_chat_counters.command_count + EXCLUDED.command_count,
            photo_count = user_chat_counters.photo_count + EXCLUDED.photo_count,
            video_count = user_chat_counters.video_count + EXCLUDED.video_count,
            voice_count = user_chat_counters.voice_count + EXCLUDED.voice_count,
            video_note_count = user_chat_counters.video_note_count + EXCLUDED.video_note_count,
            sticker_count = user_chat_counters.sticker_count + EXCLUDED.sticker_count,
            gif_count = user_chat_counters.gif_count + EXCLUDED.gif_count,
            doc_count = user_chat_counters.doc_count + EXCLUDED.doc_count,
            reply_count = user_chat_counters.reply_count + EXCLUDED.reply_count,
            forward_count = user_chat_counters.forward_count + EXCLUDED.forward_count,
            last_msg_at = GREATEST(user_chat_counters.last_msg_at, EXCLUDED.last_msg_at)
        "#,
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM user_chat_counters WHERE chat_id = $1")
        .bind(old_chat_id)
        .execute(&mut *tx)
        .await?;

    // 5. Reputation
    sqlx::query("DELETE FROM rep_reaction_votes WHERE chat_id = $1")
        .bind(old_chat_id)
        .execute(&mut *tx)
        .await?;

    sqlx::query(
        r#"
        INSERT INTO rep_balances (
            chat_id, user_id, balance, given_pos, given_neg, recv_pos, recv_neg, last_given_at
        )
        SELECT $2, user_id, balance, given_pos, given_neg, recv_pos, recv_neg, last_given_at
        FROM rep_balances
        WHERE chat_id = $1
        ON CONFLICT (chat_id, user_id) DO UPDATE SET
            balance = rep_balances.balance + EXCLUDED.balance,
            given_pos = rep_balances.given_pos + EXCLUDED.given_pos,
            given_neg = rep_balances.given_neg + EXCLUDED.given_neg,
            recv_pos = rep_balances.recv_pos + EXCLUDED.recv_pos,
            recv_neg = rep_balances.recv_neg + EXCLUDED.recv_neg,
            last_given_at = GREATEST(rep_balances.last_given_at, EXCLUDED.last_given_at)
        "#,
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM rep_balances WHERE chat_id = $1")
        .bind(old_chat_id)
        .execute(&mut *tx)
        .await?;

    sqlx::query(
        r#"
        INSERT INTO rep_cooldowns (chat_id, giver_id, target_id, cooldown_until, last_delta, updated_at)
        SELECT $2, giver_id, target_id, cooldown_until, last_delta, updated_at
        FROM rep_cooldowns
        WHERE chat_id = $1
        ON CONFLICT (chat_id, giver_id, target_id) DO UPDATE SET
            last_delta = CASE WHEN rep_cooldowns.cooldown_until < EXCLUDED.cooldown_until
                              THEN EXCLUDED.last_delta ELSE rep_cooldowns.last_delta END,
            cooldown_until = GREATEST(rep_cooldowns.cooldown_until, EXCLUDED.cooldown_until),
            updated_at = NOW()
        "#,
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM rep_cooldowns WHERE chat_id = $1")
        .bind(old_chat_id)
        .execute(&mut *tx)
        .await?;

    sqlx::query(
        r#"
        INSERT INTO rep_triggers (chat_id, trigger_text, delta, is_emoji)
        SELECT $2, trigger_text, delta, is_emoji
        FROM rep_triggers
        WHERE chat_id = $1
        ON CONFLICT (chat_id, trigger_text, delta, is_emoji) DO NOTHING
        "#,
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM rep_triggers WHERE chat_id = $1")
        .bind(old_chat_id)
        .execute(&mut *tx)
        .await?;

    sqlx::query("UPDATE rep_ledger SET chat_id = $2 WHERE chat_id = $1")
        .bind(old_chat_id)
        .bind(new_chat_id)
        .execute(&mut *tx)
        .await?;

    // 6. Toxic & Nofuck
    sqlx::query(
        r#"
        INSERT INTO toxic_state (
            chat_id, current_user_id, assigned_by_user_id, assigned_at,
            cooldown_until, last_event_kind, updated_at
        )
        SELECT $2, current_user_id, assigned_by_user_id, assigned_at,
               cooldown_until, last_event_kind, updated_at
        FROM toxic_state
        WHERE chat_id = $1
        ON CONFLICT (chat_id) DO NOTHING
        "#,
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM toxic_state WHERE chat_id = $1")
        .bind(old_chat_id)
        .execute(&mut *tx)
        .await?;

    sqlx::query(
        r#"
        INSERT INTO toxic_user_stats (
            chat_id, user_id, times_crowned, total_secs_held, steals,
            backfires, contagions, knockoffs, user_cooldown_until
        )
        SELECT $2, user_id, times_crowned, total_secs_held, steals,
               backfires, contagions, knockoffs, user_cooldown_until
        FROM toxic_user_stats
        WHERE chat_id = $1
        ON CONFLICT (chat_id, user_id) DO UPDATE SET
            times_crowned = toxic_user_stats.times_crowned + EXCLUDED.times_crowned,
            total_secs_held = toxic_user_stats.total_secs_held + EXCLUDED.total_secs_held,
            steals = toxic_user_stats.steals + EXCLUDED.steals,
            backfires = toxic_user_stats.backfires + EXCLUDED.backfires,
            contagions = toxic_user_stats.contagions + EXCLUDED.contagions,
            knockoffs = toxic_user_stats.knockoffs + EXCLUDED.knockoffs,
            user_cooldown_until = GREATEST(toxic_user_stats.user_cooldown_until, EXCLUDED.user_cooldown_until)
        "#,
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM toxic_user_stats WHERE chat_id = $1")
        .bind(old_chat_id)
        .execute(&mut *tx)
        .await?;

    sqlx::query("UPDATE toxic_events SET chat_id = $2 WHERE chat_id = $1")
        .bind(old_chat_id)
        .bind(new_chat_id)
        .execute(&mut *tx)
        .await?;

    sqlx::query(
        r#"
        INSERT INTO nofuck_challenges (
            chat_id, user_id, active, started_at, best_secs, attempts, violations, updated_at
        )
        SELECT $2, user_id, active, started_at, best_secs, attempts, violations, updated_at
        FROM nofuck_challenges
        WHERE chat_id = $1
        ON CONFLICT (chat_id, user_id) DO UPDATE SET
            active = nofuck_challenges.active OR EXCLUDED.active,
            started_at = COALESCE(nofuck_challenges.started_at, EXCLUDED.started_at),
            best_secs = GREATEST(nofuck_challenges.best_secs, EXCLUDED.best_secs),
            attempts = nofuck_challenges.attempts + EXCLUDED.attempts,
            violations = nofuck_challenges.violations + EXCLUDED.violations,
            updated_at = NOW()
        "#,
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM nofuck_challenges WHERE chat_id = $1")
        .bind(old_chat_id)
        .execute(&mut *tx)
        .await?;

    // 7. Media pool: preserve IDs for non-colliding rows (keeps media_votes & bot_sent_media FKs intact)
    sqlx::query(
        r#"
        UPDATE media_pool old_m
        SET source_chat_id = $2
        WHERE old_m.source_chat_id = $1
          AND NOT EXISTS (
              SELECT 1 FROM media_pool new_m
              WHERE new_m.source_chat_id = $2
                AND new_m.file_unique_id = old_m.file_unique_id
          )
        "#,
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .execute(&mut *tx)
    .await?;

    // Merge usage_count on any duplicate media_pool rows that already landed in `new_chat_id`
    let merged_media = sqlx::query_scalar::<_, i64>(
        r#"
        UPDATE media_pool new_m
        SET usage_count = new_m.usage_count + old_m.usage_count,
            updated_at = NOW()
        FROM media_pool old_m
        WHERE old_m.source_chat_id = $1
          AND new_m.source_chat_id = $2
          AND new_m.file_unique_id = old_m.file_unique_id
        RETURNING new_m.id
        "#,
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .fetch_all(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        INSERT INTO media_votes (media_id, user_id, vote, created_at)
        SELECT new_m.id, mv.user_id, mv.vote, mv.created_at
        FROM media_votes mv
        JOIN media_pool old_m ON old_m.id = mv.media_id
        JOIN media_pool new_m
          ON new_m.source_chat_id = $2 AND new_m.file_unique_id = old_m.file_unique_id
        WHERE old_m.source_chat_id = $1
        ON CONFLICT (media_id, user_id) DO NOTHING
        "#,
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .execute(&mut *tx)
    .await?;
    if !merged_media.is_empty() {
        super::media_pool::recount_votes(&mut tx, &merged_media, gif_approval_score).await?;
    }

    sqlx::query("DELETE FROM media_pool WHERE source_chat_id = $1")
        .bind(old_chat_id)
        .execute(&mut *tx)
        .await?;

    sqlx::query(
        r#"
        INSERT INTO bot_sent_media (chat_id, message_id, media_id, created_at)
        SELECT $2, message_id, media_id, created_at
        FROM bot_sent_media
        WHERE chat_id = $1
        ON CONFLICT (chat_id, message_id) DO NOTHING
        "#,
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM bot_sent_media WHERE chat_id = $1")
        .bind(old_chat_id)
        .execute(&mut *tx)
        .await?;

    // 8. Record idempotency row and retire old `chats` row
    sqlx::query(
        "INSERT INTO chat_migrations (old_chat_id, new_chat_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
    )
    .bind(old_chat_id)
    .bind(new_chat_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM chats WHERE chat_id = $1")
        .bind(old_chat_id)
        .execute(&mut *tx)
        .await?;

    tx.commit().await?;
    Ok(true)
}
