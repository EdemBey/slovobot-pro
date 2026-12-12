use sqlx::PgPool;
use sqlx::types::Json;

use crate::config::ChatCooldownSettings;
use crate::error::AppResult;

pub async fn get_chat_cooldowns(pool: &PgPool, chat_id: i64) -> AppResult<ChatCooldownSettings> {
    let stored: Option<Option<Json<ChatCooldownSettings>>> =
        sqlx::query_scalar("SELECT command_cooldowns FROM chats WHERE chat_id = $1")
            .bind(chat_id)
            .fetch_optional(pool)
            .await?;
    Ok(stored.flatten().map(|j| j.0).unwrap_or_default())
}

pub async fn set_chat_cooldowns(
    pool: &PgPool,
    chat_id: i64,
    settings: &ChatCooldownSettings,
) -> AppResult<()> {
    let payload = (!settings.is_empty()).then(|| Json(settings.clone()));
    sqlx::query("UPDATE chats SET command_cooldowns = $2, updated_at = NOW() WHERE chat_id = $1")
        .bind(chat_id)
        .bind(payload)
        .execute(pool)
        .await?;
    Ok(())
}
