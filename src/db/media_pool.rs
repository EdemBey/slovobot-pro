use rand::RngExt;
use sqlx::{FromRow, PgPool};

use crate::error::AppResult;

#[derive(Debug, Clone, FromRow)]
pub struct MediaPoolItem {
    pub id: i64,
    pub pool_kind: String,
    pub file_unique_id: String,
    pub file_id: String,
    pub status: String,
    pub usage_count: i64,
    pub score: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct MediaVoteOutcome {
    pub media_id: i64,
    pub pool_kind: String,
    pub new_status: String,
    pub score: i32,
}

pub async fn index_media(
    pool: &PgPool,
    pool_kind: &str,
    file_unique_id: &str,
    file_id: &str,
    source_chat_id: i64,
    added_by_user_id: Option<i64>,
) -> AppResult<()> {
    sqlx::query(
        r#"
        INSERT INTO media_pool (pool_kind, file_unique_id, file_id, source_chat_id, added_by_user_id)
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (source_chat_id, file_unique_id) DO UPDATE SET
            file_id = EXCLUDED.file_id,
            usage_count = media_pool.usage_count + 1,
            updated_at = NOW()
        "#,
    )
    .bind(pool_kind)
    .bind(file_unique_id)
    .bind(file_id)
    .bind(source_chat_id)
    .bind(added_by_user_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Apply the configured threshold before serving updates. Keep indexed status
/// lookups on the read path and repair legacy negative scores in small batches.
pub async fn reconcile_statuses(
    conn: &mut sqlx::PgConnection,
    gif_approval_score: i32,
) -> AppResult<()> {
    let mut cursor = 0_i64;
    loop {
        let last: Option<i64> = sqlx::query_scalar(
            r#"
            WITH classified AS (
                SELECT id, score, status,
                       CASE WHEN score < 0 THEN 'banned'
                            WHEN score >= CASE WHEN pool_kind = 'gif' THEN $2 ELSE 1 END THEN 'approved'
                            ELSE 'unreviewed' END AS expected
                FROM media_pool WHERE id > $1 AND status <> 'banned'
            ), batch AS (
                SELECT * FROM classified WHERE status <> expected ORDER BY id LIMIT 1000
            ), changed AS (
                UPDATE media_pool p SET status = b.expected, updated_at = NOW()
                FROM batch b WHERE p.id = b.id AND p.score = b.score AND p.status = b.status
                RETURNING p.id
            )
            SELECT MAX(id) FROM changed
            "#,
        )
        .bind(cursor)
        .bind(gif_approval_score)
        .fetch_one(&mut *conn)
        .await?;
        let Some(last) = last else {
            return Ok(());
        };
        cursor = last;
    }
}

pub async fn fetch_gifs(
    pool: &PgPool,
    scope_chat_id: Option<i64>,
    approved_only: bool,
    limit: i64,
) -> AppResult<Vec<MediaPoolItem>> {
    let status = if approved_only {
        "approved"
    } else {
        "unreviewed"
    };
    let pivot: f64 = rand::rng().random();
    let rows = if let Some(chat_id) = scope_chat_id {
        sqlx::query_as::<_, MediaPoolItem>(
            r#"
            SELECT id, pool_kind, file_unique_id, file_id, status, usage_count, score
            FROM (
                (
                    SELECT id, pool_kind, file_unique_id, file_id, status, usage_count, score, 0 AS grp, rand_key
                    FROM media_pool
                    WHERE pool_kind = 'gif' AND status = $1 AND source_chat_id = $2 AND rand_key >= $3
                    ORDER BY rand_key ASC
                    LIMIT $4
                )
                UNION ALL
                (
                    SELECT id, pool_kind, file_unique_id, file_id, status, usage_count, score, 1 AS grp, rand_key
                    FROM media_pool
                    WHERE pool_kind = 'gif' AND status = $1 AND source_chat_id = $2 AND rand_key < $3
                    ORDER BY rand_key ASC
                    LIMIT $4
                )
            ) sub
            ORDER BY grp ASC, rand_key ASC
            LIMIT $4
            "#,
        )
        .bind(status)
        .bind(chat_id)
        .bind(pivot)
        .bind(limit)
        .fetch_all(pool)
        .await?
    } else {
        sqlx::query_as::<_, MediaPoolItem>(
            r#"
            SELECT id, pool_kind, file_unique_id, file_id, status, usage_count, score
            FROM (
                (
                    SELECT id, pool_kind, file_unique_id, file_id, status, usage_count, score, 0 AS grp, rand_key
                    FROM media_pool
                    WHERE pool_kind = 'gif' AND status = $1 AND rand_key >= $2
                    ORDER BY rand_key ASC
                    LIMIT $3
                )
                UNION ALL
                (
                    SELECT id, pool_kind, file_unique_id, file_id, status, usage_count, score, 1 AS grp, rand_key
                    FROM media_pool
                    WHERE pool_kind = 'gif' AND status = $1 AND rand_key < $2
                    ORDER BY rand_key ASC
                    LIMIT $3
                )
            ) sub
            ORDER BY grp ASC, rand_key ASC
            LIMIT $3
            "#,
        )
        .bind(status)
        .bind(pivot)
        .bind(limit)
        .fetch_all(pool)
        .await?
    };
    Ok(rows)
}

pub async fn fetch_stickers(
    pool: &PgPool,
    scope_chat_id: Option<i64>,
    frequent_mode: bool,
    limit: i64,
) -> AppResult<Vec<MediaPoolItem>> {
    let rows = if frequent_mode {
        if let Some(chat_id) = scope_chat_id {
            sqlx::query_as::<_, MediaPoolItem>(
                r#"
                SELECT id, pool_kind, file_unique_id, file_id, status, usage_count, score
                FROM media_pool
                WHERE pool_kind = 'sticker'
                  AND status <> 'banned'
                  AND source_chat_id = $1
                ORDER BY rank_score DESC, rand_key ASC
                LIMIT $2
                "#,
            )
            .bind(chat_id)
            .bind(limit)
            .fetch_all(pool)
            .await?
        } else {
            sqlx::query_as::<_, MediaPoolItem>(
                r#"
                SELECT id, pool_kind, file_unique_id, file_id, status, usage_count, score
                FROM media_pool
                WHERE pool_kind = 'sticker'
                  AND status <> 'banned'
                ORDER BY rank_score DESC, rand_key ASC
                LIMIT $1
                "#,
            )
            .bind(limit)
            .fetch_all(pool)
            .await?
        }
    } else {
        let pivot: f64 = rand::rng().random();
        if let Some(chat_id) = scope_chat_id {
            sqlx::query_as::<_, MediaPoolItem>(
                r#"
                SELECT id, pool_kind, file_unique_id, file_id, status, usage_count, score
                FROM (
                    (
                        SELECT id, pool_kind, file_unique_id, file_id, status, usage_count, score, 0 AS grp, rand_key
                        FROM media_pool
                        WHERE pool_kind = 'sticker' AND status = 'unreviewed' AND source_chat_id = $1 AND rand_key >= $2
                        ORDER BY rand_key ASC
                        LIMIT $3
                    )
                    UNION ALL
                    (
                        SELECT id, pool_kind, file_unique_id, file_id, status, usage_count, score, 1 AS grp, rand_key
                        FROM media_pool
                        WHERE pool_kind = 'sticker' AND status = 'unreviewed' AND source_chat_id = $1 AND rand_key < $2
                        ORDER BY rand_key ASC
                        LIMIT $3
                    )
                ) sub
                ORDER BY grp ASC, rand_key ASC
                LIMIT $3
                "#,
            )
            .bind(chat_id)
            .bind(pivot)
            .bind(limit)
            .fetch_all(pool)
            .await?
        } else {
            sqlx::query_as::<_, MediaPoolItem>(
                r#"
                SELECT id, pool_kind, file_unique_id, file_id, status, usage_count, score
                FROM (
                    (
                        SELECT id, pool_kind, file_unique_id, file_id, status, usage_count, score, 0 AS grp, rand_key
                        FROM media_pool
                        WHERE pool_kind = 'sticker' AND status = 'unreviewed' AND rand_key >= $1
                        ORDER BY rand_key ASC
                        LIMIT $2
                    )
                    UNION ALL
                    (
                        SELECT id, pool_kind, file_unique_id, file_id, status, usage_count, score, 1 AS grp, rand_key
                        FROM media_pool
                        WHERE pool_kind = 'sticker' AND status = 'unreviewed' AND rand_key < $1
                        ORDER BY rand_key ASC
                        LIMIT $2
                    )
                ) sub
                ORDER BY grp ASC, rand_key ASC
                LIMIT $2
                "#,
            )
            .bind(pivot)
            .bind(limit)
            .fetch_all(pool)
            .await?
        }
    };
    Ok(rows)
}

pub async fn prune_old_sent_media(pool: &PgPool, max_age_days: i64) -> AppResult<u64> {
    let days = max_age_days.clamp(1, 3650) as i32;
    let res = sqlx::query(
        "DELETE FROM bot_sent_media WHERE created_at < NOW() - make_interval(days => $1)",
    )
    .bind(days)
    .execute(pool)
    .await?;
    Ok(res.rows_affected())
}

pub async fn record_bot_sent_media(
    pool: &PgPool,
    chat_id: i64,
    message_id: i32,
    media_id: i64,
) -> AppResult<()> {
    sqlx::query(
        r#"
        INSERT INTO bot_sent_media (chat_id, message_id, media_id)
        VALUES ($1, $2, $3)
        ON CONFLICT (chat_id, message_id) DO UPDATE SET
            media_id = EXCLUDED.media_id,
            created_at = NOW()
        "#,
    )
    .bind(chat_id)
    .bind(message_id)
    .bind(media_id)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn vote_on_sent_media(
    pool: &PgPool,
    chat_id: i64,
    replied_message_id: i32,
    user_id: i64,
    vote: i16,
    gif_approval_score: i32,
) -> AppResult<Option<MediaVoteOutcome>> {
    let mut tx = pool.begin().await?;
    // Different bot messages may refer to the same file. Serialize before changing
    // a vote so that the next tally sees the previous voter's committed change.
    let media_id = sqlx::query_scalar::<_, i64>(
        "SELECT p.id FROM bot_sent_media s JOIN media_pool p ON p.id = s.media_id
         WHERE s.chat_id = $1 AND s.message_id = $2 FOR NO KEY UPDATE OF p",
    )
    .bind(chat_id)
    .bind(replied_message_id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some(media_id) = media_id else {
        tx.rollback().await?;
        return Ok(None);
    };

    sqlx::query(
        r#"
        INSERT INTO media_votes (media_id, user_id, vote)
        VALUES ($1, $2, $3)
        ON CONFLICT (media_id, user_id) DO UPDATE SET
            vote = EXCLUDED.vote,
            created_at = NOW()
        "#,
    )
    .bind(media_id)
    .bind(user_id)
    .bind(vote)
    .execute(&mut *tx)
    .await?;

    let outcome = recount_votes(&mut tx, &[media_id], gif_approval_score)
        .await?
        .pop();
    tx.commit().await?;
    Ok(outcome)
}

/// The caller holds the affected media_pool rows until commit.
pub(super) async fn recount_votes(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    media_ids: &[i64],
    gif_approval_score: i32,
) -> AppResult<Vec<MediaVoteOutcome>> {
    let rows = sqlx::query_as::<_, MediaVoteOutcome>(
        r#"
        WITH tally AS (
            SELECT media_id, COUNT(*) FILTER (WHERE vote > 0)::int AS upvotes,
                   COUNT(*) FILTER (WHERE vote < 0)::int AS downvotes,
                   SUM(vote)::int AS score
            FROM media_votes WHERE media_id = ANY($1)
            GROUP BY media_id
        )
        UPDATE media_pool p
        SET upvotes = t.upvotes, downvotes = t.downvotes, score = t.score,
            status = CASE WHEN t.score < 0 THEN 'banned'
                          WHEN t.score >= CASE WHEN p.pool_kind = 'gif' THEN $2 ELSE 1 END THEN 'approved'
                          ELSE 'unreviewed' END,
            updated_at = NOW()
        FROM tally t WHERE p.id = t.media_id
        RETURNING p.id AS media_id, p.pool_kind, p.status AS new_status, p.score
        "#,
    )
    .bind(media_ids)
    .bind(gif_approval_score)
    .fetch_all(&mut **tx)
    .await?;
    Ok(rows)
}

pub async fn toggle_gif_enabled(pool: &PgPool, chat_id: i64) -> AppResult<bool> {
    let enabled = sqlx::query_scalar::<_, bool>(
        r#"
        UPDATE chats
        SET gif_enabled = NOT gif_enabled, updated_at = NOW()
        WHERE chat_id = $1
        RETURNING gif_enabled
        "#,
    )
    .bind(chat_id)
    .fetch_one(pool)
    .await?;
    Ok(enabled)
}

pub async fn is_gif_enabled(pool: &PgPool, chat_id: i64) -> AppResult<bool> {
    let enabled = sqlx::query_scalar::<_, bool>("SELECT gif_enabled FROM chats WHERE chat_id = $1")
        .bind(chat_id)
        .fetch_optional(pool)
        .await?
        .unwrap_or(true);
    Ok(enabled)
}
