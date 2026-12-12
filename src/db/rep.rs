use chrono::{DateTime, Duration, Utc};
use sqlx::{FromRow, PgPool};

use crate::config::ReputationConfig;
use crate::error::AppResult;

pub const DEFAULT_POS_WORDS: &[&str] = &["+"];

pub const DEFAULT_POS_EMOJIS: &[&str] = &[];

pub const DEFAULT_NEG_WORDS: &[&str] = &["-"];

pub const DEFAULT_NEG_EMOJIS: &[&str] = &[];

#[derive(Debug, Clone, FromRow)]
pub struct RepTriggerRow {
    pub trigger_text: String,
    pub delta: i32,
    pub is_emoji: bool,
}

#[derive(Debug, Clone)]
pub struct ChatRepTriggers {
    pub pos_words: Vec<String>,
    pub neg_words: Vec<String>,
    pub pos_emojis: Vec<String>,
    pub neg_emojis: Vec<String>,
}

#[derive(Debug, Clone, FromRow)]
pub struct RatingEntry {
    pub user_id: i64,
    pub balance: i64,
    pub username: Option<String>,
    pub first_name: String,
    pub last_name: Option<String>,
}

impl RatingEntry {
    pub fn display_name(&self) -> String {
        match &self.last_name {
            Some(l) if !l.trim().is_empty() => format!("{} {}", self.first_name, l),
            _ => self.first_name.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RepChangeOutcome {
    Ignored,
    Applied {
        giver_balance: i64,
        target_balance: i64,
        delta: i32,
        self_cost: i32,
        cooldown_secs: i64,
    },
    Cooldown {
        remaining_secs: i64,
    },
    InsufficientSelfBalance {
        giver_balance: i64,
        required: i32,
    },
    /// The vote would take the recipient below zero. Nothing is recorded and no notice is sent.
    TargetBelowZero,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerEditOp {
    Set,
    Add,
    Remove,
}

pub async fn seed_default_triggers(pool: &PgPool) -> AppResult<()> {
    let mut tx = pool.begin().await?;
    for &w in DEFAULT_POS_WORDS {
        insert_trigger_tx(&mut tx, 0, w, 1, false).await?;
    }
    for &e in DEFAULT_POS_EMOJIS {
        insert_trigger_tx(&mut tx, 0, e, 1, true).await?;
    }
    for &w in DEFAULT_NEG_WORDS {
        insert_trigger_tx(&mut tx, 0, w, -1, false).await?;
    }
    for &e in DEFAULT_NEG_EMOJIS {
        insert_trigger_tx(&mut tx, 0, e, -1, true).await?;
    }
    tx.commit().await?;
    Ok(())
}

async fn insert_trigger_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    chat_id: i64,
    text: &str,
    delta: i32,
    is_emoji: bool,
) -> AppResult<()> {
    sqlx::query(
        r#"
        INSERT INTO rep_triggers (chat_id, trigger_text, delta, is_emoji)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (chat_id, trigger_text, delta, is_emoji) DO NOTHING
        "#,
    )
    .bind(chat_id)
    .bind(text)
    .bind(delta)
    .bind(is_emoji)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub async fn get_chat_triggers(pool: &PgPool, chat_id: i64) -> AppResult<ChatRepTriggers> {
    let custom =
        sqlx::query_scalar::<_, bool>("SELECT custom_rep_triggers FROM chats WHERE chat_id = $1")
            .bind(chat_id)
            .fetch_optional(pool)
            .await?
            .unwrap_or(false);

    let effective_chat = if custom { chat_id } else { 0 };
    let rows = sqlx::query_as::<_, RepTriggerRow>(
        r#"
        SELECT trigger_text, delta, is_emoji
        FROM rep_triggers
        WHERE chat_id = $1
        ORDER BY id ASC
        "#,
    )
    .bind(effective_chat)
    .fetch_all(pool)
    .await?;

    let mut out = ChatRepTriggers {
        pos_words: Vec::new(),
        neg_words: Vec::new(),
        pos_emojis: Vec::new(),
        neg_emojis: Vec::new(),
    };
    for r in rows {
        match (r.is_emoji, r.delta > 0) {
            (false, true) => out.pos_words.push(r.trigger_text),
            (false, false) => out.neg_words.push(r.trigger_text),
            (true, true) => out.pos_emojis.push(r.trigger_text),
            (true, false) => out.neg_emojis.push(r.trigger_text),
        }
    }
    Ok(out)
}

async fn ensure_chat_custom_triggers_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    chat_id: i64,
) -> AppResult<()> {
    let custom = sqlx::query_scalar::<_, bool>(
        "SELECT custom_rep_triggers FROM chats WHERE chat_id = $1 FOR UPDATE",
    )
    .bind(chat_id)
    .fetch_optional(&mut **tx)
    .await?
    .unwrap_or(false);

    if !custom {
        sqlx::query(
            r#"
            INSERT INTO rep_triggers (chat_id, trigger_text, delta, is_emoji)
            SELECT $1, trigger_text, delta, is_emoji
            FROM rep_triggers
            WHERE chat_id = 0
            ON CONFLICT (chat_id, trigger_text, delta, is_emoji) DO NOTHING
            "#,
        )
        .bind(chat_id)
        .execute(&mut **tx)
        .await?;

        sqlx::query(
            "UPDATE chats SET custom_rep_triggers = TRUE, updated_at = NOW() WHERE chat_id = $1",
        )
        .bind(chat_id)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

pub async fn edit_chat_triggers(
    pool: &PgPool,
    chat_id: i64,
    is_emoji: bool,
    delta: i32,
    op: TriggerEditOp,
    items: &[String],
) -> AppResult<ChatRepTriggers> {
    let mut tx = pool.begin().await?;
    ensure_chat_custom_triggers_tx(&mut tx, chat_id).await?;

    match op {
        TriggerEditOp::Set => {
            sqlx::query(
                "DELETE FROM rep_triggers WHERE chat_id = $1 AND is_emoji = $2 AND delta = $3",
            )
            .bind(chat_id)
            .bind(is_emoji)
            .bind(delta)
            .execute(&mut *tx)
            .await?;
            for item in items {
                let norm = if is_emoji {
                    item.trim().to_owned()
                } else {
                    item.trim().to_lowercase()
                };
                if !norm.is_empty() {
                    insert_trigger_tx(&mut tx, chat_id, &norm, delta, is_emoji).await?;
                }
            }
        }
        TriggerEditOp::Add => {
            for item in items {
                let norm = if is_emoji {
                    item.trim().to_owned()
                } else {
                    item.trim().to_lowercase()
                };
                if !norm.is_empty() {
                    insert_trigger_tx(&mut tx, chat_id, &norm, delta, is_emoji).await?;
                }
            }
        }
        TriggerEditOp::Remove => {
            for item in items {
                let norm = if is_emoji {
                    item.trim().to_owned()
                } else {
                    item.trim().to_lowercase()
                };
                if !norm.is_empty() {
                    sqlx::query(
                        r#"
                        DELETE FROM rep_triggers
                        WHERE chat_id = $1 AND is_emoji = $2 AND delta = $3 AND trigger_text = $4
                        "#,
                    )
                    .bind(chat_id)
                    .bind(is_emoji)
                    .bind(delta)
                    .bind(&norm)
                    .execute(&mut *tx)
                    .await?;
                }
            }
        }
    }

    tx.commit().await?;
    get_chat_triggers(pool, chat_id).await
}

pub async fn reset_chat_triggers(
    pool: &PgPool,
    chat_id: i64,
    delta: Option<i32>,
) -> AppResult<ChatRepTriggers> {
    let mut tx = pool.begin().await?;
    if let Some(d) = delta {
        ensure_chat_custom_triggers_tx(&mut tx, chat_id).await?;
        sqlx::query("DELETE FROM rep_triggers WHERE chat_id = $1 AND delta = $2")
            .bind(chat_id)
            .bind(d)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            r#"
            INSERT INTO rep_triggers (chat_id, trigger_text, delta, is_emoji)
            SELECT $1, trigger_text, delta, is_emoji
            FROM rep_triggers
            WHERE chat_id = 0 AND delta = $2
            ON CONFLICT (chat_id, trigger_text, delta, is_emoji) DO NOTHING
            "#,
        )
        .bind(chat_id)
        .bind(d)
        .execute(&mut *tx)
        .await?;
    } else {
        sqlx::query("DELETE FROM rep_triggers WHERE chat_id = $1")
            .bind(chat_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "UPDATE chats SET custom_rep_triggers = FALSE, updated_at = NOW() WHERE chat_id = $1",
        )
        .bind(chat_id)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    get_chat_triggers(pool, chat_id).await
}

#[allow(clippy::too_many_arguments)]
pub async fn apply_reputation_change(
    pool: &PgPool,
    chat_id: i64,
    giver_id: i64,
    target_id: i64,
    message_id: i32,
    delta: i32,
    trigger_text: &str,
    cfg: &ReputationConfig,
    now: DateTime<Utc>,
) -> AppResult<RepChangeOutcome> {
    Ok(apply_reputation_change_inner(
        pool,
        chat_id,
        giver_id,
        target_id,
        message_id,
        delta,
        trigger_text,
        cfg,
        now,
        false,
    )
    .await?
    .unwrap_or(RepChangeOutcome::Ignored))
}

#[allow(clippy::too_many_arguments)]
pub async fn apply_reaction_reputation_change(
    pool: &PgPool,
    chat_id: i64,
    giver_id: i64,
    target_id: i64,
    message_id: i32,
    delta: i32,
    trigger_text: &str,
    cfg: &ReputationConfig,
    now: DateTime<Utc>,
) -> AppResult<Option<RepChangeOutcome>> {
    apply_reputation_change_inner(
        pool,
        chat_id,
        giver_id,
        target_id,
        message_id,
        delta,
        trigger_text,
        cfg,
        now,
        true,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn apply_reputation_change_inner(
    pool: &PgPool,
    chat_id: i64,
    giver_id: i64,
    target_id: i64,
    message_id: i32,
    delta: i32,
    trigger_text: &str,
    cfg: &ReputationConfig,
    now: DateTime<Utc>,
    is_reaction: bool,
) -> AppResult<Option<RepChangeOutcome>> {
    let mut tx = pool.begin().await?;
    // Chat migration uses the same lock before moving balances and cooldowns.
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(chat_id)
        .execute(&mut *tx)
        .await?;
    let retired: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM chat_migrations WHERE old_chat_id = $1)")
            .bind(chat_id)
            .fetch_one(&mut *tx)
            .await?;
    if retired {
        tx.rollback().await?;
        return Ok(None);
    }
    if is_reaction {
        let inserted = sqlx::query(
            "INSERT INTO rep_reaction_votes (chat_id, message_id, giver_id)
             VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
        )
        .bind(chat_id)
        .bind(message_id)
        .bind(giver_id)
        .execute(&mut *tx)
        .await?;
        if inserted.rows_affected() == 0 {
            tx.rollback().await?;
            return Ok(None);
        }
    }

    // The chat advisory lock also serializes first votes. Honor outstanding
    // cooldowns when switching between per-giver (target 0) and per-pair mode.
    let cooldown_target = if cfg.cooldown_per_target {
        target_id
    } else {
        0
    };
    let cd: Option<DateTime<Utc>> = sqlx::query_scalar(
        "SELECT MAX(cooldown_until) FROM rep_cooldowns
         WHERE chat_id = $1 AND giver_id = $2 AND ($3::bigint = 0 OR target_id IN (0, $3))",
    )
    .bind(chat_id)
    .bind(giver_id)
    .bind(cooldown_target)
    .fetch_one(&mut *tx)
    .await?;

    if let Some(until) = cd
        && until > now
    {
        let remaining_secs = (until - now).num_seconds().max(1);
        tx.rollback().await?;
        return Ok(Some(RepChangeOutcome::Cooldown { remaining_secs }));
    }

    // Ensure both balance rows exist in deterministic user_id order to avoid deadlocks
    let (first_uid, second_uid) = if giver_id < target_id {
        (giver_id, target_id)
    } else {
        (target_id, giver_id)
    };
    for uid in [first_uid, second_uid] {
        sqlx::query(
            "INSERT INTO rep_balances (chat_id, user_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
        )
        .bind(chat_id)
        .bind(uid)
        .execute(&mut *tx)
        .await?;
    }

    // Lock both rows in deterministic order
    let locked = sqlx::query_as::<_, (i64, i64)>(
        r#"
        SELECT user_id, balance
        FROM rep_balances
        WHERE chat_id = $1 AND user_id IN ($2, $3)
        ORDER BY user_id ASC
        FOR UPDATE
        "#,
    )
    .bind(chat_id)
    .bind(first_uid)
    .bind(second_uid)
    .fetch_all(&mut *tx)
    .await?;

    let giver_curr = locked
        .iter()
        .find(|(u, _)| *u == giver_id)
        .map(|(_, b)| *b)
        .unwrap_or(0);
    let target_curr = locked
        .iter()
        .find(|(u, _)| *u == target_id)
        .map(|(_, b)| *b)
        .unwrap_or(0);

    // A rating never takes the recipient below zero. The chat lock and row locks above make
    // concurrent votes see each other's committed balance. Reject the whole vote: no charge,
    // no cooldown and no ledger entry.
    if delta < 0 && target_curr + i64::from(delta) < 0 {
        tx.rollback().await?;
        return Ok(Some(RepChangeOutcome::TargetBelowZero));
    }

    let points = delta.saturating_abs();
    let self_cost = if points > 1 { points } else { 0 };
    if self_cost > 0 && !cfg.allow_negative_self_balance && giver_curr < i64::from(self_cost) {
        tx.rollback().await?;
        return Ok(Some(RepChangeOutcome::InsufficientSelfBalance {
            giver_balance: giver_curr,
            required: self_cost,
        }));
    }

    let new_giver_balance = giver_curr - i64::from(self_cost);
    let new_target_balance = target_curr + i64::from(delta);
    let abs_delta = i64::from(delta.unsigned_abs());

    if delta > 0 {
        sqlx::query(
            r#"
            UPDATE rep_balances
            SET balance = $3, given_pos = given_pos + $4, last_given_at = $5
            WHERE chat_id = $1 AND user_id = $2
            "#,
        )
        .bind(chat_id)
        .bind(giver_id)
        .bind(new_giver_balance)
        .bind(abs_delta)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            r#"
            UPDATE rep_balances
            SET balance = $3, recv_pos = recv_pos + $4
            WHERE chat_id = $1 AND user_id = $2
            "#,
        )
        .bind(chat_id)
        .bind(target_id)
        .bind(new_target_balance)
        .bind(abs_delta)
        .execute(&mut *tx)
        .await?;
    } else {
        sqlx::query(
            r#"
            UPDATE rep_balances
            SET balance = $3, given_neg = given_neg + $4, last_given_at = $5
            WHERE chat_id = $1 AND user_id = $2
            "#,
        )
        .bind(chat_id)
        .bind(giver_id)
        .bind(new_giver_balance)
        .bind(abs_delta)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            r#"
            UPDATE rep_balances
            SET balance = $3, recv_neg = recv_neg + $4
            WHERE chat_id = $1 AND user_id = $2
            "#,
        )
        .bind(chat_id)
        .bind(target_id)
        .bind(new_target_balance)
        .bind(abs_delta)
        .execute(&mut *tx)
        .await?;
    }

    let cooldown_secs = cfg.cooldown_for_delta(delta);
    let cooldown_until = now + Duration::seconds(cooldown_secs);
    sqlx::query(
        r#"
        WITH expired AS (
            DELETE FROM rep_cooldowns
            WHERE chat_id = $1 AND giver_id = $2 AND target_id <> $6 AND cooldown_until <= $5
        )
        INSERT INTO rep_cooldowns (chat_id, giver_id, target_id, cooldown_until, last_delta, updated_at)
        VALUES ($1, $2, $6, $3, $4, $5)
        ON CONFLICT (chat_id, giver_id, target_id) DO UPDATE SET
            cooldown_until = EXCLUDED.cooldown_until,
            last_delta = EXCLUDED.last_delta,
            updated_at = EXCLUDED.updated_at
        "#,
    )
    .bind(chat_id)
    .bind(giver_id)
    .bind(cooldown_until)
    .bind(delta)
    .bind(now)
    .bind(cooldown_target)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        INSERT INTO rep_ledger (chat_id, giver_id, target_id, message_id, delta, self_cost, trigger_text, created_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        "#,
    )
    .bind(chat_id)
    .bind(giver_id)
    .bind(target_id)
    .bind(message_id)
    .bind(delta)
    .bind(self_cost)
    .bind(trigger_text)
    .bind(now)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(Some(RepChangeOutcome::Applied {
        giver_balance: new_giver_balance,
        target_balance: new_target_balance,
        delta,
        self_cost,
        cooldown_secs,
    }))
}

pub async fn get_rating_leaderboard(
    pool: &PgPool,
    chat_id: i64,
    limit: i64,
) -> AppResult<Vec<RatingEntry>> {
    let rows = sqlx::query_as::<_, RatingEntry>(
        r#"
        SELECT r.user_id, r.balance, u.username, u.first_name, u.last_name
        FROM rep_balances r
        JOIN users u ON u.user_id = r.user_id
        WHERE r.chat_id = $1
        ORDER BY r.balance DESC, r.recv_pos DESC, r.user_id ASC
        LIMIT $2
        "#,
    )
    .bind(chat_id)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

pub async fn toggle_rating_switch(pool: &PgPool, chat_id: i64) -> AppResult<bool> {
    let enabled = sqlx::query_scalar::<_, bool>(
        r#"
        UPDATE chats
        SET rating_enabled = NOT rating_enabled, updated_at = NOW()
        WHERE chat_id = $1
        RETURNING rating_enabled
        "#,
    )
    .bind(chat_id)
    .fetch_one(pool)
    .await?;
    Ok(enabled)
}

pub async fn is_rating_enabled(pool: &PgPool, chat_id: i64) -> AppResult<bool> {
    let enabled =
        sqlx::query_scalar::<_, bool>("SELECT rating_enabled FROM chats WHERE chat_id = $1")
            .bind(chat_id)
            .fetch_optional(pool)
            .await?
            .unwrap_or(true);
    Ok(enabled)
}

pub async fn toggle_rating_mute(pool: &PgPool, chat_id: i64, user_id: i64) -> AppResult<bool> {
    let muted = sqlx::query_scalar::<_, bool>(
        r#"
        INSERT INTO chat_members (chat_id, user_id, rating_muted, last_seen_at)
        VALUES ($1, $2, TRUE, NOW())
        ON CONFLICT (chat_id, user_id) DO UPDATE SET
            rating_muted = NOT chat_members.rating_muted,
            last_seen_at = NOW()
        RETURNING rating_muted
        "#,
    )
    .bind(chat_id)
    .bind(user_id)
    .fetch_one(pool)
    .await?;
    Ok(muted)
}

pub async fn is_rating_muted(pool: &PgPool, chat_id: i64, user_id: i64) -> AppResult<bool> {
    let muted = sqlx::query_scalar::<_, bool>(
        "SELECT rating_muted FROM chat_members WHERE chat_id = $1 AND user_id = $2",
    )
    .bind(chat_id)
    .bind(user_id)
    .fetch_optional(pool)
    .await?
    .unwrap_or(false);
    Ok(muted)
}
