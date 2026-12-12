-- Zero is the existing per-giver cooldown. Telegram user IDs are positive.
ALTER TABLE rep_cooldowns
    ADD COLUMN target_id BIGINT NOT NULL DEFAULT 0,
    DROP CONSTRAINT rep_cooldowns_pkey,
    ADD PRIMARY KEY (chat_id, giver_id, target_id);
