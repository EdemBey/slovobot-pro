#[path = "common/anek_mock.rs"]
mod anek_mock;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use chrono::{DateTime, Duration, Utc};
use moka::sync::Cache;
use serde_json::{Value, json};
use sqlx::{PgPool, postgres::PgPoolOptions};
use teloxide::prelude::*;
use teloxide::types::ChatMemberUpdated;

use slovobot_pro::bot::handlers::{handle_edited_message, handle_message, handle_my_chat_member};
use slovobot_pro::bot::{AppBot, AppState, ChatMeta};
use slovobot_pro::config::{AppConfig, ReputationConfig, ToxicConfig};
use slovobot_pro::db::Database;
use slovobot_pro::db::anek;
use slovobot_pro::db::archive::{self, EditedMessage, NewMessage};
use slovobot_pro::db::media_pool;
use slovobot_pro::db::nofuck::{self, ChallengeStartOutcome};
use slovobot_pro::db::quotes::{self, LinkPackOutcome, QuoteSettings};
use slovobot_pro::db::rep::{self, RepChangeOutcome, TriggerEditOp};
use slovobot_pro::db::stats::{self as db_stats, CounterIncrement};
use slovobot_pro::db::toxic::{self, PassiveToxicOutcome, ToxicNominationOutcome};
use slovobot_pro::features::reputation::match_rep_trigger;
use slovobot_pro::features::text::tokenize_words;
use slovobot_pro::render::{QuoteEntity, QuoteEntityKind, QuoteRenderer, assets::AssetCache};

async fn maybe_test_db() -> Option<Database> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect(&url)
        .await
        .expect("connect to test PostgreSQL");
    let db = Database::from_pool(pool);
    db.migrate().await.expect("run migrations");
    Some(db)
}

#[tokio::test]
async fn anek_category_buffers_keep_freshness_and_archive_isolation() {
    use slovobot_pro::features::jokes::{
        AnekCategory, AnekRequest, anek_search_cache, get_anekdot,
    };
    use slovobot_pro::observability::Metrics;
    use tokio_util::task::TaskTracker;

    let Some(db) = maybe_test_db().await else {
        return;
    };
    let connection_options = db.pool().connect_options();
    let isolated_pool = PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("CREATE TEMP TABLE anek_cache (LIKE anek_cache INCLUDING ALL)")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect_with(connection_options.as_ref().clone())
        .await
        .unwrap();
    let pool = &isolated_pool;
    let shared = ("Один анекдот в двух категориях".to_owned(), None);
    assert_eq!(
        anek::store_jokes(pool, "random", std::slice::from_ref(&shared))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        anek::store_jokes(pool, "random", std::slice::from_ref(&shared))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        anek::store_jokes(pool, "fresh", &[shared.clone(), shared.clone()])
            .await
            .unwrap(),
        1
    );
    sqlx::query(
        "UPDATE anek_cache SET fetched_at = NOW() - INTERVAL '7 hours' WHERE category = 'fresh'",
    )
    .execute(pool)
    .await
    .unwrap();
    assert_eq!(
        anek::store_jokes(pool, "fresh", &[(" ".to_owned(), None)])
            .await
            .unwrap(),
        0
    );
    let stale = anek::count_category_buffer(pool, "fresh", 6).await.unwrap();
    assert_eq!((stale.unserved, stale.fresh_unserved), (1, 0));
    assert!(
        anek::store_jokes(pool, "other", std::slice::from_ref(&shared))
            .await
            .is_err()
    );

    const FRESH: &str = r#"<div class="topicbox" data-id="500010"><div class="text">Новый выпуск анекдотов</div></div>"#;
    const BEST: &str = r#"<div class="topicbox" data-id="500011"><div class="text">Лучший анекдот за год</div></div>"#;
    const WEEK: &str = r#"<div class="topicbox" data-id="500013"><div class="text">Лучший анекдот за неделю</div></div>"#;
    const MONTH: &str = r#"<div class="topicbox" data-id="500015"><div class="text">Лучший анекдот за месяц</div></div>"#;
    const RANDOM: &str = r#"<div class="topicbox" data-id="500014"><div class="text">Случайный анекдот из нового запаса</div></div>"#;
    const OLD: &str = r#"<div class="topicbox" data-id="500012"><div class="text">Анекдот из старого выпуска</div></div>"#;
    let mock = anek_mock::AnekMock::start(&[
        ("/release/anekdot/day/", 500, ""),
        ("/release/anekdot/day/", 200, FRESH),
        ("/release/anekdot/week/", 200, ""),
        ("/release/anekdot/month/", 200, ""),
        ("/release/anekdot/year/", 200, BEST),
        ("/release/anekdot/week/", 200, WEEK),
        ("/release/anekdot/week/", 200, WEEK),
        ("/release/anekdot/week/", 200, WEEK),
        ("/release/anekdot/month/", 200, MONTH),
        ("/release/anekdot/year/*", 200, OLD),
        ("/random/anekdot/", 200, RANDOM),
        ("/release/anekdot/day/", 200, FRESH),
    ])
    .await;
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let tasks = TaskTracker::new();
    let metrics = Arc::new(Metrics::default());
    let cache = anek_search_cache();
    let get = |category| {
        get_anekdot(
            pool,
            &http,
            &metrics,
            &tasks,
            &cache,
            &mock.base_url,
            AnekRequest::Category(category),
        )
    };

    assert_eq!(
        get(AnekCategory::Fresh).await.unwrap().unwrap().body,
        shared.0
    );
    assert_eq!(
        get(AnekCategory::Fresh).await.unwrap().unwrap().body,
        "Новый выпуск анекдотов"
    );
    assert_eq!(
        get(AnekCategory::Best).await.unwrap().unwrap().body,
        "Лучший анекдот за год"
    );
    sqlx::query("UPDATE anek_cache SET serve_count = 0, fetched_at = NOW() - INTERVAL '25 hours' WHERE category = 'best'")
        .execute(pool)
        .await
        .unwrap();
    assert_eq!(
        get(AnekCategory::Best).await.unwrap().unwrap().body,
        "Лучший анекдот за неделю"
    );
    assert_eq!(
        get(AnekCategory::Best).await.unwrap().unwrap().body,
        "Лучший анекдот за год"
    );
    assert_eq!(
        get(AnekCategory::Best).await.unwrap().unwrap().body,
        "Лучший анекдот за месяц"
    );
    assert_eq!(
        get(AnekCategory::Old).await.unwrap().unwrap().body,
        "Анекдот из старого выпуска"
    );
    assert_eq!(
        anek::pop_lru_joke(pool, "random")
            .await
            .unwrap()
            .unwrap()
            .body,
        shared.0
    );
    assert_eq!(
        get(AnekCategory::Random).await.unwrap().unwrap().body,
        "Случайный анекдот из нового запаса"
    );
    let fresh_rows: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM anek_cache WHERE category = 'fresh'")
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(fresh_rows, 1);

    let unseen = ("Анекдот в запасе дневного выпуска".to_owned(), None);
    anek::store_jokes(pool, "fresh", std::slice::from_ref(&unseen))
        .await
        .unwrap();
    assert_eq!(
        get(AnekCategory::Fresh).await.unwrap().unwrap().body,
        unseen.0
    );
    tasks.close();
    tokio::time::timeout(std::time::Duration::from_secs(5), tasks.wait())
        .await
        .unwrap();
    let served_fresh = anek::count_category_buffer(pool, "fresh", 6).await.unwrap();
    assert_eq!((served_fresh.unserved, served_fresh.fresh_unserved), (0, 0));
    mock.finish().await;

    let duplicate = ("Новый выпуск анекдотов".to_owned(), None);
    assert_eq!(
        anek::store_jokes(pool, "fresh", &[duplicate])
            .await
            .unwrap(),
        1
    );
    let url: Option<String> = sqlx::query_scalar(
        "SELECT source_url FROM anek_cache WHERE category = 'fresh' AND content_hash = $1",
    )
    .bind(anek::hash_joke("Новый выпуск анекдотов"))
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(url.as_deref(), Some("https://www.anekdot.ru/id/500010/"));

    let week = ("Лучший анекдот за неделю".to_owned(), None);
    sqlx::query("UPDATE anek_cache SET serve_count = 0, fetched_at = NOW() - INTERVAL '25 hours' WHERE category = 'best' AND content_hash = $1")
        .bind(anek::hash_joke(&week.0))
        .execute(pool)
        .await
        .unwrap();
    let before = anek::count_category_buffer(pool, "best", 24).await.unwrap();
    assert_eq!((before.unserved, before.fresh_unserved), (1, 0));
    anek::store_jokes(pool, "best", &[week]).await.unwrap();
    let after = anek::count_category_buffer(pool, "best", 24).await.unwrap();
    assert_eq!((after.unserved, after.fresh_unserved), (1, 1));
}

#[tokio::test]
async fn full_postgres_integration_suite() {
    let Some(db) = maybe_test_db().await else {
        eprintln!("DATABASE_URL not set; skipping Postgres integration test");
        return;
    };
    let pool = db.pool();

    // Clean test chats (negative IDs in isolated range)
    let chat_id = -1009990001i64;
    let alice = 900001i64;
    let bob = 900002i64;
    let carol = 900003i64;

    sqlx::query("DELETE FROM chats WHERE chat_id = $1")
        .bind(chat_id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM messages WHERE chat_id = $1")
        .bind(chat_id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM user_chat_counters WHERE chat_id = $1")
        .bind(chat_id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM word_stats WHERE chat_id = $1")
        .bind(chat_id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM chat_word_stats WHERE chat_id = $1")
        .bind(chat_id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM rep_balances WHERE chat_id = $1")
        .bind(chat_id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM rep_cooldowns WHERE chat_id = $1")
        .bind(chat_id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM rep_triggers WHERE chat_id = $1")
        .bind(chat_id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM toxic_state WHERE chat_id = $1")
        .bind(chat_id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM toxic_user_stats WHERE chat_id = $1")
        .bind(chat_id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM nofuck_challenges WHERE chat_id = $1")
        .bind(chat_id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM quote_settings WHERE scope_id = $1")
        .bind(chat_id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM sticker_packs WHERE chat_id = $1")
        .bind(chat_id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM forum_topics WHERE chat_id = $1")
        .bind(chat_id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM sticker_usage WHERE chat_id = $1")
        .bind(chat_id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM media_pool WHERE source_chat_id IN ($1, $2)")
        .bind(chat_id)
        .bind(chat_id - 1)
        .execute(pool)
        .await
        .unwrap();

    // 1. Chats & Users
    archive::upsert_chat(
        pool,
        chat_id,
        "supergroup",
        Some("Test Rust Group"),
        None,
        true,
        false,
    )
    .await
    .unwrap();
    archive::upsert_user(pool, alice, Some("alice"), "Алиса", None, false)
        .await
        .unwrap();
    archive::upsert_user(pool, bob, Some("bob"), "Боб", Some("Тестов"), false)
        .await
        .unwrap();
    archive::upsert_user(pool, carol, Some("carol"), "Каролина", None, false)
        .await
        .unwrap();

    // 2. Indefinite message archive and Forum topic isolation for /q N and /q -N
    let now = Utc::now();
    let topic_id = 4349;
    let msgs = [
        (
            100,
            Some(topic_id),
            alice,
            Some(topic_id),
            "Корневое обсуждение Rust",
            true,
        ), // forum root
        (
            101,
            Some(topic_id),
            bob,
            Some(100),
            "Полностью согласен про Rust!",
            true,
        ),
        (
            102,
            Some(topic_id),
            carol,
            Some(101),
            "И Postgres 19 отличный выбор",
            true,
        ),
        (
            103,
            Some(topic_id),
            alice,
            Some(topic_id),
            "Отдельная тема без ответов",
            true,
        ), // must NOT merge with 100!
    ];

    for (mid, tid, uid, reply_to, txt, is_topic) in msgs {
        archive::insert_message(
            pool,
            &NewMessage {
                chat_id,
                message_id: mid,
                message_thread_id: tid,
                user_id: Some(uid),
                sender_chat_id: None,
                sender_name_cache: None,
                reply_to_message_id: reply_to,
                forward_origin: None,
                text: Some(txt),
                entities: None,
                media_type: "text",
                file_id: None,
                file_unique_id: None,
                media_group_id: None,
                special_payload: None,
                is_topic_message: is_topic,
                created_at: now - Duration::minutes(10),
            },
        )
        .await
        .unwrap();
    }

    let fwd = archive::get_messages_forward(pool, chat_id, 100, true, Some(topic_id), 3)
        .await
        .unwrap();
    assert_eq!(
        fwd.iter().map(|m| m.message_id).collect::<Vec<_>>(),
        vec![100, 101, 102]
    );

    let bwd = archive::get_messages_backward(pool, chat_id, 102, true, Some(topic_id), 3)
        .await
        .unwrap();
    assert_eq!(
        bwd.iter().map(|m| m.message_id).collect::<Vec<_>>(),
        vec![100, 101, 102]
    );

    // Forum General-topic isolation: NULL thread messages must NOT leak named-topic messages
    archive::insert_message(
        pool,
        &NewMessage {
            chat_id,
            message_id: 99,
            message_thread_id: None,
            user_id: Some(alice),
            sender_chat_id: None,
            sender_name_cache: None,
            reply_to_message_id: None,
            forward_origin: None,
            text: Some("Сообщение в General"),
            entities: None,
            media_type: "text",
            file_id: None,
            file_unique_id: None,
            media_group_id: None,
            special_payload: None,
            is_topic_message: false,
            created_at: now - Duration::minutes(12),
        },
    )
    .await
    .unwrap();
    let general_only = archive::get_messages_forward(pool, chat_id, 99, true, None, 10)
        .await
        .unwrap();
    assert_eq!(
        general_only
            .iter()
            .map(|m| m.message_id)
            .collect::<Vec<_>>(),
        vec![99],
        "Forum General topic /q N must not leak named-topic messages"
    );

    // 2b. Single-RTT atomic idempotent ingestion (duplicate redelivery must not double-count!)
    let (idem_tokens, idem_wc) = tokenize_words("идемпотентность postgres девятнадцать", 4);
    let idem_inc = CounterIncrement {
        word_count: idem_wc,
        char_count: 35,
        emoji_count: 0,
        is_command: false,
        media_type: "text".to_owned(),
        is_reply: false,
        is_forward: false,
    };
    let idem_msg = NewMessage {
        chat_id,
        message_id: 777,
        message_thread_id: None,
        user_id: Some(carol),
        sender_chat_id: None,
        sender_name_cache: Some("Каролина"),
        reply_to_message_id: None,
        forward_origin: None,
        text: Some("идемпотентность postgres девятнадцать"),
        entities: None,
        media_type: "text",
        file_id: None,
        file_unique_id: None,
        media_group_id: None,
        special_payload: None,
        is_topic_message: false,
        created_at: now,
    };
    assert!(
        db_stats::ingest_message_and_analytics(
            pool,
            &idem_msg,
            Some(carol),
            &idem_inc,
            &idem_tokens
        )
        .await
        .unwrap()
    );
    assert!(
        !db_stats::ingest_message_and_analytics(
            pool,
            &idem_msg,
            Some(carol),
            &idem_inc,
            &idem_tokens
        )
        .await
        .unwrap(),
        "redelivered message must return inserted=false"
    );
    let carol_stat = db_stats::get_user_chat_stats(pool, chat_id, carol)
        .await
        .unwrap()
        .expect("carol has stats");
    assert_eq!(carol_stat.user_messages, 1);
    assert!(
        carol_stat
            .top_words
            .iter()
            .any(|w| w.word == "идемпотентность" && w.cnt == 1)
    );

    // 3. Concurrent word rollups (deadlock stress test with overlapping sorted keys)
    let mut handles = Vec::new();
    for i in 0..8 {
        let p = pool.clone();
        let uid = if i % 2 == 0 { alice } else { bob };
        handles.push(tokio::spawn(async move {
            let (tokens, wc) = tokenize_words("компилятор телеграм цитата компилятор postgres", 4);
            let inc = CounterIncrement {
                word_count: wc,
                char_count: 50,
                emoji_count: 2,
                is_command: false,
                media_type: "text".to_owned(),
                is_reply: false,
                is_forward: false,
            };
            db_stats::record_message_analytics(&p, chat_id, uid, &inc, &tokens, now)
                .await
                .expect("concurrent analytics upsert must not deadlock");
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    let stat = db_stats::get_chat_stats(pool, chat_id).await.unwrap();
    assert_eq!(stat.total_messages, 9);
    let alice_me = db_stats::get_user_chat_stats(pool, chat_id, alice)
        .await
        .unwrap()
        .expect("alice has stats");
    assert_eq!(alice_me.user_messages, 4);
    assert_eq!(alice_me.top_words[0].word, "компилятор");
    assert_eq!(alice_me.top_words[0].cnt, 8);

    // 4. Reputation: +5, progressive cooldown, negative self-cost (-3 costs bob -3!), custom triggers
    let defaults = rep::get_chat_triggers(pool, chat_id).await.unwrap();
    assert_eq!(defaults.pos_words, ["+"]);
    assert_eq!(defaults.neg_words, ["-"]);
    assert!(defaults.pos_emojis.is_empty());
    assert!(defaults.neg_emojis.is_empty());
    for (input, delta) in [
        ("+", 1),
        ("-", -1),
        ("1/10", 1),
        ("-1/10", -1),
        ("2/10", 2),
        ("-2/10", -2),
        ("10/10", 10),
        ("-10/10", -10),
    ] {
        assert_eq!(
            match_rep_trigger(input, &defaults, 10).map(|m| m.0),
            Some(delta)
        );
    }
    for input in [
        "молодец",
        "👍",
        "кринж",
        "+10",
        "-10",
        "5",
        "0/10",
        "11/10",
        "3/5",
    ] {
        assert!(match_rep_trigger(input, &defaults, 10).is_none());
    }
    let rep_cfg = ReputationConfig::default();
    let res1 =
        rep::apply_reputation_change(pool, chat_id, alice, bob, 200, 5, "5/10", &rep_cfg, now)
            .await
            .unwrap();
    assert!(matches!(
        res1,
        RepChangeOutcome::Applied {
            giver_balance: -5,
            target_balance: 5,
            delta: 5,
            self_cost: 5,
            cooldown_secs: 600,
        }
    ));

    // Immediate second vote from Alice hits progressive cooldown
    let res_cd = rep::apply_reputation_change(
        pool,
        chat_id,
        alice,
        carol,
        201,
        1,
        "+",
        &rep_cfg,
        now + Duration::seconds(10),
    )
    .await
    .unwrap();
    assert!(matches!(res_cd, RepChangeOutcome::Cooldown { .. }));

    // Ratings never take the recipient below zero. Bob's -3 on Carol (0) is rejected as a
    // whole: Bob is not charged, gets no cooldown and nothing reaches the ledger.
    let balance = |user: i64| {
        sqlx::query_scalar::<_, i64>(
            "SELECT balance FROM rep_balances WHERE chat_id = $1 AND user_id = $2",
        )
        .bind(chat_id)
        .bind(user)
        .fetch_optional(pool)
    };
    let set_balance = |user: i64, value: i64| {
        sqlx::query(
            "INSERT INTO rep_balances (chat_id, user_id, balance) VALUES ($1, $2, $3)
             ON CONFLICT (chat_id, user_id) DO UPDATE SET balance = EXCLUDED.balance",
        )
        .bind(chat_id)
        .bind(user)
        .bind(value)
        .execute(pool)
    };
    let ledger_rows = |message_id: i32| {
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM rep_ledger WHERE chat_id = $1 AND message_id = $2",
        )
        .bind(chat_id)
        .bind(message_id)
        .fetch_one(pool)
    };
    let res_floor =
        rep::apply_reputation_change(pool, chat_id, bob, carol, 202, -3, "-3/10", &rep_cfg, now)
            .await
            .unwrap();
    assert_eq!(res_floor, RepChangeOutcome::TargetBelowZero);
    assert_eq!(balance(bob).await.unwrap(), Some(5));
    assert_eq!(balance(carol).await.unwrap().unwrap_or(0), 0);
    assert_eq!(ledger_rows(202).await.unwrap(), 0);

    // At 2 points, -2/10 brings Carol exactly to zero. Bob pays 2 (5 -> 3).
    set_balance(carol, 2).await.unwrap();
    let res_zero =
        rep::apply_reputation_change(pool, chat_id, bob, carol, 203, -2, "-2/10", &rep_cfg, now)
            .await
            .unwrap();
    assert!(matches!(
        res_zero,
        RepChangeOutcome::Applied {
            giver_balance: 3,
            target_balance: 0,
            delta: -2,
            self_cost: 2,
            cooldown_secs: 240,
        }
    ));

    // At 1 point, -2/10 would end at -1: rejected, Carol keeps 1 and no notice is due.
    set_balance(carol, 1).await.unwrap();
    let later = now + Duration::seconds(3600);
    let res_keep = rep::apply_reputation_change(
        pool, chat_id, alice, carol, 204, -2, "-2/10", &rep_cfg, later,
    )
    .await
    .unwrap();
    assert_eq!(res_keep, RepChangeOutcome::TargetBelowZero);
    assert_eq!(balance(carol).await.unwrap(), Some(1));
    assert_eq!(ledger_rows(204).await.unwrap(), 0);

    // Two simultaneous -1 votes on 1 point: exactly one applies and Carol stops at zero.
    let (first, second) = tokio::join!(
        rep::apply_reputation_change(pool, chat_id, alice, carol, 205, -1, "-", &rep_cfg, later),
        rep::apply_reputation_change(pool, chat_id, bob, carol, 206, -1, "-", &rep_cfg, later),
    );
    let outcomes = [first.unwrap(), second.unwrap()];
    assert_eq!(
        outcomes
            .iter()
            .filter(|o| matches!(o, RepChangeOutcome::Applied { .. }))
            .count(),
        1,
        "{outcomes:?}"
    );
    assert!(outcomes.contains(&RepChangeOutcome::TargetBelowZero));
    assert_eq!(balance(carol).await.unwrap(), Some(0));

    let triggers = rep::edit_chat_triggers(
        pool,
        chat_id,
        false,
        1,
        TriggerEditOp::Add,
        &["легенда".to_owned()],
    )
    .await
    .unwrap();
    assert_eq!(triggers.pos_words, ["+", "легенда"]);
    let triggers = rep::edit_chat_triggers(
        pool,
        chat_id,
        true,
        1,
        TriggerEditOp::Add,
        &["👍".to_owned()],
    )
    .await
    .unwrap();
    assert_eq!(triggers.pos_emojis, ["👍"]);
    assert_eq!(match_rep_trigger("👍", &triggers, 10).map(|m| m.0), Some(1));

    let custom: bool =
        sqlx::query_scalar("SELECT custom_rep_triggers FROM chats WHERE chat_id = $1")
            .bind(chat_id)
            .fetch_one(pool)
            .await
            .unwrap();
    assert!(custom);
    let other = rep::get_chat_triggers(pool, chat_id - 1).await.unwrap();
    assert!(match_rep_trigger("👍", &other, 10).is_none());
    assert!(match_rep_trigger("легенда", &other, 10).is_none());

    // 5. Toxic hidden mechanics: assign, guard, backfire, contagion, 1% knockoff
    let toxic_cfg = ToxicConfig::default();
    let t1 = toxic::apply_toxic_nomination(pool, chat_id, alice, bob, 5000, &toxic_cfg, now)
        .await
        .unwrap();
    assert_eq!(t1, ToxicNominationOutcome::Assigned { target_id: bob });

    // Current toxic (Bob) cannot nominate someone else
    let t_guard = toxic::apply_toxic_nomination(pool, chat_id, bob, carol, 5000, &toxic_cfg, now)
        .await
        .unwrap();
    assert_eq!(t_guard, ToxicNominationOutcome::ActorIsAlreadyToxic);

    // Backfire: Carol tries to nominate Alice with roll 200 (< 1500 bps) -> Carol becomes toxic!
    let t_bf = toxic::apply_toxic_nomination(
        pool,
        chat_id,
        carol,
        alice,
        200,
        &toxic_cfg,
        now + Duration::seconds(120),
    )
    .await
    .unwrap();
    assert!(matches!(t_bf, ToxicNominationOutcome::Backfired { .. }));

    // Contagion: Alice replies to current toxic Carol with roll_knockoff=9000, roll_contagion=500 (< 1000) -> Alice catches it!
    let p_cont = toxic::try_passive_toxic_interaction(
        pool,
        chat_id,
        alice,
        carol,
        9000,
        500,
        &toxic_cfg,
        now + Duration::seconds(180),
    )
    .await
    .unwrap();
    assert!(matches!(
        p_cont,
        PassiveToxicOutcome::Contagion {
            prev_toxic_id,
            new_toxic_id,
            ..
        } if prev_toxic_id == carol && new_toxic_id == alice
    ));

    // Crown knockoff: Bob replies to current toxic Alice with roll_knockoff=42 (< 100) -> crown cleared!
    let p_ko = toxic::try_passive_toxic_interaction(
        pool,
        chat_id,
        bob,
        alice,
        42,
        9000,
        &toxic_cfg,
        now + Duration::seconds(240),
    )
    .await
    .unwrap();
    assert!(matches!(
        p_ko,
        PassiveToxicOutcome::KnockedOff { prev_toxic_id, .. } if prev_toxic_id == alice
    ));
    assert_eq!(
        toxic::get_toxic_state(pool, chat_id)
            .await
            .unwrap()
            .and_then(|s| s.current_user_id),
        None
    );

    // 6. Anti-profanity challenge (/nofuck_challenge) + startup cache loader
    let nf_start = nofuck::start_or_status(pool, chat_id, alice, now)
        .await
        .unwrap();
    assert!(matches!(nf_start, ChallengeStartOutcome::Started { .. }));
    let active_pairs = nofuck::load_active_participants(pool).await.unwrap();
    assert!(active_pairs.contains(&(chat_id, alice)));
    let stale =
        nofuck::record_violation(pool, chat_id, alice, now - Duration::seconds(1), None, now)
            .await
            .unwrap();
    assert!(stale.is_none());
    let same_second = DateTime::from_timestamp(now.timestamp(), 0).unwrap();
    let nf_viol = nofuck::record_violation(
        pool,
        chat_id,
        alice,
        same_second,
        None,
        now + Duration::seconds(3600),
    )
    .await
    .unwrap()
    .expect("active challenge must record violation");
    assert_eq!(nf_viol.streak_secs, 3600);
    assert!(nf_viol.is_new_record);
    let active_after = nofuck::load_active_participants(pool).await.unwrap();
    assert!(!active_after.contains(&(chat_id, alice)));

    // Hardcore mode: an edit made during the streak counts even for a message sent before it.
    let restart = now + Duration::seconds(7200);
    let older = restart - Duration::seconds(60);
    let edit = restart + Duration::seconds(5);
    nofuck::start_or_status(pool, chat_id, alice, restart)
        .await
        .unwrap();
    let ignored = nofuck::record_violation(pool, chat_id, alice, older, Some(edit), edit)
        .await
        .unwrap();
    assert!(
        ignored.is_none(),
        "an old message edit is ignored by default"
    );
    assert!(nofuck::toggle_hardcore(pool, chat_id).await.unwrap());
    let early_edit = nofuck::record_violation(pool, chat_id, alice, older, Some(older), edit)
        .await
        .unwrap();
    assert!(
        early_edit.is_none(),
        "an edit before the start never counts"
    );
    let hardcore = nofuck::record_violation(pool, chat_id, alice, older, Some(edit), edit)
        .await
        .unwrap()
        .expect("hardcore mode counts an edit made during the streak");
    assert_eq!(hardcore.streak_secs, 5);
    assert!(!nofuck::toggle_hardcore(pool, chat_id).await.unwrap());

    // 7. GIF & Sticker pool + per-chat isolation on identical file_unique_id + voting
    media_pool::index_media(
        pool,
        "gif",
        "uniq_gif_test_1",
        "fid_gif_1",
        chat_id,
        Some(alice),
    )
    .await
    .unwrap();
    let unrev = media_pool::fetch_gifs(pool, Some(chat_id), false, 5)
        .await
        .unwrap();
    assert!(unrev.iter().any(|g| g.file_unique_id == "uniq_gif_test_1"));
    // Cross-chat isolation: another chat must not see this chat's media when scoped
    let other_chat = media_pool::fetch_gifs(pool, Some(chat_id - 1), false, 5)
        .await
        .unwrap();
    assert!(
        !other_chat
            .iter()
            .any(|g| g.file_unique_id == "uniq_gif_test_1")
    );
    // Indexing the exact same file_unique_id in another chat must create an independent row
    media_pool::index_media(
        pool,
        "gif",
        "uniq_gif_test_1",
        "fid_gif_chat2",
        chat_id - 1,
        Some(bob),
    )
    .await
    .unwrap();
    let other_chat_after = media_pool::fetch_gifs(pool, Some(chat_id - 1), false, 5)
        .await
        .unwrap();
    assert!(
        other_chat_after
            .iter()
            .any(|g| g.file_unique_id == "uniq_gif_test_1" && g.file_id == "fid_gif_chat2")
    );

    let gif_id = unrev
        .iter()
        .find(|g| g.file_unique_id == "uniq_gif_test_1")
        .unwrap()
        .id;
    media_pool::record_bot_sent_media(pool, chat_id, 555, gif_id)
        .await
        .unwrap();
    let vote = media_pool::vote_on_sent_media(pool, chat_id, 555, bob, 1, 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(vote.new_status, "approved");

    // Chat 2's copy of the same file_unique_id remains unreviewed despite Chat 1 approving it
    let other_chat_still_unrev = media_pool::fetch_gifs(pool, Some(chat_id - 1), false, 5)
        .await
        .unwrap();
    assert!(
        other_chat_still_unrev
            .iter()
            .any(|g| g.file_unique_id == "uniq_gif_test_1")
    );

    verify_media_vote_totals(pool, chat_id, gif_id, alice, bob).await;
    verify_media_threshold_change(pool).await;
    // Prune helper smoke check
    let _ = media_pool::prune_old_sent_media(pool, 14).await.unwrap();

    // 8. Quote settings persistence (including glass, backdrop, partial quote mode, topic badge)
    let mut qs = QuoteSettings::default_for(chat_id, 2.0);
    assert!(qs.include_reply && qs.include_media);
    qs.output_format = "img".to_owned();
    qs.smart_crop = true;
    qs.bubble_style = "classic".to_owned();
    qs.backdrop_style = "doodle".to_owned();
    qs.partial_quote_mode = "plain".to_owned();
    qs.show_topic_badge = false;
    quotes::upsert_settings(pool, &qs).await.unwrap();
    let loaded_qs = quotes::get_or_default_settings(pool, chat_id, 2.0)
        .await
        .unwrap();
    assert!(loaded_qs.include_reply && loaded_qs.include_media);
    assert_eq!(loaded_qs.output_format, "img");
    assert!(loaded_qs.smart_crop);
    assert_eq!(loaded_qs.bubble_style, "classic");
    assert_eq!(loaded_qs.backdrop_style, "doodle");
    assert_eq!(loaded_qs.partial_quote_mode, "plain");
    assert!(!loaded_qs.show_topic_badge);

    // 8b. Forum topics + media album grouping + usage-based sticker top + pack linking
    archive::upsert_forum_topic(pool, chat_id, topic_id, "Обсуждение Rust")
        .await
        .unwrap();
    archive::upsert_forum_topic(pool, chat_id, topic_id, "Rust и Postgres")
        .await
        .unwrap();
    let topics_map = archive::get_forum_topics_map(pool, chat_id, &[topic_id])
        .await
        .unwrap();
    assert_eq!(
        topics_map.get(&topic_id).map(String::as_str),
        Some("Rust и Postgres")
    );

    for i in 0..5i32 {
        let is_photo = i < 3;
        archive::insert_message(
            pool,
            &NewMessage {
                chat_id,
                message_id: 900 + i,
                message_thread_id: Some(topic_id),
                user_id: Some(alice),
                sender_chat_id: None,
                sender_name_cache: None,
                reply_to_message_id: None,
                forward_origin: None,
                text: if i == 0 {
                    Some("Альбом с митапа")
                } else {
                    (!is_photo).then_some("Текст после альбома")
                },
                entities: None,
                media_type: if is_photo { "photo" } else { "text" },
                file_id: is_photo.then_some("album_fid"),
                file_unique_id: is_photo.then_some("album_uniq"),
                media_group_id: Some(if is_photo { "mg_test_001" } else { "" }),
                special_payload: None,
                is_topic_message: true,
                created_at: now,
            },
        )
        .await
        .unwrap();
    }
    let album_rows = archive::get_album_messages(pool, chat_id, "mg_test_001", 10)
        .await
        .unwrap();
    assert_eq!(album_rows.len(), 3);
    assert_eq!(album_rows[0].message_id, 900);
    assert_eq!(album_rows[0].text.as_deref(), Some("Альбом с митапа"));

    let forward = archive::get_messages_forward(pool, chat_id, 900, true, Some(topic_id), 3)
        .await
        .unwrap();
    let backward = archive::get_messages_backward(pool, chat_id, 904, true, Some(topic_id), 3)
        .await
        .unwrap();
    for rows in [forward, backward] {
        assert_eq!(
            rows.iter().map(|m| m.message_id).collect::<Vec<_>>(),
            [900, 901, 902, 903, 904]
        );
    }

    // Link existing bot-created pack to chat_id, then verify cross-chat theft protection
    let linked = quotes::link_existing_pack(
        pool,
        chat_id,
        alice,
        "linked_group_pack_by_testbot",
        "Привязанный пак",
        17,
    )
    .await
    .unwrap();
    let linked_row = match linked {
        LinkPackOutcome::Linked(row) => row,
        other => panic!("expected Linked, got {other:?}"),
    };
    assert_eq!(linked_row.sticker_count, 17);
    assert!(linked_row.is_active);

    // Self-heal owner update
    quotes::update_pack_owner(pool, linked_row.id, bob)
        .await
        .unwrap();
    assert_eq!(
        quotes::get_active_pack(pool, chat_id)
            .await
            .unwrap()
            .unwrap()
            .owner_user_id,
        bob
    );

    // Attempting to link the same active pack from another chat must be rejected
    let stolen = quotes::link_existing_pack(
        pool,
        chat_id - 1,
        bob,
        "linked_group_pack_by_testbot",
        "Украденный пак",
        17,
    )
    .await
    .unwrap();
    assert!(matches!(stolen, LinkPackOutcome::BoundToAnotherChat));

    // Re-linking to the same chat reactivates it cleanly
    let reactivated = quotes::link_existing_pack(
        pool,
        chat_id,
        bob,
        "linked_group_pack_by_testbot",
        "Обновленный пак",
        18,
    )
    .await
    .unwrap();
    assert!(matches!(reactivated, LinkPackOutcome::Reactivated(_)));

    // Usage-based sticker top (/qtop): all-time, 7d windowed, chat-pack-only, and top packs
    for idx in 0..3 {
        quotes::record_sticker_usage(
            pool,
            chat_id,
            "u_st_chat_pack",
            "fid_st_chat_pack",
            Some("linked_group_pack_by_testbot"),
            Some("😂"),
            false,
            false,
        )
        .await
        .unwrap();
        archive::insert_message(
            pool,
            &NewMessage {
                chat_id,
                message_id: 950 + idx,
                message_thread_id: None,
                user_id: Some(alice),
                sender_chat_id: None,
                sender_name_cache: None,
                reply_to_message_id: None,
                forward_origin: None,
                text: None,
                entities: None,
                media_type: "sticker",
                file_id: Some("fid_st_chat_pack"),
                file_unique_id: Some("u_st_chat_pack"),
                media_group_id: None,
                special_payload: None,
                is_topic_message: false,
                created_at: now - Duration::hours(2),
            },
        )
        .await
        .unwrap();
    }
    for _ in 0..5 {
        quotes::record_sticker_usage(
            pool,
            chat_id,
            "u_st_ext_top",
            "fid_st_ext_top",
            Some("external_memes_pack"),
            Some("🔥"),
            false,
            false,
        )
        .await
        .unwrap();
    }

    let top_all = quotes::get_top_used_stickers(pool, chat_id, None, false, 10)
        .await
        .unwrap();
    assert_eq!(top_all.len(), 2);
    assert_eq!(top_all[0].file_unique_id, "u_st_ext_top");
    assert_eq!(top_all[0].use_count, 5);
    assert_eq!(top_all[1].file_unique_id, "u_st_chat_pack");
    assert_eq!(top_all[1].use_count, 3);

    let top_pack_only = quotes::get_top_used_stickers(pool, chat_id, None, true, 10)
        .await
        .unwrap();
    assert_eq!(top_pack_only.len(), 1);
    assert_eq!(top_pack_only[0].file_unique_id, "u_st_chat_pack");

    let top_7d =
        quotes::get_top_used_stickers(pool, chat_id, Some(now - Duration::days(7)), false, 10)
            .await
            .unwrap();
    assert_eq!(top_7d.len(), 1);
    assert_eq!(top_7d[0].file_unique_id, "u_st_chat_pack");
    assert_eq!(top_7d[0].use_count, 3);

    let top_packs = quotes::get_top_used_packs(pool, chat_id, 10).await.unwrap();
    assert_eq!(top_packs.len(), 2);
    assert_eq!(top_packs[0].set_name, "external_memes_pack");
    assert_eq!(top_packs[0].total_uses, 5);

    // Ensure empty BTreeMap analytics call is safe too
    let empty_tokens: BTreeMap<String, i64> = BTreeMap::new();
    db_stats::record_message_analytics(
        pool,
        chat_id,
        carol,
        &CounterIncrement {
            media_type: "photo".to_owned(),
            ..Default::default()
        },
        &empty_tokens,
        now,
    )
    .await
    .unwrap();

    // 9. QuotLy 1:1 multi-pack management + group rename + group->supergroup migration
    let old_group_id = -444000111i64;
    let new_supergroup_id = -100444000222i64;
    for cid in [old_group_id, new_supergroup_id] {
        sqlx::query("DELETE FROM chat_migrations WHERE old_chat_id = $1 OR new_chat_id = $1")
            .bind(cid)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM chats WHERE chat_id = $1")
            .bind(cid)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM sticker_packs WHERE chat_id = $1")
            .bind(cid)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM forum_topics WHERE chat_id = $1")
            .bind(cid)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM sticker_usage WHERE chat_id = $1")
            .bind(cid)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM quote_settings WHERE scope_id = $1")
            .bind(cid)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM user_chat_counters WHERE chat_id = $1")
            .bind(cid)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM rep_balances WHERE chat_id = $1")
            .bind(cid)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM rep_cooldowns WHERE chat_id = $1")
            .bind(cid)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM rep_reaction_votes WHERE chat_id = $1")
            .bind(cid)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM nofuck_challenges WHERE chat_id = $1")
            .bind(cid)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM media_pool WHERE source_chat_id = $1")
            .bind(cid)
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM messages WHERE chat_id = $1")
            .bind(cid)
            .execute(pool)
            .await
            .unwrap();
    }

    archive::upsert_chat(
        pool,
        old_group_id,
        "group",
        Some("Old Group Name"),
        None,
        false,
        false,
    )
    .await
    .unwrap();
    archive::update_member_admin_info(pool, old_group_id, alice, true, Some("главный"))
        .await
        .unwrap();
    rep::toggle_rating_switch(pool, old_group_id).await.unwrap(); // rating_enabled -> false
    verify_pair_cooldowns(pool, old_group_id, alice, bob, carol, now).await;

    let idx1 = quotes::next_pack_index(pool, old_group_id).await.unwrap();
    assert_eq!(idx1, 1);
    let p1 = quotes::create_pack_record(
        pool,
        old_group_id,
        idx1,
        alice,
        "g444000111_p1_by_testbot",
        "Old Group Name — цитаты #1 (@testbot)",
        1,
    )
    .await
    .unwrap();
    quotes::record_pack_item(
        pool,
        p1.id,
        "st_fid_1",
        "st_uniq_1",
        old_group_id,
        Some(10),
        alice,
        Some(120),
    )
    .await
    .unwrap();
    // Rename pack #1
    quotes::rename_pack(pool, p1.id, "Золотой фонд чата")
        .await
        .unwrap();
    // Create pack #2 explicitly
    let idx2 = quotes::next_pack_index(pool, old_group_id).await.unwrap();
    assert_eq!(idx2, 2);
    let p2 = quotes::create_pack_record(
        pool,
        old_group_id,
        idx2,
        bob,
        "g444000111_p2_by_testbot",
        "Том 2",
        1,
    )
    .await
    .unwrap();
    assert_eq!(
        quotes::get_active_pack(pool, old_group_id)
            .await
            .unwrap()
            .unwrap()
            .id,
        p2.id
    );
    // Switch active pack back to #1 after cleanup
    quotes::remove_pack_item(pool, p1.id, "st_uniq_1", Some(119))
        .await
        .unwrap();
    assert!(
        quotes::set_active_pack(pool, old_group_id, p1.id)
            .await
            .unwrap()
    );
    assert_eq!(
        quotes::get_active_pack(pool, old_group_id)
            .await
            .unwrap()
            .unwrap()
            .sticker_count,
        119
    );

    // Group rename must NOT lose sticker pack binding
    archive::upsert_chat(
        pool,
        old_group_id,
        "group",
        Some("Completely Renamed Group"),
        None,
        false,
        false,
    )
    .await
    .unwrap();
    assert_eq!(
        quotes::list_chat_packs(pool, old_group_id)
            .await
            .unwrap()
            .len(),
        2
    );

    // Seed an early message + colliding media row in new_supergroup_id before migration runs
    archive::upsert_chat(
        pool,
        new_supergroup_id,
        "supergroup",
        Some("Completely Renamed Group"),
        None,
        false,
        false,
    )
    .await
    .unwrap();
    media_pool::index_media(
        pool,
        "gif",
        "mig_gif_dup",
        "fid_old",
        old_group_id,
        Some(alice),
    )
    .await
    .unwrap();
    media_pool::index_media(
        pool,
        "gif",
        "mig_gif_dup",
        "fid_new",
        new_supergroup_id,
        Some(bob),
    )
    .await
    .unwrap();
    sqlx::query("INSERT INTO media_votes (media_id, user_id, vote)
        SELECT id, $2, -1 FROM media_pool WHERE source_chat_id = $1 AND file_unique_id = 'mig_gif_dup'")
        .bind(old_group_id).bind(alice).execute(pool).await.unwrap();
    let _ = nofuck::start_or_status(pool, old_group_id, alice, now)
        .await
        .unwrap();
    archive::upsert_forum_topic(pool, old_group_id, 77, "Важное")
        .await
        .unwrap();
    quotes::record_sticker_usage(
        pool,
        old_group_id,
        "mig_st_1",
        "mig_fid_1",
        Some("g444000111_p1_by_testbot"),
        Some("💜"),
        false,
        false,
    )
    .await
    .unwrap();
    quotes::record_sticker_usage(
        pool,
        new_supergroup_id,
        "mig_st_1",
        "mig_fid_1_new",
        Some("g444000111_p1_by_testbot"),
        Some("💜"),
        false,
        false,
    )
    .await
    .unwrap();

    let (bot, state) = test_bot_state(&db);
    let membership = verify_membership_updates(&bot, &state, old_group_id, alice).await;

    use slovobot_pro::bot::releases::toggle_subscription;
    use teloxide::types::{ChatId, MessageId};
    for (chat, id, enabled) in [
        (old_group_id, 1, true),
        (new_supergroup_id, 1, true),
        (new_supergroup_id, 2, false),
    ] {
        assert_eq!(
            toggle_subscription(pool, ChatId(chat), MessageId(id))
                .await
                .unwrap(),
            Some(enabled)
        );
    }

    // Perform atomic group -> supergroup migration
    assert!(
        archive::migrate_chat_id(pool, old_group_id, new_supergroup_id, 3)
            .await
            .unwrap()
    );
    // Second call (e.g. migrate_from_chat_id after migrate_to_chat_id) must be an idempotent no-op
    assert!(
        !archive::migrate_chat_id(pool, old_group_id, new_supergroup_id, 3)
            .await
            .unwrap()
    );

    let merged: (i32, String) = sqlx::query_as("SELECT score, status FROM media_pool WHERE source_chat_id = $1 AND file_unique_id = 'mig_gif_dup'")
        .bind(new_supergroup_id).fetch_one(pool).await.unwrap();
    assert_eq!(merged, (-1, "banned".into()));
    // Both sticker packs + custom title + active flag survive under new_supergroup_id!
    let migrated_packs = quotes::list_chat_packs(pool, new_supergroup_id)
        .await
        .unwrap();
    assert_eq!(migrated_packs.len(), 2);
    assert_eq!(migrated_packs[0].pack_title, "Золотой фонд чата");
    assert!(migrated_packs[0].is_active);
    assert_eq!(migrated_packs[1].pack_title, "Том 2");
    assert!(
        quotes::list_chat_packs(pool, old_group_id)
            .await
            .unwrap()
            .is_empty()
    );
    let release_notifications: bool =
        sqlx::query_scalar("SELECT release_notifications FROM chats WHERE chat_id = $1")
            .bind(new_supergroup_id)
            .fetch_one(pool)
            .await
            .unwrap();
    assert!(
        !release_notifications,
        "migration must preserve an explicit opt-out"
    );

    // Chat settings & chat_members FK survived migration
    let targets: Vec<i64> = sqlx::query_scalar(
        "SELECT target_id FROM rep_cooldowns WHERE chat_id = $1 AND giver_id = $2 ORDER BY target_id"
    ).bind(new_supergroup_id).bind(alice).fetch_all(pool).await.unwrap();
    assert_eq!(targets, [bob, carol]);
    assert!(
        !rep::is_rating_enabled(pool, new_supergroup_id)
            .await
            .unwrap()
    );
    assert_eq!(stored_membership(pool, new_supergroup_id).await, membership);
    let migrated_member = archive::get_chat_member(pool, new_supergroup_id, alice)
        .await
        .unwrap()
        .expect("chat_members must survive migration");
    assert_eq!(migrated_member.tg_admin_title.as_deref(), Some("главный"));
    assert!(
        nofuck::load_active_participants(pool)
            .await
            .unwrap()
            .contains(&(new_supergroup_id, alice))
    );
    // Forum topics & merged sticker usage survived migration
    let migrated_topics = archive::get_forum_topics_map(pool, new_supergroup_id, &[77])
        .await
        .unwrap();
    assert_eq!(migrated_topics.get(&77).map(String::as_str), Some("Важное"));
    let migrated_top = quotes::get_top_used_stickers(pool, new_supergroup_id, None, false, 10)
        .await
        .unwrap();
    assert_eq!(migrated_top.len(), 1);
    assert_eq!(migrated_top[0].use_count, 2);

    let late_removal = membership_update(
        old_group_id,
        alice,
        state.bot_user_id,
        json!({"status": "member"}),
        json!({"status": "left"}),
    );
    handle_my_chat_member(bot.clone(), late_removal, state.clone())
        .await
        .unwrap();
    let old_chat_exists: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM chats WHERE chat_id = $1)")
            .bind(old_group_id)
            .fetch_one(pool)
            .await
            .unwrap();
    assert!(!old_chat_exists);
    assert_eq!(stored_membership(pool, new_supergroup_id).await, membership);
    verify_message_edits(&bot, &state, chat_id, bob).await;
    verify_active_traffic_heals_membership(&bot, &state, chat_id, alice).await;
}

fn test_bot_state(db: &Database) -> (AppBot, AppState) {
    let cfg = Arc::new(AppConfig::default());
    let command_cooldowns = slovobot_pro::bot::cooldowns::CommandCooldowns::new(&cfg.cooldowns);
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let bot = Bot::with_client("test-token", http.clone())
        .set_api_url("http://localhost:0".parse().unwrap())
        .throttle(Default::default());
    let state = AppState {
        assets: AssetCache::new(
            cfg.storage.cache_dir.clone(),
            cfg.storage.twemoji_base_url.clone(),
            http.clone(),
        ),
        cfg,
        db: db.clone(),
        llm_http: http.clone(),
        http,
        renderer: QuoteRenderer::new(1),
        metrics: Default::default(),
        bot_username: Arc::new("testbot".to_owned()),
        bot_user_id: 1,
        anekdot_base_url: slovobot_pro::features::jokes::ANEKDOT_BASE_URL.into(),
        anek_searches: slovobot_pro::features::jokes::anek_search_cache(),
        llm_cooldowns: Cache::new(10),
        command_cooldowns,
        dm_forward_batches: Default::default(),
        tasks: Default::default(),
        shutdown: Default::default(),
        active_nofuck: Default::default(),
        pending_bot_memberships: Default::default(),
        known_chats: Cache::new(10),
        known_users: Cache::new(10),
        rep_triggers: Cache::new(10),
        chat_cooldowns: Cache::new(10),
        rating_enabled: Cache::new(10),
        gif_enabled: Cache::new(10),
        gif_cleanup: Default::default(),
        toxic_holders: Cache::new(10),
        chat_ranks: Cache::new(10),
        pack_locks: Default::default(),
        pending_pack_creations: Cache::new(10),
        pending_pack_imports: Cache::new(10),
    };
    (bot, state)
}

async fn verify_pair_cooldowns(
    pool: &PgPool,
    chat: i64,
    giver: i64,
    first: i64,
    second: i64,
    now: DateTime<Utc>,
) {
    let global = ReputationConfig::default();
    let pairs = ReputationConfig {
        cooldown_per_target: true,
        ..global.clone()
    };
    let vote = |id, target, cfg, time| {
        rep::apply_reaction_reputation_change(pool, chat, giver, target, id, 1, "👍", cfg, time)
    };
    assert!(matches!(
        vote(1, first, &global, now).await.unwrap(),
        Some(RepChangeOutcome::Applied { .. })
    ));
    assert!(matches!(
        vote(2, second, &pairs, now).await.unwrap(),
        Some(RepChangeOutcome::Cooldown { .. })
    ));
    let later = now + Duration::seconds(global.cooldown_for_delta(1) + 1);
    let (a, b) = tokio::join!(vote(3, first, &pairs, later), vote(4, first, &pairs, later));
    let results = [a.unwrap(), b.unwrap()];
    assert!(
        results
            .iter()
            .any(|r| matches!(r, Some(RepChangeOutcome::Applied { .. })))
    );
    assert!(
        results
            .iter()
            .any(|r| matches!(r, Some(RepChangeOutcome::Cooldown { .. })))
    );
    assert!(matches!(
        vote(5, second, &global, later).await.unwrap(),
        Some(RepChangeOutcome::Cooldown { .. })
    ));
    // A failed reaction did not consume the vote and the first recipient stays on cooldown.
    assert!(matches!(
        vote(2, second, &pairs, later).await.unwrap(),
        Some(RepChangeOutcome::Applied { .. })
    ));
    assert!(matches!(
        vote(6, first, &pairs, later).await.unwrap(),
        Some(RepChangeOutcome::Cooldown { .. })
    ));
}

async fn stored_membership(pool: &PgPool, chat_id: i64) -> (String, bool, DateTime<Utc>) {
    sqlx::query_as(
        "SELECT bot_status, bot_is_admin, bot_status_updated_at FROM chats WHERE chat_id = $1",
    )
    .bind(chat_id)
    .fetch_one(pool)
    .await
    .unwrap()
}

fn membership_update(
    chat_id: i64,
    actor_id: i64,
    bot_id: i64,
    mut old: Value,
    mut new: Value,
) -> ChatMemberUpdated {
    let bot_user = json!({"id": bot_id, "is_bot": true, "first_name": "Test"});
    old["user"] = bot_user.clone();
    new["user"] = bot_user;
    serde_json::from_value(json!({
        "chat": {"id": chat_id, "type": "group", "title": "Old Group Name"},
        "from": {"id": actor_id, "is_bot": false, "first_name": "Tester"},
        "date": Utc::now().timestamp(),
        "old_chat_member": old,
        "new_chat_member": new
    }))
    .unwrap()
}

async fn verify_membership_updates(
    bot: &AppBot,
    state: &AppState,
    chat_id: i64,
    user_id: i64,
) -> (String, bool, DateTime<Utc>) {
    let pool = state.db.pool();
    let member = json!({"status": "member"});
    let admin = json!({
        "status": "administrator", "is_anonymous": false, "can_be_edited": true,
        "can_manage_chat": true, "can_change_info": true, "can_delete_messages": true,
        "can_manage_video_chats": false, "can_invite_users": true,
        "can_restrict_members": true, "can_promote_members": false
    });
    let restricted = json!({
        "status": "restricted", "until_date": 0, "is_member": true,
        "can_send_messages": true, "can_send_audios": false,
        "can_send_documents": false, "can_send_photos": false,
        "can_send_videos": false, "can_send_video_notes": false,
        "can_send_voice_notes": false, "can_send_other_messages": false,
        "can_add_web_page_previews": false, "can_change_info": false,
        "can_invite_users": false, "can_pin_messages": false,
        "can_manage_topics": false, "can_send_polls": false
    });
    let mut restricted_non_member = restricted.clone();
    restricted_non_member["is_member"] = json!(false);
    let kicked = json!({"status": "kicked", "until_date": 0});
    let mut previous = json!({"status": "left"});
    sqlx::query(
        "UPDATE chats SET gif_enabled = FALSE, custom_rep_triggers = TRUE WHERE chat_id = $1",
    )
    .bind(chat_id)
    .execute(pool)
    .await
    .unwrap();

    let retry_pool = PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(std::time::Duration::from_secs(1))
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let mut retry_state = state.clone();
    retry_state.db = Database::from_pool(retry_pool);

    for (next, status, is_admin) in [
        (member.clone(), "member", false),
        (admin.clone(), "administrator", true),
        (member.clone(), "member", false),
        (restricted, "restricted", false),
        (restricted_non_member.clone(), "left", false),
        (member.clone(), "member", false),
        (kicked, "kicked", false),
        (restricted_non_member, "left", false),
        (admin, "administrator", true),
    ] {
        state.known_chats.insert(
            chat_id,
            ChatMeta {
                chat_type: "group",
                title: None,
                username: None,
                is_forum: false,
            },
        );
        let inactive = matches!(status, "left" | "kicked");
        if inactive {
            state.rep_triggers.insert(
                chat_id,
                Arc::new(rep::get_chat_triggers(pool, chat_id).await.unwrap()),
            );
            state.rating_enabled.insert(chat_id, false);
            state.gif_enabled.insert(chat_id, false);
            state.toxic_holders.insert(chat_id, Some(user_id));
            state.chat_ranks.insert(chat_id, 1);
        }
        let update = membership_update(
            chat_id,
            user_id,
            state.bot_user_id,
            previous.clone(),
            next.clone(),
        );
        if status == "kicked" {
            let held_connection = retry_state.db.pool().acquire().await.unwrap();
            let release_connection = async {
                tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
                assert_eq!(stored_membership(pool, chat_id).await.0, "member");
                assert!(!state.active_nofuck.contains(&(chat_id, user_id)));
                drop(held_connection);
            };
            let (response, ()) = tokio::join!(
                handle_my_chat_member(bot.clone(), update, retry_state.clone()),
                release_connection,
            );
            response.unwrap();
        } else if is_admin && previous["is_member"] == false {
            let held_connection = retry_state.db.pool().acquire().await.unwrap();
            handle_my_chat_member(bot.clone(), update, retry_state.clone())
                .await
                .unwrap();
            assert_eq!(stored_membership(pool, chat_id).await.0, "left");
            assert!(state.pending_bot_memberships.contains_key(&chat_id));
            assert!(!state.active_nofuck.contains(&(chat_id, user_id)));
            drop(held_connection);

            let retry_message = serde_json::from_value(json!({
                "chat": {"id": chat_id, "type": "group", "title": "Old Group Name"},
                "from": {"id": user_id, "is_bot": false, "first_name": "Tester"},
                "message_id": 9022,
                "date": Utc::now().timestamp(),
                "edit_date": Utc::now().timestamp(),
                "text": "Сообщение после возвращения бота"
            }))
            .unwrap();
            handle_edited_message(bot.clone(), retry_message, retry_state.clone())
                .await
                .unwrap();
            assert!(!state.pending_bot_memberships.contains_key(&chat_id));
            assert_eq!(
                state.known_chats.get(&chat_id).unwrap().title.as_deref(),
                Some("Old Group Name")
            );
        } else {
            handle_my_chat_member(bot.clone(), update, state.clone())
                .await
                .unwrap();
            assert!(state.known_chats.get(&chat_id).is_none());
        }
        let stored = stored_membership(pool, chat_id).await;
        assert_eq!((stored.0.as_str(), stored.1), (status, is_admin));
        assert_eq!(state.active_nofuck.contains(&(chat_id, user_id)), !inactive);
        if inactive {
            assert!(state.known_chats.get(&chat_id).is_none());
            assert!(state.rep_triggers.get(&chat_id).is_none());
            assert!(state.rating_enabled.get(&chat_id).is_none());
            assert!(state.gif_enabled.get(&chat_id).is_none());
            assert!(state.toxic_holders.get(&chat_id).is_none());
            assert!(state.chat_ranks.get(&chat_id).is_none());
            assert!(
                !nofuck::load_active_participants(pool)
                    .await
                    .unwrap()
                    .contains(&(chat_id, user_id))
            );
        }
        previous = next;
    }

    let membership = stored_membership(pool, chat_id).await;
    let mut unrelated = membership_update(
        chat_id,
        user_id,
        state.bot_user_id,
        previous,
        json!({"status": "left"}),
    );
    unrelated.new_chat_member.user.id = UserId(state.bot_user_id as u64 + 1);
    state.rating_enabled.insert(chat_id, false);
    handle_my_chat_member(bot.clone(), unrelated, state.clone())
        .await
        .unwrap();
    assert_eq!(stored_membership(pool, chat_id).await, membership);
    assert_eq!(state.rating_enabled.get(&chat_id), Some(false));
    assert!(state.active_nofuck.contains(&(chat_id, user_id)));
    assert!(!state.pending_bot_memberships.contains_key(&chat_id));

    let flags: (bool, bool, bool) = sqlx::query_as(
        "SELECT rating_enabled, gif_enabled, custom_rep_triggers FROM chats WHERE chat_id = $1",
    )
    .bind(chat_id)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(flags, (false, false, true));
    assert_eq!(
        nofuck::load_active_participants_for_chat(pool, chat_id)
            .await
            .unwrap(),
        vec![(chat_id, user_id)]
    );
    membership
}

async fn verify_media_vote_totals(pool: &PgPool, chat: i64, gif: i64, alice: i64, bob: i64) {
    let sticker: i64 = sqlx::query_scalar(
        "INSERT INTO media_pool (pool_kind, file_unique_id, file_id, source_chat_id)
         VALUES ('sticker', 'vote_test_sticker', 'fid', $1) RETURNING id",
    )
    .bind(chat)
    .fetch_one(pool)
    .await
    .unwrap();
    for id in [gif, sticker] {
        for msg in [556, 557] {
            media_pool::record_bot_sent_media(pool, chat, msg, id)
                .await
                .unwrap();
        }
        let cast = |message, user, vote| {
            media_pool::vote_on_sent_media(pool, chat, message, user, vote, 3)
        };
        let (a, b) = tokio::join!(cast(556, alice, -1), cast(557, bob, -1));
        let scores = [a.unwrap().unwrap().score, b.unwrap().unwrap().score];
        assert!(scores.contains(&-2));
        let result = cast(556, 1234567, 1).await.unwrap().unwrap();
        assert_eq!(result.score, -1);
        assert_eq!(result.new_status, "banned");
        for mode in [true, false] {
            let items = if id == gif {
                media_pool::fetch_gifs(pool, Some(chat), mode, 5)
                    .await
                    .unwrap()
            } else {
                media_pool::fetch_stickers(pool, Some(chat), mode, 5)
                    .await
                    .unwrap()
            };
            assert!(!items.iter().any(|item| item.id == id));
        }
        let neutral = cast(557, 1234568, 1).await.unwrap().unwrap();
        assert_eq!(neutral.score, 0);
        assert_eq!(neutral.new_status, "unreviewed");
        let changed = cast(556, alice, 1).await.unwrap().unwrap();
        assert_eq!(changed.score, 2);
        if id == gif {
            assert_eq!(changed.new_status, "unreviewed");
            assert!(
                media_pool::fetch_gifs(pool, Some(chat), false, 5)
                    .await
                    .unwrap()
                    .iter()
                    .any(|item| item.id == gif)
            );
            let approved = cast(557, 1234569, 1).await.unwrap().unwrap();
            assert_eq!(approved.score, 3);
            assert_eq!(approved.new_status, "approved");
            assert!(
                media_pool::fetch_gifs(pool, Some(chat), true, 5)
                    .await
                    .unwrap()
                    .iter()
                    .any(|item| item.id == gif)
            );
        } else {
            assert_eq!(changed.new_status, "approved");
        }
    }
}

async fn verify_media_threshold_change(pool: &PgPool) {
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("CREATE TEMP TABLE media_pool (LIKE public.media_pool INCLUDING DEFAULTS INCLUDING IDENTITY) ON COMMIT DROP")
        .execute(&mut *tx).await.unwrap();
    sqlx::query(
        "INSERT INTO media_pool (pool_kind, file_unique_id, file_id, score, status)
        SELECT 'gif', n::text, n::text, 2, 'approved' FROM generate_series(1, 1001) n",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query("INSERT INTO media_pool (pool_kind, file_unique_id, file_id, score, status)
        VALUES ('gif', 'legacy', 'legacy', -1, 'unreviewed'), ('sticker', 'st', 'st', 1, 'approved')")
        .execute(&mut *tx).await.unwrap();
    for (threshold, expected) in [(3, (1001, 1, 1)), (1, (0, 1002, 1))] {
        media_pool::reconcile_statuses(&mut tx, threshold)
            .await
            .unwrap();
        let counts: (i64, i64, i64) = sqlx::query_as("SELECT COUNT(*) FILTER (WHERE status = 'unreviewed'),
            COUNT(*) FILTER (WHERE status = 'approved'), COUNT(*) FILTER (WHERE status = 'banned') FROM media_pool")
            .fetch_one(&mut *tx).await.unwrap();
        assert_eq!(counts, expected);
    }
    tx.rollback().await.unwrap();
}

async fn verify_message_edits(bot: &AppBot, state: &AppState, chat_id: i64, user_id: i64) {
    let pool = state.db.pool();
    let analytics_before = edit_analytics_snapshot(pool, chat_id, user_id).await;
    let archived_before = state
        .metrics
        .messages_archived_total
        .load(Ordering::Relaxed);
    let edited_at = DateTime::from_timestamp(Utc::now().timestamp(), 0).unwrap();
    let created_at = edited_at - Duration::minutes(1);
    let original = NewMessage {
        chat_id,
        message_id: 9020,
        message_thread_id: Some(77),
        user_id: Some(user_id),
        sender_chat_id: None,
        sender_name_cache: None,
        reply_to_message_id: Some(100),
        forward_origin: None,
        text: Some("Красивый текст"),
        entities: Some(json!([QuoteEntity {
            offset_utf16: 0,
            length_utf16: 14,
            kind: QuoteEntityKind::Bold,
        }])),
        media_type: "text",
        file_id: None,
        file_unique_id: None,
        media_group_id: None,
        special_payload: None,
        is_topic_message: true,
        created_at,
    };
    archive::insert_message(pool, &original).await.unwrap();
    nofuck::start_or_status(pool, chat_id, user_id, created_at)
        .await
        .unwrap();
    state.active_nofuck.insert((chat_id, user_id));

    let mut payload = json!({
        "chat": {"id": chat_id, "type": "supergroup", "title": "Test Rust Group"},
        "from": {"id": user_id, "is_bot": false, "first_name": "Tester"},
        "message_id": original.message_id,
        "date": edited_at.timestamp(),
        "edit_date": edited_at.timestamp(),
        "text": "/nofuck_challenge блять"
    });
    for text in ["/nofuck_challenge блять", "/анек@otherbot блять"] {
        payload["text"] = json!(text);
        let command_edit = serde_json::from_value(payload.clone()).unwrap();
        handle_edited_message(bot.clone(), command_edit, state.clone())
            .await
            .unwrap();
        assert!(state.active_nofuck.contains(&(chat_id, user_id)));
    }
    assert_eq!(state.metrics.commands_total.load(Ordering::Relaxed), 0);

    payload["text"] = json!("😂 блять");
    payload["entities"] = json!([{"type": "code", "offset": 3, "length": 5}]);
    let code_edit = serde_json::from_value(payload.clone()).unwrap();
    handle_edited_message(bot.clone(), code_edit, state.clone())
        .await
        .unwrap();
    assert!(state.active_nofuck.contains(&(chat_id, user_id)));

    payload["text"] = json!("/ блять");
    payload["entities"] = json!([]);
    for _ in 0..2 {
        let edit = serde_json::from_value(payload.clone()).unwrap();
        handle_edited_message(bot.clone(), edit, state.clone())
            .await
            .unwrap();
    }
    let archived = archive::get_message(pool, chat_id, original.message_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(archived.text.as_deref(), Some("/ блять"));
    assert!(archived.entities.is_none());
    assert_eq!(archived.created_at, created_at);
    assert_eq!(archived.reply_to_message_id, original.reply_to_message_id);
    assert_eq!(archived.message_thread_id, original.message_thread_id);
    assert!(archived.is_topic_message);
    let stored_edit_time: DateTime<Utc> =
        sqlx::query_scalar("SELECT edited_at FROM messages WHERE chat_id = $1 AND message_id = $2")
            .bind(chat_id)
            .bind(original.message_id)
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(stored_edit_time, edited_at);

    let challenge: (bool, i32) = sqlx::query_as(
        "SELECT active, violations FROM nofuck_challenges WHERE chat_id = $1 AND user_id = $2",
    )
    .bind(chat_id)
    .bind(user_id)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(challenge, (false, 1));
    assert!(!state.active_nofuck.contains(&(chat_id, user_id)));
    assert_eq!(
        state
            .metrics
            .nofuck_violations_total
            .load(Ordering::Relaxed),
        1
    );

    archive::apply_message_edit(
        pool,
        &EditedMessage {
            message: original.clone(),
            edited_at: created_at,
        },
    )
    .await
    .unwrap();
    let archived = archive::get_message(pool, chat_id, original.message_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(archived.text.as_deref(), Some("/ блять"));

    let missing_id = original.message_id + 1;
    archive::apply_message_edit(
        pool,
        &EditedMessage {
            message: NewMessage {
                message_id: missing_id,
                text: Some("Старая подпись"),
                ..original
            },
            edited_at,
        },
    )
    .await
    .unwrap();
    let inserted = archive::get_message(pool, chat_id, missing_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(inserted.text.as_deref(), Some("Старая подпись"));
    assert_eq!(inserted.created_at, created_at);

    let media_id = missing_id + 1;
    let mut media = json!({
        "chat": payload["chat"],
        "from": payload["from"],
        "message_id": media_id,
        "date": created_at.timestamp(),
        "edit_date": edited_at.timestamp(),
        "animation": {
            "file_id": "edit-animation", "file_unique_id": "edit-animation-unique",
            "width": 64, "height": 64, "duration": 1, "mime_type": "image/gif", "file_size": 1024
        },
        "caption": "Старая подпись",
        "caption_entities": [{"type": "italic", "offset": 0, "length": 6}]
    });
    for (caption, kind) in [("Старая подпись", "italic"), ("Новая подпись", "bold")]
    {
        media["caption"] = json!(caption);
        media["caption_entities"][0]["type"] = json!(kind);
        let edit: Message = serde_json::from_value(media.clone()).unwrap();
        assert!(edit.animation().is_some());
        handle_edited_message(bot.clone(), edit, state.clone())
            .await
            .unwrap();
        let archived = archive::get_message(pool, chat_id, media_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(archived.text.as_deref(), Some(caption));
        let entities: Vec<QuoteEntity> =
            serde_json::from_value(archived.entities.unwrap()).unwrap();
        let expected = if kind == "italic" {
            QuoteEntityKind::Italic
        } else {
            QuoteEntityKind::Bold
        };
        assert_eq!(entities[0].kind, expected);
    }

    let media_fields = media.as_object_mut().unwrap();
    media_fields.remove("caption");
    media_fields.remove("caption_entities");
    let edit = serde_json::from_value(media).unwrap();
    handle_edited_message(bot.clone(), edit, state.clone())
        .await
        .unwrap();
    let archived = archive::get_message(pool, chat_id, media_id)
        .await
        .unwrap()
        .unwrap();
    assert!(archived.text.is_none());
    assert!(archived.entities.is_none());
    assert_eq!(archived.media_type, "animation");
    assert_eq!(archived.file_id.as_deref(), Some("edit-animation"));

    let dm_id = user_id;
    nofuck::start_or_status(pool, dm_id, user_id, created_at)
        .await
        .unwrap();
    state.active_nofuck.insert((dm_id, user_id));
    let dm = serde_json::from_value(json!({
        "chat": {"id": dm_id, "type": "private", "first_name": "Tester"},
        "from": payload["from"],
        "message_id": media_id,
        "date": created_at.timestamp(),
        "edit_date": edited_at.timestamp(),
        "text": "блять",
        "forward_origin": {"type": "user", "date": created_at.timestamp(), "sender_user": payload["from"]}
    }))
    .unwrap();
    let violations_before_dm = state
        .metrics
        .nofuck_violations_total
        .load(Ordering::Relaxed);
    handle_edited_message(bot.clone(), dm, state.clone())
        .await
        .unwrap();
    assert_eq!(
        state
            .metrics
            .nofuck_violations_total
            .load(Ordering::Relaxed),
        violations_before_dm
    );
    assert!(state.active_nofuck.contains(&(dm_id, user_id)));
    assert!(state.dm_forward_batches.is_empty());
    let archived_dm = archive::get_message(pool, dm_id, media_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(archived_dm.text.as_deref(), Some("блять"));
    assert!(archived_dm.forward_origin.is_some());

    assert_eq!(
        edit_analytics_snapshot(pool, chat_id, user_id).await,
        analytics_before
    );
    assert_eq!(
        state
            .metrics
            .messages_archived_total
            .load(Ordering::Relaxed),
        archived_before
    );
}

async fn edit_analytics_snapshot(pool: &PgPool, chat_id: i64, user_id: i64) -> Value {
    sqlx::query_scalar(
        r#"
        SELECT jsonb_build_object(
            'user_chat_counters', (SELECT jsonb_agg(c ORDER BY user_id) FROM user_chat_counters c WHERE chat_id = $1),
            'word_stats', (SELECT jsonb_agg(w ORDER BY user_id, word) FROM word_stats w WHERE chat_id = $1),
            'chat_word_stats', (SELECT jsonb_agg(w ORDER BY word) FROM chat_word_stats w WHERE chat_id = $1),
            'user_word_stats', (SELECT jsonb_agg(w ORDER BY word) FROM user_word_stats w WHERE user_id = $2),
            'media_pool', (SELECT jsonb_agg(m ORDER BY id) FROM media_pool m WHERE source_chat_id = $1)
        )
        "#,
    )
    .bind(chat_id)
    .bind(user_id)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn verify_active_traffic_heals_membership(
    bot: &AppBot,
    state: &AppState,
    chat_id: i64,
    user_id: i64,
) {
    let pool = state.db.pool();
    archive::update_bot_chat_membership(
        pool,
        chat_id,
        "supergroup",
        Some("Test Rust Group"),
        None,
        false,
        "kicked",
        false,
    )
    .await
    .unwrap();
    nofuck::start_or_status(pool, chat_id, user_id, Utc::now())
        .await
        .unwrap();
    state.active_nofuck.remove(&(chat_id, user_id));
    state.known_chats.invalidate(&chat_id);

    let mut payload = json!({
        "chat": {"id": chat_id, "type": "supergroup", "title": "Test Rust Group"},
        "from": {"id": user_id, "is_bot": false, "first_name": "Tester"},
        "message_id": 9030,
        "date": Utc::now().timestamp(),
        "left_chat_member": {"id": state.bot_user_id, "is_bot": true, "first_name": "Test"}
    });
    let leave = serde_json::from_value(payload.clone()).unwrap();
    handle_message(bot.clone(), leave, state.clone())
        .await
        .unwrap();
    assert!(
        archive::get_message(pool, chat_id, 9030)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(stored_membership(pool, chat_id).await.0, "kicked");
    assert!(!state.active_nofuck.contains(&(chat_id, user_id)));

    payload.as_object_mut().unwrap().remove("left_chat_member");
    payload["message_id"] = json!(9031);
    payload["text"] = json!("Бот снова в группе");
    let traffic = serde_json::from_value(payload).unwrap();
    handle_message(bot.clone(), traffic, state.clone())
        .await
        .unwrap();
    assert_eq!(stored_membership(pool, chat_id).await.0, "active");
    assert!(state.active_nofuck.contains(&(chat_id, user_id)));
}
