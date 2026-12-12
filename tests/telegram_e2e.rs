#[path = "common/anek_mock.rs"]
mod anek_mock;
#[path = "common/telegram_mock.rs"]
mod telegram_mock;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use moka::sync::Cache;
use reqwest::Method;
use serde_json::{Value, json};
use sqlx::{PgPool, postgres::PgPoolOptions};
use teloxide::adaptors::throttle::Limits;
use teloxide::prelude::*;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use slovobot_pro::bot::handlers::{
    handle_callback_query, handle_edited_message, handle_message, handle_message_reaction,
    handle_message_reaction_count, handle_my_chat_member,
};
use slovobot_pro::bot::{AppBot, AppState};
use slovobot_pro::config::AppConfig;
use slovobot_pro::db::Database;
use slovobot_pro::observability::{Metrics, run_http_server};
use slovobot_pro::render::{QuoteRenderer, assets::AssetCache};

use telegram_mock::{CapturedRequest, MockTelegram};

const BOT_ID: i64 = 880099;

struct TestContext {
    mock: MockTelegram,
    bot: AppBot,
    state: AppState,
}

impl TestContext {
    async fn new(chats: &[i64], users: &[i64]) -> Option<Self> {
        let Ok(url) = std::env::var("DATABASE_URL") else {
            eprintln!("DATABASE_URL not set; skipping Telegram E2E test");
            return None;
        };
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .expect("connect to test PostgreSQL");
        let db = Database::from_pool(pool);
        db.migrate().await.expect("run migrations");
        clean_rows(db.pool(), chats, users).await;

        let mock = MockTelegram::start().await;
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let bot = Bot::with_client("test-token", http.clone())
            .set_api_url(mock.url())
            .throttle(Limits {
                messages_per_sec_chat: 100,
                messages_per_min_chat: 100,
                messages_per_min_channel_or_supergroup: 100,
                messages_per_sec_overall: 100,
            });

        let mut cfg = AppConfig::default();
        cfg.quotes.dm_forward_debounce_ms = 60_000;
        cfg.cooldowns.user_secs = 0;
        cfg.cooldowns.global_secs = 0;
        cfg.storage.cache_dir = std::env::temp_dir().join(format!(
            "slovobot-test-{}-{}",
            std::process::id(),
            mock.url().port().unwrap()
        ));
        cfg.storage.twemoji_base_url = mock.url().join("twemoji").unwrap().to_string();

        let metrics = Arc::new(Metrics::default());
        let command_cooldowns = slovobot_pro::bot::cooldowns::CommandCooldowns::new(&cfg.cooldowns);
        let state = AppState {
            assets: AssetCache::new(
                cfg.storage.cache_dir.clone(),
                cfg.storage.twemoji_base_url.clone(),
                http.clone(),
            )
            .with_metrics(&metrics),
            cfg: Arc::new(cfg),
            db,
            llm_http: http.clone(),
            http,
            renderer: QuoteRenderer::new(1),
            metrics,
            bot_username: Arc::new("e2etestbot".to_owned()),
            bot_user_id: BOT_ID,
            anekdot_base_url: mock.url().to_string().into(),
            anek_searches: slovobot_pro::features::jokes::anek_search_cache(),
            llm_cooldowns: Cache::new(100),
            command_cooldowns,
            dm_forward_batches: Default::default(),
            tasks: Default::default(),
            shutdown: Default::default(),
            active_nofuck: Default::default(),
            pending_bot_memberships: Default::default(),
            known_chats: Cache::new(100),
            known_users: Cache::new(100),
            rep_triggers: Cache::new(100),
            chat_cooldowns: Cache::new(100),
            rating_enabled: Cache::new(100),
            gif_enabled: Cache::new(100),
            gif_cleanup: Default::default(),
            toxic_holders: Cache::new(100),
            chat_ranks: Cache::new(100),
            pack_locks: Default::default(),
            pending_pack_creations: Cache::new(100),
            pending_pack_imports: Cache::new(100),
        };
        Some(Self { mock, bot, state })
    }

    fn pool(&self) -> &PgPool {
        self.state.db.pool()
    }

    async fn send(&self, raw: Value) -> Message {
        let msg: Message = serde_json::from_value(raw).expect("deserialize Telegram message");
        Box::pin(handle_message(
            self.bot.clone(),
            msg.clone(),
            self.state.clone(),
        ))
        .await
        .unwrap();
        msg
    }

    async fn edit(&self, raw: Value) -> Message {
        let msg: Message =
            serde_json::from_value(raw).expect("deserialize Telegram edited message");
        Box::pin(handle_edited_message(
            self.bot.clone(),
            msg.clone(),
            self.state.clone(),
        ))
        .await
        .unwrap();
        msg
    }

    async fn callback(&self, id: &str, from: i64, data: &str, panel: Value) {
        let query = serde_json::from_value(json!({
            "id": id, "from": user(from), "data": data, "message": panel, "chat_instance": "test"
        }))
        .expect("deserialize Telegram callback query");
        handle_callback_query(self.bot.clone(), query, self.state.clone())
            .await
            .unwrap();
    }

    async fn drain(&self) {
        self.state.tasks.close();
        tokio::time::timeout(Duration::from_secs(20), self.state.tasks.wait())
            .await
            .expect("offloaded Telegram commands finished");
        self.state.tasks.reopen();
    }
}

async fn clean_rows(pool: &PgPool, chats: &[i64], users: &[i64]) {
    let mut tx = pool.begin().await.unwrap();
    for statement in [
        "DELETE FROM messages WHERE chat_id = ANY($1)",
        "DELETE FROM word_stats WHERE chat_id = ANY($1)",
        "DELETE FROM chat_word_stats WHERE chat_id = ANY($1)",
        "DELETE FROM user_chat_counters WHERE chat_id = ANY($1)",
        "DELETE FROM rep_balances WHERE chat_id = ANY($1)",
        "DELETE FROM rep_cooldowns WHERE chat_id = ANY($1)",
        "DELETE FROM rep_triggers WHERE chat_id = ANY($1)",
        "DELETE FROM rep_ledger WHERE chat_id = ANY($1)",
        "DELETE FROM rep_reaction_votes WHERE chat_id = ANY($1)",
        "DELETE FROM toxic_state WHERE chat_id = ANY($1)",
        "DELETE FROM toxic_user_stats WHERE chat_id = ANY($1)",
        "DELETE FROM toxic_events WHERE chat_id = ANY($1)",
        "DELETE FROM nofuck_challenges WHERE chat_id = ANY($1)",
        "DELETE FROM sticker_packs WHERE chat_id = ANY($1)",
        "DELETE FROM sticker_usage WHERE chat_id = ANY($1)",
        "DELETE FROM bot_sent_media WHERE chat_id = ANY($1)",
        "DELETE FROM chats WHERE chat_id = ANY($1)",
        "DELETE FROM quote_settings WHERE scope_id = ANY($1)",
        "DELETE FROM media_pool WHERE source_chat_id = ANY($1)",
    ] {
        sqlx::query(statement)
            .bind(chats)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    for statement in [
        "DELETE FROM user_word_stats WHERE user_id = ANY($1)",
        "DELETE FROM users WHERE user_id = ANY($1)",
    ] {
        sqlx::query(statement)
            .bind(users)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
}

fn user(id: i64) -> Value {
    if id == BOT_ID {
        json!({"id": id, "is_bot": true, "first_name": "Quote bot", "username": "e2etestbot"})
    } else {
        json!({"id": id, "is_bot": false, "first_name": format!("Tester {id}")})
    }
}

fn chat(id: i64) -> Value {
    if id < 0 {
        json!({"id": id, "type": "supergroup", "title": "Telegram E2E"})
    } else {
        json!({"id": id, "type": "private", "first_name": "Tester"})
    }
}

fn message(chat_id: i64, id: i32, from: i64, text: &str) -> Value {
    json!({
        "message_id": id, "date": 1_767_225_600, "chat": chat(chat_id),
        "from": user(from), "text": text,
    })
}

fn reply(mut request: Value, target: Value) -> Value {
    request["reply_to_message"] = target;
    request
}

fn member(id: i64, status: &str) -> Value {
    match status {
        "member" | "left" => json!({"status": status, "user": user(id)}),
        "kicked" => json!({"status": status, "user": user(id), "until_date": 0}),
        "administrator" => json!({
            "status": status, "user": user(id), "is_anonymous": false, "can_be_edited": true,
            "can_manage_chat": true, "can_change_info": true, "can_delete_messages": true,
            "can_manage_video_chats": false, "can_invite_users": true, "can_restrict_members": true,
            "can_promote_members": false
        }),
        _ => panic!("unsupported fixture membership {status}"),
    }
}

fn only_request(mock: &MockTelegram, method: &str) -> CapturedRequest {
    let [request]: [CapturedRequest; 1] = mock.requests(method).try_into().unwrap();
    request
}

fn assert_membership_lookup(mock: &MockTelegram, chat_id: i64, user_id: i64) {
    let request = only_request(mock, "getChatMember");
    assert_eq!(request.fields["chat_id"], chat_id);
    assert_eq!(request.fields["user_id"], user_id);
}

async fn chat_settings(pool: &PgPool, chat_id: i64) -> (bool, bool, bool, bool, bool) {
    sqlx::query_as(
        "SELECT rating_enabled, gif_enabled, custom_rep_triggers, include_reply, include_media \
         FROM chats JOIN quote_settings ON chat_id = scope_id WHERE chat_id = $1",
    )
    .bind(chat_id)
    .fetch_one(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn anek_dispatches_periods_rotates_search_and_reports_empty_results() {
    const USER: i64 = 880073;
    const ARCHIVE: &str =
        r#"<div class="topicbox" data-id="550010"><div class="text">Анекдот из архива</div></div>"#;
    const SEARCH: &str = r#"
        <div class="topicbox" data-t="s" data-id="550013"><div class="text">История из поиска</div></div>
        <div class="topicbox" data-t="j" data-id="550011"><div class="text">Первый анекдот про кота</div></div>
        <div class="topicbox" data-t="j" data-id="550012"><div class="text">Второй анекдот про кота</div></div>
    "#;
    let Some(mut ctx) = TestContext::new(&[USER], &[USER]).await else {
        return;
    };
    let source = anek_mock::AnekMock::start(&[
        ("/release/anekdot/year/2004/", 200, ARCHIVE),
        ("/release/anekdot/month/", 200, ARCHIVE),
        ("/release/anekdot/year/", 200, ARCHIVE),
        ("/search/?query=cat+test", 200, SEARCH),
        ("/search/?query=missing", 200, ""),
        ("/search/?query=missing", 200, ""),
    ])
    .await;
    ctx.state.anekdot_base_url = source.base_url.clone().into();
    let long = format!("/anek {}", "а".repeat(121));
    for (i, (command, expected)) in [
        ("/anek 2004", "Анекдот из архива"),
        ("/анек месяц", "Анекдот из архива"),
        ("/anek year", "Анекдот из архива"),
        ("/анек поиск cat  test", "Первый анекдот про кота"),
        ("/anek cat test", "Второй анекдот про кота"),
        ("/anek search cat test", "Первый анекдот про кота"),
        ("/anek missing", "По этой теме анекдотов не нашлось."),
        ("/anek missing", "По этой теме анекдотов не нашлось."),
        (&long, "Введите тему длиной до 120 символов."),
    ]
    .into_iter()
    .enumerate()
    {
        ctx.mock.take_requests();
        ctx.send(message(USER, i as i32 + 1, USER, command)).await;
        ctx.drain().await;
        let reply = only_request(&ctx.mock, "sendMessage");
        assert!(
            reply.fields["text"].as_str().unwrap().starts_with(expected),
            "{command}"
        );
    }
    source.finish().await;
}

#[tokio::test]
async fn observability_http_reports_liveness_and_readiness() {
    const USER: i64 = 880072;
    let Some(ctx) = TestContext::new(&[USER], &[USER]).await else {
        return;
    };
    let reservation = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = reservation.local_addr().unwrap();
    drop(reservation);
    let metrics = Arc::clone(&ctx.state.metrics);
    let known_chats = ctx.state.known_chats.clone();
    metrics.set_runtime_probe(Arc::new(move || {
        slovobot_pro::observability::RuntimeSnapshot {
            known_chats: known_chats.entry_count() as usize,
            anek_searches: 2,
            ..Default::default()
        }
    }));
    ctx.send(message(USER, 1, USER, "/help")).await;
    let mut edited = message(USER, 1, USER, "edited");
    edited["edit_date"] = json!(1_767_225_601);
    ctx.edit(edited).await;
    ctx.state.known_chats.run_pending_tasks();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let server = tokio::spawn(run_http_server(
        address.to_string(),
        ctx.pool().clone(),
        Arc::clone(&metrics),
        shutdown_rx,
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        while TcpStream::connect(address).await.is_err() {
            assert!(
                !server.is_finished(),
                "observability server exited before listening"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("observability server started");

    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let request = async |method, path| {
        let response = client
            .request(method, format!("http://{address}{path}"))
            .send()
            .await
            .unwrap();
        let headers = response.headers();
        assert_eq!(headers["x-content-type-options"], "nosniff");
        assert_eq!(headers["cache-control"], "no-store");
        let content_type = headers["content-type"].to_str().unwrap().to_owned();
        let status = response.status().as_u16();
        (status, content_type, response.text().await.unwrap())
    };
    let assert_json = |(status, content_type, body): (u16, String, String), code, expected| {
        assert_eq!(status, code);
        assert_eq!(content_type, "application/json");
        assert_eq!(body, expected);
    };

    assert_json(
        request(Method::GET, "/livez").await,
        200,
        "{\"status\":\"alive\"}\n",
    );
    assert_json(
        request(Method::GET, "/readyz").await,
        503,
        "{\"status\":\"not_ready\",\"telegram_ready\":false,\"db_ok\":true}\n",
    );
    assert_json(
        request(Method::GET, "/healthz").await,
        200,
        "{\"status\":\"ok\"}\n",
    );
    metrics.set_ready(true);
    for path in ["/readyz", "/readyz?check=1"] {
        assert_json(
            request(Method::GET, path).await,
            200,
            "{\"status\":\"ready\"}\n",
        );
    }

    let (status, content_type, output) = request(Method::GET, "/metrics").await;
    assert_eq!(status, 200);
    assert_eq!(content_type, "text/plain; version=0.0.4; charset=utf-8");
    for line in [
        "# TYPE slovobot_quote_render_duration_ms histogram",
        "slovobot_quote_render_duration_ms_bucket{le=\"+Inf\"} 0",
        "slovobot_quote_render_duration_ms_sum 0",
        "slovobot_quote_render_duration_ms_count 0",
        "slovobot_telegram_api_errors_total 0",
        "slovobot_telegram_api_429_total 0",
        "slovobot_telegram_api_network_errors_total 0",
        "slovobot_ready 1",
        "slovobot_command_duration_ms_bucket{le=\"+Inf\"} 1",
        "slovobot_db_ingest_duration_ms_bucket{le=\"+Inf\"} 2",
        "slovobot_updates_by_kind_total{kind=\"message\"} 1",
        "slovobot_updates_by_kind_total{kind=\"edited_message\"} 1",
        "slovobot_commands_by_name_total{command=\"help\"} 1",
        "slovobot_cache_entries{cache=\"known_chats\"} 1",
        "slovobot_cache_entries{cache=\"anek_searches\"} 2",
    ] {
        assert!(
            output.lines().any(|sample| sample == line),
            "missing {line}"
        );
    }
    for family in [
        "slovobot_uptime_seconds ",
        "slovobot_build_info{version=",
        "slovobot_db_pool_acquired ",
    ] {
        assert!(
            output.lines().any(|sample| sample.starts_with(family)),
            "missing {family}"
        );
    }
    assert_eq!(request(Method::POST, "/livez").await.0, 405);
    assert_eq!(request(Method::GET, "/unknown").await.0, 404);

    metrics.set_ready(false);
    assert_json(
        request(Method::GET, "/readyz").await,
        503,
        "{\"status\":\"not_ready\",\"telegram_ready\":false,\"db_ok\":true}\n",
    );
    metrics.set_ready(true);

    ctx.pool().close().await;
    assert_json(
        request(Method::GET, "/livez").await,
        200,
        "{\"status\":\"alive\"}\n",
    );
    assert_json(
        request(Method::GET, "/readyz").await,
        503,
        "{\"status\":\"not_ready\",\"telegram_ready\":true,\"db_ok\":false}\n",
    );
    assert_json(
        request(Method::GET, "/healthz").await,
        503,
        "{\"status\":\"degraded\"}\n",
    );

    shutdown_tx.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("observability server shut down")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn admin_commands_fail_closed_and_callbacks_are_chat_bound() {
    const GROUP: i64 = -1008880111;
    const OTHER_GROUP: i64 = -1008880112;
    const ADMIN: i64 = 880011;
    const NON_ADMIN: i64 = 880012;
    let Some(ctx) = TestContext::new(&[GROUP, OTHER_GROUP], &[ADMIN, NON_ADMIN]).await else {
        return;
    };
    let source = message(GROUP, 1, NON_ADMIN, "Sample message");
    ctx.send(source.clone()).await;
    sqlx::query("INSERT INTO quote_settings (scope_id) VALUES ($1)")
        .bind(GROUP)
        .execute(ctx.pool())
        .await
        .unwrap();

    let original = (true, true, false, true, true);
    assert_eq!(chat_settings(ctx.pool(), GROUP).await, original);
    ctx.mock
        .set_response("getChatMember", member(NON_ADMIN, "member"));
    for (i, (command, denial)) in [
        (
            "/rating_switch",
            "Переключать уведомления о репутации могут только администраторы чата.",
        ),
        (
            "/rating_commands + add foo",
            "Менять команды и эмодзи рейтинга могут только администраторы чата.",
        ),
        (
            "/gif_off",
            "Управлять гифками могут только администраторы чата.",
        ),
        (
            "/qsettings",
            "Менять настройки цитат в группе могут только администраторы.",
        ),
        (
            "/qs",
            "Сохранять стикеры в стикерпак чата могут только администраторы группы.",
        ),
        (
            "/qd",
            "Удалять стикеры из пака чата могут только администраторы.",
        ),
        (
            "/nofuck_hardcore",
            "Переключать хардкор-режим «Без мата» могут только администраторы чата.",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let command_message = message(GROUP, 2 + i as i32, NON_ADMIN, command);
        ctx.send(reply(command_message, source.clone())).await;
        ctx.drain().await;
        assert_membership_lookup(&ctx.mock, GROUP, NON_ADMIN);
        let notice = only_request(&ctx.mock, "sendMessage");
        assert_eq!(notice.fields["chat_id"], GROUP);
        assert_eq!(notice.fields["text"], denial);
        assert_eq!(chat_settings(ctx.pool(), GROUP).await, original);
        assert!(ctx.mock.requests("createNewStickerSet").is_empty());
        assert!(ctx.mock.requests("deleteStickerFromSet").is_empty());
        ctx.mock.take_requests();
    }
    let custom_triggers: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM rep_triggers WHERE chat_id = $1")
            .bind(GROUP)
            .fetch_one(ctx.pool())
            .await
            .unwrap();
    assert_eq!(custom_triggers, 0);

    ctx.mock.enqueue_error(
        "getChatMember",
        500,
        "Internal Server Error: injected failure",
    );
    ctx.send(message(GROUP, 10, ADMIN, "/rating_switch")).await;
    assert_membership_lookup(&ctx.mock, GROUP, ADMIN);
    assert_eq!(
        only_request(&ctx.mock, "sendMessage").fields["text"],
        "Переключать уведомления о репутации могут только администраторы чата."
    );
    assert_eq!(chat_settings(ctx.pool(), GROUP).await, original);
    let metrics = ctx.state.metrics.render_prometheus(ctx.pool());
    assert!(metrics.contains("slovobot_telegram_api_errors_total 1\n"));
    assert!(metrics.contains("slovobot_telegram_api_429_total 0\n"));
    ctx.mock.take_requests();

    ctx.mock.enqueue(
        "getChatMember",
        429,
        json!({
            "ok": false,
            "error_code": 429,
            "description": "Too Many Requests: retry after 1",
            "parameters": {"retry_after": 1}
        }),
    );
    ctx.send(message(GROUP, 41, ADMIN, "/rating_switch")).await;
    assert_membership_lookup(&ctx.mock, GROUP, ADMIN);
    assert_eq!(chat_settings(ctx.pool(), GROUP).await, original);
    let metrics = ctx.state.metrics.render_prometheus(ctx.pool());
    assert!(metrics.contains("slovobot_telegram_api_errors_total 2\n"));
    assert!(metrics.contains("slovobot_telegram_api_429_total 1\n"));
    ctx.mock.take_requests();

    let data = format!("qset:{GROUP}:reply");
    ctx.callback(
        "non-admin",
        NON_ADMIN,
        &data,
        message(GROUP, 40, BOT_ID, "Настройки цитат"),
    )
    .await;
    assert_membership_lookup(&ctx.mock, GROUP, NON_ADMIN);
    let answer = only_request(&ctx.mock, "answerCallbackQuery");
    assert_eq!(answer.fields["callback_query_id"], "non-admin");
    assert_eq!(answer.fields["show_alert"], true);
    assert_eq!(
        answer.fields["text"],
        "Менять настройки цитат могут только администраторы чата."
    );
    assert!(ctx.mock.requests("editMessageText").is_empty());
    assert_eq!(chat_settings(ctx.pool(), GROUP).await, original);
    ctx.mock.take_requests();

    ctx.mock
        .set_response("getChatMember", member(ADMIN, "administrator"));
    let mut forwarded_panel = message(OTHER_GROUP, 40, ADMIN, "Пересланные настройки");
    forwarded_panel["forward_origin"] = json!({
        "type": "user", "sender_user": user(BOT_ID), "date": 1_767_225_600,
    });
    ctx.callback("forwarded", ADMIN, &data, forwarded_panel)
        .await;
    let answer = only_request(&ctx.mock, "answerCallbackQuery");
    assert_eq!(answer.fields["callback_query_id"], "forwarded");
    assert_eq!(answer.fields["show_alert"], true);
    assert_eq!(
        answer.fields["text"],
        "Эта панель настроек относится к другому чату."
    );
    assert!(ctx.mock.requests("getChatMember").is_empty());
    assert!(ctx.mock.requests("editMessageText").is_empty());
    assert_eq!(chat_settings(ctx.pool(), GROUP).await, original);
    let other_settings: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM quote_settings WHERE scope_id = $1)")
            .bind(OTHER_GROUP)
            .fetch_one(ctx.pool())
            .await
            .unwrap();
    assert!(!other_settings);
    ctx.mock.take_requests();

    ctx.send(message(GROUP, 11, ADMIN, "/rating_switch")).await;
    assert_membership_lookup(&ctx.mock, GROUP, ADMIN);
    assert_eq!(
        chat_settings(ctx.pool(), GROUP).await,
        (false, true, false, true, true)
    );
    assert!(
        only_request(&ctx.mock, "sendMessage").fields["text"]
            .as_str()
            .unwrap()
            .contains("выключены")
    );
    ctx.mock.take_requests();
    ctx.send(message(GROUP, 12, ADMIN, "/gif_off")).await;
    assert_membership_lookup(&ctx.mock, GROUP, ADMIN);
    assert_eq!(
        chat_settings(ctx.pool(), GROUP).await,
        (false, false, false, true, true)
    );
    assert_eq!(
        only_request(&ctx.mock, "sendMessage").fields["text"],
        "Гифки в этом чате отключены 🚫"
    );
    ctx.mock.take_requests();

    ctx.mock
        .enqueue_ok("sendMessage", message(GROUP, 40, BOT_ID, "Настройки цитат"));
    ctx.send(message(GROUP, 13, ADMIN, "/qsettings")).await;
    assert_membership_lookup(&ctx.mock, GROUP, ADMIN);
    let panel = only_request(&ctx.mock, "sendMessage");
    let button = panel.fields["reply_markup"]["inline_keyboard"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|row| row.as_array().unwrap())
        .find_map(|button| {
            let value = button["callback_data"].as_str()?;
            (value == data).then_some(value)
        })
        .expect("panel contains the quote reply toggle");
    ctx.mock.take_requests();
    ctx.callback(
        "admin",
        ADMIN,
        button,
        message(GROUP, 40, BOT_ID, panel.fields["text"].as_str().unwrap()),
    )
    .await;
    assert_membership_lookup(&ctx.mock, GROUP, ADMIN);
    let edit = only_request(&ctx.mock, "editMessageText");
    assert_eq!(edit.fields["chat_id"], GROUP);
    assert_eq!(edit.fields["message_id"], 40);
    let answer = only_request(&ctx.mock, "answerCallbackQuery");
    assert_eq!(answer.fields["callback_query_id"], "admin");
    assert_eq!(answer.fields["text"], "Сохранено");
    assert_eq!(
        chat_settings(ctx.pool(), GROUP).await,
        (false, false, false, false, true)
    );
}

#[tokio::test]
async fn quote_settings_menu_and_pack_emoji() {
    const GROUP: i64 = -1008880161;
    const FORUM: i64 = -1008880162;
    const ADMIN: i64 = 880061;
    let Some(ctx) = TestContext::new(&[GROUP, FORUM, ADMIN], &[ADMIN]).await else {
        return;
    };
    ctx.mock
        .set_response("getChatMember", member(ADMIN, "administrator"));

    for scope in [ADMIN, GROUP, FORUM] {
        let with_forum = |mut msg: Value| {
            if scope == FORUM {
                msg["chat"]["is_forum"] = json!(true);
            }
            msg
        };
        let panel = with_forum(message(scope, 40, BOT_ID, "Настройки цитат"));
        ctx.mock.enqueue_ok("sendMessage", panel.clone());
        ctx.send(with_forum(message(scope, 1, ADMIN, "/qsettings")))
            .await;
        assert_quote_settings_buttons(
            &only_request(&ctx.mock, "sendMessage"),
            scope,
            scope == FORUM,
        );
        ctx.mock.take_requests();

        ctx.callback(
            "toggle",
            ADMIN,
            &format!("qset:{scope}:media"),
            panel.clone(),
        )
        .await;
        assert_quote_settings_buttons(
            &only_request(&ctx.mock, "editMessageText"),
            scope,
            scope == FORUM,
        );
        ctx.mock.take_requests();

        ctx.callback("stale", ADMIN, &format!("qset:{scope}:scale"), panel)
            .await;
        let answer = only_request(&ctx.mock, "answerCallbackQuery");
        assert_eq!(answer.fields["text"], "Настройка масштаба отключена");
        assert_eq!(answer.fields["show_alert"], true);
        assert!(ctx.mock.requests("editMessageText").is_empty());
        ctx.mock.take_requests();
    }

    let panel = message(GROUP, 41, BOT_ID, "Стикерпаки");
    ctx.mock.enqueue_ok("sendMessage", panel.clone());
    ctx.send(message(GROUP, 2, ADMIN, "/qpack")).await;
    ctx.drain().await;
    let data = format!("qpack:emoji:{GROUP}");
    let button =
        &only_request(&ctx.mock, "sendMessage").fields["reply_markup"]["inline_keyboard"][0][0];
    assert_eq!(button["callback_data"], data);
    assert_eq!(button["text"], "💟 Эмодзи пака (/qs): 💜");
    ctx.mock.take_requests();

    ctx.callback(
        "wrong-chat",
        ADMIN,
        &format!("qpack:emoji:{FORUM}"),
        panel.clone(),
    )
    .await;
    assert_eq!(
        only_request(&ctx.mock, "answerCallbackQuery").fields["show_alert"],
        true
    );
    assert!(ctx.mock.requests("editMessageText").is_empty());
    ctx.mock.take_requests();

    ctx.callback("emoji", ADMIN, &data, panel).await;
    let button =
        &only_request(&ctx.mock, "editMessageText").fields["reply_markup"]["inline_keyboard"][0][0];
    assert_eq!(button["text"], "💟 Эмодзи пака (/qs): 💬");
    assert_eq!(
        only_request(&ctx.mock, "answerCallbackQuery").fields["text"],
        "Сохранено"
    );
    let emoji: String =
        sqlx::query_scalar("SELECT sticker_emoji FROM quote_settings WHERE scope_id = $1")
            .bind(GROUP)
            .fetch_one(ctx.pool())
            .await
            .unwrap();
    assert_eq!(emoji, "💬");
}

fn assert_quote_settings_buttons(request: &CapturedRequest, scope: i64, is_forum: bool) {
    let mut expected = vec![
        "fmt", "style", "bg", "partial", "reply", "media", "crop", "reset",
    ];
    if scope < 0 {
        expected.push("role");
    }
    if is_forum {
        expected.push("topic");
    }
    let prefix = format!("qset:{scope}:");
    let mut actual: Vec<_> = request.fields["reply_markup"]["inline_keyboard"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|row| row.as_array().unwrap())
        .map(|button| {
            button["callback_data"]
                .as_str()
                .unwrap()
                .strip_prefix(&prefix)
                .unwrap()
        })
        .collect();
    expected.sort_unstable();
    actual.sort_unstable();
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn bot_membership_evicts_and_reloads_active_challenges() {
    const GROUP: i64 = -1008880151;
    const ADMIN: i64 = 880053;
    let Some(ctx) = TestContext::new(&[GROUP], &[ADMIN]).await else {
        return;
    };

    let mut previous = "left";
    for (index, (next, admin, active)) in [
        ("member", false, false),
        ("administrator", true, true),
        ("kicked", false, false),
        ("member", false, true),
    ]
    .into_iter()
    .enumerate()
    {
        let update = serde_json::from_value(json!({
            "chat": chat(GROUP),
            "from": user(ADMIN),
            "date": 1_767_225_600 + index,
            "old_chat_member": member(BOT_ID, previous),
            "new_chat_member": member(BOT_ID, next)
        }))
        .expect("deserialize Telegram bot membership update");
        handle_my_chat_member(ctx.bot.clone(), update, ctx.state.clone())
            .await
            .unwrap();

        let stored: (String, bool) =
            sqlx::query_as("SELECT bot_status, bot_is_admin FROM chats WHERE chat_id = $1")
                .bind(GROUP)
                .fetch_one(ctx.pool())
                .await
                .unwrap();
        assert_eq!(stored, (next.to_owned(), admin));
        assert_eq!(ctx.state.active_nofuck.contains(&(GROUP, ADMIN)), active);

        if index == 0 {
            ctx.send(message(GROUP, 1, ADMIN, "/nofuck_challenge"))
                .await;
            assert!(ctx.state.active_nofuck.contains(&(GROUP, ADMIN)));
        }
        previous = next;
    }
}

fn is_webp(bytes: &[u8]) -> bool {
    bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP")
}

fn sent_quote_sticker(mock: &MockTelegram, chat_id: i64) -> Vec<u8> {
    let request = only_request(mock, "sendSticker");
    assert_eq!(request.fields["chat_id"], chat_id);
    let [file] = request.files.as_slice() else {
        panic!("expected one sticker upload, got {:?}", request.fields);
    };
    assert_eq!(file.filename, "quote.webp");
    assert!(
        file.field == "sticker" || request.fields["sticker"] == format!("attach://{}", file.field)
    );
    assert!(is_webp(&file.bytes), "quote sticker must be WebP");
    request.files.into_iter().next().unwrap().bytes
}

fn album_photo(chat_id: i64, id: i32, from: i64, album: &str) -> Value {
    let mut msg = message(chat_id, id, from, "");
    msg.as_object_mut().unwrap().remove("text");
    msg["media_group_id"] = json!(album);
    msg["photo"] = json!([{
        "file_id": format!("photo_{id}"),
        "file_unique_id": format!("unique_{id}"),
        "width": 100,
        "height": 100
    }]);
    msg["caption"] = json!("Album caption");
    msg
}

#[tokio::test]
async fn multi_point_reputation_charges_the_giver_and_replaces_notices_in_its_topic() {
    const GROUP: i64 = -1008880147;
    const TARGET: i64 = 880050;
    const VOTER: i64 = 880051;
    let Some(ctx) = TestContext::new(&[GROUP], &[TARGET, VOTER]).await else {
        return;
    };
    let in_topic = |mut message: Value, thread: i32| {
        message["chat"]["is_forum"] = json!(true);
        message["message_thread_id"] = json!(thread);
        message["is_topic_message"] = json!(true);
        message
    };
    for (id, thread) in [(1, 21), (2, 22)] {
        ctx.send(in_topic(
            message(GROUP, id, TARGET, "Сообщение для оценки"),
            thread,
        ))
        .await;
    }
    sqlx::query(
        "INSERT INTO rep_balances (chat_id, user_id, balance) VALUES ($1, $2, 20), ($1, $3, 10)",
    )
    .bind(GROUP)
    .bind(VOTER)
    .bind(TARGET)
    .execute(ctx.pool())
    .await
    .unwrap();
    let read_balance = |user| {
        sqlx::query_scalar::<_, i64>(
            "SELECT balance FROM rep_balances WHERE chat_id = $1 AND user_id = $2",
        )
        .bind(GROUP)
        .bind(user)
        .fetch_one(ctx.pool())
    };
    for (offset, (input, thread, points, giver, target)) in [
        ("3/10", 21, 3, 17, 13),
        ("-2/10", 22, 2, 15, 11),
        ("-10/10", 21, 10, 5, 1),
    ]
    .into_iter()
    .enumerate()
    {
        let notice_id = 900 + offset as i32;
        ctx.mock.set_response(
            "sendMessage",
            in_topic(message(GROUP, notice_id, BOT_ID, "Notice"), thread),
        );
        ctx.mock.set_response("deleteMessage", json!(true));
        if offset == 2 {
            ctx.mock
                .enqueue_error("deleteMessage", 500, "Internal Server Error: try again");
        }
        let target_id = if thread == 21 { 1 } else { 2 };
        ctx.send(reply(
            in_topic(message(GROUP, 10 + offset as i32, VOTER, input), thread),
            in_topic(
                message(GROUP, target_id, TARGET, "Сообщение для оценки"),
                thread,
            ),
        ))
        .await;
        let post = only_request(&ctx.mock, "sendMessage");
        assert!(
            post.fields["text"]
                .as_str()
                .unwrap()
                .contains(&format!("С баланса отправителя списал {points}"))
        );
        if offset == 2 {
            let deletion = only_request(&ctx.mock, "deleteMessage");
            assert_eq!(deletion.fields["chat_id"], GROUP);
            assert_eq!(deletion.fields["message_id"], 900);
            let pending = sqlx::query("UPDATE bot_event_notice_deletions SET next_attempt_at = NOW() WHERE chat_id = $1 AND message_id = 900")
                .bind(GROUP).execute(ctx.pool()).await.unwrap();
            assert_eq!(pending.rows_affected(), 1);
            ctx.mock.take_requests();
            slovobot_pro::bot::telegram::delete_event_notices(
                &ctx.bot,
                &ctx.state.metrics,
                ctx.pool(),
                Some(ChatId(GROUP)),
            )
            .await
            .unwrap();
            assert_eq!(
                only_request(&ctx.mock, "deleteMessage").fields["message_id"],
                900
            );
        } else {
            assert!(ctx.mock.requests("deleteMessage").is_empty());
        }
        assert_eq!(read_balance(VOTER).await.unwrap(), giver);
        assert_eq!(read_balance(TARGET).await.unwrap(), target);
        let cooldown: i64 = sqlx::query_scalar("SELECT EXTRACT(EPOCH FROM (cooldown_until - updated_at))::BIGINT FROM rep_cooldowns WHERE chat_id = $1 AND giver_id = $2")
            .bind(GROUP).bind(VOTER).fetch_one(ctx.pool()).await.unwrap();
        assert_eq!(
            cooldown,
            points * i64::try_from(ctx.state.cfg.reputation.base_cooldown_secs).unwrap()
        );
        sqlx::query("UPDATE rep_cooldowns SET cooldown_until = NOW() - INTERVAL '1 second' WHERE chat_id = $1")
            .bind(GROUP).execute(ctx.pool()).await.unwrap();
        ctx.mock.take_requests();
    }

    // A bare number is ordinary chat text, and a vote that would take the target below zero
    // is dropped without a notice, a charge or a cooldown.
    for (offset, input) in ["5", "-2/10"].into_iter().enumerate() {
        ctx.send(reply(
            in_topic(message(GROUP, 30 + offset as i32, VOTER, input), 21),
            in_topic(message(GROUP, 1, TARGET, "Сообщение для оценки"), 21),
        ))
        .await;
        assert!(ctx.mock.requests("sendMessage").is_empty(), "{input}");
        assert_eq!(read_balance(TARGET).await.unwrap(), 1, "{input}");
        assert_eq!(read_balance(VOTER).await.unwrap(), 5, "{input}");
    }
}

#[tokio::test]
async fn successful_votes_quote_or_link_the_rated_post_without_pinging_the_voter() {
    const GROUP: i64 = -1001234567183;
    const TARGET: i64 = 880083;
    const VOTER: i64 = 880084;
    let Some(ctx) = TestContext::new(&[GROUP], &[TARGET, VOTER]).await else {
        return;
    };
    let text = message(
        GROUP,
        101,
        TARGET,
        "Привет, @voter_name!\n<b>Тест</b> & текст",
    );
    let photo = |id| {
        let mut msg = message(GROUP, id, TARGET, "");
        msg.as_object_mut().unwrap().remove("text");
        msg["photo"] =
            json!([{"file_id": "file", "file_unique_id": "unique", "width": 100, "height": 100}]);
        msg
    };
    let mut captioned = photo(102);
    captioned["caption"] = json!("Подпись <фото>");
    let mut sticker_post = message(GROUP, 104, TARGET, "");
    sticker_post.as_object_mut().unwrap().remove("text");
    sticker_post["sticker"] = sticker("rated-sticker", None);
    for (id, mut target, input, expected) in [
        (
            201,
            text,
            "+",
            "<blockquote>Привет, ＠voter_name!\n&lt;b&gt;Тест&lt;/b&gt; &amp; текст</blockquote>\n<a href=\"https://t.me/c/1234567183/101\">к сообщению</a>",
        ),
        (
            202,
            captioned,
            "-",
            "<blockquote>Подпись &lt;фото&gt;</blockquote>\n<a href=\"https://t.me/c/1234567183/102\">к сообщению</a>",
        ),
        (
            203,
            photo(103),
            "+",
            "<a href=\"https://t.me/c/1234567183/103\">к сообщению</a>",
        ),
        (
            204,
            sticker_post,
            "-",
            "<a href=\"https://t.me/c/1234567183/104\">к сообщению</a>",
        ),
    ] {
        target["from"]["username"] = json!("recipient_name");
        target["chat"]["is_forum"] = json!(true);
        target["message_thread_id"] = json!(21);
        target["is_topic_message"] = json!(true);
        ctx.send(target.clone()).await;
        if id == 202 {
            slovobot_pro::db::rep::toggle_rating_mute(ctx.pool(), GROUP, TARGET)
                .await
                .unwrap();
        }
        sqlx::query("DELETE FROM rep_cooldowns WHERE chat_id = $1")
            .bind(GROUP)
            .execute(ctx.pool())
            .await
            .unwrap();
        let mut vote = message(GROUP, id, VOTER, input);
        vote["from"]["username"] = json!("voter_name");
        vote["from"]["first_name"] = json!("Иван <А> @voter_name");
        vote["chat"]["is_forum"] = json!(true);
        vote["message_thread_id"] = json!(21);
        vote["is_topic_message"] = json!(true);
        ctx.mock.take_requests();
        ctx.send(reply(vote, target.clone())).await;
        let post = only_request(&ctx.mock, "sendMessage");
        let text = post.fields["text"].as_str().unwrap();
        assert!(text.contains("Иван &lt;А&gt;"));
        assert!(!text.contains("@voter_name") && !text.contains("tg://user"));
        assert_eq!(text.contains("@recipient_name"), id == 201);
        assert_eq!(text.split_once('\n').unwrap().1, expected);
        assert_eq!(post.fields["chat_id"], GROUP);
        assert_eq!(post.fields["parse_mode"], "HTML");
        assert_eq!(post.fields["link_preview_options"]["is_disabled"], true);
        assert!(post.fields.get("reply_parameters").is_none());
        assert_eq!(post.fields["message_thread_id"], 21);
    }
}

#[tokio::test]
async fn native_reactions_apply_configured_reputation_only_once() {
    const GROUP: i64 = -1008880146;
    const AUTHOR: i64 = 880048;
    const VOTER: i64 = 880049;
    let Some(ctx) = TestContext::new(&[GROUP], &[AUTHOR, VOTER]).await else {
        return;
    };
    let mut source = message(GROUP, 1, AUTHOR, "Сообщение для реакции");
    source["chat"]["is_forum"] = json!(true);
    source["message_thread_id"] = json!(77);
    source["is_topic_message"] = json!(true);
    ctx.send(source.clone()).await;
    ctx.mock
        .set_response("getChatMember", member(AUTHOR, "administrator"));
    ctx.send(message(GROUP, 2, AUTHOR, "/rating_commands emoji + add ❤️"))
        .await;
    ctx.mock.take_requests();
    let make_reaction = |voter, old: &[&str], new: &[&str]| {
        let emoji = |values: &[&str]| {
            values
                .iter()
                .map(|value| json!({"type": "emoji", "emoji": value}))
                .collect::<Vec<_>>()
        };
        let payload = json!({
            "chat": source["chat"], "message_id": 1, "user": user(voter), "date": 1_767_100_000,
            "old_reaction": emoji(old), "new_reaction": emoji(new)
        });
        let update: Update = serde_json::from_str(&format!(
            r#"{{"update_id":1,"message_reaction":{payload}}}"#
        ))
        .unwrap();
        let teloxide::types::UpdateKind::MessageReaction(reaction) = update.kind else {
            panic!(
                "expected a reaction: {:?}",
                serde_json::from_value::<teloxide::types::MessageReactionUpdated>(payload)
            );
        };
        reaction
    };
    for (voter, old, new) in [
        (AUTHOR, Vec::new(), vec!["❤"]),
        (VOTER, Vec::new(), vec!["🔥"]),
    ] {
        handle_message_reaction(
            ctx.bot.clone(),
            make_reaction(voter, &old, &new),
            ctx.state.clone(),
        )
        .await
        .unwrap();
    }
    assert!(ctx.mock.take_requests().is_empty());

    let valid = make_reaction(VOTER, &[], &["❤"]);
    handle_message_reaction(ctx.bot.clone(), valid.clone(), ctx.state.clone())
        .await
        .unwrap();
    let reply = only_request(&ctx.mock, "sendMessage");
    assert!(reply.fields.get("reply_parameters").is_none());
    assert_eq!(reply.fields["message_thread_id"], 77);
    assert!(
        reply.fields["text"]
            .as_str()
            .unwrap()
            .ends_with("<blockquote>Сообщение для реакции</blockquote>")
    );
    assert!(
        reply.fields["text"]
            .as_str()
            .unwrap()
            .contains("повысил репутацию")
    );
    ctx.mock.take_requests();
    sqlx::query(
        "UPDATE rep_cooldowns SET cooldown_until = NOW() - INTERVAL '1 second' WHERE chat_id = $1",
    )
    .bind(GROUP)
    .execute(ctx.pool())
    .await
    .unwrap();
    for reaction in [make_reaction(VOTER, &["❤"], &[]), valid.clone(), valid] {
        handle_message_reaction(ctx.bot.clone(), reaction, ctx.state.clone())
            .await
            .unwrap();
    }
    assert!(ctx.mock.take_requests().is_empty());
    let balance: i64 =
        sqlx::query_scalar("SELECT balance FROM rep_balances WHERE chat_id = $1 AND user_id = $2")
            .bind(GROUP)
            .bind(AUTHOR)
            .fetch_one(ctx.pool())
            .await
            .unwrap();
    assert_eq!(balance, 1);
}

#[tokio::test]
async fn changelog_returns_two_releases_without_appearing_in_help() {
    const GROUP: i64 = -1008880143;
    const USER: i64 = 880045;
    let Some(ctx) = TestContext::new(&[GROUP], &[USER]).await else {
        return;
    };
    ctx.send(message(GROUP, 1, USER, "/changelog")).await;
    let reply = only_request(&ctx.mock, "sendMessage");
    let text = reply.fields["text"].as_str().unwrap();
    assert_eq!(text.matches("<b>v").count(), 2);
    assert!(text.contains("https://github.com/websanya/slovobot-pro/blob/main/CHANGELOG.md"));
    ctx.mock.take_requests();
    ctx.send(message(GROUP, 2, USER, "/commands")).await;
    let commands = only_request(&ctx.mock, "sendMessage");
    let normal = commands.fields["text"].as_str().unwrap();
    assert!(normal.contains("/service"));
    ctx.mock.take_requests();
    ctx.send(message(GROUP, 3, USER, "/service")).await;
    let service = only_request(&ctx.mock, "sendMessage");
    let service = service.fields["text"].as_str().unwrap();
    for cmd in [
        "changelog",
        "changelog_post",
        "changelog_status",
        "rating_commands",
        "qsettings",
        "gif_off",
        "qpack",
    ] {
        let cmd = format!("/{cmd} ");
        assert!(!normal.contains(&cmd), "{cmd}");
        assert!(service.contains(&cmd), "{cmd}");
    }
}

#[tokio::test]
async fn release_announcements_respect_opt_in_and_concurrent_startup() {
    use slovobot_pro::bot::releases::announce_releases;

    const GROUP: i64 = -1008880144;
    const OTHER_GROUP: i64 = -1008880145;
    const ADMIN: i64 = 880046;
    const USER: i64 = 880047;
    let Some(ctx) = TestContext::new(&[GROUP, OTHER_GROUP], &[ADMIN, USER]).await else {
        return;
    };
    ctx.mock
        .set_response("getChatMember", member(USER, "member"));
    ctx.send(message(OTHER_GROUP, 1, USER, "/changelog_post"))
        .await;
    let response = only_request(&ctx.mock, "sendMessage");
    assert!(
        response.fields["text"]
            .as_str()
            .unwrap()
            .contains("Только администраторы")
    );

    ctx.mock
        .set_response("getChatMember", member(ADMIN, "administrator"));
    ctx.mock.take_requests();
    ctx.send(message(GROUP, 1, USER, "/changelog_status")).await;
    assert!(
        only_request(&ctx.mock, "sendMessage").fields["text"]
            .as_str()
            .unwrap()
            .contains("выключена")
    );
    ctx.mock.take_requests();
    ctx.send(message(GROUP, 2, ADMIN, "/changelog_post")).await;
    ctx.mock.take_requests();
    ctx.send(message(GROUP, 2, ADMIN, "/changelog_post")).await;
    assert!(
        ctx.mock.requests("sendMessage").is_empty(),
        "replayed command must not toggle again"
    );
    ctx.mock.take_requests();
    ctx.send(message(GROUP, 3, USER, "/changelog_status")).await;
    assert!(
        only_request(&ctx.mock, "sendMessage").fields["text"]
            .as_str()
            .unwrap()
            .contains("включена")
    );
    ctx.mock.take_requests();
    announce_releases(&ctx.bot, &ctx.state).await.unwrap();
    assert!(
        ctx.mock.take_requests().is_empty(),
        "opt-in starts at the installed release"
    );

    // Simulate the checkpoint retained from the previous deployment.
    let previous: Vec<i32> = include_str!("../CHANGELOG.md")
        .split("\n## [")
        .skip(1)
        .filter_map(|section| section.split_once(']').map(|(version, _)| version))
        .filter(|version| version.starts_with(|c: char| c.is_ascii_digit()))
        .nth(1)
        .unwrap()
        .split('.')
        .map(|part| part.parse().unwrap())
        .collect();
    sqlx::query("UPDATE chats SET release_notification_version = $1, bot_status = 'administrator' WHERE chat_id = $2")
        .bind(&previous).bind(GROUP).execute(ctx.pool()).await.unwrap();
    sqlx::query("UPDATE chats SET release_notification_version = $1 WHERE chat_id = $2")
        .bind(&previous)
        .bind(OTHER_GROUP)
        .execute(ctx.pool())
        .await
        .unwrap();

    let (a, b) = tokio::join!(
        announce_releases(&ctx.bot, &ctx.state),
        announce_releases(&ctx.bot, &ctx.state)
    );
    a.unwrap();
    b.unwrap();
    let post = only_request(&ctx.mock, "sendMessage");
    assert_eq!(post.fields["chat_id"].as_i64(), Some(GROUP));
    assert!(post.fields["text"].as_str().unwrap().contains(concat!(
        "<b>Словобот v",
        env!("CARGO_PKG_VERSION"),
        "</b>"
    )));
    assert!(
        post.fields["text"]
            .as_str()
            .unwrap()
            .contains("/releases/tag/v")
    );

    ctx.mock.take_requests();

    ctx.send(message(GROUP, 4, ADMIN, "/changelog_post")).await;
    let response = only_request(&ctx.mock, "sendMessage");
    assert!(
        response.fields["text"]
            .as_str()
            .unwrap()
            .contains("выключена")
    );
    ctx.mock.take_requests();
    announce_releases(&ctx.bot, &ctx.state).await.unwrap();
    assert!(ctx.mock.take_requests().is_empty());
    let enabled: bool =
        sqlx::query_scalar("SELECT release_notifications FROM chats WHERE chat_id = $1")
            .bind(GROUP)
            .fetch_one(ctx.pool())
            .await
            .unwrap();
    assert!(!enabled);
}

#[tokio::test]
async fn quoting_documents_renders_a_card_without_fetching_the_file() {
    const GROUP: i64 = -1008880154;
    const USER: i64 = 880054;
    let Some(ctx) = TestContext::new(&[GROUP, USER], &[USER]).await else {
        return;
    };
    let mut document = message(GROUP, 1, USER, "");
    document.as_object_mut().unwrap().remove("text");
    document["document"] = json!({
        "file_id": "quote_document",
        "file_unique_id": "unique_quote_document",
        "file_name": "example.pdf",
        "mime_type": "application/pdf",
        "file_size": 1024
    });
    ctx.send(document.clone()).await;
    sqlx::query("UPDATE messages SET special_payload = NULL WHERE chat_id = $1 AND message_id = 1")
        .bind(GROUP)
        .execute(ctx.pool())
        .await
        .unwrap();
    ctx.mock.take_requests();
    ctx.send(reply(message(GROUP, 2, USER, "/q"), document.clone()))
        .await;
    ctx.drain().await;
    let original_card = sent_quote_sticker(&ctx.mock, GROUP);
    assert!(
        !ctx.mock
            .requests("getFile")
            .iter()
            .any(|request| { request.fields.get("file_id") == Some(&json!("quote_document")) })
    );
    ctx.mock.take_requests();
    document["document"]["file_name"] = json!("renamed.pdf");
    ctx.send(reply(message(GROUP, 3, USER, "/q"), document))
        .await;
    ctx.drain().await;
    assert_ne!(original_card, sent_quote_sticker(&ctx.mock, GROUP));
    assert!(
        !ctx.mock
            .requests("getFile")
            .iter()
            .any(|request| { request.fields.get("file_id") == Some(&json!("quote_document")) })
    );
}

#[tokio::test]
async fn quote_rendering_and_forward_batch() {
    const GROUP: i64 = -1008880131;
    const USER: i64 = 880031;
    let Some(mut ctx) = TestContext::new(&[GROUP, USER], &[USER]).await else {
        return;
    };

    let original = message(GROUP, 1, USER, "Original message");
    ctx.send(original.clone()).await;
    ctx.send(reply(message(GROUP, 2, USER, "/q"), original.clone()))
        .await;
    ctx.drain().await;
    let before_edit = sent_quote_sticker(&ctx.mock, GROUP);
    let metrics = ctx.state.metrics.render_prometheus(ctx.pool());
    assert!(metrics.contains("slovobot_command_duration_ms_count 1\n"));
    assert!(metrics.contains("slovobot_commands_by_name_total{command=\"q\"} 1\n"));
    assert!(metrics.contains("slovobot_quote_render_duration_ms_bucket{le=\"+Inf\"} 1\n"));
    assert!(metrics.contains("slovobot_quote_render_duration_ms_count 1\n"));
    assert!(metrics.lines().any(|line| {
        line.strip_prefix("slovobot_quote_render_duration_ms_sum ")
            .is_some_and(|sum| sum.parse::<u64>().is_ok())
    }));
    ctx.mock.take_requests();

    let mut edited = message(GROUP, 1, USER, "Edited message");
    edited["edit_date"] = json!(edited["date"].as_i64().unwrap() + 1);
    ctx.edit(edited).await;
    let archived: String =
        sqlx::query_scalar("SELECT text FROM messages WHERE chat_id = $1 AND message_id = 1")
            .bind(GROUP)
            .fetch_one(ctx.pool())
            .await
            .unwrap();
    assert_eq!(archived, "Edited message");

    ctx.send(reply(message(GROUP, 3, USER, "/q"), original.clone()))
        .await;
    ctx.drain().await;
    assert_ne!(
        sent_quote_sticker(&ctx.mock, GROUP),
        before_edit,
        "rendering the same reply must use the edited archive text"
    );
    ctx.mock.take_requests();

    ctx.send(reply(message(GROUP, 4, USER, "/q s"), original))
        .await;
    ctx.drain().await;
    let mut images = ctx.mock.requests("sendPhoto");
    images.extend(ctx.mock.requests("sendDocument"));
    assert_eq!(images.len(), 1);
    assert_eq!(images[0].fields["chat_id"], GROUP);
    assert!(
        images[0].files.iter().any(|file| {
            let bytes = &file.bytes;
            bytes.len() >= 24
                && &bytes[..8] == b"\x89PNG\r\n\x1a\n"
                && &bytes[12..16] == b"IHDR"
                && u32::from_be_bytes(bytes[16..20].try_into().unwrap()) == 1080
                && u32::from_be_bytes(bytes[20..24].try_into().unwrap()) == 1920
        }),
        "story must be a 1080x1920 PNG"
    );
    ctx.mock.take_requests();

    let first = message(GROUP, 10, USER, "Before the album");
    let last = message(GROUP, 14, USER, "After the album");
    ctx.send(first.clone()).await;
    for id in 11..=13 {
        ctx.send(album_photo(GROUP, id, USER, "group-album")).await;
    }
    ctx.send(last.clone()).await;
    ctx.send(message(GROUP, 15, USER, "Outside the quote"))
        .await;
    ctx.send(reply(message(GROUP, 50, USER, "/q 3 t"), first.clone()))
        .await;
    ctx.drain().await;
    let forward = sent_quote_sticker(&ctx.mock, GROUP);
    ctx.mock.take_requests();

    ctx.send(reply(message(GROUP, 51, USER, "/q -3 t"), last))
        .await;
    ctx.drain().await;
    assert_eq!(sent_quote_sticker(&ctx.mock, GROUP), forward);
    ctx.mock.take_requests();

    sqlx::query("DELETE FROM messages WHERE chat_id = $1 AND message_id = 10")
        .bind(GROUP)
        .execute(ctx.pool())
        .await
        .unwrap();
    ctx.send(reply(message(GROUP, 52, USER, "/q 3 t"), first))
        .await;
    ctx.drain().await;
    assert_eq!(sent_quote_sticker(&ctx.mock, GROUP), forward);
    ctx.mock.take_requests();

    Arc::make_mut(&mut ctx.state.cfg).quotes.max_messages = 2;
    sqlx::query("INSERT INTO quote_settings (scope_id, include_media) VALUES ($1, FALSE)")
        .bind(USER)
        .execute(ctx.pool())
        .await
        .unwrap();
    let forward_origin = json!({
        "type": "user", "date": 1_700_000_000, "sender_user": user(USER)
    });
    for id in 20..=22 {
        let mut photo = album_photo(USER, id, USER, "dm-album");
        photo["forward_origin"] = forward_origin.clone();
        ctx.send(photo).await;
    }
    assert!(ctx.mock.requests("sendSticker").is_empty());
    assert_eq!(
        ctx.state
            .dm_forward_batches
            .get(&(USER, USER))
            .unwrap()
            .items
            .len(),
        3
    );
    let mut video_note = message(USER, 23, USER, "");
    video_note.as_object_mut().unwrap().remove("text");
    video_note["video_note"] = json!({
        "file_id": "video-note",
        "file_unique_id": "unique-video-note",
        "length": 100,
        "duration": 3,
        "thumbnail": {
            "file_id": "video-note-preview",
            "file_unique_id": "unique-video-note-preview",
            "width": 100,
            "height": 100
        }
    });
    video_note["forward_origin"] = forward_origin;
    ctx.send(video_note).await;

    let mut interleaved = album_photo(USER, 24, USER, "dm-album");
    interleaved["forward_origin"] = json!({
        "type": "user", "date": 1_700_000_000, "sender_user": user(USER)
    });
    ctx.send(interleaved).await;
    assert_eq!(
        ctx.state
            .dm_forward_batches
            .get(&(USER, USER))
            .unwrap()
            .items
            .len(),
        5
    );
    // The timer takes the batch out of the queue before rendering the sticker.
    // Check that deadline independently of rendering speed.
    tokio::time::timeout(Duration::from_secs(8), async {
        while ctx.state.dm_forward_batches.contains_key(&(USER, USER)) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("DM batch must flush at the six-second ceiling despite the longer debounce");
    ctx.drain().await;
    sent_quote_sticker(&ctx.mock, USER);
    assert!(ctx.mock.requests("getFile").is_empty());
    assert!(ctx.state.dm_forward_batches.is_empty());
}

fn sticker(file_id: &str, set_name: Option<&str>) -> Value {
    json!({
        "file_id": file_id, "file_unique_id": format!("{file_id}-unique"),
        "type": "regular", "width": 512, "height": 512, "is_animated": false, "is_video": false,
        "set_name": set_name, "emoji": "😀"
    })
}

fn sticker_set(name: &str, title: &str, stickers: &[Value]) -> Value {
    json!({"name": name, "title": title, "sticker_type": "regular", "stickers": stickers})
}

#[tokio::test]
async fn group_sticker_pack_lifecycle() {
    const GROUP: i64 = -1008880141;
    const ADMIN: i64 = 880041;
    const USER: i64 = 880052;
    const PACK: &str = "g1008880141_p1_by_e2etestbot";
    let Some(ctx) = TestContext::new(&[GROUP], &[ADMIN, USER]).await else {
        return;
    };
    ctx.mock
        .set_response("getChatMember", member(ADMIN, "administrator"));

    let stickers = (1..=120)
        .map(|index| sticker(&format!("pack-sticker-{index}"), Some(PACK)))
        .collect::<Vec<_>>();
    ctx.mock.enqueue_ok(
        "getStickerSet",
        sticker_set(PACK, "Test pack", &stickers[..1]),
    );
    let source = message(GROUP, 1, USER, "A quote for the pack");
    ctx.send(source.clone()).await;
    ctx.send(reply(message(GROUP, 2, ADMIN, "/qs"), source.clone()))
        .await;
    ctx.drain().await;
    let create = only_request(&ctx.mock, "createNewStickerSet");
    assert_eq!(create.fields["user_id"], ADMIN);
    assert_eq!(create.fields["name"], PACK);
    assert_eq!(create.files.len(), 1);
    assert_eq!(create.files[0].filename, "quote.webp");
    assert_eq!(
        create.fields["stickers"][0]["sticker"],
        format!("attach://{}", create.files[0].field)
    );
    assert!(is_webp(&create.files[0].bytes));
    assert!(
        only_request(&ctx.mock, "sendMessage").fields["text"]
            .as_str()
            .unwrap()
            .contains("(1/120)")
    );
    ctx.mock.take_requests();

    ctx.mock.enqueue_ok(
        "getStickerSet",
        sticker_set(PACK, "Test pack", &stickers[..2]),
    );
    ctx.send(reply(message(GROUP, 3, ADMIN, "/qs"), source.clone()))
        .await;
    ctx.drain().await;
    let add = only_request(&ctx.mock, "addStickerToSet");
    assert_eq!(add.fields["user_id"], ADMIN);
    assert_eq!(add.fields["name"], PACK);
    assert_eq!(add.files.len(), 1);
    assert_eq!(
        add.fields["sticker"]["sticker"],
        format!("attach://{}", add.files[0].field)
    );
    assert!(is_webp(&add.files[0].bytes));
    assert!(
        only_request(&ctx.mock, "sendMessage").fields["text"]
            .as_str()
            .unwrap()
            .contains("(2/120)")
    );
    ctx.mock.take_requests();

    sqlx::query(
        "UPDATE sticker_packs SET sticker_count = 118 WHERE chat_id = $1 AND pack_index = 1",
    )
    .bind(GROUP)
    .execute(ctx.pool())
    .await
    .unwrap();
    ctx.mock
        .enqueue_ok("getStickerSet", sticker_set(PACK, "Test pack", &stickers));
    ctx.send(reply(message(GROUP, 4, ADMIN, "/qs"), source))
        .await;
    ctx.drain().await;
    assert_eq!(
        only_request(&ctx.mock, "getStickerSet").fields["name"],
        PACK
    );
    assert!(ctx.mock.requests("createNewStickerSet").is_empty());
    assert!(ctx.mock.requests("addStickerToSet").is_empty());
    let overflow = only_request(&ctx.mock, "sendMessage");
    assert!(
        overflow.fields["text"]
            .as_str()
            .unwrap()
            .contains("заполнен (120/120)")
    );
    assert!(
        overflow.fields["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
            .as_str()
            .unwrap()
            .starts_with("qpack:new:")
    );
    ctx.mock.take_requests();

    ctx.send(message(GROUP, 5, ADMIN, "/qpack rename #1 Новое название"))
        .await;
    ctx.drain().await;
    let rename = only_request(&ctx.mock, "setStickerSetTitle");
    assert_eq!(rename.fields["name"], PACK);
    assert_eq!(rename.fields["title"], "Новое название");
    ctx.mock.take_requests();

    let mut sticker_message = message(GROUP, 6, USER, "");
    sticker_message.as_object_mut().unwrap().remove("text");
    sticker_message["sticker"] = stickers[0].clone();
    ctx.send(sticker_message.clone()).await;
    ctx.mock.enqueue_ok(
        "getStickerSet",
        sticker_set(PACK, "Новое название", &stickers[1..]),
    );
    ctx.send(reply(message(GROUP, 7, ADMIN, "/qd"), sticker_message))
        .await;
    ctx.drain().await;
    assert_eq!(
        only_request(&ctx.mock, "deleteStickerFromSet").fields["sticker"],
        "pack-sticker-1"
    );
    let (title, count): (String, i32) = sqlx::query_as(
        "SELECT pack_title, sticker_count FROM sticker_packs WHERE chat_id = $1 AND pack_index = 1",
    )
    .bind(GROUP)
    .fetch_one(ctx.pool())
    .await
    .unwrap();
    assert_eq!((title.as_str(), count), ("Новое название", 119));
    ctx.mock.take_requests();

    ctx.send(message(GROUP, 8, USER, "/qtop")).await;
    ctx.drain().await;
    let top = only_request(&ctx.mock, "sendMessage");
    assert!(top.fields["text"].as_str().unwrap().contains("1 раз"));
    assert!(top.fields["reply_markup"]["inline_keyboard"].is_array());
}

async fn reputation_balance(pool: &PgPool, chat_id: i64, user_id: i64) -> i64 {
    sqlx::query_scalar("SELECT COALESCE((SELECT balance FROM rep_balances WHERE chat_id = $1 AND user_id = $2), 0)")
        .bind(chat_id)
        .bind(user_id)
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn passive_toxic_roll_requires_an_applied_reputation_decrease() {
    const CHAT: i64 = -1008880142;
    const ALICE: i64 = 880042;
    const BOB: i64 = 880043;
    const CAROL: i64 = 880044;
    let Some(mut ctx) = TestContext::new(&[CHAT], &[ALICE, BOB, CAROL]).await else {
        return;
    };
    let cfg = Arc::make_mut(&mut ctx.state.cfg);
    cfg.reputation.allow_negative_self_balance = false;
    cfg.toxic.backfire_bps = 0;
    cfg.toxic.contagion_bps = 10_000;
    cfg.toxic.knockoff_bps = 0;
    let original = message(CHAT, 1, ALICE, "Привет");
    ctx.send(original.clone()).await;
    ctx.send(reply(message(CHAT, 2, BOB, "Токсик"), original.clone()))
        .await;
    for (id, actor, text, holder) in [
        (3, BOB, "обычный ответ", ALICE),
        (4, BOB, "+", ALICE),
        (5, BOB, "-", ALICE),
        (6, CAROL, "-", CAROL),
    ] {
        ctx.send(reply(message(CHAT, id, actor, text), original.clone()))
            .await;
        let actual: Option<i64> =
            sqlx::query_scalar("SELECT current_user_id FROM toxic_state WHERE chat_id = $1")
                .bind(CHAT)
                .fetch_one(ctx.pool())
                .await
                .unwrap();
        assert_eq!(actual, Some(holder), "reply {text:?} from {actor}");
    }
    assert_eq!(reputation_balance(ctx.pool(), CHAT, CAROL).await, 0);
    assert_eq!(reputation_balance(ctx.pool(), CHAT, ALICE).await, 0);
    let notice = ctx
        .mock
        .requests("sendMessage")
        .into_iter()
        .find(|r| {
            r.fields["text"]
                .as_str()
                .is_some_and(|text| text.contains("снял 1 очко"))
        })
        .expect("bot confirms the single-point decrease");
    assert!(
        !notice.fields["text"]
            .as_str()
            .unwrap()
            .contains("С баланса отправителя")
    );
}

fn bot_animation(group: i64, id: i32) -> Value {
    json!({
        "chat": chat(group), "message_id": id, "date": 1_767_225_600, "from": user(BOT_ID),
        "animation": {"file_id": format!("file_{id}"), "file_unique_id": format!("uid_{id}"),
                      "duration": 1, "width": 200, "height": 200, "mime_type": "video/mp4", "file_size": 256}
    })
}

async fn seed_gif_batch(ctx: &TestContext, group: i64, status: &str) {
    sqlx::query(
        "INSERT INTO media_pool (pool_kind, file_unique_id, file_id, source_chat_id, status)
        SELECT 'gif', 'uid_' || n, 'file_' || n, $1, $2 FROM generate_series(1, 5) n",
    )
    .bind(group)
    .bind(status)
    .execute(ctx.pool())
    .await
    .unwrap();
    ctx.mock
        .set_response("getChatMember", member(BOT_ID, "administrator"));
    ctx.mock.set_response("deleteMessages", json!(true));
}

async fn wait_for_animations(ctx: &TestContext, count: usize) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while ctx.mock.requests("sendAnimation").len() < count {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn gif_cleanup_keeps_replies_and_reactions_in_the_right_chat() {
    const GROUP: i64 = -1008880193;
    const OTHER: i64 = -1008880194;
    const USER: i64 = 880093;
    let Some(mut ctx) = TestContext::new(&[GROUP, OTHER], &[USER]).await else {
        return;
    };
    Arc::make_mut(&mut ctx.state.cfg)
        .telegram
        .gif_batch_cleanup_secs = 1;
    seed_gif_batch(&ctx, GROUP, "unreviewed").await;
    for id in 101..=105 {
        ctx.mock
            .enqueue_ok("sendAnimation", bot_animation(GROUP, id));
    }
    ctx.send(message(GROUP, 1, USER, "/gfi 5")).await;
    wait_for_animations(&ctx, 4).await;
    let reaction = serde_json::from_value(json!({
        "chat": chat(GROUP), "message_id": 102, "user": user(USER), "date": 1_767_225_600,
        "old_reaction": [], "new_reaction": [{"type": "emoji", "emoji": "🔥"}]
    }))
    .unwrap();
    let anonymous = serde_json::from_value(json!({
        "chat": chat(GROUP), "message_id": 103, "date": 1_767_225_600,
        "reactions": [{"type": {"type": "emoji", "emoji": "❤"}, "total_count": 1}]
    }))
    .unwrap();
    let (reacted, counted, _, _) = tokio::join!(
        handle_message_reaction(ctx.bot.clone(), reaction, ctx.state.clone()),
        handle_message_reaction_count(anonymous, ctx.state.clone()),
        ctx.send(reply(
            message(GROUP, 200, USER, "Смешно"),
            bot_animation(GROUP, 101)
        )),
        ctx.send(reply(
            message(OTHER, 201, USER, "Другая группа"),
            bot_animation(OTHER, 104)
        )),
    );
    reacted.unwrap();
    counted.unwrap();
    ctx.drain().await;
    assert_eq!(ctx.mock.requests("sendAnimation").len(), 5);
    assert_membership_lookup(&ctx.mock, GROUP, BOT_ID);
    let deletion = only_request(&ctx.mock, "deleteMessages");
    assert_eq!(deletion.fields["chat_id"], GROUP);
    assert_eq!(deletion.fields["message_ids"], json!([104, 105]));
    assert!(ctx.mock.requests("deleteMessage").is_empty());
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM media_pool WHERE source_chat_id = $1")
            .bind(GROUP)
            .fetch_one(ctx.pool())
            .await
            .unwrap();
    assert_eq!(count, 5);
}

#[tokio::test]
async fn gif_cleanup_skips_disabled_single_and_unobservable_batches() {
    const GROUP: i64 = -1008880195;
    const USER: i64 = 880095;
    let Some(mut ctx) = TestContext::new(&[GROUP], &[USER]).await else {
        return;
    };
    seed_gif_batch(&ctx, GROUP, "approved").await;
    assert_eq!(ctx.state.cfg.telegram.gif_batch_cleanup_secs, 0);
    for (id, command, count, delay, admin) in [
        (1, "/gif 2", 2, 0, true),
        (2, "/gif", 1, 1, true),
        (3, "/gif 2", 2, 1, false),
        (4, "/gif 2", 2, 1, true),
    ] {
        ctx.mock.take_requests();
        Arc::make_mut(&mut ctx.state.cfg)
            .telegram
            .gif_batch_cleanup_secs = delay;
        if !admin {
            ctx.mock
                .enqueue_ok("getChatMember", member(BOT_ID, "member"));
        }
        for offset in 0..count {
            ctx.mock
                .enqueue_ok("sendAnimation", bot_animation(GROUP, id * 100 + offset));
        }
        ctx.send(message(GROUP, id, USER, command)).await;
        ctx.drain().await;
        assert_eq!(ctx.mock.requests("sendAnimation").len(), count as usize);
        if delay > 0 && count > 1 && admin {
            assert_eq!(
                only_request(&ctx.mock, "deleteMessages").fields["message_ids"],
                json!([400, 401])
            );
        } else {
            assert!(ctx.mock.requests("deleteMessages").is_empty());
        }
    }
}

#[tokio::test]
async fn gif_cleanup_aborts_when_updates_stop_or_the_bot_shuts_down() {
    const GROUP: i64 = -1008880196;
    const USER: i64 = 880096;
    let Some(mut ctx) = TestContext::new(&[GROUP], &[USER]).await else {
        return;
    };
    Arc::make_mut(&mut ctx.state.cfg)
        .telegram
        .gif_batch_cleanup_secs = 60;
    seed_gif_batch(&ctx, GROUP, "approved").await;
    for id in [1, 2] {
        ctx.mock.take_requests();
        for offset in 1..=2 {
            ctx.mock
                .enqueue_ok("sendAnimation", bot_animation(GROUP, id * 100 + offset));
        }
        ctx.send(message(GROUP, id, USER, "/gif 2")).await;
        wait_for_animations(&ctx, 2).await;
        if id == 1 {
            ctx.state.gif_cleanup.cancel_all();
        } else {
            ctx.state.shutdown.cancel();
        }
        tokio::time::timeout(Duration::from_secs(5), ctx.drain())
            .await
            .unwrap();
        assert!(ctx.mock.requests("deleteMessages").is_empty());
    }
}

#[tokio::test]
async fn reputation_media_toxic_and_edited_nofuck() {
    const CHAT: i64 = -1008880121;
    const ALICE: i64 = 880021;
    const BOB: i64 = 880022;
    const ADMIN: i64 = 880023;
    let Some(mut ctx) = TestContext::new(&[CHAT], &[ALICE, BOB, ADMIN]).await else {
        return;
    };
    let cfg = Arc::make_mut(&mut ctx.state.cfg);
    cfg.toxic.backfire_bps = 0;
    cfg.toxic.contagion_bps = 0;
    cfg.toxic.knockoff_bps = 0;

    let alice_message = |id, text| {
        let mut msg = message(CHAT, id, ALICE, text);
        msg["from"]["first_name"] = json!("Алиса");
        msg
    };
    let original = alice_message(1, "Привет");
    ctx.send(original.clone()).await;
    for (id, input) in [(31, "молодец"), (32, "👍"), (33, "кринж")] {
        ctx.send(reply(message(CHAT, id, BOB, input), original.clone()))
            .await;
    }
    assert!(ctx.mock.requests("sendMessage").is_empty());
    assert_eq!(reputation_balance(ctx.pool(), CHAT, ALICE).await, 0);
    ctx.send(reply(message(CHAT, 2, BOB, "+"), original.clone()))
        .await;
    let notification = only_request(&ctx.mock, "sendMessage");
    assert_eq!(notification.fields["chat_id"], CHAT);
    assert!(
        notification.fields["text"]
            .as_str()
            .unwrap()
            .contains("повысил репутацию Алиса (1)")
    );
    assert_eq!(reputation_balance(ctx.pool(), CHAT, ALICE).await, 1);

    ctx.mock.take_requests();
    ctx.send(reply(alice_message(3, "+"), original.clone()))
        .await;
    assert!(ctx.mock.requests("sendMessage").is_empty());
    assert_eq!(reputation_balance(ctx.pool(), CHAT, ALICE).await, 1);

    ctx.mock
        .set_response("getChatMember", member(ADMIN, "administrator"));
    ctx.send(message(CHAT, 4, ADMIN, "/rating_commands + add годнейше"))
        .await;
    let custom: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM rep_triggers WHERE chat_id = $1 AND trigger_text = 'годнейше' AND delta = 1)",
    )
    .bind(CHAT)
    .fetch_one(ctx.pool())
    .await
    .unwrap();
    assert!(custom);
    sqlx::query("UPDATE rep_cooldowns SET cooldown_until = NOW() - INTERVAL '1 second' WHERE chat_id = $1 AND giver_id = $2")
        .bind(CHAT)
        .bind(BOB)
        .execute(ctx.pool())
        .await
        .unwrap();
    ctx.mock.take_requests();
    ctx.send(reply(message(CHAT, 5, BOB, "годнейше"), original.clone()))
        .await;
    assert_eq!(reputation_balance(ctx.pool(), CHAT, ALICE).await, 2);
    assert!(
        only_request(&ctx.mock, "sendMessage").fields["text"]
            .as_str()
            .unwrap()
            .contains("повысил репутацию Алиса (2)")
    );
    ctx.mock.take_requests();
    ctx.send(message(CHAT, 6, BOB, "/rating")).await;
    let leaderboard = only_request(&ctx.mock, "sendMessage");
    let text = leaderboard.fields["text"].as_str().unwrap();
    assert!(text.contains("Рейтинг") && text.contains("1. Алиса — 2"));

    for (n, kind, vote, status, expected, score) in [
        (
            10,
            "gif",
            "+",
            "approved",
            "Гифка одобрена ✅ (рейтинг: 1)",
            1,
        ),
        (
            11,
            "sticker",
            "+",
            "approved",
            "Стикер одобрен ✅ (рейтинг: 1)",
            1,
        ),
        (
            12,
            "sticker",
            "-",
            "banned",
            "Стикер скрыт из пула 🚫 (рейтинг: -1)",
            -1,
        ),
    ] {
        let file_id = format!("stage2-media-{n}");
        let unique_id = format!("{file_id}-unique");
        let media_id: i64 = sqlx::query_scalar(
            "INSERT INTO media_pool (pool_kind, file_unique_id, file_id, source_chat_id) VALUES ($1, $2, $3, $4) RETURNING id",
        )
        .bind(kind)
        .bind(&unique_id)
        .bind(&file_id)
        .bind(CHAT)
        .fetch_one(ctx.pool())
        .await
        .unwrap();
        slovobot_pro::db::media_pool::record_bot_sent_media(ctx.pool(), CHAT, n, media_id)
            .await
            .unwrap();
        let mut sent = message(CHAT, n, BOT_ID, "");
        sent.as_object_mut().unwrap().remove("text");
        if kind == "gif" {
            sent["animation"] = json!({
                "file_id": file_id, "file_unique_id": unique_id,
                "duration": 1, "width": 200, "height": 200,
            });
        } else {
            sent["sticker"] = sticker(&file_id, None);
        }
        ctx.mock.take_requests();
        ctx.send(reply(message(CHAT, n + 20, BOB, vote), sent))
            .await;
        let response = only_request(&ctx.mock, "sendMessage");
        assert_eq!(response.fields["chat_id"], CHAT);
        assert_eq!(response.fields["text"], expected);
        let actual: (String, i32) =
            sqlx::query_as("SELECT status, score FROM media_pool WHERE id = $1")
                .bind(media_id)
                .fetch_one(ctx.pool())
                .await
                .unwrap();
        assert_eq!(actual, (status.to_owned(), score));
    }

    ctx.mock.take_requests();
    ctx.send(message(CHAT, 40, BOB, "/toxic")).await;
    assert!(ctx.mock.requests("sendMessage").iter().any(|r| {
        r.fields["text"]
            .as_str()
            .is_some_and(|s| s.contains("Ответьте на сообщение словом «Токсик»"))
    }));
    ctx.mock.take_requests();
    ctx.send(reply(message(CHAT, 41, BOB, "Токсик"), original))
        .await;
    let toxic: Option<i64> =
        sqlx::query_scalar("SELECT current_user_id FROM toxic_state WHERE chat_id = $1")
            .bind(CHAT)
            .fetch_one(ctx.pool())
            .await
            .unwrap();
    assert_eq!(toxic, Some(ALICE));
    assert!(!ctx.mock.requests("sendMessage").is_empty());

    ctx.send(alice_message(50, "/nofuck_challenge")).await;
    assert!(ctx.state.active_nofuck.contains(&(CHAT, ALICE)));
    ctx.mock.take_requests();
    let now = chrono::Utc::now().timestamp();
    let mut forwarded = alice_message(51, "блять");
    forwarded["date"] = json!(now);
    forwarded["forward_origin"] = json!({
        "type": "hidden_user", "sender_user_name": "Someone", "date": now - 60
    });
    ctx.send(forwarded).await;
    let mut delayed = alice_message(49, "блять");
    delayed["date"] = json!(now - 60);
    ctx.send(delayed.clone()).await;
    delayed["edit_date"] = json!(now);
    ctx.edit(delayed).await;
    assert!(ctx.state.active_nofuck.contains(&(CHAT, ALICE)));
    assert!(ctx.mock.requests("sendMessage").is_empty());

    let mut clean = alice_message(52, "Добрый день");
    clean["date"] = json!(now);
    ctx.send(clean.clone()).await;
    let before = ctx
        .state
        .metrics
        .nofuck_violations_total
        .load(Ordering::Relaxed);
    ctx.mock.take_requests();
    let mut edited = clean;
    edited["text"] = json!("блять");
    edited["edit_date"] = json!(edited["date"].as_i64().unwrap() + 1);
    ctx.edit(edited).await;
    let responses = ctx.mock.requests("sendMessage");
    assert_eq!(responses.len(), 1);
    assert_eq!(responses[0].fields["chat_id"], CHAT);
    assert!(
        responses[0].fields["text"]
            .as_str()
            .unwrap()
            .contains("нарушил условия вызова")
    );
    let dm_count = responses
        .iter()
        .filter(|r| r.fields["chat_id"] == ALICE)
        .count();
    assert_eq!(dm_count, 0);
    assert_eq!(
        ctx.state
            .metrics
            .nofuck_violations_total
            .load(Ordering::Relaxed),
        before + 1
    );
    let challenge: (bool, i32) = sqlx::query_as(
        "SELECT active, violations FROM nofuck_challenges WHERE chat_id = $1 AND user_id = $2",
    )
    .bind(CHAT)
    .bind(ALICE)
    .fetch_one(ctx.pool())
    .await
    .unwrap();
    assert_eq!(challenge, (false, 1));
}

#[tokio::test]
async fn nofuck_hardcore_counts_edits_of_older_messages() {
    const CHAT: i64 = -1008880181;
    const ALICE: i64 = 880081;
    const ADMIN: i64 = 880082;
    let Some(ctx) = TestContext::new(&[CHAT], &[ALICE, ADMIN]).await else {
        return;
    };
    ctx.send(message(CHAT, 1, ALICE, "Привет")).await;
    ctx.send(message(CHAT, 2, ALICE, "/nofuck_challenge")).await;
    assert!(ctx.state.active_nofuck.contains(&(CHAT, ALICE)));
    let now = chrono::Utc::now().timestamp();
    let mut older = message(CHAT, 3, ALICE, "Добрый вечер");
    older["date"] = json!(now - 60);
    ctx.send(older.clone()).await;
    older["text"] = json!("блять");
    older["edit_date"] = json!(now);
    ctx.mock.take_requests();
    ctx.edit(older.clone()).await;
    assert!(
        ctx.state.active_nofuck.contains(&(CHAT, ALICE)),
        "an edit of an older message is ignored by default"
    );
    assert!(ctx.mock.requests("sendMessage").is_empty());

    ctx.mock
        .set_response("getChatMember", member(ADMIN, "administrator"));
    ctx.send(message(CHAT, 4, ADMIN, "/nofuck_hardcore")).await;
    assert!(
        only_request(&ctx.mock, "sendMessage").fields["text"]
            .as_str()
            .unwrap()
            .starts_with("Хардкор-режим «Без мата» включён")
    );
    ctx.mock.take_requests();
    older["edit_date"] = json!(now + 1);
    ctx.edit(older).await;
    assert!(!ctx.state.active_nofuck.contains(&(CHAT, ALICE)));
    assert!(ctx.mock.requests("sendMessage").iter().any(|r| {
        r.fields["text"]
            .as_str()
            .is_some_and(|text| text.contains("нарушил условия вызова"))
    }));
}

#[tokio::test]
async fn otlp_exports_correlated_spans_without_private_fields() {
    use slovobot_pro::observability::otel::{OtelConfig, OtelLayer};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;

    const GROUP: i64 = -1008880171;
    const USER: i64 = 880071;
    let Some(ctx) = TestContext::new(&[GROUP], &[USER]).await else {
        return;
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (finished, mut finish) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let mut spans = Vec::new();
        loop {
            let (mut socket, _) = tokio::select! {
                _ = &mut finish => break,
                connection = listener.accept() => connection.unwrap(),
            };
            let mut bytes = Vec::new();
            let mut chunk = [0; 4096];
            let (header_end, length) = loop {
                let count = socket.read(&mut chunk).await.unwrap();
                assert_ne!(count, 0);
                bytes.extend_from_slice(&chunk[..count]);
                if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    let headers = std::str::from_utf8(&bytes[..end]).unwrap();
                    assert!(headers.starts_with("POST /v1/traces "));
                    let length = headers
                        .lines()
                        .find_map(|line| {
                            let (key, value) = line.split_once(':')?;
                            key.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap();
                    break (end + 4, length);
                }
            };
            while bytes.len() < header_end + length {
                let count = socket.read(&mut chunk).await.unwrap();
                assert_ne!(count, 0);
                bytes.extend_from_slice(&chunk[..count]);
            }
            let body: serde_json::Value =
                serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap();
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                .await
                .unwrap();
            let batch = body["resourceSpans"][0]["scopeSpans"][0]["spans"]
                .as_array()
                .unwrap();
            assert_eq!(
                body["resourceSpans"][0]["resource"]["attributes"][0]["value"]["stringValue"],
                "test"
            );
            spans.extend(batch.iter().cloned());
        }
        spans
    });
    let config = OtelConfig::new(format!("http://{address}"), "test".into(), None);
    let (layer, handle) = OtelLayer::new(config, Arc::clone(&ctx.state.metrics)).unwrap();
    // Keep callsite interest scoped while other tests use the same commands without tracing.
    let _untraced = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let subscriber = tracing_subscriber::registry().with(layer);
    async {
        let source = message(GROUP, 17, USER, "private text");
        ctx.send(source.clone()).await;
        ctx.send(reply(message(GROUP, 18, USER, "/q"), source))
            .await;
        ctx.drain().await;
    }
    .with_subscriber(subscriber)
    .await;
    sent_quote_sticker(&ctx.mock, GROUP);
    handle.shutdown(Duration::from_secs(2)).await;
    finished.send(()).unwrap();
    let spans = tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap();
    let command = spans
        .iter()
        .find(|s| s["name"] == "tg.command")
        .unwrap_or_else(|| panic!("missing tg.command in {spans:?}"));
    let quote = spans
        .iter()
        .find(|s| s["name"] == "quote.render")
        .unwrap_or_else(|| panic!("missing quote.render in {spans:?}"));
    assert!(
        command["attributes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|attr| {
                attr["key"] == "slovobot.offloaded" && attr["value"]["boolValue"] == true
            })
    );
    assert!(
        spans.iter().any(|span| {
            span["name"] == "tg.update" && span["spanId"] == command["parentSpanId"]
        }),
        "missing update parent in {spans:?}"
    );
    assert!(spans.iter().any(|span| span["name"] == "db.ingest"));
    assert_eq!(command["traceId"], quote["traceId"]);
    assert_eq!(command["spanId"], quote["parentSpanId"]);
    assert_eq!(command["traceId"].as_str().unwrap().len(), 32);
    assert_eq!(quote["spanId"].as_str().unwrap().len(), 16);
    let serialized = Value::Array(spans).to_string();
    assert!(!serialized.contains("private text"));
    assert!(!serialized.contains("chat_id"));
    assert!(!serialized.contains("user_id"));
}

#[tokio::test]
async fn command_cooldowns_enforce_per_user_and_global_limits() {
    const GROUP: i64 = -100_880_199;
    const ADMIN: i64 = 880_190;
    const USER_A: i64 = 880_191;
    const USER_B: i64 = 880_192;
    const USER_C: i64 = 880_193;
    let Some(mut ctx) = TestContext::new(&[GROUP], &[ADMIN, USER_A, USER_B, USER_C]).await else {
        return;
    };
    let mut cfg = (*ctx.state.cfg).clone();
    cfg.cooldowns.notice_delete_secs = 1;
    ctx.state.command_cooldowns =
        slovobot_pro::bot::cooldowns::CommandCooldowns::new(&cfg.cooldowns);
    ctx.state.cfg = Arc::new(cfg);

    // Non-admin cannot change cooldowns.
    ctx.mock
        .set_response("getChatMember", member(USER_A, "member"));
    ctx.mock.take_requests();
    ctx.send(message(GROUP, 1, USER_A, "/cooldown user 60"))
        .await;
    let denied = only_request(&ctx.mock, "sendMessage");
    assert!(
        denied.fields["text"]
            .as_str()
            .unwrap()
            .contains("только администраторы")
    );

    // Admin sets per-user 60s and global 30s directly from Telegram.
    ctx.mock
        .set_response("getChatMember", member(ADMIN, "administrator"));
    ctx.mock.take_requests();
    ctx.send(message(GROUP, 2, ADMIN, "/cooldown user 60"))
        .await;
    let updated = only_request(&ctx.mock, "sendMessage");
    assert!(
        updated.fields["text"]
            .as_str()
            .unwrap()
            .contains("Настройки кулдаунов обновлены")
    );
    ctx.mock.take_requests();
    ctx.send(message(GROUP, 3, ADMIN, "/cooldown global 30"))
        .await;
    let _ = only_request(&ctx.mock, "sendMessage");

    // 1. User A runs /help -> normal help reply.
    ctx.mock.take_requests();
    ctx.send(message(GROUP, 4, USER_A, "/help")).await;
    ctx.drain().await;
    let first = only_request(&ctx.mock, "sendMessage");
    assert!(first.fields["text"].as_str().unwrap().contains("Команды"));

    // 2. User A repeats /help -> tagged notice in chat, auto-deleted after 1s.
    ctx.mock.take_requests();
    let mut repeat = message(GROUP, 5, USER_A, "/help");
    repeat["from"]["username"] = json!("user_a");
    ctx.send(repeat).await;
    ctx.drain().await;
    let reqs = ctx.mock.take_requests();
    let user_cd = reqs
        .iter()
        .find(|r| r.method.eq_ignore_ascii_case("sendMessage"))
        .expect("chat cooldown reply");
    assert_eq!(user_cd.fields["chat_id"], json!(GROUP));
    assert!(
        user_cd.fields.get("reply_parameters").is_none(),
        "the notice must not reply to the command"
    );
    assert!(
        user_cd.fields["text"]
            .as_str()
            .unwrap()
            .contains("перед повторным использованием /help")
    );
    let notice = user_cd.fields["text"].as_str().unwrap();
    assert!(
        notice.starts_with(&format!("Tester {USER_A}, ")),
        "{notice}"
    );
    assert!(
        !notice.contains("user_a"),
        "the notice must not mention: {notice}"
    );
    assert!(
        reqs.iter()
            .any(|r| r.method.eq_ignore_ascii_case("deleteMessage")),
        "expected cooldown notice to auto-delete"
    );

    // 3. User A repeats /help in the same window -> silence: no chat notice and no DM.
    ctx.send(message(GROUP, 6, USER_A, "/help")).await;
    ctx.drain().await;
    assert!(ctx.mock.take_requests().is_empty());

    // 4. A third attempt stays silent too.
    ctx.send(message(GROUP, 7, USER_A, "/help")).await;
    ctx.drain().await;
    assert!(ctx.mock.take_requests().is_empty());

    // 5. User B hits global cooldown -> chat notice + auto-delete; User C immediately gets silence.
    ctx.send(message(GROUP, 8, USER_B, "/help")).await;
    ctx.send(message(GROUP, 9, USER_C, "/help")).await;
    ctx.drain().await;
    let reqs = ctx.mock.take_requests();
    let global_sends: Vec<_> = reqs
        .iter()
        .filter(|r| r.method.eq_ignore_ascii_case("sendMessage"))
        .collect();
    assert_eq!(global_sends.len(), 1, "no duplicate global notices in chat");
    assert!(global_sends[0].fields.get("reply_parameters").is_none());
    assert!(
        global_sends[0].fields["text"]
            .as_str()
            .unwrap()
            .contains("недавно использовалась в чате")
    );

    // 6. User B runs a different command (/service) -> succeeds immediately.
    ctx.send(message(GROUP, 10, USER_B, "/service")).await;
    ctx.drain().await;
    let service = only_request(&ctx.mock, "sendMessage");
    assert!(
        service.fields["text"]
            .as_str()
            .unwrap()
            .contains("Служебные команды")
    );
}

#[tokio::test]
async fn command_cooldowns_allow_per_target_user_and_zero_gif_overrides() {
    const GROUP: i64 = -100_880_299;
    const ADMIN_A: i64 = 880_290;
    const ADMIN_B: i64 = 880_294;
    const USER_A: i64 = 880_291;
    let Some(mut ctx) = TestContext::new(&[GROUP], &[ADMIN_A, ADMIN_B, USER_A]).await else {
        return;
    };
    let mut cfg = (*ctx.state.cfg).clone();
    cfg.cooldowns.user_secs = 60;
    cfg.cooldowns.global_secs = 30;
    cfg.cooldowns.notice_delete_secs = 0;
    ctx.state.command_cooldowns =
        slovobot_pro::bot::cooldowns::CommandCooldowns::new(&cfg.cooldowns);
    ctx.state.cfg = Arc::new(cfg);

    let mut admin_b_hello = message(GROUP, 1, ADMIN_B, "привет");
    admin_b_hello["from"]["username"] = json!("boss_b");
    ctx.send(admin_b_hello).await;

    // Trigger global /help cooldown via USER_A.
    ctx.mock.take_requests();
    ctx.send(message(GROUP, 2, USER_A, "/help")).await;
    let _ = only_request(&ctx.mock, "sendMessage");

    // Admin A restricts Admin B via @username -> Admin B is blocked by cooldown.
    ctx.mock
        .set_response("getChatMember", member(ADMIN_A, "administrator"));
    ctx.mock.take_requests();
    ctx.send(message(GROUP, 3, ADMIN_A, "/cooldown @boss_b 120"))
        .await;
    let set_user = only_request(&ctx.mock, "sendMessage");
    assert!(
        set_user.fields["text"]
            .as_str()
            .unwrap()
            .contains("@boss_b")
    );

    // Admin B sets their own cooldown to 0 -> bypasses even the active 30s global /help cooldown.
    let mut admin_b_self = message(GROUP, 4, ADMIN_B, "/cooldown @boss_b 0");
    admin_b_self["from"]["username"] = json!("boss_b");
    ctx.mock
        .set_response("getChatMember", member(ADMIN_B, "administrator"));
    ctx.mock.take_requests();
    ctx.send(admin_b_self).await;
    let _ = only_request(&ctx.mock, "sendMessage");

    ctx.mock.take_requests();
    let mut admin_b_help = message(GROUP, 5, ADMIN_B, "/help");
    admin_b_help["from"]["username"] = json!("boss_b");
    ctx.send(admin_b_help).await;
    let help = only_request(&ctx.mock, "sendMessage");
    assert!(help.fields["text"].as_str().unwrap().contains("Команды"));

    // Admin can set GIF cooldown to 0 0 to allow spamming GIFs when desired.
    ctx.mock
        .set_response("getChatMember", member(ADMIN_A, "administrator"));
    ctx.mock.take_requests();
    ctx.send(message(GROUP, 6, ADMIN_A, "/cooldown gif 0 0"))
        .await;
    let gif_off_cd = only_request(&ctx.mock, "sendMessage");
    assert!(
        gif_off_cd.fields["text"]
            .as_str()
            .unwrap()
            .contains("/gif: личный — выкл, общий — выкл")
    );

    // Non-admin USER_A cannot lower their own cooldown below admin/chat floor (60s),
    // CAN raise their own self-limit (e.g. 2h -> 120s), CAN reset their own self-limit back
    // to admin/chat baseline, and gets rejected if trying to reset without an active self-limit.
    ctx.mock
        .set_response("getChatMember", member(USER_A, "member"));
    ctx.mock.take_requests();
    ctx.send(message(GROUP, 7, USER_A, "/cooldown self 5"))
        .await;
    let denied_low = only_request(&ctx.mock, "sendMessage");
    assert!(
        denied_low.fields["text"]
            .as_str()
            .unwrap()
            .contains("не может быть ниже минимума")
    );

    ctx.mock.take_requests();
    ctx.send(message(GROUP, 8, USER_A, "/cooldown self 2h"))
        .await;
    let raised = only_request(&ctx.mock, "sendMessage");
    assert!(
        raised.fields["text"]
            .as_str()
            .unwrap()
            .contains("Самоограничения")
    );

    ctx.mock.take_requests();
    ctx.send(message(GROUP, 9, USER_A, "/cooldown reset self"))
        .await;
    let self_reset = only_request(&ctx.mock, "sendMessage");
    assert!(
        self_reset.fields["text"]
            .as_str()
            .unwrap()
            .contains("Настройки кулдаунов обновлены")
    );
    assert!(
        !self_reset.fields["text"]
            .as_str()
            .unwrap()
            .contains("Самоограничения")
    );

    // Repeating `/cooldown reset self` when no self-limit is set cannot clear admin/chat limits.
    ctx.mock.take_requests();
    ctx.send(message(GROUP, 10, USER_A, "/cooldown reset self"))
        .await;
    let no_self = only_request(&ctx.mock, "sendMessage");
    assert!(
        no_self.fields["text"]
            .as_str()
            .unwrap()
            .contains("нет активного самоограничения")
    );
}
