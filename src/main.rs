use std::io::Write as _;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use dashmap::{DashMap, DashSet};
use moka::sync::Cache as SyncCache;
use teloxide::adaptors::throttle::Limits as ThrottleLimits;
use teloxide::payloads::SetMyCommandsSetters;
use teloxide::prelude::*;
use teloxide::types::{BotCommand as TgBotCommand, BotCommandScope};
use teloxide::update_listeners::{Polling, UpdateListener};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{debug, info, warn};

use slovobot_pro::bot::handlers::{
    handle_callback_query, handle_edited_message, handle_message, handle_message_reaction,
    handle_message_reaction_count, handle_my_chat_member,
};
use slovobot_pro::bot::quote_handler::flush_all_dm_batches;
use slovobot_pro::bot::{AppBot, AppState, releases};
use slovobot_pro::config::AppConfig;
use slovobot_pro::db::{Database, media_pool, nofuck};
use slovobot_pro::features::jokes::{ANEKDOT_BASE_URL, anek_search_cache};
use slovobot_pro::observability::otel::{OtelConfig, OtelLayer};
use slovobot_pro::observability::{
    Metrics, RuntimeSnapshot, init_tracing, run_healthcheck_probe, run_http_server,
};
use slovobot_pro::render::QuoteRenderer;
use slovobot_pro::render::assets::AssetCache;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> Result<()> {
    std::panic::set_hook(Box::new(|info| {
        let payload = info.payload();
        let message = payload
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
            .unwrap_or("non-string panic payload");
        let location = info
            .location()
            .map(|loc| format!("{}:{}:{}", loc.file(), loc.line(), loc.column()));
        let record = serde_json::json!({
            "timestamp": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
            "level": "ERROR",
            "target": "slovobot_pro::panic",
            "panic.location": location,
            "panic.message": message.chars().take(512).collect::<String>(),
        });
        let _ = writeln!(std::io::stderr().lock(), "{record}");
    }));
    let mut healthcheck = false;
    // Skip argv[0]. The remaining arguments are compared only with these fixed switches.
    // nosemgrep: rust.lang.security.args-os.args-os
    for arg in std::env::args_os().skip(1) {
        if arg == "--version" || arg == "-V" {
            println!("{} {}", env!("CARGO_PKG_NAME"), env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        healthcheck |= arg == "--healthcheck";
    }

    let workers = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2)
        .clamp(2, 4);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .max_blocking_threads(8)
        .enable_all()
        .build()
        .context("failed to build Tokio runtime")?;

    rt.block_on(async_main(healthcheck))
}

async fn async_main(healthcheck: bool) -> Result<()> {
    if healthcheck {
        let bind = std::env::var("METRICS_BIND").unwrap_or_else(|_| "127.0.0.1:9095".to_owned());
        return run_healthcheck_probe(&bind).await;
    }

    // Install aws-lc-rs as the single deterministic rustls CryptoProvider (PQC-ready 2026 default)
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let cfg = AppConfig::load()?;
    let metrics = Arc::new(Metrics::default());
    let exporter = OtelConfig::from_env()
        .map(|config| OtelLayer::new(config, Arc::clone(&metrics)))
        .transpose();
    let (otel_layer, otel_handle, otel_config_failed) = match exporter {
        Ok(Some((layer, handle))) => (Some(layer), Some(handle), false),
        Ok(None) => (None, None, false),
        Err(_) => (None, None, true),
    };
    init_tracing(&cfg.observability.log_format, otel_layer);
    if otel_config_failed {
        warn!("OTLP configuration is invalid, tracing export is disabled");
    }
    cfg.validate_for_runtime()?;

    let cfg = Arc::new(cfg);

    let db = Database::connect_and_migrate(&cfg.database).await?;
    media_pool::reconcile_statuses(
        &mut *db.pool().acquire().await?,
        cfg.storage.gif_approval_score,
    )
    .await?;
    let db_pool_for_shutdown = db.pool().clone();

    let (http_shutdown_tx, http_shutdown_rx) = watch::channel(false);
    let http_server_task = if !cfg.observability.metrics_bind.trim().is_empty() {
        let bind = cfg.observability.metrics_bind.clone();
        let pool = db.pool().clone();
        let metrics_c = Arc::clone(&metrics);
        Some(tokio::spawn(async move {
            if let Err(err) = run_http_server(bind, pool, metrics_c, http_shutdown_rx).await {
                warn!(error = %err, "observability HTTP server exited");
            }
        }))
    } else {
        None
    };

    // Build HTTP/2-capable reqwest client for Telegram (with optional HTTP/HTTPS/SOCKS5 proxy)
    let mut tg_client_builder = teloxide::net::default_reqwest_settings()
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_secs(5))
        .pool_idle_timeout(Duration::from_secs(60))
        .pool_max_idle_per_host(8);
    if let Some(proxy_url) = cfg.telegram.proxy_url.as_deref() {
        info!(proxy = %redact_proxy_url(proxy_url), "configuring proxy for Telegram Bot API");
        tg_client_builder = tg_client_builder
            .proxy(reqwest::Proxy::all(proxy_url).context("invalid TELEGRAM_PROXY URL")?);
    }
    let tg_client = tg_client_builder
        .build()
        .context("failed to build Telegram HTTP client")?;
    let bot: AppBot =
        Bot::with_client(cfg.telegram.token.clone(), tg_client).throttle(ThrottleLimits::default());

    // General HTTP client for anekdot.ru and Twemoji PNG fetching (direct by default; respects standard HTTPS_PROXY/NO_PROXY)
    let http = reqwest::Client::builder()
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_secs(5))
        .pool_idle_timeout(Duration::from_secs(60))
        .pool_max_idle_per_host(8)
        .build()
        .context("failed to build HTTP client")?;

    // Dedicated LLM client with redirects disabled so Bearer credentials are never forwarded
    let llm_http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_secs(5))
        .pool_idle_timeout(Duration::from_secs(60))
        .pool_max_idle_per_host(4)
        .build()
        .context("failed to build LLM HTTP client")?;

    let me = bot
        .get_me()
        .await
        .inspect_err(|err| metrics.record_telegram_error(err))
        .context("failed to authenticate Telegram bot via getMe")?;
    let bot_username = me
        .username
        .clone()
        .unwrap_or_else(|| "slovobot_pro".to_owned());
    let bot_user_id = me.id.0 as i64;
    info!(bot_username = %bot_username, bot_user_id, "authenticated with Telegram Bot API");

    register_bot_commands(&bot, &metrics).await;

    let assets = AssetCache::new(
        cfg.storage.cache_dir.clone(),
        cfg.storage.twemoji_base_url.clone(),
        http.clone(),
    )
    .with_metrics(&metrics);
    if let Err(err) = assets.ensure_dirs() {
        warn!(error = %err, "failed creating cache directories (continuing)");
    }

    let active_nofuck = Arc::new(DashSet::new());
    match nofuck::load_active_participants(db.pool()).await {
        Ok(pairs) => {
            let count = pairs.len();
            for pair in pairs {
                active_nofuck.insert(pair);
            }
            info!(
                active_nofuck_participants = count,
                "seeded active nofuck challenge cache"
            );
        }
        Err(err) => {
            warn!(error = %err, "failed seeding active nofuck challenge cache");
        }
    }

    let tasks = TaskTracker::new();
    let shutdown = CancellationToken::new();

    // Periodic maintenance GC (runs once at startup, then every 24h until shutdown)
    let gc_assets = assets.clone();
    let gc_pool = db.pool().clone();
    let gc_cancel = shutdown.clone();
    let cleanup_bot = bot.clone();
    let cleanup_metrics = Arc::clone(&metrics);
    let cleanup_pool = db.pool().clone();
    let cleanup_cancel = shutdown.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(60));
        loop {
            tokio::select! {
                _ = cleanup_cancel.cancelled() => break,
                _ = interval.tick() => {
                    if let Err(error) = slovobot_pro::bot::telegram::delete_event_notices(&cleanup_bot, &cleanup_metrics, &cleanup_pool, None).await {
                        warn!(error_kind = error.kind_str(), "could not process pending bot notice deletions");
                    }
                }
            }
        }
    });
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(24 * 3600));
        loop {
            tokio::select! {
                _ = gc_cancel.cancelled() => break,
                _ = interval.tick() => {
                    gc_assets.prune_stale_disk_files(Duration::from_secs(30 * 86_400)).await;
                    match media_pool::prune_old_sent_media(&gc_pool, 14).await {
                        Ok(n) if n > 0 => debug!(pruned_rows = n, "pruned expired bot_sent_media rows"),
                        Ok(_) => {}
                        Err(err) => warn!(error = %err, "failed pruning old bot_sent_media rows"),
                    }
                }
            }
        }
    });

    let llm_cooldowns = SyncCache::builder()
        .max_capacity(10_000)
        .time_to_live(Duration::from_secs(cfg.llm.user_cooldown_secs.max(1)))
        .build();
    let command_cooldowns = slovobot_pro::bot::cooldowns::CommandCooldowns::new(&cfg.cooldowns);
    let known_chats = SyncCache::builder()
        .max_capacity(2_000)
        .time_to_live(Duration::from_secs(1800))
        .build();
    let known_users = SyncCache::builder()
        .max_capacity(20_000)
        .time_to_live(Duration::from_secs(1800))
        .build();
    let rep_triggers = SyncCache::builder()
        .max_capacity(1_000)
        .time_to_live(Duration::from_secs(600))
        .build();
    let chat_cooldowns = SyncCache::builder()
        .max_capacity(1_000)
        .time_to_live(Duration::from_secs(600))
        .build();
    let rating_enabled = SyncCache::builder()
        .max_capacity(1_000)
        .time_to_live(Duration::from_secs(600))
        .build();
    let gif_enabled = SyncCache::builder()
        .max_capacity(1_000)
        .time_to_live(Duration::from_secs(600))
        .build();
    let toxic_holders = SyncCache::builder()
        .max_capacity(1_000)
        .time_to_live(Duration::from_secs(300))
        .build();
    let chat_ranks = SyncCache::builder()
        .max_capacity(1_000)
        .time_to_live(Duration::from_secs(120))
        .build();
    let pending_pack_creations = SyncCache::builder()
        .max_capacity(64)
        .time_to_live(Duration::from_secs(900))
        .build();
    let pending_pack_imports = SyncCache::builder()
        .max_capacity(32)
        .time_to_live(Duration::from_secs(900))
        .build();

    let state = AppState {
        cfg: Arc::clone(&cfg),
        db,
        http,
        llm_http,
        renderer: QuoteRenderer::new(cfg.quotes.max_render_workers),
        assets,
        metrics: Arc::clone(&metrics),
        bot_username: Arc::new(bot_username),
        bot_user_id,
        anekdot_base_url: ANEKDOT_BASE_URL.into(),
        anek_searches: anek_search_cache(),
        llm_cooldowns,
        command_cooldowns,
        dm_forward_batches: Arc::new(DashMap::new()),
        tasks: tasks.clone(),
        shutdown: shutdown.clone(),
        active_nofuck,
        pending_bot_memberships: Arc::new(DashMap::new()),
        known_chats,
        known_users,
        rep_triggers,
        chat_cooldowns,
        rating_enabled,
        gif_enabled,
        gif_cleanup: Default::default(),
        toxic_holders,
        chat_ranks,
        pack_locks: Arc::new(DashMap::new()),
        pending_pack_creations,
        pending_pack_imports,
    };
    let bot_for_shutdown = bot.clone();
    let state_for_shutdown = state.clone();
    {
        let active_nofuck = state.active_nofuck.clone();
        let dm_forward_batches = state.dm_forward_batches.clone();
        let tasks = state.tasks.clone();
        let known_chats = state.known_chats.clone();
        let known_users = state.known_users.clone();
        let rep_triggers = state.rep_triggers.clone();
        let chat_cooldowns = state.chat_cooldowns.clone();
        let rating_enabled = state.rating_enabled.clone();
        let gif_enabled = state.gif_enabled.clone();
        let toxic_holders = state.toxic_holders.clone();
        let chat_ranks = state.chat_ranks.clone();
        let anek_searches = state.anek_searches.clone();
        let llm_cooldowns = state.llm_cooldowns.clone();
        let command_cooldowns = state.command_cooldowns.clone();
        let pending_pack_creations = state.pending_pack_creations.clone();
        let pending_pack_imports = state.pending_pack_imports.clone();
        let assets = state.assets.clone();
        metrics.set_runtime_probe(Arc::new(move || RuntimeSnapshot {
            in_flight_tasks: tasks.len(),
            dm_batches_pending: dm_forward_batches.len(),
            active_nofuck_participants: active_nofuck.len(),
            known_chats: known_chats.entry_count() as usize,
            known_users: known_users.entry_count() as usize,
            rep_triggers: rep_triggers.entry_count() as usize,
            chat_cooldowns: chat_cooldowns.entry_count() as usize,
            rating_enabled: rating_enabled.entry_count() as usize,
            gif_enabled: gif_enabled.entry_count() as usize,
            toxic_holders: toxic_holders.entry_count() as usize,
            chat_ranks: chat_ranks.entry_count() as usize,
            anek_searches: anek_searches.entry_count() as usize,
            llm_cooldowns: llm_cooldowns.entry_count() as usize,
            command_user_cooldowns: command_cooldowns.user_entry_count(),
            command_global_cooldowns: command_cooldowns.global_entry_count(),
            pending_pack_creations: pending_pack_creations.entry_count() as usize,
            pending_pack_imports: pending_pack_imports.entry_count() as usize,
            ram_images: assets.ram_cache_entries(),
            ram_image_cache_bytes: assets.ram_cache_weighted_bytes(),
        }));
    }

    match bot.get_webhook_info().await {
        Ok(webhook) if webhook.url.is_some() => {
            if let Err(err) = bot.delete_webhook().await {
                metrics.record_telegram_error(&err);
                warn!(error = %err, "failed to delete Telegram webhook");
            }
        }
        Ok(_) => {}
        Err(err) => {
            metrics.record_telegram_error(&err);
            warn!(error = %err, "failed to get Telegram webhook info");
        }
    }
    let mut listener = Polling::builder(bot.clone())
        .timeout(Duration::from_secs(10))
        .build();
    let stop_polling = listener.stop_token();

    let handler = dptree::entry()
        .branch(Update::filter_message().endpoint(handle_message))
        .branch(Update::filter_edited_message().endpoint(handle_edited_message))
        .branch(Update::filter_message_reaction_updated().endpoint(handle_message_reaction))
        .branch(Update::filter_my_chat_member().endpoint(handle_my_chat_member))
        .branch(Update::filter_callback_query().endpoint(handle_callback_query));
    let handler = if cfg.telegram.gif_batch_cleanup_secs > 0 {
        handler.branch(
            Update::filter_message_reaction_count_updated().endpoint(handle_message_reaction_count),
        )
    } else {
        handler
    };

    info!("starting slovobot-pro long-polling dispatcher");
    let mut dispatcher = Dispatcher::builder(bot, handler)
        .dependencies(dptree::deps![state])
        .build();
    let shutdown_metrics = Arc::clone(&metrics);
    metrics.set_ready(true);
    let notification_bot = bot_for_shutdown.clone();
    let notification_state = state_for_shutdown.clone();
    tasks.spawn(async move {
        loop {
            match releases::announce_releases(&notification_bot, &notification_state).await {
                Ok(false) => break,
                Ok(true) => {}
                Err(error) => warn!(error = %error, "could not process release notifications"),
            }
            tokio::select! {
                _ = notification_state.shutdown.cancelled() => break,
                _ = tokio::time::sleep(Duration::from_secs(60)) => {}
            }
        }
    });
    let shutdown_task = tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        shutdown_metrics.set_ready(false);
        info!("shutdown signal received; draining Telegram dispatcher, tasks, and HTTP server");
        shutdown.cancel();
        stop_polling.stop();
    });

    let polling_metrics = Arc::clone(&metrics);
    let gif_cleanup = state_for_shutdown.gif_cleanup.clone();
    let dispatch_result = dispatcher
        .try_dispatch_with_listener(
            listener,
            Arc::new(move |err: teloxide::RequestError| {
                polling_metrics.record_telegram_error(&err);
                gif_cleanup.cancel_all();
                async move { warn!(error = %err, "Telegram polling error") }
            }),
        )
        .await;
    metrics.set_ready(false);
    state_for_shutdown.gif_cleanup.cancel_all();
    shutdown_task.abort();
    if let Err(err) = &dispatch_result {
        metrics.record_telegram_error(err);
    }

    // Flush any pending DM forwarded quote batches and drain in-flight background commands
    let _ = tokio::time::timeout(
        Duration::from_secs(10),
        flush_all_dm_batches(&bot_for_shutdown, &state_for_shutdown),
    )
    .await;
    tasks.close();
    if tokio::time::timeout(Duration::from_secs(20), tasks.wait())
        .await
        .is_err()
    {
        warn!("timed out waiting for background tasks to finish during shutdown");
    }

    if let Some(handle) = otel_handle {
        handle.shutdown(Duration::from_secs(2)).await;
    }

    let _ = http_shutdown_tx.send(true);
    if let Some(task) = http_server_task {
        let _ = tokio::time::timeout(Duration::from_secs(3), task).await;
    }
    db_pool_for_shutdown.close().await;

    info!("slovobot-pro shut down cleanly");
    dispatch_result.context("failed to initialize Telegram dispatcher")
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut sigterm) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = sigterm.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn register_bot_commands(bot: &AppBot, metrics: &Metrics) {
    let group_cmds = vec![
        TgBotCommand::new("commands", "Список команд"),
        TgBotCommand::new("service", "Служебные команды"),
        TgBotCommand::new("stat", "Статистика чата"),
        TgBotCommand::new("me", "Моя активность и лексикон"),
        TgBotCommand::new("top", "Топ-100 слов чата"),
        TgBotCommand::new("q", "Сделать цитату-стикер"),
        TgBotCommand::new("qtop", "Топ стикеров группы по использованию"),
        TgBotCommand::new("toxic", "Кто токсик чата"),
        TgBotCommand::new("nofuck_challenge", "Вызов «Без мата»"),
        TgBotCommand::new("rating", "Рейтинг репутации"),
        TgBotCommand::new("anek", "Анекдот с anekdot.ru"),
        TgBotCommand::new("ia", "Анекдот от нейросети"),
        TgBotCommand::new("gif", "Одобренная гифка"),
        TgBotCommand::new("gfi", "Гифка для голосования"),
        TgBotCommand::new("sfi", "Неоцененный стикер"),
        TgBotCommand::new("sif", "Часто используемый стикер"),
    ];

    if let Err(err) = bot
        .set_my_commands(group_cmds.clone())
        .scope(BotCommandScope::AllGroupChats)
        .await
    {
        metrics.record_telegram_error(&err);
        warn!(error = %err, "failed registering group bot commands");
    }

    if let Err(err) = bot
        .set_my_commands(group_cmds)
        .scope(BotCommandScope::AllChatAdministrators)
        .await
    {
        metrics.record_telegram_error(&err);
        warn!(error = %err, "failed registering group admin bot commands");
    }

    let dm_cmds = vec![
        TgBotCommand::new("commands", "Список команд"),
        TgBotCommand::new("service", "Служебные команды"),
        TgBotCommand::new("me", "Моя глобальная статистика"),
        TgBotCommand::new("top", "Мои топ-100 слов"),
        TgBotCommand::new("anek", "Анекдот с anekdot.ru"),
        TgBotCommand::new("ia", "Анекдот от нейросети"),
    ];

    if let Err(err) = bot
        .set_my_commands(dm_cmds)
        .scope(BotCommandScope::AllPrivateChats)
        .await
    {
        metrics.record_telegram_error(&err);
        warn!(error = %err, "failed registering DM bot commands");
    }
}

fn redact_proxy_url(raw: &str) -> String {
    match url::Url::parse(raw) {
        Ok(mut u) => {
            if !u.username().is_empty() || u.password().is_some() {
                let _ = u.set_username("***");
                let _ = u.set_password(Some("***"));
            }
            u.to_string()
        }
        Err(_) => "<redacted-proxy>".to_owned(),
    }
}
