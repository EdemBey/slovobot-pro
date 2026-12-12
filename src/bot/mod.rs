pub mod commands;
pub mod cooldowns;
mod gif_cleanup;
pub mod handlers;
pub mod quote_handler;
pub mod releases;
pub mod telegram;

use std::sync::Arc;
use std::time::Instant;

use dashmap::{DashMap, DashSet};
use moka::sync::Cache as SyncCache;
use teloxide::Bot;
use teloxide::adaptors::Throttle;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::config::{AppConfig, ChatCooldownSettings};
use crate::db::Database;
use crate::db::rep::ChatRepTriggers;
use crate::features::jokes::AnekSearchEntry;
use crate::observability::Metrics;
use crate::render::QuoteRenderer;
use crate::render::assets::AssetCache;
pub use gif_cleanup::GifCleanup;

/// Globally rate-limited Telegram Bot API handle (protects against HTTP 429 flood-wait).
pub type AppBot = Throttle<Bot>;

#[derive(Clone, PartialEq, Eq)]
pub struct ChatMeta {
    pub chat_type: &'static str,
    pub title: Option<String>,
    pub username: Option<String>,
    pub is_forum: bool,
}

#[derive(Clone, PartialEq, Eq)]
pub struct UserMeta {
    pub username: Option<String>,
    pub first_name: String,
    pub last_name: Option<String>,
    pub is_bot: bool,
}

#[derive(Clone)]
pub struct AppState {
    pub cfg: Arc<AppConfig>,
    pub db: Database,
    pub http: reqwest::Client,
    pub llm_http: reqwest::Client,
    pub renderer: QuoteRenderer,
    pub assets: AssetCache,
    pub metrics: Arc<Metrics>,
    pub bot_username: Arc<String>,
    pub bot_user_id: i64,
    pub anekdot_base_url: Arc<str>,
    pub anek_searches: SyncCache<String, Arc<AnekSearchEntry>>,
    pub llm_cooldowns: SyncCache<i64, Instant>,
    pub command_cooldowns: cooldowns::CommandCooldowns,
    pub dm_forward_batches: Arc<DashMap<(i64, i64), quote_handler::PendingForwardBatch>>,
    pub tasks: TaskTracker,
    pub shutdown: CancellationToken,
    pub active_nofuck: Arc<DashSet<(i64, i64)>>,
    pub pending_bot_memberships: Arc<DashMap<i64, handlers::PendingBotMembership>>,
    pub known_chats: SyncCache<i64, ChatMeta>,
    pub known_users: SyncCache<i64, UserMeta>,
    pub rep_triggers: SyncCache<i64, Arc<ChatRepTriggers>>,
    pub chat_cooldowns: SyncCache<i64, Arc<ChatCooldownSettings>>,
    pub rating_enabled: SyncCache<i64, bool>,
    pub gif_enabled: SyncCache<i64, bool>,
    pub gif_cleanup: GifCleanup,
    pub toxic_holders: SyncCache<i64, Option<i64>>,
    pub chat_ranks: SyncCache<i64, i64>,
    pub pack_locks: Arc<DashMap<i64, Arc<Mutex<()>>>>,
    pub pending_pack_creations: SyncCache<String, quote_handler::PendingPackCreation>,
    pub pending_pack_imports: SyncCache<String, quote_handler::PendingPackImport>,
}
