use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::bot::commands::BotCommand;

#[derive(Debug, Clone, Default, Deserialize)]
pub struct AppConfig {
    #[serde(default)]
    pub telegram: TelegramConfig,
    #[serde(default)]
    pub database: DatabaseConfig,
    #[serde(default)]
    pub observability: ObservabilityConfig,
    #[serde(default)]
    pub storage: StorageConfig,
    #[serde(default)]
    pub llm: LlmConfig,
    #[serde(default)]
    pub reputation: ReputationConfig,
    #[serde(default)]
    pub toxic: ToxicConfig,
    #[serde(default)]
    pub quotes: QuotesConfig,
    #[serde(default)]
    pub messages: MessageConfig,
    #[serde(default)]
    pub analytics: AnalyticsConfig,
    #[serde(default)]
    pub cooldowns: CooldownsConfig,
}

#[derive(Clone, Default, Deserialize)]
pub struct TelegramConfig {
    #[serde(default)]
    pub token: String,
    #[serde(default)]
    pub proxy_url: Option<String>,
    #[serde(default)]
    pub owner_user_id: Option<i64>,
    #[serde(default)]
    pub gif_batch_cleanup_secs: u64,
}

impl fmt::Debug for TelegramConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TelegramConfig")
            .field("token", &"[REDACTED]")
            .field("proxy_url", &self.proxy_url.as_ref().map(|_| "[REDACTED]"))
            .field("owner_user_id", &self.owner_user_id)
            .field("gif_batch_cleanup_secs", &self.gif_batch_cleanup_secs)
            .finish()
    }
}

#[derive(Clone, Deserialize)]
pub struct DatabaseConfig {
    #[serde(default)]
    pub url: String,
    #[serde(default = "default_max_connections")]
    pub max_connections: u32,
    #[serde(default = "default_acquire_timeout_secs")]
    pub acquire_timeout_secs: u64,
}

impl fmt::Debug for DatabaseConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DatabaseConfig")
            .field("url", &"[REDACTED]")
            .field("max_connections", &self.max_connections)
            .field("acquire_timeout_secs", &self.acquire_timeout_secs)
            .finish()
    }
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            max_connections: default_max_connections(),
            acquire_timeout_secs: default_acquire_timeout_secs(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ObservabilityConfig {
    #[serde(default = "default_log_format")]
    pub log_format: String,
    #[serde(default = "default_metrics_bind")]
    pub metrics_bind: String,
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            log_format: default_log_format(),
            metrics_bind: default_metrics_bind(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct StorageConfig {
    #[serde(default = "default_cache_dir")]
    pub cache_dir: PathBuf,
    #[serde(default = "default_twemoji_base_url")]
    pub twemoji_base_url: String,
    #[serde(default = "default_media_pool_scope")]
    pub media_pool_scope: String,
    #[serde(default = "default_gif_approval_score")]
    pub gif_approval_score: i32,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            cache_dir: default_cache_dir(),
            twemoji_base_url: default_twemoji_base_url(),
            media_pool_scope: default_media_pool_scope(),
            gif_approval_score: default_gif_approval_score(),
        }
    }
}

impl StorageConfig {
    pub fn is_global_media_pool(&self) -> bool {
        self.media_pool_scope.eq_ignore_ascii_case("global")
    }
}

#[derive(Clone, Deserialize)]
pub struct LlmConfig {
    #[serde(default = "default_llm_base_url")]
    pub base_url: String,
    #[serde(default)]
    pub api_key: String,
    #[serde(default = "default_llm_model")]
    pub model: String,
    #[serde(default = "default_llm_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default = "default_llm_cooldown_secs")]
    pub user_cooldown_secs: u64,
}

impl fmt::Debug for LlmConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LlmConfig")
            .field("base_url", &self.base_url)
            .field(
                "api_key",
                if self.api_key.is_empty() {
                    &""
                } else {
                    &"[REDACTED]"
                },
            )
            .field("model", &self.model)
            .field("timeout_secs", &self.timeout_secs)
            .field("user_cooldown_secs", &self.user_cooldown_secs)
            .finish()
    }
}

impl Default for LlmConfig {
    fn default() -> Self {
        Self {
            base_url: default_llm_base_url(),
            api_key: String::new(),
            model: default_llm_model(),
            timeout_secs: default_llm_timeout_secs(),
            user_cooldown_secs: default_llm_cooldown_secs(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ReputationConfig {
    #[serde(default = "default_max_delta")]
    pub max_delta: i32,
    #[serde(default = "default_true")]
    pub allow_negative_self_balance: bool,
    #[serde(default = "default_base_cooldown_secs")]
    pub base_cooldown_secs: u64,
    #[serde(default)]
    pub cooldown_per_target: bool,
}

impl Default for ReputationConfig {
    fn default() -> Self {
        Self {
            max_delta: default_max_delta(),
            allow_negative_self_balance: true,
            base_cooldown_secs: default_base_cooldown_secs(),
            cooldown_per_target: false,
        }
    }
}

impl ReputationConfig {
    pub fn cooldown_for_delta(&self, delta: i32) -> i64 {
        self.base_cooldown_secs.clamp(1, 86_400) as i64 * i64::from(delta.unsigned_abs().max(1))
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ToxicConfig {
    #[serde(default = "default_backfire_bps")]
    pub backfire_bps: u16,
    #[serde(default = "default_contagion_bps")]
    pub contagion_bps: u16,
    #[serde(default = "default_knockoff_bps")]
    pub knockoff_bps: u16,
    #[serde(default = "default_nomination_cooldown_secs")]
    pub nomination_cooldown_secs: i64,
}

impl Default for ToxicConfig {
    fn default() -> Self {
        Self {
            backfire_bps: default_backfire_bps(),
            contagion_bps: default_contagion_bps(),
            knockoff_bps: default_knockoff_bps(),
            nomination_cooldown_secs: default_nomination_cooldown_secs(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct QuotesConfig {
    #[serde(default = "default_max_quote_messages")]
    pub max_messages: usize,
    #[serde(default = "default_dm_forward_debounce_ms")]
    pub dm_forward_debounce_ms: u64,
    #[serde(default = "default_scale")]
    pub default_scale: f32,
    #[serde(default = "default_render_workers")]
    pub max_render_workers: usize,
}

impl Default for QuotesConfig {
    fn default() -> Self {
        Self {
            max_messages: default_max_quote_messages(),
            dm_forward_debounce_ms: default_dm_forward_debounce_ms(),
            default_scale: default_scale(),
            max_render_workers: default_render_workers(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct AnalyticsConfig {
    #[serde(default = "default_min_word_len")]
    pub min_word_len: usize,
}

impl Default for AnalyticsConfig {
    fn default() -> Self {
        Self {
            min_word_len: default_min_word_len(),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct CommandCooldownOverride {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_secs: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub global_secs: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct UserCooldownOverride {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub commands: HashMap<String, u64>,
}

impl UserCooldownOverride {
    pub fn is_empty(&self) -> bool {
        self.default_secs.is_none() && self.commands.is_empty()
    }
}

/// Per-chat cooldown overrides persisted in `chats.command_cooldowns`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct ChatCooldownSettings {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_secs: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub global_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub commands: HashMap<String, CommandCooldownOverride>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub users: HashMap<i64, UserCooldownOverride>,
    /// Self-imposed limits set by users themselves; can never lower admin/chat limits
    /// and can be reset back to admin/chat limits by the user via `/cooldown reset self`.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub self_users: HashMap<i64, UserCooldownOverride>,
}

impl ChatCooldownSettings {
    pub fn is_empty(&self) -> bool {
        self.user_secs.is_none()
            && self.global_secs.is_none()
            && self.commands.is_empty()
            && self.users.is_empty()
            && self.self_users.is_empty()
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct CooldownsConfig {
    /// Per-user cooldown per command in a chat (seconds; 0 disables). Off by default:
    /// chat admins turn cooldowns on for their chat with `/cooldown`.
    pub user_secs: u64,
    /// Global (per-chat) cooldown per command across all users (seconds; 0, the default,
    /// disables it).
    pub global_secs: u64,
    /// Auto-delete delay for in-chat cooldown notices (seconds; 0 keeps notices).
    pub notice_delete_secs: u64,
    /// Optional per-command overrides keyed by canonical command name (e.g. "anek", "gif", "q").
    pub commands: HashMap<String, CommandCooldownOverride>,
}

impl Default for CooldownsConfig {
    fn default() -> Self {
        Self {
            user_secs: default_command_user_cooldown_secs(),
            global_secs: default_command_global_cooldown_secs(),
            notice_delete_secs: default_command_cooldown_notice_delete_secs(),
            commands: HashMap::new(),
        }
    }
}

impl CooldownsConfig {
    pub fn effective_defaults(&self, chat: Option<&ChatCooldownSettings>) -> (u64, u64) {
        let user = chat.and_then(|c| c.user_secs).unwrap_or(self.user_secs);
        let global = chat.and_then(|c| c.global_secs).unwrap_or(self.global_secs);
        (user, global)
    }

    pub fn limits_for(&self, cmd: BotCommand) -> (u64, u64) {
        self.limits_for_chat(cmd, None)
    }

    pub fn limits_for_chat(
        &self,
        cmd: BotCommand,
        chat: Option<&ChatCooldownSettings>,
    ) -> (u64, u64) {
        self.limits_for_user(cmd, chat, None)
    }

    pub fn limits_for_user(
        &self,
        cmd: BotCommand,
        chat: Option<&ChatCooldownSettings>,
        user_id: Option<i64>,
    ) -> (u64, u64) {
        let (mut user, global) = self.admin_limits_for_user(cmd, chat, user_id);

        // Apply self-imposed limit on top without ever lowering admin/chat limits.
        if let Some(uid) = user_id
            && let Some(self_ov) = chat.and_then(|c| c.self_users.get(&uid))
        {
            let self_secs = lookup_user_override(self_ov, cmd);
            if let Some(secs) = self_secs {
                user = user.max(secs);
            }
        }

        (user, global)
    }

    /// Effective `(user_secs, global_secs)` from config + chat + admin per-user overrides,
    /// ignoring any self-imposed limit in `chat.self_users`.
    pub fn admin_limits_for_user(
        &self,
        cmd: BotCommand,
        chat: Option<&ChatCooldownSettings>,
        user_id: Option<i64>,
    ) -> (u64, u64) {
        let (default_user, default_global) = self.effective_defaults(chat);
        let (base_user, base_global) = if cmd == BotCommand::AiAnek {
            // /ia already enforces per-user cooldown via llm.user_cooldown_secs.
            (0, default_global)
        } else if cmd.has_default_cooldown() {
            (default_user, default_global)
        } else {
            (0, 0)
        };

        fn lookup_cmd(
            map: &HashMap<String, CommandCooldownOverride>,
            cmd: BotCommand,
        ) -> Option<&CommandCooldownOverride> {
            map.get(cmd.metric_name()).or_else(|| {
                let key = cmd.cooldown_key();
                (key != cmd).then(|| map.get(key.metric_name())).flatten()
            })
        }

        let cfg_ov = lookup_cmd(&self.commands, cmd);
        let chat_ov = chat.and_then(|c| lookup_cmd(&c.commands, cmd));

        let mut user = chat_ov
            .and_then(|o| o.user_secs)
            .or_else(|| cfg_ov.and_then(|o| o.user_secs))
            .unwrap_or(base_user);
        let mut global = chat_ov
            .and_then(|o| o.global_secs)
            .or_else(|| cfg_ov.and_then(|o| o.global_secs))
            .unwrap_or(base_global);

        // Per-target-user override set by chat admins (applies to any user, including admins).
        // If an admin gives a user a lower explicit limit than the chat global cooldown
        // (including `0`), that user's explicit limit takes precedence over `global`.
        if let Some(uid) = user_id
            && let Some(u_ov) = chat.and_then(|c| c.users.get(&uid))
            && let Some(secs) = lookup_user_override(u_ov, cmd)
        {
            user = secs;
            global = global.min(secs);
        }

        (user, global)
    }

    pub fn max_cooldown_secs(&self) -> u64 {
        let mut max_secs = self.user_secs.max(self.global_secs);
        for ov in self.commands.values() {
            if let Some(u) = ov.user_secs {
                max_secs = max_secs.max(u);
            }
            if let Some(g) = ov.global_secs {
                max_secs = max_secs.max(g);
            }
        }
        max_secs
    }
}

impl AppConfig {
    pub fn load() -> Result<Self> {
        let mut cfg = if let Some(path) = std::env::var_os("CONFIG_PATH") {
            let content = std::fs::read_to_string(&path)
                .with_context(|| format!("failed to read config file {:?}", path))?;
            toml::from_str::<Self>(&content)
                .with_context(|| format!("failed to parse TOML config {:?}", path))?
        } else if std::path::Path::new("config.toml").exists() {
            let content =
                std::fs::read_to_string("config.toml").context("failed to read config.toml")?;
            toml::from_str::<Self>(&content).context("failed to parse config.toml")?
        } else {
            Self::default()
        };

        cfg.apply_env_overrides();
        Ok(cfg)
    }

    pub fn apply_env_overrides(&mut self) {
        if let Some(v) =
            non_empty_env("TELOXIDE_TOKEN").or_else(|| non_empty_env("SLOVOBOT_TELEGRAM_TOKEN"))
        {
            self.telegram.token = v;
        }
        if let Some(v) = non_empty_env("TELEGRAM_PROXY") {
            self.telegram.proxy_url = Some(v);
        }
        if let Some(v) = non_empty_env("BOT_OWNER_USER_ID").and_then(|s| s.parse::<i64>().ok()) {
            self.telegram.owner_user_id = Some(v);
        }
        if let Some(v) = non_empty_env("DATABASE_URL") {
            self.database.url = v;
        }
        if let Some(v) = non_empty_env("DB_MAX_CONNECTIONS").and_then(|s| s.parse::<u32>().ok()) {
            self.database.max_connections = v;
        }
        if let Some(v) = non_empty_env("LOG_FORMAT") {
            self.observability.log_format = v;
        }
        if let Ok(v) = std::env::var("METRICS_BIND") {
            self.observability.metrics_bind = v;
        }
        if let Some(v) = non_empty_env("CACHE_DIR") {
            self.storage.cache_dir = PathBuf::from(v);
        }
        if let Some(v) = non_empty_env("TWEMOJI_BASE_URL") {
            self.storage.twemoji_base_url = v;
        }
        if let Some(v) = non_empty_env("MEDIA_POOL_SCOPE") {
            self.storage.media_pool_scope = v;
        }
        if let Some(v) = non_empty_env("LLM_BASE_URL") {
            self.llm.base_url = v;
        }
        if let Some(v) = non_empty_env("LLM_API_KEY") {
            self.llm.api_key = v;
        }
        if let Some(v) = non_empty_env("LLM_MODEL") {
            self.llm.model = v;
        }
        if let Some(v) =
            non_empty_env("COMMAND_USER_COOLDOWN_SECS").and_then(|s| s.parse::<u64>().ok())
        {
            self.cooldowns.user_secs = v;
        }
        if let Some(v) =
            non_empty_env("COMMAND_GLOBAL_COOLDOWN_SECS").and_then(|s| s.parse::<u64>().ok())
        {
            self.cooldowns.global_secs = v;
        }
        if let Some(v) =
            non_empty_env("COMMAND_COOLDOWN_NOTICE_DELETE_SECS").and_then(|s| s.parse::<u64>().ok())
        {
            self.cooldowns.notice_delete_secs = v;
        }
    }

    pub fn validate_for_runtime(&self) -> Result<()> {
        anyhow::ensure!(
            self.telegram.gif_batch_cleanup_secs < 48 * 60 * 60,
            "telegram.gif_batch_cleanup_secs must be less than 48 hours"
        );
        anyhow::ensure!(
            !self.telegram.token.trim().is_empty(),
            "TELOXIDE_TOKEN (or telegram.token) must be set"
        );
        anyhow::ensure!(
            !self.database.url.trim().is_empty(),
            "DATABASE_URL (or database.url) must be set"
        );
        anyhow::ensure!(
            self.storage.gif_approval_score > 0,
            "storage.gif_approval_score must be positive"
        );
        anyhow::ensure!(
            self.reputation.max_delta > 0 && self.reputation.max_delta <= 100,
            "reputation.max_delta must be in 1..=100"
        );
        anyhow::ensure!(
            self.quotes.max_messages > 0 && self.quotes.max_messages <= 20,
            "quotes.max_messages must be in 1..=20"
        );
        anyhow::ensure!(
            self.quotes.default_scale.is_finite()
                && (1.0..=4.0).contains(&self.quotes.default_scale),
            "quotes.default_scale must be in 1.0..=4.0"
        );
        anyhow::ensure!(
            self.cooldowns.user_secs <= 86_400 && self.cooldowns.global_secs <= 86_400,
            "cooldowns.user_secs and cooldowns.global_secs must be in 0..=86400"
        );
        anyhow::ensure!(
            self.cooldowns.notice_delete_secs <= 60,
            "cooldowns.notice_delete_secs must be in 0..=60"
        );
        for (cmd, ov) in &self.cooldowns.commands {
            anyhow::ensure!(
                ov.user_secs.unwrap_or(0) <= 86_400 && ov.global_secs.unwrap_or(0) <= 86_400,
                "cooldown override for {cmd:?} must be in 0..=86400"
            );
        }
        Ok(())
    }
}

fn lookup_user_override(u_ov: &UserCooldownOverride, cmd: BotCommand) -> Option<u64> {
    u_ov.commands
        .get(cmd.metric_name())
        .copied()
        .or_else(|| {
            let key = cmd.cooldown_key();
            (key != cmd)
                .then(|| u_ov.commands.get(key.metric_name()).copied())
                .flatten()
        })
        .or_else(|| {
            cmd.has_default_cooldown()
                .then_some(u_ov.default_secs)
                .flatten()
        })
}

fn non_empty_env(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

fn default_max_connections() -> u32 {
    16
}
fn default_acquire_timeout_secs() -> u64 {
    5
}
fn default_log_format() -> String {
    "json".to_owned()
}
fn default_metrics_bind() -> String {
    "127.0.0.1:9095".to_owned()
}
fn default_cache_dir() -> PathBuf {
    PathBuf::from("/var/lib/slovobot/cache")
}
fn default_twemoji_base_url() -> String {
    "https://cdn.jsdelivr.net/gh/jdecked/twemoji@latest/assets/72x72".to_owned()
}
fn default_media_pool_scope() -> String {
    "chat".to_owned()
}
fn default_gif_approval_score() -> i32 {
    1
}
fn default_llm_base_url() -> String {
    "https://api.openai.com/v1".to_owned()
}
fn default_llm_model() -> String {
    "gpt-4o-mini".to_owned()
}
fn default_llm_timeout_secs() -> u64 {
    25
}
fn default_llm_cooldown_secs() -> u64 {
    30
}
fn default_max_delta() -> i32 {
    10
}
fn default_true() -> bool {
    true
}
fn default_base_cooldown_secs() -> u64 {
    120
}
fn default_backfire_bps() -> u16 {
    1500
}
fn default_contagion_bps() -> u16 {
    1000
}
fn default_knockoff_bps() -> u16 {
    100
}
fn default_nomination_cooldown_secs() -> i64 {
    60
}
fn default_max_quote_messages() -> usize {
    10
}
fn default_dm_forward_debounce_ms() -> u64 {
    650
}
fn default_scale() -> f32 {
    2.0
}
fn default_render_workers() -> usize {
    2
}
fn default_min_word_len() -> usize {
    4
}
fn default_command_user_cooldown_secs() -> u64 {
    0
}
fn default_command_global_cooldown_secs() -> u64 {
    0
}
fn default_command_cooldown_notice_delete_secs() -> u64 {
    5
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct MessageConfig {
    pub quote_group_intro: String,
    pub quote_private_intro: String,
    pub quote_examples: String,
    pub group_help: String,
    pub private_help: String,
    pub group_service: String,
    pub private_service: String,
    pub release_group_only: String,
    pub release_enabled: String,
    pub release_disabled: String,
    pub release_admin_only: String,
    pub release_usage: String,
    pub release_subscribed: String,
}

impl Default for MessageConfig {
    fn default() -> Self {
        Self {
            quote_group_intro: include_str!("message_defaults/quote_group_intro.html").to_owned(),
            quote_private_intro: include_str!("message_defaults/quote_private_intro.html")
                .to_owned(),
            quote_examples: include_str!("message_defaults/quote_examples.html").to_owned(),
            group_help: include_str!("message_defaults/group_help.html").to_owned(),
            private_help: include_str!("message_defaults/private_help.html").to_owned(),
            group_service: include_str!("message_defaults/group_service.html").to_owned(),
            private_service: include_str!("message_defaults/private_service.html").to_owned(),
            release_group_only: include_str!("message_defaults/release_group_only.html").to_owned(),
            release_enabled: include_str!("message_defaults/release_enabled.html").to_owned(),
            release_disabled: include_str!("message_defaults/release_disabled.html").to_owned(),
            release_admin_only: include_str!("message_defaults/release_admin_only.html").to_owned(),
            release_usage: include_str!("message_defaults/release_usage.html").to_owned(),
            release_subscribed: include_str!("message_defaults/release_subscribed.html").to_owned(),
        }
    }
}
