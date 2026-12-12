use std::fmt;
use std::path::PathBuf;

use anyhow::{Context, Result};
use serde::Deserialize;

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
        Ok(())
    }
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
