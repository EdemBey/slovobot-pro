pub mod anek;
pub mod archive;
pub mod cooldowns;
pub mod media_pool;
pub mod nofuck;
pub mod quotes;
pub mod rep;
pub mod stats;
pub mod toxic;

use std::str::FromStr;
use std::time::Duration;

use anyhow::{Context, Result};
use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use tracing::{info, warn};

use crate::config::DatabaseConfig;

#[derive(Clone)]
pub struct Database {
    pool: PgPool,
}

impl Database {
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub async fn connect_and_migrate(cfg: &DatabaseConfig) -> Result<Self> {
        let mut connect_opts = PgConnectOptions::from_str(&cfg.url)
            .context("invalid PostgreSQL DATABASE_URL")?
            .application_name("slovobot-pro")
            .statement_cache_capacity(128);

        // Skip redundant SSL negotiation round-trip on local/internal Docker bridge unless explicit sslmode is set
        if !cfg.url.contains("sslmode=")
            && matches!(
                connect_opts.get_host(),
                "postgres" | "127.0.0.1" | "localhost" | "::1"
            )
        {
            connect_opts = connect_opts.ssl_mode(PgSslMode::Disable);
        }

        let mut last_err = None;
        for attempt in 1..=10 {
            match PgPoolOptions::new()
                .max_connections(cfg.max_connections)
                .min_connections(2.min(cfg.max_connections))
                .idle_timeout(Duration::from_secs(300))
                .max_lifetime(Duration::from_secs(1800))
                .acquire_timeout(Duration::from_secs(cfg.acquire_timeout_secs))
                .connect_with(connect_opts.clone())
                .await
            {
                Ok(pool) => {
                    info!(attempt, "connected to PostgreSQL");
                    let db = Self { pool };
                    db.migrate().await?;
                    return Ok(db);
                }
                Err(err) => {
                    warn!(attempt, error = %err, "waiting for PostgreSQL to become ready");
                    last_err = Some(err);
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
            }
        }
        Err(last_err
            .map(anyhow::Error::from)
            .unwrap_or_else(|| anyhow::anyhow!("PostgreSQL connection failed")))
        .context("failed to connect to PostgreSQL after retries")
    }

    pub async fn migrate(&self) -> Result<()> {
        sqlx::migrate!("./migrations")
            .run(&self.pool)
            .await
            .context("failed to apply PostgreSQL migrations")?;
        rep::seed_default_triggers(&self.pool)
            .await
            .context("failed to seed default reputation triggers")?;
        Ok(())
    }
}
