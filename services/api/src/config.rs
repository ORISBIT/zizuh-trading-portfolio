use std::env;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("missing env var: {0}")]
    Missing(String),
    #[error("invalid env var {0}: {1}")]
    Invalid(String, String),
}

#[derive(Clone, Debug)]
pub struct Config {
    pub app_host: String,
    pub app_port: u16,
    pub database_url: String,
    #[allow(dead_code)]
    pub amqp_url: String,
    #[allow(dead_code)]
    pub redis_url: String,
    /// Static API key gating `/v1/*` in the MVP (single fixed tenant).
    /// Phase 2 replaces this with hashed per-tenant keys + Clerk JWT for the dashboard.
    pub api_key: String,
    pub tenant_id: String,
    /// Platform spread applied on top of the order-book VWAP, in basis points.
    pub quote_spread_bps: i64,
    /// How long a quote stays valid, in seconds.
    pub quote_ttl_seconds: i64,
}

impl Config {
    pub fn from_env() -> Result<Self, ConfigError> {
        Ok(Self {
            app_host: "127.0.0.1".to_string(),
            app_port: parse_or("APP_PORT", 8080)?,
            database_url: required("DATABASE_URL")?,
            amqp_url: required("AMQP_URL")?,
            redis_url: env::var("REDIS_URL")
                .unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string()),
            api_key: required("ZIZUH_API_KEY")?,
            tenant_id: required("ZIZUH_TENANT_ID")?,
            quote_spread_bps: parse_or("QUOTE_SPREAD_BPS", 50)?,
            quote_ttl_seconds: parse_or("QUOTE_TTL_SECONDS", 30)?,
        })
    }

    pub fn app_addr(&self) -> String {
        format!("{}:{}", self.app_host, self.app_port)
    }
}

fn required(name: &str) -> Result<String, ConfigError> {
    env::var(name).map_err(|_| ConfigError::Missing(name.to_string()))
}

fn parse_or<T>(name: &str, default: T) -> Result<T, ConfigError>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    match env::var(name) {
        Ok(value) => value
            .parse::<T>()
            .map_err(|e| ConfigError::Invalid(name.to_string(), e.to_string())),
        Err(_) => Ok(default),
    }
}
