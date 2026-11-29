//! Configuration (`docs/SPEC.md` §8): every setting is an environment variable (and
//! a command-line flag of the same name). Invalid values stop the process at startup
//! with a message that names the variable.

use std::time::Duration;

use clap::{Args, ValueEnum};
use neeko_api::ApiConfig;
use neeko_core::validate::{BACKOFF_BASE_RANGE, LEASE_SECONDS_RANGE, MAX_ATTEMPTS_RANGE};
use neeko_core::{Backoff, JobDefaults, SecretsKey};
use neeko_store::PoolConfig;

/// Settings every command understands.
#[derive(Args)]
pub struct Settings {
    /// PostgreSQL connection string. Required by every command except `healthcheck`.
    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
    pub database_url: Option<String>,

    /// Most connections the pool opens.
    #[arg(long, env = "DATABASE_POOL_SIZE", default_value_t = 16)]
    pub database_pool_size: u32,

    /// Prepared statements cached per connection.
    #[arg(long, env = "DATABASE_STATEMENT_CACHE", default_value_t = 100)]
    pub database_statement_cache: usize,

    /// Seconds a request waits for a free connection.
    #[arg(long, env = "DATABASE_ACQUIRE_TIMEOUT_SECONDS", default_value_t = 5)]
    pub database_acquire_timeout_seconds: u64,

    /// `json`: one JSON object per line. `pretty`: for a terminal. Logs go to stderr.
    #[arg(long, env = "LOG_FORMAT", value_enum, default_value_t = LogFormat::Json)]
    pub log_format: LogFormat,

    /// Log level / filter (tracing `EnvFilter` syntax, e.g. `info` or `neeko=debug`).
    #[arg(long, env = "LOG_LEVEL", default_value = "info")]
    pub log_level: String,

    /// 32 random bytes, base64: encrypts subscription secrets at rest. Needed by
    /// `serve` once subscriptions exist, and by `subscriptions create`.
    #[arg(long, env = "SECRETS_KEY", hide_env_values = true)]
    pub secrets_key: Option<String>,
}

/// `LOG_FORMAT`
#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum LogFormat {
    /// One JSON object per line.
    Json,
    /// Human-readable, for local use.
    Pretty,
}

/// `METRICS_AUTH`
#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum MetricsAuth {
    /// `/metrics` is open.
    Off,
    /// `/metrics` needs a valid token (of any role).
    Token,
}

impl Settings {
    /// The connection string, or an error naming the variable.
    pub fn database_url(&self) -> anyhow::Result<&str> {
        let url = self.database_url.as_deref().filter(|url| !url.is_empty());
        url.ok_or_else(|| {
            anyhow::anyhow!(
                "DATABASE_URL is required (postgres://user:password@host:port/database)"
            )
        })
    }

    /// Pool settings.
    pub fn pool(&self) -> anyhow::Result<PoolConfig> {
        anyhow::ensure!(
            self.database_pool_size >= 2,
            "DATABASE_POOL_SIZE must be at least 2 (one connection is the queue listener)"
        );
        Ok(PoolConfig {
            max_connections: self.database_pool_size,
            statement_cache_capacity: self.database_statement_cache,
            acquire_timeout: Duration::from_secs(self.database_acquire_timeout_seconds),
        })
    }

    /// The parsed `SECRETS_KEY`, if one is set.
    pub fn secrets_key(&self) -> anyhow::Result<Option<SecretsKey>> {
        Ok(self
            .secrets_key
            .as_deref()
            .map(SecretsKey::from_base64)
            .transpose()?)
    }
}

/// Settings of `neeko serve`.
#[derive(Args)]
pub struct ServeSettings {
    /// Address to listen on.
    #[arg(long, env = "BIND", default_value = "0.0.0.0:8080")]
    pub bind: String,

    /// Apply pending migrations before serving (`MIGRATE_ON_START=true`). Safe with
    /// several replicas: migrations take a database lock.
    #[arg(long, env = "MIGRATE_ON_START")]
    pub migrate: bool,

    /// Static tokens for LOCAL DEVELOPMENT ONLY, `role:token,role:token`. Real
    /// deployments use managed tokens (`neeko tokens create`).
    #[arg(
        long,
        env = "BOOTSTRAP_TOKENS",
        default_value = "",
        hide_env_values = true
    )]
    pub bootstrap_tokens: String,

    /// `off`: /metrics is open. `token`: it needs a valid token.
    #[arg(long, env = "METRICS_AUTH", value_enum, default_value_t = MetricsAuth::Off)]
    pub metrics_auth: MetricsAuth,

    /// Lease length when a claim or heartbeat names none.
    #[arg(long, env = "DEFAULT_LEASE_SECONDS", default_value_t = 60)]
    pub default_lease_seconds: i32,

    /// Attempts a job gets when the producer names none.
    #[arg(long, env = "DEFAULT_MAX_ATTEMPTS", default_value_t = 5)]
    pub default_max_attempts: i32,

    /// Backoff base when the producer names none.
    #[arg(long, env = "BACKOFF_BASE_SECONDS", default_value_t = 5)]
    pub backoff_base_seconds: i32,

    /// Backoff cap when the producer names none.
    #[arg(long, env = "BACKOFF_CAP_SECONDS", default_value_t = 600)]
    pub backoff_cap_seconds: i32,

    /// Largest job payload, in bytes.
    #[arg(long, env = "PAYLOAD_LIMIT_BYTES", default_value_t = 65_536)]
    pub payload_limit_bytes: usize,

    /// Longest long-poll a claim may ask for.
    #[arg(long, env = "CLAIM_MAX_WAIT_SECONDS", default_value_t = 30)]
    pub claim_max_wait_seconds: u64,

    /// Seconds between reaper runs.
    #[arg(long, env = "REAPER_INTERVAL_SECONDS", default_value_t = 5)]
    pub reaper_interval_seconds: u64,

    /// Seconds between scheduler ticks.
    #[arg(long, env = "SCHEDULER_INTERVAL_SECONDS", default_value_t = 5)]
    pub scheduler_interval_seconds: u64,

    /// Webhook deliveries in flight per subscription.
    #[arg(long, env = "DELIVERER_CONCURRENCY", default_value_t = 10)]
    pub deliverer_concurrency: i32,
}

impl ServeSettings {
    /// Check every value and build the API's configuration.
    pub fn api_config(&self, secrets_key: Option<SecretsKey>) -> anyhow::Result<ApiConfig> {
        let tokens = neeko_api::auth::parse_tokens(&self.bootstrap_tokens)
            .map_err(|e| anyhow::anyhow!("invalid BOOTSTRAP_TOKENS: {e}"))?;
        anyhow::ensure!(
            self.bind.parse::<std::net::SocketAddr>().is_ok(),
            "BIND must be an address and port such as 0.0.0.0:8080, not {:?}",
            self.bind
        );
        anyhow::ensure!(
            LEASE_SECONDS_RANGE.contains(&self.default_lease_seconds),
            "DEFAULT_LEASE_SECONDS must be within {LEASE_SECONDS_RANGE:?}"
        );
        anyhow::ensure!(
            MAX_ATTEMPTS_RANGE.contains(&self.default_max_attempts),
            "DEFAULT_MAX_ATTEMPTS must be within {MAX_ATTEMPTS_RANGE:?}"
        );
        anyhow::ensure!(
            BACKOFF_BASE_RANGE.contains(&self.backoff_base_seconds),
            "BACKOFF_BASE_SECONDS must be within {BACKOFF_BASE_RANGE:?}"
        );
        anyhow::ensure!(
            self.backoff_cap_seconds >= self.backoff_base_seconds,
            "BACKOFF_CAP_SECONDS must be at least BACKOFF_BASE_SECONDS"
        );
        anyhow::ensure!(
            self.payload_limit_bytes >= 2,
            "PAYLOAD_LIMIT_BYTES must be at least 2 (an empty object)"
        );
        anyhow::ensure!(
            self.reaper_interval_seconds >= 1,
            "REAPER_INTERVAL_SECONDS must be at least 1"
        );
        anyhow::ensure!(
            self.scheduler_interval_seconds >= 1,
            "SCHEDULER_INTERVAL_SECONDS must be at least 1"
        );
        anyhow::ensure!(
            (1..=1000).contains(&self.deliverer_concurrency),
            "DELIVERER_CONCURRENCY must be between 1 and 1000"
        );
        Ok(ApiConfig {
            tokens,
            defaults: JobDefaults {
                max_attempts: self.default_max_attempts,
                backoff: Backoff {
                    base_seconds: self.backoff_base_seconds,
                    cap_seconds: self.backoff_cap_seconds,
                },
                payload_limit_bytes: self.payload_limit_bytes,
            },
            default_lease_seconds: self.default_lease_seconds,
            claim_max_wait: Duration::from_secs(self.claim_max_wait_seconds),
            secrets_key,
            metrics_need_token: self.metrics_auth == MetricsAuth::Token,
            ..ApiConfig::default()
        })
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[derive(Parser)]
    struct Harness {
        #[command(flatten)]
        serve: ServeSettings,
    }

    fn serve(args: &[&str]) -> Result<ApiConfig, String> {
        let harness = Harness::try_parse_from(std::iter::once("neeko").chain(args.iter().copied()))
            .map_err(|e| e.to_string())?;
        harness.serve.api_config(None).map_err(|e| e.to_string())
    }

    #[test]
    fn defaults_match_the_spec() {
        let config = serve(&[]).unwrap();
        assert_eq!(config.default_lease_seconds, 60);
        assert_eq!(config.defaults, JobDefaults::default());
        assert_eq!(config.claim_max_wait, Duration::from_secs(30));
        assert!(config.tokens.is_empty() && !config.metrics_need_token);
    }

    #[test]
    fn invalid_values_fail_with_the_variable_named() {
        for (args, mentions) in [
            (vec!["--bind", "localhost"], "BIND"),
            (
                vec!["--default-lease-seconds", "2"],
                "DEFAULT_LEASE_SECONDS",
            ),
            (vec!["--default-max-attempts", "0"], "DEFAULT_MAX_ATTEMPTS"),
            (vec!["--backoff-base-seconds", "0"], "BACKOFF_BASE_SECONDS"),
            (
                vec![
                    "--backoff-base-seconds",
                    "60",
                    "--backoff-cap-seconds",
                    "30",
                ],
                "BACKOFF_CAP_SECONDS",
            ),
            (vec!["--payload-limit-bytes", "0"], "PAYLOAD_LIMIT_BYTES"),
            (
                vec!["--reaper-interval-seconds", "0"],
                "REAPER_INTERVAL_SECONDS",
            ),
            (
                vec!["--scheduler-interval-seconds", "0"],
                "SCHEDULER_INTERVAL_SECONDS",
            ),
            (
                vec!["--deliverer-concurrency", "0"],
                "DELIVERER_CONCURRENCY",
            ),
            (vec!["--bootstrap-tokens", "root:x"], "BOOTSTRAP_TOKENS"),
        ] {
            let error = serve(&args)
                .err()
                .unwrap_or_else(|| panic!("{args:?} was accepted"));
            assert!(error.contains(mentions), "{args:?}: {error}");
        }
        // values clap itself rejects
        assert!(serve(&["--metrics-auth", "maybe"]).is_err());
        assert!(
            serve(&["--metrics-auth", "token"])
                .unwrap()
                .metrics_need_token
        );
    }
}
