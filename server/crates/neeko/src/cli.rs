//! The operator commands: `jobs list|show|cancel|retry|delete` and `stats`.
//! They go through the same [`JobStore`] as the API, so every rule (and every
//! transition log line) is the same.

use anyhow::Context;
use clap::Subcommand;
use neeko_core::schedule::PREVIEW_FIRE_TIMES;
use neeko_core::token::{generate_token, hash_token, Role};
use neeko_core::{
    Clock, CronSchedule, DeliveryStatus, JobDefaults, JobStatus, ListFilter, ScheduleSpec,
    SecretsKey, SubscriptionSpec,
};
use neeko_store::{JobStore, ListenerStore, ScheduleStore, TokenStore};
use serde_json::json;
use uuid::Uuid;

#[derive(Subcommand)]
pub enum JobsCommand {
    /// List jobs, newest first.
    List {
        /// Only this status (queued, running, succeeded, dead, cancelled).
        #[arg(long)]
        status: Option<JobStatus>,
        /// Only this job name.
        #[arg(long)]
        name: Option<String>,
        /// Only this queue.
        #[arg(long)]
        queue: Option<String>,
        /// Only this key.
        #[arg(long)]
        key: Option<String>,
        /// Page size.
        #[arg(long, default_value_t = 50, value_parser = clap::value_parser!(i64).range(1..=1000))]
        limit: i64,
        /// Continue after this id (printed at the end of the previous page).
        #[arg(long)]
        cursor: Option<Uuid>,
    },
    /// Show one job with its attempt history, as JSON.
    Show {
        /// The job id.
        id: Uuid,
    },
    /// Cancel a queued job.
    Cancel {
        /// The job id.
        id: Uuid,
    },
    /// Re-queue a dead job.
    Retry {
        /// The job id.
        id: Uuid,
    },
    /// Delete a terminal job (succeeded, dead or cancelled).
    Delete {
        /// The job id.
        id: Uuid,
    },
}

pub async fn jobs(store: &dyn JobStore, command: JobsCommand) -> anyhow::Result<()> {
    match command {
        JobsCommand::List {
            status,
            name,
            queue,
            key,
            limit,
            cursor,
        } => {
            let page = store
                .list(&ListFilter {
                    status,
                    name,
                    queue,
                    key,
                    limit,
                    cursor,
                })
                .await?;
            println!(
                "{:<36}  {:<9}  {:<16}  {:<24}  {:>7}  {:<20}  KEY",
                "ID", "STATUS", "QUEUE", "NAME", "ATTEMPT", "RUN_AT"
            );
            for job in &page.jobs {
                println!(
                    "{:<36}  {:<9}  {:<16}  {:<24}  {:>7}  {:<20}  {}",
                    job.id,
                    job.status,
                    job.queue,
                    job.name,
                    format!("{}/{}", job.attempt, job.max_attempts),
                    job.run_at.format("%Y-%m-%dT%H:%M:%SZ"),
                    job.key.as_deref().unwrap_or("-"),
                );
            }
            if let Some(cursor) = page.next_cursor {
                println!("# more: --cursor {cursor}");
            }
        }
        JobsCommand::Show { id } => {
            let job = store.get(id).await?;
            let attempts = store.attempts(id).await?;
            let mut value = serde_json::to_value(&job).context("serialising the job")?;
            value["attempts"] = json!(attempts);
            println!("{}", serde_json::to_string_pretty(&value)?);
        }
        JobsCommand::Cancel { id } => {
            let job = store.cancel(id).await?;
            println!("{} {}", job.id, job.status);
        }
        JobsCommand::Retry { id } => {
            let job = store.retry(id).await?;
            println!(
                "{} {} (attempt {}/{})",
                job.id, job.status, job.attempt, job.max_attempts
            );
        }
        JobsCommand::Delete { id } => {
            store.delete(id).await?;
            println!("{id} deleted");
        }
    }
    Ok(())
}

pub async fn stats(store: &dyn JobStore) -> anyhow::Result<()> {
    println!(
        "{:<16}  {:<24}  {:>8}  {:>8}  {:>8}  {:>12}",
        "QUEUE", "NAME", "QUEUED", "RUNNING", "DEAD", "OLDEST_DUE_S"
    );
    for row in store.stats().await? {
        println!(
            "{:<16}  {:<24}  {:>8}  {:>8}  {:>8}  {:>12}",
            row.queue,
            row.name,
            row.queued,
            row.running,
            row.dead,
            row.oldest_queued_age_seconds
                .map_or_else(|| "-".to_owned(), |age| format!("{age:.1}")),
        );
    }
    Ok(())
}

#[derive(Subcommand)]
pub enum SchedulesCommand {
    /// List schedules.
    List,
    /// Show one schedule with its next fire times, as JSON.
    Show {
        /// The schedule id.
        id: Uuid,
    },
    /// Create a schedule.
    Create {
        /// Unique name.
        #[arg(long)]
        name: String,
        /// Five-field cron expression or @hourly / @daily / @weekly.
        #[arg(long)]
        cron: String,
        /// IANA time zone the expression is evaluated in.
        #[arg(long, default_value = "UTC")]
        timezone: String,
        /// Name of the job to enqueue.
        #[arg(long)]
        job_name: String,
        /// The job's payload, a JSON object.
        #[arg(long, default_value = "{}")]
        payload: String,
        /// The job's queue.
        #[arg(long, default_value = "default")]
        queue: String,
        /// The job's key (default: schedule:<name>).
        #[arg(long)]
        key: Option<String>,
        /// The job's priority.
        #[arg(long, default_value_t = 0, allow_hyphen_values = true)]
        priority: i32,
        /// The job's attempt limit (default: 5).
        #[arg(long)]
        max_attempts: Option<i32>,
        /// Do not catch up a fire time that was missed.
        #[arg(long)]
        skip_missed: bool,
    },
    /// Pause a schedule.
    Pause {
        /// The schedule id.
        id: Uuid,
    },
    /// Resume a paused schedule, from its next fire time.
    Resume {
        /// The schedule id.
        id: Uuid,
    },
    /// Enqueue the schedule's job now, without moving its cadence.
    RunNow {
        /// The schedule id.
        id: Uuid,
    },
    /// Delete a schedule.
    Delete {
        /// The schedule id.
        id: Uuid,
    },
}

pub async fn schedules(
    store: &dyn ScheduleStore,
    clock: &dyn Clock,
    command: SchedulesCommand,
) -> anyhow::Result<()> {
    match command {
        SchedulesCommand::List => {
            println!(
                "{:<36}  {:<24}  {:<16}  {:<18}  {:<7}  {:<20}  JOB",
                "ID", "NAME", "CRON", "TIMEZONE", "STATE", "NEXT_RUN_AT"
            );
            for schedule in store.list_schedules().await? {
                println!(
                    "{:<36}  {:<24}  {:<16}  {:<18}  {:<7}  {:<20}  {}",
                    schedule.id,
                    schedule.name,
                    schedule.cron,
                    schedule.timezone,
                    if schedule.enabled { "active" } else { "paused" },
                    schedule.next_run_at.format("%Y-%m-%dT%H:%M:%SZ"),
                    schedule.job.name,
                );
            }
        }
        SchedulesCommand::Show { id } => {
            let schedule = store.get_schedule(id).await?;
            let upcoming = CronSchedule::parse(&schedule.cron, &schedule.timezone)
                .map(|cron| cron.upcoming(clock.now(), PREVIEW_FIRE_TIMES))
                .unwrap_or_default();
            let mut value = serde_json::to_value(&schedule).context("serialising the schedule")?;
            value["next_fire_times"] = json!(upcoming);
            println!("{}", serde_json::to_string_pretty(&value)?);
        }
        SchedulesCommand::Create {
            name,
            cron,
            timezone,
            job_name,
            payload,
            queue,
            key,
            priority,
            max_attempts,
            skip_missed,
        } => {
            let payload: serde_json::Value =
                serde_json::from_str(&payload).context("--payload is not valid JSON")?;
            let spec: ScheduleSpec = serde_json::from_value(json!({
                "name": name, "cron": cron, "timezone": timezone, "skip_missed": skip_missed,
                "job": {"name": job_name, "payload": payload, "queue": queue, "key": key,
                        "priority": priority, "max_attempts": max_attempts},
            }))?;
            let new = spec.validate(&JobDefaults::default(), clock.now())?;
            let schedule = store.create_schedule(new).await?;
            println!(
                "{} created; first run at {}",
                schedule.id,
                schedule.next_run_at.format("%Y-%m-%dT%H:%M:%SZ")
            );
        }
        SchedulesCommand::Pause { id } => {
            let schedule = store.set_schedule_enabled(id, false).await?;
            println!("{} paused", schedule.id);
        }
        SchedulesCommand::Resume { id } => {
            let schedule = store.set_schedule_enabled(id, true).await?;
            println!(
                "{} resumed; next run at {}",
                schedule.id,
                schedule.next_run_at.format("%Y-%m-%dT%H:%M:%SZ")
            );
        }
        SchedulesCommand::RunNow { id } => {
            let (job, created) = store.run_schedule_now(id).await?;
            if created {
                println!("enqueued job {}", job.id);
            } else {
                println!("job {} is already queued for this schedule's key", job.id);
            }
        }
        SchedulesCommand::Delete { id } => {
            store.delete_schedule(id).await?;
            println!("{id} deleted");
        }
    }
    Ok(())
}

#[derive(Subcommand)]
pub enum SubscriptionsCommand {
    /// List subscriptions.
    List,
    /// Show one subscription, as JSON (never its secret).
    Show {
        /// The subscription id.
        id: Uuid,
    },
    /// Create a subscription (needs `SECRETS_KEY`).
    Create {
        /// Where events are `POST`ed.
        #[arg(long)]
        url: String,
        /// The secret deliveries are signed with (16 to 256 bytes).
        #[arg(long, env = "NEEKO_SUBSCRIPTION_SECRET", hide_env_values = true)]
        secret: String,
        /// Event types, comma-separated: job.succeeded, job.failed, job.dead, job.cancelled.
        #[arg(long, value_delimiter = ',', required = true)]
        events: Vec<String>,
        /// Only jobs with these names, comma-separated (default: all).
        #[arg(long, value_delimiter = ',')]
        names: Option<Vec<String>>,
        /// Per-attempt HTTP timeout (default: 10).
        #[arg(long)]
        timeout_seconds: Option<i32>,
        /// Attempts before a delivery is dead (default: 8).
        #[arg(long)]
        max_attempts: Option<i32>,
    },
    /// Stop sending to a subscription. Events that happen while it is paused are
    /// not kept for it.
    Pause {
        /// The subscription id.
        id: Uuid,
    },
    /// Send to a paused subscription again, from now on.
    Resume {
        /// The subscription id.
        id: Uuid,
    },
    /// Delete a subscription and its deliveries.
    Delete {
        /// The subscription id.
        id: Uuid,
    },
}

pub async fn subscriptions(
    store: &dyn ListenerStore,
    key: Option<&SecretsKey>,
    command: SubscriptionsCommand,
) -> anyhow::Result<()> {
    match command {
        SubscriptionsCommand::List => {
            println!(
                "{:<36}  {:<8}  {:<44}  {:<40}  NAMES",
                "ID", "STATE", "EVENTS", "URL"
            );
            for subscription in store.list_subscriptions().await? {
                println!(
                    "{:<36}  {:<8}  {:<44}  {:<40}  {}",
                    subscription.id,
                    if subscription.enabled {
                        "enabled"
                    } else {
                        "paused"
                    },
                    subscription.events.join(","),
                    subscription.url,
                    subscription
                        .names
                        .map_or_else(|| "*".to_owned(), |names| names.join(",")),
                );
            }
        }
        SubscriptionsCommand::Show { id } => {
            let subscription = store.get_subscription(id).await?;
            println!("{}", serde_json::to_string_pretty(&subscription)?);
        }
        SubscriptionsCommand::Create {
            url,
            secret,
            events,
            names,
            timeout_seconds,
            max_attempts,
        } => {
            let key = key.context("SECRETS_KEY is required to create a subscription")?;
            let spec: SubscriptionSpec = serde_json::from_value(json!({
                "url": url, "secret": secret, "events": events, "names": names,
                "timeout_seconds": timeout_seconds, "max_attempts": max_attempts,
            }))?;
            let new = spec.validate()?;
            let id = Uuid::now_v7();
            let sealed = key.seal(new.secret.as_bytes(), id.as_bytes());
            let subscription = store.create_subscription(id, &new, &sealed).await?;
            println!("{} created", subscription.id);
        }
        SubscriptionsCommand::Pause { id } => {
            store.set_subscription_enabled(id, false).await?;
            println!("{id} paused; events that happen while it is paused will not be sent to it");
        }
        SubscriptionsCommand::Resume { id } => {
            store.set_subscription_enabled(id, true).await?;
            println!("{id} resumed");
        }
        SubscriptionsCommand::Delete { id } => {
            store.delete_subscription(id).await?;
            println!("{id} deleted");
        }
    }
    Ok(())
}

#[derive(Subcommand)]
pub enum DeliveriesCommand {
    /// List a subscription's deliveries, newest first.
    List {
        /// The subscription id.
        subscription_id: Uuid,
        /// Only this status (pending, delivered, failed, dead).
        #[arg(long)]
        status: Option<DeliveryStatus>,
        /// How many.
        #[arg(long, default_value_t = 50, value_parser = clap::value_parser!(i64).range(1..=1000))]
        limit: i64,
    },
    /// Send a delivery again from scratch.
    Redeliver {
        /// The delivery id.
        id: Uuid,
    },
}

pub async fn deliveries(
    store: &dyn ListenerStore,
    command: DeliveriesCommand,
) -> anyhow::Result<()> {
    match command {
        DeliveriesCommand::List {
            subscription_id,
            status,
            limit,
        } => {
            println!(
                "{:<36}  {:<9}  {:<14}  {:<36}  {:>7}  LAST_RESPONSE",
                "ID", "STATUS", "EVENT", "JOB", "ATTEMPT"
            );
            for delivery in store
                .list_deliveries(subscription_id, status, limit)
                .await?
            {
                let last = delivery.last_response.map_or_else(
                    || "-".to_owned(),
                    |response| {
                        response["status"]
                            .as_u64()
                            .map(|status| format!("HTTP {status}"))
                            .or_else(|| response["error"].as_str().map(str::to_owned))
                            .unwrap_or_else(|| response.to_string())
                    },
                );
                println!(
                    "{:<36}  {:<9}  {:<14}  {:<36}  {:>7}  {last}",
                    delivery.id, delivery.status, delivery.event, delivery.job_id, delivery.attempt,
                );
            }
        }
        DeliveriesCommand::Redeliver { id } => {
            let delivery = store.redeliver(id).await?;
            println!("{} {}", delivery.id, delivery.status);
        }
    }
    Ok(())
}

#[derive(Subcommand)]
pub enum TokensCommand {
    /// Create a token. It is printed once and cannot be shown again — unless
    /// `--from-env` supplies it, in which case nothing secret is printed at all.
    Create {
        /// A label: who or what will hold the token.
        #[arg(long)]
        name: String,
        /// producer, worker or admin.
        #[arg(long)]
        role: Role,
        /// Register the token found in this environment variable instead of
        /// generating one (see `neeko tokens generate`). For places where output is
        /// logged, such as a container task: the secret store hands the token to
        /// both the server and its clients, and it is never printed.
        #[arg(long, value_name = "VARIABLE")]
        from_env: Option<String>,
    },
    /// Print a new random token without registering it anywhere. Needs no database.
    /// Put it in your secret store, then register it with `create --from-env`.
    Generate,
    /// List tokens (never the tokens themselves).
    List,
    /// Revoke a token. Running servers stop accepting it within 30 seconds.
    Revoke {
        /// The token id.
        id: Uuid,
    },
    /// Create the first admin token. Refused when a valid admin token exists.
    Bootstrap {
        /// A label for the token.
        #[arg(long, default_value = "bootstrap-admin")]
        name: String,
        /// As for `create`: register the token in this environment variable.
        #[arg(long, value_name = "VARIABLE")]
        from_env: Option<String>,
    },
}

/// `neeko tokens generate`: a fresh token on stdout, nothing else.
pub fn generate() {
    println!("{}", generate_token());
}

pub async fn tokens(store: &dyn TokenStore, command: TokensCommand) -> anyhow::Result<()> {
    match command {
        TokensCommand::Generate => generate(),
        TokensCommand::Create {
            name,
            role,
            from_env,
        } => match from_env {
            Some(variable) => {
                let secret = from_environment(&variable)?;
                report(&register(store, &name, role, &secret).await?);
            }
            None => create_token(store, &name, role).await?,
        },
        TokensCommand::Bootstrap { name, from_env } => {
            let supplied = from_env.as_deref().map(from_environment).transpose()?;
            // Running the same bootstrap again (a retried task) is not an error.
            if let Some(secret) = &supplied {
                if let Some((id, Role::Admin)) = store.authenticate(&hash_token(secret)).await? {
                    report(&Registered::Already(id));
                    return Ok(());
                }
            }
            let existing = store.list_tokens().await?;
            if let Some(admin) = existing
                .iter()
                .find(|token| token.role == Role::Admin && token.revoked_at.is_none())
            {
                anyhow::bail!(
                    "an admin token already exists ({}, {:?}); create more with `neeko tokens create`",
                    admin.id,
                    admin.name
                );
            }
            match supplied {
                Some(secret) => report(&register(store, &name, Role::Admin, &secret).await?),
                None => create_token(store, &name, Role::Admin).await?,
            }
        }
        TokensCommand::List => {
            println!(
                "{:<36}  {:<8}  {:<24}  {:<20}  {:<20}  STATE",
                "ID", "ROLE", "NAME", "CREATED_AT", "LAST_USED_AT"
            );
            let time =
                |at: chrono::DateTime<chrono::Utc>| at.format("%Y-%m-%dT%H:%M:%SZ").to_string();
            for token in store.list_tokens().await? {
                println!(
                    "{:<36}  {:<8}  {:<24}  {:<20}  {:<20}  {}",
                    token.id,
                    token.role,
                    token.name,
                    time(token.created_at),
                    token.last_used_at.map_or_else(|| "never".to_owned(), time),
                    token
                        .revoked_at
                        .map_or_else(|| "valid".to_owned(), |at| format!("revoked {}", time(at))),
                );
            }
        }
        TokensCommand::Revoke { id } => {
            let token = store.revoke_token(id).await?;
            println!(
                "{} ({:?}) revoked; running servers stop accepting it within 30 seconds",
                token.id, token.name
            );
        }
    }
    Ok(())
}

fn check_name(name: &str) -> anyhow::Result<&str> {
    let name = name.trim();
    anyhow::ensure!(
        !name.is_empty() && name.chars().count() <= 200,
        "--name must be 1 to 200 characters"
    );
    Ok(name)
}

async fn create_token(store: &dyn TokenStore, name: &str, role: Role) -> anyhow::Result<()> {
    let name = check_name(name)?;
    let secret = generate_token();
    let token = store.create_token(name, role, &hash_token(&secret)).await?;
    println!("id:    {}", token.id);
    println!("name:  {}", token.name);
    println!("role:  {}", token.role);
    println!("token: {secret}");
    eprintln!("Store the token now: only its hash is kept, and it cannot be shown again.");
    Ok(())
}

/// The token in the environment variable `variable`.
fn from_environment(variable: &str) -> anyhow::Result<String> {
    let secret = std::env::var(variable)
        .map_err(|_| anyhow::anyhow!("the environment variable {variable} is not set"))?;
    Ok(secret.trim().to_owned())
}

/// What registering a supplied token did.
#[derive(Debug, PartialEq, Eq)]
enum Registered {
    /// A new row.
    Created(Uuid, String, Role),
    /// This exact token was registered before, with the same role: nothing to do.
    Already(Uuid),
}

/// Register a token whose value was supplied from outside. Idempotent, so that a
/// task which is retried, or run again on a later deploy, succeeds.
async fn register(
    store: &dyn TokenStore,
    name: &str,
    role: Role,
    secret: &str,
) -> anyhow::Result<Registered> {
    let name = check_name(name)?;
    anyhow::ensure!(
        neeko_core::token::is_well_formed(secret),
        "the supplied value is not a neeko token; generate one with `neeko tokens generate`"
    );
    let hash = hash_token(secret);
    if let Some((id, existing)) = store.authenticate(&hash).await? {
        anyhow::ensure!(
            existing == role,
            "this token is already registered ({id}) with the role {existing}, not {role}"
        );
        return Ok(Registered::Already(id));
    }
    match store.create_token(name, role, &hash).await {
        Ok(token) => Ok(Registered::Created(token.id, token.name, token.role)),
        // Neither valid nor new: it was registered once and then revoked.
        Err(error) if error.to_string().contains("api_tokens_token_hash_key") => anyhow::bail!(
            "this token was registered before and has been revoked; generate a new one"
        ),
        Err(error) => Err(error.into()),
    }
}

/// Say what happened — never the token.
fn report(outcome: &Registered) {
    match outcome {
        Registered::Created(id, name, role) => {
            println!("id:    {id}\nname:  {name}\nrole:  {role}\ntoken: (supplied; not shown)");
        }
        Registered::Already(id) => println!("already registered as {id}; nothing to do"),
    }
}

/// `neeko healthcheck`: GET /healthz on the local server; an error (exit 1) unless
/// it answers 200.
pub async fn healthcheck(bind: &str) -> anyhow::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let port = bind
        .rsplit_once(':')
        .and_then(|(_, port)| port.parse::<u16>().ok())
        .with_context(|| format!("BIND {bind:?} has no port"))?;
    let check = async {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await?;
        stream
            .write_all(b"GET /healthz HTTP/1.0\r\nHost: localhost\r\n\r\n")
            .await?;
        let mut answer = Vec::new();
        stream.read_to_end(&mut answer).await?;
        std::io::Result::Ok(answer)
    };
    let answer = tokio::time::timeout(std::time::Duration::from_secs(3), check)
        .await
        .context("no answer from /healthz within 3 s")?
        .with_context(|| format!("connecting to 127.0.0.1:{port}"))?;
    let status_line = String::from_utf8_lossy(&answer);
    let status_line = status_line.lines().next().unwrap_or_default();
    anyhow::ensure!(
        status_line.contains(" 200"),
        "/healthz answered {status_line:?}"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use neeko_core::SystemClock;
    use neeko_store::PgJobStore;
    use sqlx::PgPool;

    use super::*;

    fn store(pool: PgPool) -> PgJobStore {
        PgJobStore::new(pool, Arc::new(SystemClock))
    }

    #[sqlx::test(migrator = "neeko_store::MIGRATOR")]
    async fn a_supplied_token_is_registered_once_and_works(pool: PgPool) {
        let store = store(pool);
        let secret = generate_token();

        let first = register(&store, " api ", Role::Producer, &secret)
            .await
            .unwrap();
        let Registered::Created(id, name, role) = first else {
            panic!("expected a new token, got {first:?}");
        };
        assert_eq!((name.as_str(), role), ("api", Role::Producer));
        // it authenticates like any generated token
        assert_eq!(
            store.authenticate(&hash_token(&secret)).await.unwrap(),
            Some((id, Role::Producer))
        );

        // registering it again (a retried task, a later deploy) changes nothing
        let again = register(&store, "api", Role::Producer, &secret)
            .await
            .unwrap();
        assert_eq!(again, Registered::Already(id));
        assert_eq!(store.list_tokens().await.unwrap().len(), 1);

        // …but the same token cannot quietly become another role
        let error = register(&store, "api", Role::Admin, &secret)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("already registered"), "{error}");

        // a revoked token cannot be brought back by registering it again
        store.revoke_token(id).await.unwrap();
        let error = register(&store, "api", Role::Producer, &secret)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("revoked"), "{error}");
        assert_eq!(
            store.authenticate(&hash_token(&secret)).await.unwrap(),
            None
        );
    }

    #[sqlx::test(migrator = "neeko_store::MIGRATOR")]
    async fn only_real_tokens_can_be_supplied(pool: PgPool) {
        let store = store(pool);
        for weak in ["", "password", "neeko_short", "dev-admin"] {
            let error = register(&store, "api", Role::Admin, weak)
                .await
                .unwrap_err();
            assert!(
                error.to_string().contains("not a neeko token"),
                "{weak}: {error}"
            );
        }
        let error = register(&store, "  ", Role::Admin, &generate_token())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("--name"), "{error}");
        assert_eq!(store.list_tokens().await.unwrap(), []);
    }

    #[sqlx::test(migrator = "neeko_store::MIGRATOR")]
    async fn bootstrap_from_the_environment_is_idempotent(pool: PgPool) {
        let store = store(pool);
        let secret = generate_token();
        // SAFETY of the test, not of memory: each test uses a variable of its own.
        std::env::set_var("NEEKO_TEST_BOOTSTRAP_TOKEN", &secret);
        let bootstrap = || TokensCommand::Bootstrap {
            name: "ops".to_owned(),
            from_env: Some("NEEKO_TEST_BOOTSTRAP_TOKEN".to_owned()),
        };

        tokens(&store, bootstrap()).await.unwrap();
        tokens(&store, bootstrap()).await.unwrap(); // the same task, run twice
        let listed = store.list_tokens().await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(
            (listed[0].name.as_str(), listed[0].role),
            ("ops", Role::Admin)
        );

        // a different token is refused while an admin exists, as without --from-env
        std::env::set_var("NEEKO_TEST_BOOTSTRAP_TOKEN", generate_token());
        let error = tokens(&store, bootstrap()).await.unwrap_err();
        assert!(
            error.to_string().contains("an admin token already exists"),
            "{error}"
        );

        let missing = TokensCommand::Create {
            name: "api".to_owned(),
            role: Role::Producer,
            from_env: Some("NEEKO_TEST_NO_SUCH_VARIABLE".to_owned()),
        };
        let error = tokens(&store, missing).await.unwrap_err();
        assert!(error.to_string().contains("is not set"), "{error}");
    }
}
