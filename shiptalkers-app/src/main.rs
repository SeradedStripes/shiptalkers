use ship_talkers::{db, scraper, settings, slack, website};

use dotenvy::dotenv;
use std::time::Duration;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    dotenv().ok();
    ship_talkers::init_tls();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .without_time()
        .init();

    let settings = settings::RuntimeSettings::load();

    if settings.get("SESSION_SECRET").is_empty() {
        tracing::warn!(
            "SESSION_SECRET not set; session cookies are signed with an empty key. \
             Set a stable long random value so sessions survive restarts"
        );
    }

    let database_url = settings.get("DATABASE_URL");
    let pool = if database_url.is_empty() {
        tracing::warn!(
            "DATABASE_URL not set, starting without a database; stats pages, sign-in, and scraping need one"
        );
        None
    } else {
        tracing::info!("Connecting to Postgres...");
        let pool = db::postgres_db::connect(&database_url).await?;
        db::postgres_db::migrate(&pool).await?;
        let main_channel = settings.get("SLACK_MAIN_CHANNEL");
        if !main_channel.is_empty() {
            match db::postgres_db::backfill_main_channel_consents(&pool, &main_channel).await {
                Ok(count) if count > 0 => {
                    tracing::info!("Auto-opted in {} main-channel users", count)
                }
                Ok(_) => {}
                Err(e) => tracing::warn!("Failed to backfill main-channel consent: {}", e),
            }
        }
        Some(pool)
    };
    let auth_db = pool
        .as_ref()
        .map(|p| std::sync::Arc::new(db::postgres_db::AuthDb::new(p.clone())));

    if let Some(pool) = &pool {
        spawn_stats_refresh(pool.clone());
        spawn_hackatime_sync(pool.clone());
        spawn_scraper(pool.clone(), settings.clone());
    }

    let has_app_tokens = !settings.get_list("SLACK_APP_TOKENS").is_empty();
    if has_app_tokens {
        if let Some(pool) = &pool {
            let socket_config = slack::SocketConfig::new(settings.get_list("SLACK_APP_TOKENS"));
            let pool_for_socket = pool.clone();
            let settings_for_socket = settings.clone();
            tokio::spawn(async move {
                if let Err(e) =
                    slack::start_socket_mode(socket_config, pool_for_socket, settings_for_socket)
                        .await
                {
                    tracing::error!("Socket Mode error: {}", e);
                }
            });
        } else {
            tracing::warn!("SLACK_APP_TOKENS set but no DATABASE_URL, Socket Mode disabled");
        }
    } else {
        tracing::warn!("SLACK_APP_TOKENS not set, Socket Mode disabled");
    }

    let addr = format!("{}:{}", settings.get("HOST"), settings.get("PORT"));

    tracing::info!("Starting web server on {}", addr);
    let listener = TcpListener::bind(&addr).await?;
    axum::serve(listener, website::router(pool, settings, auth_db))
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    Ok(())
}

fn spawn_stats_refresh(pool: ship_talkers::sqlx::PgPool) {
    tokio::spawn(async move {
        loop {
            if let Err(e) = db::refresh::refresh_page_stats(&pool).await {
                tracing::warn!("Failed to refresh page stats: {}", e);
            }
            tokio::time::sleep(Duration::from_secs(5 * 60)).await;
        }
    });
}

fn spawn_hackatime_sync(pool: ship_talkers::sqlx::PgPool) {
    let http = reqwest::Client::new();
    tokio::spawn(async move {
        loop {
            db::hackatime::resync_all(&pool, &http).await;
            tokio::time::sleep(Duration::from_secs(1800)).await;
        }
    });
}

fn spawn_scraper(pool: ship_talkers::sqlx::PgPool, settings: settings::RuntimeSettings) {
    let has_bot_tokens = !settings.get_list("SLACK_BOT_TOKENS").is_empty();
    let has_scrape_tokens = has_bot_tokens || !settings.get_list("SLACK_USER_TOKENS").is_empty();
    if !has_scrape_tokens {
        tracing::warn!(
            "No Slack tokens set (SLACK_BOT_TOKENS or SLACK_USER_TOKENS), \
             skipping Slack scraping"
        );
        return;
    }

    let pool_for_scraper = pool.clone();
    let settings_for_scraper = settings.clone();
    tokio::spawn(async move {
        if let Err(e) = scraper::run_scraper(pool_for_scraper, settings_for_scraper).await {
            tracing::error!("Scraper error: {}", e);
        }
    });

    let pool_for_incremental = pool.clone();
    let settings_for_incremental = settings.clone();
    tokio::spawn(async move {
        loop {
            scraper::scrape_incremental_messages(&settings_for_incremental, &pool_for_incremental)
                .await;
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
    });

    if has_bot_tokens {
        tokio::spawn(async move {
            loop {
                let slack_pool = slack::SlackClientPool::new(
                    settings.get_list("SLACK_BOT_TOKENS"),
                    Duration::from_millis(settings.get_u64("SLACK_USER_SYNC_DELAY_MS")),
                    settings.get_u64("SLACK_MAX_INFLIGHT") as usize,
                );
                let ok = scraper::sync_users(&slack_pool, &pool).await;
                let wait = if ok { 60 * 60 } else { 300 };
                tokio::time::sleep(Duration::from_secs(wait)).await;
            }
        });
    } else {
        tracing::warn!("SLACK_BOT_TOKENS not set, Slack user sync disabled");
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    tracing::info!("Received shutdown signal, stopping");
}
