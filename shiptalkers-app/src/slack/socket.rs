use std::collections::{HashMap, VecDeque};
use std::sync::OnceLock;
use std::sync::{Arc, Mutex};

use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde::Deserialize;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use crate::bot_image;
use crate::db::postgres_db::{self, SlackChannelRow, SlackUserRow};
use crate::settings::RuntimeSettings;
use crate::slack::admin;
use crate::slack::time_range::{self, TimeRange, now_unix};
use crate::sqlx;

#[derive(Debug, Deserialize)]
struct SocketMessage {
    #[serde(rename = "type")]
    msg_type: String,
    payload: Option<serde_json::Value>,
    envelope_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ChannelCreated {
    channel: ChannelInfo,
}

#[derive(Debug, Deserialize)]
struct ChannelInfo {
    id: String,
    name: String,
    #[serde(default)]
    created: u64,
}

#[derive(Debug, Deserialize)]
struct MessageEvent {
    channel: String,
    ts: String,
    user: Option<String>,
    text: Option<String>,
    thread_ts: Option<String>,
    channel_type: Option<String>,
    subtype: Option<String>,
    bot_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ConnectionsOpenResponse {
    ok: bool,
    url: Option<String>,
    error: Option<String>,
}

#[derive(Debug, Deserialize)]
struct PostMessageResponse {
    ok: bool,
    error: Option<String>,
}

#[derive(Deserialize)]
struct GetUploadUrlResponse {
    ok: bool,
    error: Option<String>,
    upload_url: Option<String>,
    file_id: Option<String>,
}

#[derive(Clone)]
pub struct SocketConfig {
    pub app_tokens: Vec<String>,
}

impl SocketConfig {
    pub fn new(app_tokens: Vec<String>) -> Self {
        Self { app_tokens }
    }
}

pub async fn start_socket_mode(
    config: SocketConfig,
    pool: sqlx::PgPool,
    settings: RuntimeSettings,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if config.app_tokens.is_empty() {
        return Err("No SLACK_APP_TOKENS set, Socket Mode disabled".into());
    }

    let main_channel = settings.get("SLACK_MAIN_CHANNEL");
    if main_channel.is_empty() {
        tracing::warn!("SLACK_MAIN_CHANNEL not set, stats bot disabled");
    } else {
        tracing::info!("Stats bot watching channel {}", main_channel);
    }

    let num_sockets = config.app_tokens.len();
    let mut sockets = Vec::with_capacity(num_sockets);
    for (socket_idx, app_token) in config.app_tokens.iter().enumerate() {
        let pool = pool.clone();
        let settings = settings.clone();
        sockets.push(run_socket(
            socket_idx,
            num_sockets,
            app_token.clone(),
            pool,
            settings,
        ));
    }

    let results = futures_util::future::join_all(sockets).await;
    let errors: Vec<String> = results
        .into_iter()
        .filter_map(|r| r.err())
        .map(|e| e.to_string())
        .collect();

    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("; ").into())
    }
}

async fn run_socket(
    socket_idx: usize,
    num_sockets: usize,
    app_token: String,
    pool: sqlx::PgPool,
    settings: RuntimeSettings,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // A timeout stops a stalled request from hanging silently forever.
    let client = Client::builder()
        .timeout(std::time::Duration::from_secs(60))
        .build()?;
    let mut failures = 0u32;

    // Keep one pooled connection warm for chat.postMessage.
    // This avoids a fresh TCP and TLS handshake on the next reply.
    if let Some(bot_token) = settings.get_list("SLACK_BOT_TOKENS").first().cloned() {
        let warm_client = client.clone();
        tokio::spawn(async move {
            loop {
                if let Ok(resp) = warm_client
                    .get("https://slack.com/api/auth.test")
                    .header("Authorization", format!("Bearer {bot_token}"))
                    .send()
                    .await
                {
                    let _ = resp.bytes().await;
                }
                tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            }
        });
    }

    // Track recently-processed (channel, ts) so an event Slack redelivers is only handled once.
    let seen: Arc<Mutex<VecDeque<(String, String, i64)>>> = Arc::new(Mutex::new(VecDeque::new()));

    loop {
        match serve_socket(
            &client,
            socket_idx,
            num_sockets,
            &app_token,
            &pool,
            &settings,
            &seen,
        )
        .await
        {
            Ok(()) => {
                tracing::warn!(
                    "Socket Mode connection ended (app {}/{}), reconnecting",
                    socket_idx + 1,
                    num_sockets
                );
                failures = 0;
            }
            Err(e) => {
                tracing::error!(
                    "Socket Mode error (app {}/{}): {}",
                    socket_idx + 1,
                    num_sockets,
                    e
                );
                failures += 1;
            }
        }

        let delay = (1u64 << failures.min(6)).min(60);
        tracing::info!(
            "Reconnecting Socket Mode in {}s (app {}/{})",
            delay,
            socket_idx + 1,
            num_sockets
        );
        tokio::time::sleep(std::time::Duration::from_secs(delay)).await;
    }
}

async fn serve_socket(
    client: &Client,
    socket_idx: usize,
    num_sockets: usize,
    app_token: &str,
    pool: &sqlx::PgPool,
    settings: &RuntimeSettings,
    seen: &Arc<Mutex<VecDeque<(String, String, i64)>>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let resp: ConnectionsOpenResponse = client
        .post("https://slack.com/api/apps.connections.open")
        .header("Authorization", format!("Bearer {}", app_token))
        .timeout(std::time::Duration::from_secs(30))
        .send()
        .await?
        .json()
        .await?;

    if !resp.ok {
        return Err(format!("Slack API error: {}", resp.error.unwrap_or_default()).into());
    }

    let ws_url = resp.url.ok_or("No WebSocket URL returned")?;
    tracing::info!(
        "Connecting to Socket Mode (app {}/{})...",
        socket_idx + 1,
        num_sockets
    );

    let (mut ws_stream, _) =
        tokio::time::timeout(std::time::Duration::from_secs(30), connect_async(&ws_url))
            .await
            .map_err(|_| "Timed out connecting to Socket Mode WebSocket".to_string())??;
    tracing::info!(
        "Connected to Slack Socket Mode (app {}/{})",
        socket_idx + 1,
        num_sockets
    );

    loop {
        let received =
            tokio::time::timeout(std::time::Duration::from_secs(60), ws_stream.next()).await;
        match received {
            Err(_) => {
                tracing::warn!(
                    "Socket Mode connection idle, reconnecting (app {}/{})",
                    socket_idx + 1,
                    num_sockets
                );
                break;
            }
            Ok(None) => break,
            Ok(Some(Err(e))) => {
                tracing::error!("WebSocket error: {}", e);
                break;
            }
            Ok(Some(Ok(Message::Text(text)))) => {
                if let Ok(socket_msg) = serde_json::from_str::<SocketMessage>(&text) {
                    match socket_msg.msg_type.as_str() {
                        "hello" => {
                            tracing::info!("Socket Mode handshake complete");
                        }
                        "events_api" => {
                            if let Some(envelope_id) = &socket_msg.envelope_id {
                                let ack = serde_json::json!({
                                    "envelope_id": envelope_id
                                });
                                let _ = ws_stream.send(Message::Text(ack.to_string().into())).await;
                            }

                            if let Some(payload) = &socket_msg.payload
                                && let Some(event) = payload.get("event")
                                && let Some(event_type) = event.get("type").and_then(|v| v.as_str())
                            {
                                match event_type {
                                    "channel_created" => {
                                        handle_channel_created(client, event, pool).await;
                                    }
                                    "team_join" => {
                                        handle_team_join(client, event, pool).await;
                                    }
                                    "message" => {
                                        // Handle replies off the read loop so a slow render or upload does not delay reading and acking later events.
                                        let client = client.clone();
                                        let pool = pool.clone();
                                        let settings = settings.clone();
                                        let seen = Arc::clone(seen);
                                        let event = event.clone();
                                        tokio::spawn(async move {
                                            handle_message(
                                                &client,
                                                socket_idx,
                                                num_sockets,
                                                &pool,
                                                &settings,
                                                &event,
                                                &seen,
                                            )
                                            .await;
                                        });
                                    }
                                    _ => {}
                                }
                            }
                        }
                        "disconnect" => {
                            tracing::warn!("Socket Mode disconnected");
                            break;
                        }
                        _ => {}
                    }
                }
            }
            Ok(Some(Ok(Message::Ping(_)))) => {
                let _ = ws_stream.send(Message::Pong(vec![].into())).await;
            }
            Ok(Some(Ok(_))) => {}
        }
    }

    Ok(())
}

const SEEN_TTL_SECS: i64 = 600;
const SEEN_MAX: usize = 512;
const CONSENT_NOTICE: &str = "You have been opted in by sending a message.\nIt can take up to an hour for your stats to be populated, check back soon. Once you opt out, you will be unable to opt in ever again.";
const CONSENT_LOCKED: &str =
    "You previously opted out of Ship Talkers, so you cannot opt in again.";
const POPULATION_WAIT: &str =
    "It can take up to an hour since you opted in for your stats to be populated, please wait.";
const RANGE_WAIT: &str = "The bot has not caught up to your coding and slack messages in that time range yet, please try again later";
const HACKATIME_LINK_PROMPT: &str = "No Hackatime coding time found for this range. If you haven't linked your Hackatime account yet, you may need to do that here:";
const OPT_OUT_CONFIRMATION: &str = "Are you sure you want to opt out? This permanently deletes your Ship Talkers data, and there is no going back: you will never be able to opt in again. Respond \"yes\" to confirm.";
const OPT_OUT_SUCCESS: &str = "Opted out successfully";
const OUTPUT_LINK: &str =
    "<https://hackclub.enterprise.slack.com/archives/C07TCQ45NTS/p1790691255153049|output?>";
const YSWS_LINK: &str =
    "<https://hackclub.enterprise.slack.com/archives/C0CNDCYMPAL|Super Cool Rust YSWS>";
const PENDING_OPT_OUT_TTL_SECS: i64 = 600;

static PENDING_OPT_OUTS: OnceLock<Mutex<HashMap<(String, String), (String, i64)>>> =
    OnceLock::new();

/// Marks a (channel, ts) as handled and returns whether it was new.
fn mark_seen(seen: &Mutex<VecDeque<(String, String, i64)>>, channel: &str, ts: &str) -> bool {
    let now = now_unix();
    let mut guard = seen.lock().unwrap_or_else(|p| p.into_inner());
    guard.retain(|(_, _, at)| now.saturating_sub(*at) < SEEN_TTL_SECS);
    if guard.iter().any(|(c, t, _)| c == channel && t == ts) {
        return false;
    }
    guard.push_back((channel.to_string(), ts.to_string(), now));
    if guard.len() > SEEN_MAX {
        guard.pop_front();
    }
    true
}

fn set_pending_opt_out(channel: &str, thread_ts: &str, user: &str) {
    let pending = PENDING_OPT_OUTS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = pending.lock().unwrap_or_else(|p| p.into_inner());
    let now = now_unix();
    guard.retain(|_, (_, created)| now.saturating_sub(*created) < PENDING_OPT_OUT_TTL_SECS);
    guard.insert(
        (channel.to_string(), thread_ts.to_string()),
        (user.to_string(), now),
    );
}

fn pending_opt_out_owner(channel: &str, thread_ts: &str) -> Option<String> {
    let pending = PENDING_OPT_OUTS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = pending.lock().unwrap_or_else(|p| p.into_inner());
    let now = now_unix();
    guard.retain(|_, (_, created)| now.saturating_sub(*created) < PENDING_OPT_OUT_TTL_SECS);
    guard
        .get(&(channel.to_string(), thread_ts.to_string()))
        .map(|(user, _)| user.clone())
}

fn take_pending_opt_out(channel: &str, thread_ts: &str, user: &str) -> bool {
    let pending = PENDING_OPT_OUTS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = pending.lock().unwrap_or_else(|p| p.into_inner());
    let key = (channel.to_string(), thread_ts.to_string());
    if guard.get(&key).is_some_and(|(owner, _)| owner == user) {
        guard.remove(&key);
        true
    } else {
        false
    }
}

fn shard_for_ts(ts: &str, num_sockets: usize) -> usize {
    if num_sockets <= 1 {
        return 0;
    }
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in ts.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash % num_sockets as u64) as usize
}

async fn handle_channel_created(_client: &Client, event: &serde_json::Value, pool: &sqlx::PgPool) {
    let Ok(created) = serde_json::from_value::<ChannelCreated>(event.clone()) else {
        return;
    };

    tracing::info!(
        "New channel created: #{} ({})",
        created.channel.name,
        created.channel.id
    );

    let row = SlackChannelRow {
        channel_id: created.channel.id,
        name: created.channel.name,
        is_private: 0,
        is_archived: 0,
        num_members: 0,
        created_at: created.channel.created,
    };

    if let Err(e) =
        postgres_db::insert_new_channels(pool, &[row], &mut std::collections::HashSet::new()).await
    {
        tracing::error!("Failed to insert new channel: {}", e);
    }
}

#[derive(Debug, Deserialize)]
struct TeamJoin {
    user: JoinUser,
}

#[derive(Debug, Deserialize)]
struct JoinUser {
    id: String,
    #[serde(default)]
    name: String,
    profile: JoinProfile,
    updated: Option<f64>,
    is_bot: Option<bool>,
    is_deleted: Option<bool>,
    #[serde(default)]
    tz: String,
    #[serde(default)]
    tz_label: String,
    #[serde(default)]
    locale: String,
    #[serde(default)]
    is_admin: bool,
    #[serde(default)]
    is_owner: bool,
    #[serde(default)]
    is_restricted: bool,
    #[serde(default)]
    is_app_user: bool,
}

#[derive(Debug, Deserialize)]
struct JoinProfile {
    #[serde(default)]
    display_name: String,
    #[serde(default)]
    real_name: String,
    #[serde(default)]
    email: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    status_text: String,
    #[serde(default)]
    status_emoji: String,
    #[serde(default)]
    image_192: String,
}

async fn handle_team_join(_client: &Client, event: &serde_json::Value, pool: &sqlx::PgPool) {
    let Ok(join) = serde_json::from_value::<TeamJoin>(event.clone()) else {
        return;
    };

    let display_name = join.user.profile.display_name.clone();
    let real_name = join.user.profile.real_name.clone();
    let username = join.user.name.clone();
    let merged_name = if display_name.is_empty() {
        if real_name.is_empty() {
            if username.is_empty() {
                join.user.id.clone()
            } else {
                username.clone()
            }
        } else {
            real_name.clone()
        }
    } else {
        display_name.clone()
    };

    tracing::info!("New user joined: @{} ({})", merged_name, join.user.id);

    let row = SlackUserRow {
        user_id: join.user.id,
        merged_name,
        display_name,
        real_name,
        username,
        email: join.user.profile.email,
        title: join.user.profile.title,
        status_text: join.user.profile.status_text,
        status_emoji: join.user.profile.status_emoji,
        tz: join.user.tz,
        tz_label: join.user.tz_label,
        locale: join.user.locale,
        pfp: join.user.profile.image_192,
        updated: join.user.updated.unwrap_or(0.0) as u64,
        is_bot: u8::from(join.user.is_bot.unwrap_or(false)),
        is_deleted: u8::from(join.user.is_deleted.unwrap_or(false)),
        is_admin: u8::from(join.user.is_admin),
        is_owner: u8::from(join.user.is_owner),
        is_restricted: u8::from(join.user.is_restricted),
        is_app_user: u8::from(join.user.is_app_user),
    };

    if let Err(e) = postgres_db::upsert_users(pool, &[row]).await {
        tracing::error!("Failed to insert new user: {}", e);
    }
}

async fn handle_message(
    client: &Client,
    socket_idx: usize,
    num_sockets: usize,
    pool: &sqlx::PgPool,
    settings: &RuntimeSettings,
    event: &serde_json::Value,
    seen: &Mutex<VecDeque<(String, String, i64)>>,
) {
    let main_channel = settings.get("SLACK_MAIN_CHANNEL");
    if main_channel.is_empty() {
        return;
    };

    let Ok(msg) = serde_json::from_value::<MessageEvent>(event.clone()) else {
        return;
    };

    // Skip events we already answered: Socket Mode can redeliver the same message (e.g. on reconnect), and every delivery would post a reply.
    if !mark_seen(seen, &msg.channel, &msg.ts) {
        return;
    }

    if msg.channel != main_channel {
        return;
    }
    if shard_for_ts(&msg.ts, num_sockets) != socket_idx {
        return;
    }
    if msg.channel_type.as_deref() != Some("channel") {
        return;
    }
    if msg.subtype.is_some() || msg.bot_id.is_some() {
        return;
    }
    if msg.user.is_none() || msg.text.is_none() {
        return;
    }

    // Easter egg: reply before admin, opt-out, and consent work.
    if msg
        .text
        .as_deref()
        .is_some_and(|text| text.trim().eq_ignore_ascii_case("output"))
    {
        if let Some(bot_token) = settings.get_list("SLACK_BOT_TOKENS").first().cloned()
            && let Err(e) =
                post_message(client, &bot_token, &msg.channel, &msg.ts, OUTPUT_LINK).await
        {
            tracing::error!("Stats bot: failed to post output link: {}", e);
        }
        return;
    }

    if let Some(thread_ts) = &msg.thread_ts
        && thread_ts != &msg.ts
        && !pending_opt_out_owner(&msg.channel, thread_ts)
            .is_some_and(|owner| msg.user.as_deref() == Some(owner.as_str()))
    {
        return;
    }

    let sender = msg.user.unwrap_or_default();
    let text = msg.text.unwrap_or_default();

    if admin::handle_message(
        client,
        pool,
        settings,
        &msg.channel,
        &msg.ts,
        &sender,
        &text,
    )
    .await
    {
        return;
    }

    if text.trim().eq_ignore_ascii_case("opt out") {
        set_pending_opt_out(&msg.channel, &msg.ts, &sender);
        if let Some(bot_token) = settings.get_list("SLACK_BOT_TOKENS").first().cloned()
            && let Err(e) = post_message(
                client,
                &bot_token,
                &msg.channel,
                &msg.ts,
                OPT_OUT_CONFIRMATION,
            )
            .await
        {
            tracing::error!("Stats bot: failed to post opt-out confirmation: {}", e);
        }
        return;
    }

    if msg.thread_ts.as_deref().is_some_and(|thread_ts| {
        text.trim().eq_ignore_ascii_case("yes")
            && take_pending_opt_out(&msg.channel, thread_ts, &sender)
    }) {
        match postgres_db::opt_out_slack_user(pool, &sender).await {
            Ok(true) => {
                tracing::info!("Slack user {} opted out", sender);
                if let Err(e) = postgres_db::record_admin_audit_log(
                    pool,
                    "user",
                    &sender,
                    "disable_consent",
                    &sender,
                    true,
                )
                .await
                {
                    tracing::warn!("Failed to record opt-out audit log for {}: {}", sender, e);
                }
                if let Some(bot_token) = settings.get_list("SLACK_BOT_TOKENS").first().cloned()
                    && let Some(thread_ts) = &msg.thread_ts
                    && let Err(e) =
                        post_message(client, &bot_token, &msg.channel, thread_ts, OPT_OUT_SUCCESS)
                            .await
                {
                    tracing::error!("Stats bot: failed to post opt-out success: {}", e);
                }
            }
            Ok(false) => tracing::debug!("Slack user {} was already opted out", sender),
            Err(e) => tracing::error!("Failed to opt out Slack user {}: {}", sender, e),
        }
        return;
    }

    let range = match time_range::parse_time_range_at(&text, now_unix()) {
        Some(range) => range,
        None if is_bare_mention(&text) => TimeRange::AllTime,
        None => return,
    };
    let (consent, populated) = tokio::join!(
        postgres_db::opt_in_slack_user(pool, &sender, "slack_message"),
        user_has_scores(pool, &sender),
    );
    let first_consent = match consent {
        Ok(first) => first,
        Err(e) => {
            tracing::error!("Failed to record consent for Slack user {}: {}", sender, e);
            if e.contains("opted out permanently")
                && let Some(bot_token) = settings.get_list("SLACK_BOT_TOKENS").first().cloned()
                && let Err(post_error) =
                    post_message(client, &bot_token, &msg.channel, &msg.ts, CONSENT_LOCKED).await
            {
                tracing::error!(
                    "Stats bot: failed to explain locked consent: {}",
                    post_error
                );
            }
            return;
        }
    };
    let Some(bot_token) = settings.get_list("SLACK_BOT_TOKENS").first().cloned() else {
        tracing::warn!("Stats bot: no bot tokens configured, skipping reply");
        return;
    };
    if first_consent {
        if let Err(e) =
            post_message(client, &bot_token, &msg.channel, &msg.ts, CONSENT_NOTICE).await
        {
            tracing::error!("Stats bot: failed to post consent notice: {}", e);
        }
        return;
    }
    if !populated {
        if let Err(e) =
            post_message(client, &bot_token, &msg.channel, &msg.ts, POPULATION_WAIT).await
        {
            tracing::error!("Stats bot: failed to post population wait message: {}", e);
        }
        return;
    }
    let user = extract_mentioned_user(&text).unwrap_or_else(|| sender.clone());
    tracing::info!(
        "Stats bot: stats request for {} (from {}) in {} ({:?})",
        user,
        sender,
        msg.channel,
        text
    );

    let ((slack_seconds, coding_seconds), (user_name, user_deactivated)) = tokio::join!(
        query_stats(pool, &user, &range, &text),
        user_display_name(pool, &user),
    );
    if slack_seconds == 0 && coding_seconds == 0 {
        if let Err(e) = post_message(client, &bot_token, &msg.channel, &msg.ts, RANGE_WAIT).await {
            tracing::error!("Stats bot: failed to post range wait message: {}", e);
        }
        return;
    }

    let (percent, more, other) = if slack_seconds >= coding_seconds {
        let percent = if coding_seconds > 0 {
            ((slack_seconds as f64 / coding_seconds as f64 - 1.0) * 100.0).round() as u64
        } else {
            100
        };
        (percent, "Slack", "Coding")
    } else {
        let percent = if slack_seconds > 0 {
            ((coding_seconds as f64 / slack_seconds as f64 - 1.0) * 100.0).round() as u64
        } else {
            100
        };
        (percent, "Coding", "Slack")
    };

    let slack_time = fmt_span(slack_seconds);
    let coding_time = fmt_span(coding_seconds);
    tracing::info!(
        user,
        range = range.label().as_str(),
        message = text.as_str(),
        "Stats bot: {} spent {} on Slack vs {} on Coding ({}% more {})",
        user,
        slack_time,
        coding_time,
        percent,
        more
    );

    let image = bot_image::StatsImage {
        user: &user_name,
        percent,
        more,
        other,
        slack_time: &slack_time,
        coding_time: &coding_time,
        deactivated: user_deactivated,
    };
    let png = match bot_image::render_stats_image(&image) {
        Ok(png) => png,
        Err(e) => {
            tracing::error!("Stats bot: failed to render stats image: {}", e);
            return;
        }
    };

    let base_url = settings.get("BASE_URL");
    let user_page_url = format!(
        "{}/stats/{}",
        base_url.trim_end_matches('/'),
        crate::base36::encode(user.as_bytes())
    );
    if let Err(e) = upload_image(
        client,
        &bot_token,
        &msg.channel,
        &msg.ts,
        png,
        &user_page_url,
    )
    .await
    {
        tracing::error!("Stats bot: failed to upload stats image: {}", e);
    }

    if coding_seconds == 0 {
        let link_url = format!("{}/link", base_url.trim_end_matches('/'));
        let notice = format!("{HACKATIME_LINK_PROMPT} <{link_url}|Link Hackatime>");
        if let Err(e) = post_message(client, &bot_token, &msg.channel, &msg.ts, &notice).await {
            tracing::error!("Stats bot: failed to post Hackatime link prompt: {}", e);
        }
    }

    if let Err(e) = post_message(client, &bot_token, &msg.channel, &msg.ts, YSWS_LINK).await {
        tracing::error!("Stats bot: failed to post YSWS link: {}", e);
    }
}

async fn query_stats(
    pool: &sqlx::PgPool,
    user: &str,
    range: &TimeRange,
    message: &str,
) -> (u64, u64) {
    tokio::join!(
        query_slack_seconds(pool, user, range),
        query_coding_seconds(pool, user, range, message),
    )
}

async fn query_slack_seconds(pool: &sqlx::PgPool, user: &str, range: &TimeRange) -> u64 {
    // All-time answers come from user_scores
    if matches!(range, TimeRange::AllTime) {
        return sqlx::query_scalar::<_, i64>("SELECT total_time FROM user_scores WHERE user_id = $1")
            .bind(user)
            .fetch_optional(pool)
            .await
            .unwrap_or(None)
            .unwrap_or(0)
            .max(0) as u64;
    }

    let boundary = crate::sessionize::SESSION_GAP_BOUNDARY_SECS;
    let rate = crate::sessionize::MESSAGE_TYPING_CHARS_PER_SEC;
    let overhead = crate::sessionize::MESSAGE_READ_OVERHEAD_SECS;
    let max_secs = crate::sessionize::SESSION_MAX_SECS;
    let mut session_sql = String::from(
        "WITH
         msg AS (
             SELECT message_ts / 1000000 AS ts,
                    sum(char_count) AS chars,
                    count(*) AS msgs
             FROM slack_messages m
             JOIN slack_identities i ON i.internal_id = m.identity_id
             WHERE i.ship_talkers_id = $1",
    );
    if range.start_ts().is_some() {
        session_sql.push_str(" AND message_ts / 1000000 >= $2");
    }
    if range.end_ts().is_some() {
        session_sql.push_str(&format!(
            " AND message_ts / 1000000 < ${}",
            if range.start_ts().is_some() { 3 } else { 2 }
        ));
    }
    session_sql.push_str(&format!(
        " GROUP BY ts
         ),
         flagged AS (
             SELECT ts, chars, msgs,
                    CASE WHEN ts - lag(ts) OVER (ORDER BY ts) > {boundary} THEN 1 ELSE 0 END AS boundary
             FROM msg
         ),
         sess AS (
             SELECT ts, chars, msgs,
                    sum(boundary) OVER (ORDER BY ts) AS sid
             FROM flagged
         ),
         sessions AS (
             SELECT min(ts) AS start_ts, max(ts) AS end_ts,
                    (array_agg(chars ORDER BY ts))[1] AS first_chars,
                    (array_agg(msgs ORDER BY ts))[1] AS first_msgs
             FROM sess
             GROUP BY sid
         )
         SELECT sum(least(end_ts - start_ts + (first_chars + {rate} - 1) / {rate} + first_msgs * {overhead}, {max_secs}))::bigint AS total_time
         FROM sessions"
    ));

    let mut session_query =
        sqlx::query_scalar::<_, Option<i64>>(sqlx::AssertSqlSafe(session_sql.as_str()));
    session_query = session_query.bind(crate::base36::encode(user.as_bytes()));
    if let Some(start_ts) = range.start_ts() {
        session_query = session_query.bind(start_ts);
    }
    if let Some(end_ts) = range.end_ts() {
        session_query = session_query.bind(end_ts);
    }

    let result = session_query.fetch_one(pool).await;
    match result {
        Ok(Some(secs)) => secs.max(0) as u64,
        Ok(None) => {
            tracing::warn!(
                user,
                range = range.label().as_str(),
                "query_slack_seconds returned NULL"
            );
            0
        }
        Err(e) => {
            tracing::error!(
                user,
                range = range.label().as_str(),
                "query_slack_seconds failed: {}",
                e
            );
            0
        }
    }
}

/// Sums a user's coding seconds in range, falling back to all-time `total_minutes` when they have no spans.
async fn query_coding_seconds(
    pool: &sqlx::PgPool,
    user: &str,
    range: &TimeRange,
    message: &str,
) -> u64 {
    let (sql, binds) = build_coding_query(range);
    let start_date = range.start_date().unwrap_or_default();
    let end_date = range.end_date().unwrap_or_default();
    let mut query = sqlx::query_as::<_, (i64, Option<i64>)>(sqlx::AssertSqlSafe(sql.as_str()));
    for b in &binds {
        query = query.bind(*b);
    }
    query = query.bind(user);
    match query.fetch_one(pool).await {
        Ok((0, _)) => {
            tracing::info!(
                user,
                range = range.label().as_str(),
                message,
                "query_coding_seconds: no hackatime_spans rows, falling back to total_minutes"
            );
            query_total_minutes(pool, user).await * 60
        }
        Ok((_, secs)) => {
            let secs = secs.unwrap_or(0).max(0) as u64;
            tracing::info!(
                user,
                range = range.label().as_str(),
                message,
                start_date,
                end_date,
                secs,
                "query_coding_seconds: result"
            );
            secs
        }
        Err(e) => {
            tracing::info!(
                user,
                range = range.label().as_str(),
                message,
                start_date,
                end_date,
                error = %e,
                sql = sql.as_str(),
                ?binds,
                "query_coding_seconds: fetch failed, returning 0"
            );
            0
        }
    }
}

/// Builds the coding-overlap query, whose final placeholder is bound to the `slack_id`.
pub fn build_coding_query(range: &TimeRange) -> (String, Vec<i64>) {
    let span_start = "start_ts";
    let span_end = "(start_ts + duration)";
    let (expr, binds) = match (range.start_ts(), range.end_ts()) {
        (Some(start), Some(end)) => (
            format!(
                "sum(CASE WHEN {span_end} > $1 AND {span_start} < $2 \
                 THEN least({span_end}, $2) - greatest({span_start}, $1) ELSE 0 END)"
            ),
            vec![start, end],
        ),
        (Some(start), None) => (
            format!(
                "sum(CASE WHEN {span_end} > $1 THEN {span_end} - greatest({span_start}, $1) ELSE 0 END)"
            ),
            vec![start],
        ),
        (None, _) => (String::from("sum(duration)"), Vec::new()),
    };
    let next = binds.len() + 1;
    let sql = format!(
        "SELECT count(*)::bigint AS spans, {expr}::bigint AS seconds \
         FROM hackatime_spans WHERE slack_id = ${next}"
    );
    (sql, binds)
}

async fn query_total_minutes(pool: &sqlx::PgPool, user: &str) -> u64 {
    sqlx::query_scalar::<_, i64>(
        "SELECT total_minutes FROM hackatime_connections WHERE slack_id = $1",
    )
    .bind(user)
    .fetch_one(pool)
    .await
    .unwrap_or(0)
    .max(0) as u64
}

async fn user_has_scores(pool: &sqlx::PgPool, user: &str) -> bool {
    sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM user_scores WHERE user_id = $1)")
        .bind(user)
        .fetch_one(pool)
        .await
        .unwrap_or(false)
}

async fn user_display_name(pool: &sqlx::PgPool, user: &str) -> (String, bool) {
    let row: Option<(String, i16)> =
        sqlx::query_as("SELECT merged_name, is_deleted FROM users WHERE user_id = $1")
            .bind(user)
            .fetch_optional(pool)
            .await
            .unwrap_or(None);
    match row {
        Some((merged_name, is_deleted)) if !merged_name.is_empty() => {
            (merged_name, is_deleted == 1)
        }
        Some((_, 1)) => (user.to_string(), true),
        _ => (user.to_string(), false),
    }
}

/// Upload URLs are single use, so a retry restarts the whole sequence.
const UPLOAD_ATTEMPTS: u32 = 3;

async fn upload_image(
    client: &Client,
    bot_token: &str,
    channel: &str,
    thread_ts: &str,
    png: Vec<u8>,
    user_page_url: &str,
) -> Result<(), String> {
    let mut last_error = String::new();
    for attempt in 1..=UPLOAD_ATTEMPTS {
        match upload_image_once(client, bot_token, channel, thread_ts, &png, user_page_url).await {
            Ok(()) => return Ok(()),
            Err(e) => {
                tracing::warn!(
                    "Stats image upload attempt {attempt}/{UPLOAD_ATTEMPTS} failed: {e}"
                );
                last_error = e;
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            }
        }
    }
    Err(last_error)
}

async fn upload_image_once(
    client: &Client,
    bot_token: &str,
    channel: &str,
    thread_ts: &str,
    png: &[u8],
    user_page_url: &str,
) -> Result<(), String> {
    let response = client
        .post("https://slack.com/api/files.getUploadURLExternal")
        .header("Authorization", format!("Bearer {}", bot_token))
        .form(&[
            ("filename", "stats.png"),
            ("length", &png.len().to_string()),
        ])
        .send()
        .await
        .map_err(|e| e.to_string())?;
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    let parsed: GetUploadUrlResponse = serde_json::from_str(&body).map_err(|e| {
        format!("files.getUploadURLExternal returned bad JSON ({status}, {body:?}): {e}")
    })?;
    if !parsed.ok {
        return Err(format!(
            "Slack API error: {} ({})",
            parsed.error.unwrap_or_default(),
            status
        ));
    }
    let upload_url = parsed.upload_url.unwrap_or_default();
    let file_id = parsed.file_id.unwrap_or_default();

    let response = client
        .post(&upload_url)
        .header("Content-Type", "application/octet-stream")
        .body(png.to_vec())
        .send()
        .await
        .map_err(|e| format!("failed to upload file to upload URL: {e}"))?;
    // A followed redirect would drop the body and still return 200.
    if response.url().as_str() != upload_url {
        return Err(format!("file upload was redirected to {}", response.url()));
    }
    if !response.status().is_success() {
        return Err(format!(
            "file upload to upload URL failed ({})",
            response.status()
        ));
    }

    let files = serde_json::json!([{ "id": file_id }]).to_string();
    let initial_comment = format!("Stats page: <{user_page_url}|View user stats>");
    let response = client
        .post("https://slack.com/api/files.completeUploadExternal")
        .header("Authorization", format!("Bearer {}", bot_token))
        .form(&[
            ("files", files.as_str()),
            ("channel_id", channel),
            ("thread_ts", thread_ts),
            ("initial_comment", initial_comment.as_str()),
        ])
        .send()
        .await
        .map_err(|e| e.to_string())?;
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    let parsed: PostMessageResponse = serde_json::from_str(&body).map_err(|e| {
        format!("files.completeUploadExternal returned bad JSON ({status}, {body:?}): {e}")
    })?;
    if !parsed.ok {
        return Err(format!(
            "Slack API error: {} ({})",
            parsed.error.unwrap_or_default(),
            status
        ));
    }

    Ok(())
}

async fn post_message(
    client: &Client,
    bot_token: &str,
    channel: &str,
    thread_ts: &str,
    text: &str,
) -> Result<(), String> {
    let response = client
        .post("https://slack.com/api/chat.postMessage")
        .header("Authorization", format!("Bearer {bot_token}"))
        .form(&[
            ("channel", channel),
            ("thread_ts", thread_ts),
            ("text", text),
        ])
        .send()
        .await
        .map_err(|e| e.to_string())?;
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    let parsed: PostMessageResponse = serde_json::from_str(&body)
        .map_err(|e| format!("chat.postMessage returned bad JSON ({status}, {body:?}): {e}"))?;
    if !parsed.ok {
        return Err(format!(
            "Slack API error: {} ({})",
            parsed.error.unwrap_or_default(),
            status
        ));
    }
    Ok(())
}

/// Extracts the first user ID from Slack mention syntax (`<@U123456>` or `<@U123456|display_name>`) in the message text.
fn extract_mentioned_user(text: &str) -> Option<String> {
    let start = text.find("<@")?;
    let after_at = start + 2;
    let id_end = text[after_at..].find('>')? + after_at;
    let id = &text[after_at..id_end];
    let id = id.split('|').next()?;
    if id.is_empty() {
        return None;
    }
    Some(id.to_string())
}

fn is_bare_mention(text: &str) -> bool {
    let text = text.trim();
    let Some(start) = text.find("<@") else {
        return false;
    };
    let Some(end) = text[start..].find('>') else {
        return false;
    };
    start == 0 && end + 1 == text.len()
}

fn fmt_span(secs: u64) -> String {
    let hours = secs / 3600;
    let mins = (secs % 3600) / 60;
    if hours > 0 {
        format!("{}h {}m", hours, mins)
    } else if mins > 0 {
        format!("{}m", mins)
    } else {
        format!("{}s", secs)
    }
}
