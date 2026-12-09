use serde::Deserialize;
use sqlx::PgPool;
use std::collections::HashMap;

use crate::db::postgres_db::{INSERT_CHUNK, placeholders};

const HACKATIME_ME_URL: &str = "https://hackatime.hackclub.com/api/v1/authenticated/me";
const HACKATIME_USER_STATS_URL: &str = "https://hackatime.hackclub.com/api/v1/users";
pub const MAX_DAILY_SPANS_REQUESTS: i64 = 50_000;

#[derive(Deserialize)]
struct HackatimeMeResponse {
    slack_id: Option<String>,
}

#[derive(Deserialize)]
struct SpansResponse {
    spans: Vec<CodingSpan>,
}

#[derive(Deserialize)]
pub struct CodingSpan {
    pub start_time: f64,
    pub end_time: f64,
    pub duration: f64,
}

/// First tuple element is the HTTP status when the failure was an HTTP error, None for transport or parse failures.
pub async fn fetch_hackatime_me(
    client: &reqwest::Client,
    access_token: &str,
) -> Result<Option<String>, (Option<u16>, String)> {
    let response = client
        .get(HACKATIME_ME_URL)
        .bearer_auth(access_token)
        .send()
        .await
        .map_err(|e| (None, e.to_string()))?;
    let status = response.status();
    let body = response
        .text()
        .await
        .unwrap_or_else(|e| format!("(no body: {e})"));
    if !status.is_success() {
        return Err((Some(status.as_u16()), body));
    }
    let me: HackatimeMeResponse = serde_json::from_str(&body).map_err(|e| {
        (
            None,
            format!("me endpoint returned bad JSON ({body:?}): {e}"),
        )
    })?;
    Ok(me.slack_id)
}

/// Fetches coding spans for a Slack user from hackatime over the
/// `[start_date, end_date)` window. The endpoint is keyed by Slack UID;
/// One request covers the whole window, so a full-history backfill is a single
/// call. A 403 means public stats are disabled (only reachable on the
/// unauthenticated path) and a 404 means no hackatime account exists for this Slack UID
pub async fn fetch_coding_spans(
    client: &reqwest::Client,
    slack_uid: &str,
    token: Option<&str>,
    start_date: &str,
    end_date: &str,
) -> Result<Vec<CodingSpan>, (Option<u16>, String)> {
    let mut request = client
        .get(format!(
            "{HACKATIME_USER_STATS_URL}/{slack_uid}/heartbeats/spans"
        ))
        .query(&[("start_date", start_date), ("end_date", end_date)]);
    if let Some(tok) = token {
        request = request.bearer_auth(tok);
    }
    let response = request.send().await.map_err(|e| (None, e.to_string()))?;
    let status = response.status();
    let body = response
        .text()
        .await
        .unwrap_or_else(|e| format!("(no body: {e})"));
    if !status.is_success() {
        return Err((Some(status.as_u16()), body));
    }
    let spans: SpansResponse =
        serde_json::from_str(&body).map_err(|e| (None, format!("bad JSON ({body:?}): {e}")))?;
    Ok(spans.spans)
}

/// Atomically reserves one spans request for the current UTC day.
pub async fn claim_spans_request(
    pool: &PgPool,
    daily_limit: i64,
) -> Result<bool, Box<dyn std::error::Error>> {
    let request_count: Option<i64> = sqlx::query_scalar(
        "INSERT INTO hackatime_request_budget (request_date, request_count) \
         VALUES (CURRENT_DATE, 1) \
         ON CONFLICT (request_date) DO UPDATE SET request_count = hackatime_request_budget.request_count + 1 \
         WHERE hackatime_request_budget.request_count < $1 \
         RETURNING request_count",
    )
    .bind(daily_limit)
    .fetch_optional(pool)
    .await?;
    Ok(request_count.is_some())
}

/// Seconds of a coding span (`start_ts` unix seconds + `duration` seconds) that fall inside the range `[range_start, range_end)` (unix seconds; `None` means unbounded).
pub fn span_overlap_seconds(
    start_ts: u64,
    duration: u64,
    range_start: Option<i64>,
    range_end: Option<i64>,
) -> u64 {
    let start = start_ts;
    let end = start + duration;
    let start = match range_start {
        Some(rs) if end > rs as u64 => start.max(rs as u64),
        Some(_) => return 0,
        None => start,
    };
    let end = match range_end {
        Some(re) if start < re as u64 => end.min(re as u64),
        Some(_) => return 0,
        None => end,
    };
    end - start
}

pub fn today_utc() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let days = secs / 86400;
    let secs_of_day = secs % 86400;
    let (mut year, month, day) = civil_from_days(days as i64);
    let _ = secs_of_day;
    let _ = &mut year;
    format!("{year:04}-{month:02}-{day:02}")
}

/// UTC date `days` days after today, e.g. the end boundary for an all-time
/// hackatime total: tomorrow at midnight includes everything up to now.
pub fn days_from_now(days: i64) -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let (year, month, day) = civil_from_days((secs / 86400) as i64 + days);
    format!("{year:04}-{month:02}-{day:02}")
}

/// UTC date `days` days before today, e.g. the no-account retry cutoff.
pub fn date_days_ago(days: u64) -> String {
    days_from_now(-(days as i64))
}

/// UTC date `days` days after the given `YYYY-MM-DD` date, e.g. the start of an
/// incremental hackatime window one day before the last sync.
pub fn date_plus_days(date: &str, days: i64) -> Option<String> {
    let (y, m, d) = parse_iso_date(date)?;
    let day = days_from_civil(y, m, d) + days;
    let (y, m, d) = civil_from_days(day);
    Some(format!("{y:04}-{m:02}-{d:02}"))
}

fn parse_iso_date(date: &str) -> Option<(i64, i64, i64)> {
    let mut parts = date.split('-');
    let y = parts.next()?.parse().ok()?;
    let m = parts.next()?.parse().ok()?;
    let d = parts.next()?.parse().ok()?;
    if parts.next().is_some() || !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    Some((y, m, d))
}

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = (if y >= 0 { y } else { y - 399 }) / 400;
    let yoe = y - era * 400;
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

pub fn civil_from_days(z: i64) -> (u32, u32, u32) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    ((if m <= 2 { y + 1 } else { y }) as u32, m, d)
}

#[derive(Debug, Clone)]
pub struct HackatimeConnectionRow {
    pub slack_id: String,
    pub access_token: String,
    pub last_synced_date: Option<String>,
    pub status: String,
    pub total_minutes: u64,
}

pub async fn upsert_hackatime_connection(
    pool: &PgPool,
    slack_id: &str,
    access_token: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query(
        "INSERT INTO hackatime_connections (slack_id, access_token, last_synced_date, status, total_minutes)
         VALUES ($1, $2, NULL, '', 0)
         ON CONFLICT (slack_id) DO UPDATE SET access_token = EXCLUDED.access_token, last_synced_date = NULL, status = '', total_minutes = 0",
    )
    .bind(slack_id)
    .bind(access_token)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn update_hackatime_connection(
    pool: &PgPool,
    row: &HackatimeConnectionRow,
) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query(
        "INSERT INTO hackatime_connections (slack_id, access_token, last_synced_date, status, total_minutes)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (slack_id) DO UPDATE SET access_token = EXCLUDED.access_token, last_synced_date = EXCLUDED.last_synced_date, status = EXCLUDED.status, total_minutes = EXCLUDED.total_minutes",
    )
    .bind(&row.slack_id)
    .bind(&row.access_token)
    .bind(&row.last_synced_date)
    .bind(&row.status)
    .bind(row.total_minutes as i64)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn get_hackatime_connections(
    pool: &PgPool,
) -> Result<Vec<HackatimeConnectionRow>, Box<dyn std::error::Error>> {
    let rows: Vec<(String, String, Option<String>, String, i64)> = sqlx::query_as(
        "SELECT slack_id, access_token, last_synced_date, status, total_minutes FROM hackatime_connections",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(
            |(slack_id, access_token, last_synced_date, status, total_minutes)| {
                HackatimeConnectionRow {
                    slack_id,
                    access_token,
                    last_synced_date,
                    status,
                    total_minutes: total_minutes.max(0) as u64,
                }
            },
        )
        .collect())
}

pub async fn get_hackatime_connection(
    pool: &PgPool,
    slack_id: &str,
) -> Result<Option<HackatimeConnectionRow>, Box<dyn std::error::Error>> {
    let row: Option<(String, String, Option<String>, String, i64)> = sqlx::query_as(
        "SELECT slack_id, access_token, last_synced_date, status, total_minutes \
         FROM hackatime_connections WHERE slack_id = $1",
    )
    .bind(slack_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(
        |(slack_id, access_token, last_synced_date, status, total_minutes)| {
            HackatimeConnectionRow {
                slack_id,
                access_token,
                last_synced_date,
                status,
                total_minutes: total_minutes.max(0) as u64,
            }
        },
    ))
}

#[derive(Debug, Clone)]
pub struct HackatimeSpanRow {
    pub slack_id: String,
    pub start_ts: u64,
    pub duration: u64,
    pub updated: u64,
}

pub async fn insert_hackatime_spans(
    pool: &PgPool,
    rows: &[HackatimeSpanRow],
) -> Result<(), Box<dyn std::error::Error>> {
    if rows.is_empty() {
        return Ok(());
    }
    for chunk in rows.chunks(INSERT_CHUNK) {
        let mut sql = String::from(
            "INSERT INTO hackatime_spans (slack_id, start_ts, duration, updated) VALUES ",
        );
        sql.push_str(&placeholders(chunk.len(), 4));
        sql.push_str(
            " ON CONFLICT (slack_id, start_ts) DO UPDATE SET duration = EXCLUDED.duration, updated = EXCLUDED.updated",
        );
        let mut q = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()));
        for row in chunk {
            q = q
                .bind(&row.slack_id)
                .bind(row.start_ts as i64)
                .bind(row.duration as i64)
                .bind(row.updated as i64);
        }
        q.execute(pool).await?;
    }
    Ok(())
}

/// Total coding seconds across all of a user's spans.
pub async fn get_hackatime_total_seconds(
    pool: &PgPool,
    slack_id: &str,
) -> Result<u64, Box<dyn std::error::Error>> {
    let seconds: Option<i64> =
        sqlx::query_scalar("SELECT sum(duration)::bigint FROM hackatime_spans WHERE slack_id = $1")
            .bind(slack_id)
            .fetch_one(pool)
            .await?;
    Ok(seconds.unwrap_or(0).max(0) as u64)
}

pub async fn get_hackatime_span_count(
    pool: &PgPool,
    slack_id: &str,
) -> Result<u64, Box<dyn std::error::Error>> {
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM hackatime_spans WHERE slack_id = $1")
        .bind(slack_id)
        .fetch_one(pool)
        .await?;
    Ok(count.max(0) as u64)
}

pub async fn delete_hackatime_connection(
    pool: &PgPool,
    slack_id: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query("DELETE FROM hackatime_connections WHERE slack_id = $1")
        .bind(slack_id)
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn is_hackatime_connected(
    pool: &PgPool,
    slack_id: &str,
) -> Result<bool, Box<dyn std::error::Error>> {
    // Only rows with a real token count as connected; the sync-state rows kept for public-only / private / no-account users must not hide the connect
    let row: Option<i32> = sqlx::query_scalar(
        "SELECT 1 FROM hackatime_connections \
         WHERE slack_id = $1 AND access_token != ''",
    )
    .bind(slack_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.is_some())
}

pub async fn get_coding_user_ids(pool: &PgPool) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let rows: Vec<String> =
        sqlx::query_scalar("SELECT user_id FROM users WHERE is_bot = 0 AND is_deleted = 0")
            .fetch_all(pool)
            .await?;
    Ok(rows)
}

const SYNC_START_DATE: &str = "2024-01-01";

/// Permanent or transient reason a coding sync could not complete.
#[derive(Debug)]
pub enum SyncFailure {
    /// Public stats disabled and no token to fall back on.
    PrivateProfile,
    /// No hackatime account for this Slack UID.
    NoAccount,
    /// The remote service asked callers to wait before retrying.
    RateLimited,
    /// Transient failure
    Message(String),
    /// The process-wide daily request budget is exhausted.
    BudgetExhausted,
}

impl std::fmt::Display for SyncFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SyncFailure::PrivateProfile => write!(f, "profile is not public"),
            SyncFailure::NoAccount => write!(f, "no hackatime account"),
            SyncFailure::RateLimited => write!(f, "rate limited"),
            SyncFailure::Message(m) => write!(f, "{m}"),
            SyncFailure::BudgetExhausted => write!(f, "daily request budget exhausted"),
        }
    }
}

/// Serializes coding syncs per user so link-time and resync writes never race.
static CODING_SYNC_LOCKS: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashMap<String, std::sync::Arc<tokio::sync::Mutex<()>>>>,
> = std::sync::OnceLock::new();

fn coding_sync_lock(slack_id: &str) -> std::sync::Arc<tokio::sync::Mutex<()>> {
    let locks =
        CODING_SYNC_LOCKS.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()));
    let mut guard = locks.lock().unwrap_or_else(|p| p.into_inner());
    guard
        .entry(slack_id.to_string())
        .or_insert_with(|| std::sync::Arc::new(tokio::sync::Mutex::new(())))
        .clone()
}

/// Syncs one user's coding spans and rewrites total_minutes.
pub async fn sync_coding_activity(
    pool: &PgPool,
    http: &reqwest::Client,
    slack_id: &str,
    access_token: Option<&str>,
) -> Result<(), SyncFailure> {
    let lock = coding_sync_lock(slack_id);
    let _guard = lock.lock().await;
    let today = today_utc();

    let conn = get_hackatime_connection(pool, slack_id)
        .await
        .map_err(|e| SyncFailure::Message(format!("read hackatime connection: {e}")))?;
    let last_synced = conn
        .as_ref()
        .and_then(|c| c.last_synced_date.clone())
        .unwrap_or_default();
    if !last_synced.is_empty() && last_synced == today {
        return Ok(());
    }
    let span_count = get_hackatime_span_count(pool, slack_id)
        .await
        .map_err(|e| SyncFailure::Message(format!("read hackatime_spans count: {e}")))?;
    // No spans yet: full backfill; otherwise refetch from one day before the last sync.
    let start_date = if span_count == 0 {
        SYNC_START_DATE.to_string()
    } else {
        date_plus_days(&last_synced, -1).unwrap_or_else(|| SYNC_START_DATE.to_string())
    };
    let end_date = days_from_now(1);

    let budget_available = claim_spans_request(pool, MAX_DAILY_SPANS_REQUESTS)
        .await
        .map_err(|e| SyncFailure::Message(format!("claim hackatime request: {e}")))?;
    if !budget_available {
        return Err(SyncFailure::BudgetExhausted);
    }

    let spans = match fetch_coding_spans(http, slack_id, access_token, &start_date, &end_date).await
    {
        Ok(s) => s,
        Err((status, message)) => match (access_token, status) {
            (Some(_), Some(401 | 403)) => {
                // Only drop the link when the me endpoint confirms the token is dead.
                match fetch_hackatime_me(http, access_token.unwrap()).await {
                    Err((Some(401 | 403), _)) => {
                        tracing::warn!(
                            "Hackatime token for {} is invalid, removing link",
                            slack_id
                        );
                        delete_hackatime_connection(pool, slack_id)
                            .await
                            .map_err(|e| {
                                SyncFailure::Message(format!(
                                    "delete stale hackatime connection: {}",
                                    e
                                ))
                            })?;
                        return Ok(());
                    }
                    _ => {
                        return Err(SyncFailure::Message(format!(
                            "hackatime returned 401/403 but the me check did not confirm a \
                             dead token (likely down), keeping link: {message}"
                        )));
                    }
                }
            }
            (None, Some(403)) => return Err(SyncFailure::PrivateProfile),
            (None, Some(404)) => return Err(SyncFailure::NoAccount),
            (_, Some(429)) => return Err(SyncFailure::RateLimited),
            (_, Some(code)) => {
                return Err(SyncFailure::Message(format!(
                    "hackatime HTTP {code} (down, keeping data): {message}"
                )));
            }
            (_, None) => {
                return Err(SyncFailure::Message(format!(
                    "hackatime unreachable (down, keeping data): {message}"
                )));
            }
        },
    };

    let updated = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let rows: Vec<HackatimeSpanRow> = spans
        .iter()
        .map(|s| HackatimeSpanRow {
            slack_id: slack_id.to_string(),
            start_ts: s.start_time as u64,
            duration: s.duration.round() as u64,
            updated,
        })
        .collect();
    insert_hackatime_spans(pool, &rows)
        .await
        .map_err(|e| SyncFailure::Message(e.to_string()))?;

    let total_seconds = get_hackatime_total_seconds(pool, slack_id)
        .await
        .map_err(|e| SyncFailure::Message(e.to_string()))?;
    let minutes = (total_seconds as f64 / 60.0).round() as u64;

    let conn = HackatimeConnectionRow {
        slack_id: slack_id.to_string(),
        access_token: access_token.unwrap_or("").to_string(),
        last_synced_date: Some(today),
        status: String::new(),
        total_minutes: minutes,
    };
    update_hackatime_connection(pool, &conn)
        .await
        .map_err(|e| SyncFailure::Message(e.to_string()))?;

    tracing::debug!(
        "Synced {} coding spans, {} total minutes for {}",
        rows.len(),
        minutes,
        slack_id
    );
    Ok(())
}

const STATUS_RETRY_DAYS: u64 = 30;
const REQUEST_DELAY_MS: u64 = 1000;

fn needs_resync(last_synced_date: Option<&str>, today: &str) -> bool {
    last_synced_date != Some(today)
}

/// 30m resync pass: sync every user via token or public API, recording private/no_account states.
pub async fn resync_all(pool: &PgPool, http: &reqwest::Client) {
    let user_ids = match get_coding_user_ids(pool).await {
        Ok(ids) => ids,
        Err(e) => {
            tracing::error!("Failed to list users for hackatime resync: {}", e);
            return;
        }
    };
    let connections = match get_hackatime_connections(pool).await {
        Ok(c) => c,
        Err(e) => {
            tracing::error!("Failed to list hackatime connections: {}", e);
            return;
        }
    };
    let conns: HashMap<String, HackatimeConnectionRow> = connections
        .into_iter()
        .map(|c| (c.slack_id.clone(), c))
        .collect();
    let retry_cutoff = date_days_ago(STATUS_RETRY_DAYS);
    let today = today_utc();

    let total_users = user_ids.len() as u64;

    let work: Vec<(String, Option<String>)> = user_ids
        .into_iter()
        .filter_map(|user_id| {
            let conn = conns.get(&user_id);
            if let Some(c) = conn {
                if matches!(c.status.as_str(), "no_account" | "private")
                    && c.access_token.is_empty()
                {
                    let probed = c.last_synced_date.as_deref().unwrap_or("");
                    if probed >= retry_cutoff.as_str() {
                        return None;
                    }
                }
                if !needs_resync(c.last_synced_date.as_deref(), &today) {
                    return None;
                }
            }
            let token = conn.and_then(|c| {
                if c.access_token.is_empty() {
                    None
                } else {
                    Some(c.access_token.clone())
                }
            });
            Some((user_id, token))
        })
        .collect();

    let skipped = total_users - work.len() as u64;
    tracing::info!(
        "hackatime resync pass starting: {} users to sync, {} skipped (no account / private)",
        work.len(),
        skipped
    );
    let mut synced = 0u64;
    for (user_id, token) in work {
        let result = sync_coding_activity(pool, http, &user_id, token.as_deref()).await;
        tokio::time::sleep(std::time::Duration::from_millis(REQUEST_DELAY_MS)).await;
        match result {
            Ok(()) => synced += 1,
            Err(SyncFailure::PrivateProfile) => {
                record_hackatime_status(pool, &user_id, "private").await;
                tracing::info!("{} has a private hackatime profile, needs OAuth", user_id);
            }
            Err(SyncFailure::NoAccount) => {
                record_hackatime_status(pool, &user_id, "no_account").await;
                tracing::debug!("{} has no hackatime account", user_id);
            }
            Err(SyncFailure::RateLimited) => {
                tracing::warn!("Hackatime rate limit reached, stopping this resync pass");
                break;
            }
            Err(SyncFailure::BudgetExhausted) => {
                tracing::warn!(
                    "Hackatime daily request budget exhausted, stopping this resync pass"
                );
                break;
            }
            Err(SyncFailure::Message(e)) => {
                tracing::warn!("Coding sync failed for {}: {}", user_id, e);
            }
        }
    }
    tracing::info!(
        "hackatime resync pass done: {} synced, {} skipped (no account / private)",
        synced,
        skipped
    );
}

/// Records why a user cannot be synced so the resync loop skips them.
async fn record_hackatime_status(pool: &PgPool, slack_id: &str, status: &str) {
    if let Err(e) = update_hackatime_connection(
        pool,
        &HackatimeConnectionRow {
            slack_id: slack_id.to_string(),
            access_token: String::new(),
            last_synced_date: Some(today_utc()),
            status: status.to_string(),
            total_minutes: 0,
        },
    )
    .await
    {
        tracing::warn!("Failed to record hackatime status {status} for {slack_id}: {e}");
    }
}

#[cfg(test)]
mod tests {
    use super::needs_resync;

    #[test]
    fn resync_skips_users_synced_today() {
        assert!(!needs_resync(Some("2026-09-15"), "2026-09-15"));
        assert!(needs_resync(Some("2026-09-14"), "2026-09-15"));
        assert!(needs_resync(None, "2026-09-15"));
    }
}
