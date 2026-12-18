use crate::sqlx;
use crate::sqlx::PgPool;
use crate::sqlx::Row;
use std::collections::HashMap;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::Rng;
use rand::rng;
use serde::Serialize;
use sha2::{Digest, Sha256};

pub const INSERT_CHUNK: usize = 5_000;

#[derive(Debug, Clone)]
pub struct SlackChannelRow {
    pub channel_id: String,
    pub name: String,
    pub is_private: u8,
    pub is_archived: u8,
    pub num_members: u64,
    pub created_at: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SlackUserRow {
    pub user_id: String,
    pub merged_name: String,
    pub display_name: String,
    pub real_name: String,
    pub username: String,
    pub email: String,
    pub title: String,
    pub status_text: String,
    pub status_emoji: String,
    pub tz: String,
    pub tz_label: String,
    pub locale: String,
    pub pfp: String,
    pub updated: u64,
    pub is_bot: u8,
    pub is_deleted: u8,
    pub is_admin: u8,
    pub is_owner: u8,
    pub is_restricted: u8,
    pub is_app_user: u8,
}

#[derive(Debug, Clone)]
pub struct BlacklistedChannelRow {
    pub slack_channel_id: String,
    pub ship_talkers_id: String,
    pub channel_name: String,
}

pub async fn get_blacklisted_channel_ids(
    pool: &PgPool,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    Ok(
        sqlx::query_scalar("SELECT slack_channel_id FROM blacklisted_channels")
            .fetch_all(pool)
            .await?,
    )
}

pub async fn blacklist_channel(
    pool: &PgPool,
    slack_channel_id: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let ship_talkers_id = crate::base36::encode(slack_channel_id.as_bytes());
    let mut tx = pool.begin().await?;
    sqlx::query(
        "INSERT INTO blacklisted_channels
             (slack_channel_id, ship_talkers_id, channel_name)
         SELECT $1, $2, COALESCE(name, '')
         FROM slack_channels WHERE channel_id = $1
         UNION ALL
         SELECT $1, $2, ''
         WHERE NOT EXISTS (SELECT 1 FROM slack_channels WHERE channel_id = $1)
         ON CONFLICT (slack_channel_id) DO NOTHING",
    )
    .bind(slack_channel_id)
    .bind(&ship_talkers_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM slack_reactions WHERE channel_id = $1")
        .bind(slack_channel_id)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "DELETE FROM slack_messages
         WHERE channel_id = (SELECT internal_id FROM slack_channels WHERE channel_id = $1)",
    )
    .bind(slack_channel_id)
    .execute(&mut *tx)
    .await?;
    for table in [
        "thread_checkpoints",
        "scrape_checkpoints",
        "scraped_channels",
    ] {
        let query = format!("DELETE FROM {table} WHERE channel_id = $1");
        sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
            .bind(slack_channel_id)
            .execute(&mut *tx)
            .await?;
    }
    sqlx::query("DELETE FROM channel_scores WHERE channel_id = $1")
        .bind(slack_channel_id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("DELETE FROM slack_channels WHERE channel_id = $1")
        .bind(slack_channel_id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

pub async fn unblacklist_channel(
    pool: &PgPool,
    slack_channel_id: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    sqlx::query("DELETE FROM blacklisted_channels WHERE slack_channel_id = $1")
        .bind(slack_channel_id)
        .execute(pool)
        .await?;
    Ok(())
}

pub fn placeholders(rows: usize, cols: usize) -> String {
    (0..rows)
        .map(|r| {
            let inner: Vec<String> = ((r * cols + 1)..=(r * cols + cols))
                .map(|c| format!("${c}"))
                .collect();
            format!("({})", inner.join(", "))
        })
        .collect::<Vec<_>>()
        .join(", ")
}

pub async fn connect(database_url: &str) -> Result<PgPool, Box<dyn std::error::Error>> {
    let max_connections = std::env::var("DATABASE_MAX_CONNECTIONS")
        .ok()
        .and_then(|value| value.parse::<u32>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(3);
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(max_connections)
        .after_connect(|conn, _meta| {
            Box::pin(async move {
                sqlx::query("SET TIME ZONE 'UTC'")
                    .execute(conn)
                    .await
                    .map(|_| ())
            })
        })
        .connect(database_url)
        .await?;
    Ok(pool)
}

pub async fn migrate(pool: &PgPool) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::migrate!("./migrations").run(pool).await?;
    Ok(())
}

pub async fn locators_for_slack_user(
    pool: &PgPool,
    slack_user_id: &str,
) -> Result<Vec<(i32, i64)>, Box<dyn std::error::Error>> {
    let ship_talkers_id = crate::base36::encode(slack_user_id.as_bytes());
    Ok(sqlx::query_as(
        "SELECT m.channel_id, m.message_ts
         FROM slack_messages m
         JOIN slack_identities i ON i.internal_id = m.identity_id
         WHERE i.ship_talkers_id = $1
         ORDER BY m.message_ts",
    )
    .bind(ship_talkers_id)
    .fetch_all(pool)
    .await?)
}

pub async fn insert_new_channels_rows(
    pool: &PgPool,
    channels: &[SlackChannelRow],
) -> Result<u64, Box<dyn std::error::Error>> {
    let channels: Vec<&SlackChannelRow> = channels
        .iter()
        .filter(|channel| channel.is_private == 0)
        .collect();
    if channels.is_empty() {
        return Ok(0);
    }
    let count = channels.len() as u64;
    for chunk in channels.chunks(INSERT_CHUNK) {
        let mut sql = String::from(
            "INSERT INTO slack_channels (ship_talkers_id, channel_id, name, is_private, is_archived, num_members, created_at) VALUES ",
        );
        sql.push_str(&placeholders(chunk.len(), 7));
        sql.push_str(
            " ON CONFLICT (channel_id) DO UPDATE SET name = EXCLUDED.name, is_private = EXCLUDED.is_private, is_archived = EXCLUDED.is_archived, num_members = EXCLUDED.num_members, created_at = GREATEST(slack_channels.created_at, EXCLUDED.created_at)",
        );
        let mut q = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()));
        for ch in chunk {
            q = q
                .bind(crate::base36::encode(ch.channel_id.as_bytes()))
                .bind(&ch.channel_id)
                .bind(&ch.name)
                .bind(ch.is_private as i16)
                .bind(ch.is_archived as i16)
                .bind(ch.num_members as i64)
                .bind(ch.created_at as i64);
        }
        q.execute(pool).await?;
        sqlx::query(
            "UPDATE blacklisted_channels b
             SET channel_name = c.name
             FROM slack_channels c
             WHERE c.channel_id = b.slack_channel_id",
        )
        .execute(pool)
        .await?;
        sqlx::query(
            "DELETE FROM slack_channels
             WHERE channel_id IN (SELECT slack_channel_id FROM blacklisted_channels)",
        )
        .execute(pool)
        .await?;
    }
    tracing::info!("Inserted {} new channels into Postgres", count);
    Ok(count)
}

pub async fn upsert_users(
    pool: &PgPool,
    users: &[SlackUserRow],
) -> Result<(), Box<dyn std::error::Error>> {
    if users.is_empty() {
        return Ok(());
    }
    const USER_INSERT_CHUNK: usize = 3_000;
    for chunk in users.chunks(USER_INSERT_CHUNK) {
        let mut sql = String::from(
            "INSERT INTO users (user_id, ship_talkers_id, merged_name, display_name, real_name, username, email, title, status_text, status_emoji, tz, tz_label, locale, pfp, updated, is_bot, is_deleted, is_admin, is_owner, is_restricted, is_app_user) VALUES ",
        );
        sql.push_str(&placeholders(chunk.len(), 21));
        sql.push_str(
            " ON CONFLICT (user_id) DO UPDATE SET ship_talkers_id = EXCLUDED.ship_talkers_id, merged_name = EXCLUDED.merged_name, display_name = EXCLUDED.display_name, real_name = EXCLUDED.real_name, username = EXCLUDED.username, email = EXCLUDED.email, title = EXCLUDED.title, status_text = EXCLUDED.status_text, status_emoji = EXCLUDED.status_emoji, tz = EXCLUDED.tz, tz_label = EXCLUDED.tz_label, locale = EXCLUDED.locale, pfp = EXCLUDED.pfp, updated = EXCLUDED.updated, is_bot = EXCLUDED.is_bot, is_deleted = EXCLUDED.is_deleted, is_admin = EXCLUDED.is_admin, is_owner = EXCLUDED.is_owner, is_restricted = EXCLUDED.is_restricted, is_app_user = EXCLUDED.is_app_user",
        );
        let mut q = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()));
        for u in chunk {
            q = q
                .bind(&u.user_id)
                .bind(crate::base36::encode(u.user_id.as_bytes()))
                .bind(&u.merged_name)
                .bind(&u.display_name)
                .bind(&u.real_name)
                .bind(&u.username)
                .bind(&u.email)
                .bind(&u.title)
                .bind(&u.status_text)
                .bind(&u.status_emoji)
                .bind(&u.tz)
                .bind(&u.tz_label)
                .bind(&u.locale)
                .bind(&u.pfp)
                .bind(u.updated as i64)
                .bind(u.is_bot as i16)
                .bind(u.is_deleted as i16)
                .bind(u.is_admin as i16)
                .bind(u.is_owner as i16)
                .bind(u.is_restricted as i16)
                .bind(u.is_app_user as i16);
        }
        q.execute(pool).await?;
    }
    Ok(())
}

pub async fn record_admin_audit_log(
    pool: &PgPool,
    target_type: &str,
    target_id: &str,
    action: &str,
    actor_slack_id: &str,
    data_deleted: bool,
) -> Result<(), String> {
    sqlx::query(
        "INSERT INTO admin_audit_log
             (target_type, target_id, action, actor_slack_id, data_deleted)
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(target_type)
    .bind(target_id)
    .bind(action)
    .bind(actor_slack_id)
    .bind(data_deleted)
    .execute(pool)
    .await
    .map(|_| ())
    .map_err(|e| e.to_string())
}

pub async fn lock_blacklisted_user_consents(pool: &PgPool) -> Result<(), String> {
    let user_ids: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT target_id
         FROM admin_audit_log
         WHERE target_type = 'user'
           AND action = 'blacklist_and_disable_consent'
           AND data_deleted",
    )
    .fetch_all(pool)
    .await
    .map_err(|e| e.to_string())?;
    for user_id in user_ids {
        opt_out_slack_user(pool, &user_id).await?;
    }
    Ok(())
}

pub async fn insert_new_channels(
    pool: &PgPool,
    channels: &[SlackChannelRow],
    known: &mut std::collections::HashSet<String>,
) -> Result<u64, Box<dyn std::error::Error>> {
    let new_channels: Vec<&SlackChannelRow> = channels
        .iter()
        .filter(|ch| known.insert(ch.channel_id.clone()))
        .collect();

    if new_channels.is_empty() {
        return Ok(0);
    }

    let refs: Vec<SlackChannelRow> = new_channels.into_iter().cloned().collect();
    insert_new_channels_rows(pool, &refs).await
}

pub async fn opt_in_slack_user(
    pool: &PgPool,
    slack_user_id: &str,
    source: &str,
) -> Result<bool, String> {
    let mut tx = pool.begin().await.map_err(|e| e.to_string())?;
    let consent: Option<(bool, bool)> = sqlx::query_as(
        "SELECT opt_out_locked, revoked_at IS NULL
         FROM slack_user_consents
         WHERE slack_user_id = $1",
    )
    .bind(slack_user_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|e| e.to_string())?;
    let was_active = consent.is_some_and(|(_, active)| active);
    if consent.is_some_and(|(locked, _)| locked) {
        return Err("This user has opted out permanently and cannot opt in again".into());
    }
    sqlx::query(
        "INSERT INTO slack_user_consents (slack_user_id, ship_talkers_id, consent_source)
         VALUES ($1, $3, $2)
         ON CONFLICT (slack_user_id) DO UPDATE SET consented_at = now(),
         revoked_at = NULL, manual_revoked_at = NULL,
         consent_source = EXCLUDED.consent_source,
         backfill_started_at = NULL, backfill_completed_at = NULL",
    )
    .bind(slack_user_id)
    .bind(source)
    .bind(crate::base36::encode(slack_user_id.as_bytes()))
    .execute(&mut *tx)
    .await
    .map_err(|e| e.to_string())?;
    if !was_active {
        let ship_talkers_id = crate::base36::encode(slack_user_id.as_bytes());
        sqlx::query("DELETE FROM user_scores WHERE user_id = $1")
            .bind(slack_user_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| e.to_string())?;
        sqlx::query("DELETE FROM channel_scores")
            .execute(&mut *tx)
            .await
            .map_err(|e| e.to_string())?;
        tracing::info!(
            user = slack_user_id,
            ship_talkers_id,
            "queued consent backfill"
        );
    }
    tx.commit().await.map_err(|e| e.to_string())?;
    Ok(!was_active)
}

pub async fn opt_out_slack_user(pool: &PgPool, slack_user_id: &str) -> Result<bool, String> {
    let mut tx = pool.begin().await.map_err(|e| e.to_string())?;
    let ship_talkers_id = crate::base36::encode(slack_user_id.as_bytes());
    sqlx::query(
        "INSERT INTO slack_user_consents
             (slack_user_id, ship_talkers_id, consent_source, oauth_active)
         VALUES ($1, $2, 'manual_opt_out', false)
         ON CONFLICT (slack_user_id) DO NOTHING",
    )
    .bind(slack_user_id)
    .bind(&ship_talkers_id)
    .execute(&mut *tx)
    .await
    .map_err(|e| e.to_string())?;
    let result = sqlx::query(
        "UPDATE slack_user_consents
         SET revoked_at = now(), manual_revoked_at = now(),
             opt_out_locked = true,
             backfill_started_at = NULL,
             backfill_completed_at = NULL
         WHERE slack_user_id = $1 AND revoked_at IS NULL",
    )
    .bind(slack_user_id)
    .execute(&mut *tx)
    .await
    .map_err(|e| e.to_string())?;
    if result.rows_affected() > 0 {
        sqlx::query(
            "DELETE FROM slack_reactions r
             USING slack_messages m
             JOIN slack_identities i ON i.internal_id = m.identity_id
             JOIN slack_channels c ON c.internal_id = m.channel_id
             WHERE r.channel_id = c.channel_id
               AND r.message_ts = m.message_ts
               AND i.ship_talkers_id = $1",
        )
        .bind(&ship_talkers_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| e.to_string())?;
        sqlx::query(
            "DELETE FROM slack_messages m
             USING slack_identities i
             WHERE i.internal_id = m.identity_id AND i.ship_talkers_id = $1",
        )
        .bind(&ship_talkers_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| e.to_string())?;
        sqlx::query("DELETE FROM slack_identities WHERE ship_talkers_id = $1")
            .bind(&ship_talkers_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| e.to_string())?;
        for (table, column) in [
            ("slack_reactions", "user_id"),
            ("word_counts", "user_id"),
            ("hackatime_spans", "slack_id"),
            ("hackatime_connections", "slack_id"),
            ("slack_oauth_channel_access", "slack_id"),
            ("slack_oauth_tokens", "slack_id"),
            ("linked_users", "slack_id"),
            ("api_keys", "slack_id"),
        ] {
            let query = format!("DELETE FROM {table} WHERE {column} = $1");
            sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
                .bind(slack_user_id)
                .execute(&mut *tx)
                .await
                .map_err(|e| e.to_string())?;
        }
        sqlx::query("DELETE FROM api_key_grants WHERE grantor_id = $1")
            .bind(slack_user_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| e.to_string())?;
        sqlx::query("DELETE FROM users WHERE user_id = $1")
            .bind(slack_user_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| e.to_string())?;
        sqlx::query("DELETE FROM user_scores WHERE user_id = $1")
            .bind(slack_user_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| e.to_string())?;
        sqlx::query("DELETE FROM channel_scores")
            .execute(&mut *tx)
            .await
            .map_err(|e| e.to_string())?;
        sqlx::query("DELETE FROM word_totals")
            .execute(&mut *tx)
            .await
            .map_err(|e| e.to_string())?;
        sqlx::query(
            "UPDATE message_count SET total = (SELECT count(*) FROM slack_messages) WHERE id = 1",
        )
        .execute(&mut *tx)
        .await
        .map_err(|e| e.to_string())?;
    }
    tx.commit().await.map_err(|e| e.to_string())?;
    Ok(result.rows_affected() > 0)
}

pub async fn mark_slack_oauth_active(pool: &PgPool, slack_user_id: &str) -> Result<(), String> {
    let ship_talkers_id = crate::base36::encode(slack_user_id.as_bytes());
    sqlx::query(
        "INSERT INTO slack_user_consents
             (slack_user_id, ship_talkers_id, consent_source, oauth_active)
         VALUES ($1, $2, 'slack_oauth', true)
         ON CONFLICT (slack_user_id) DO UPDATE SET
             oauth_active = true,
             revoked_at = CASE WHEN slack_user_consents.opt_out_locked
                               THEN slack_user_consents.revoked_at ELSE NULL END",
    )
    .bind(slack_user_id)
    .bind(ship_talkers_id)
    .execute(pool)
    .await
    .map_err(|e| e.to_string())?;
    Ok(())
}

pub async fn revoke_slack_oauth_consent(pool: &PgPool, slack_user_id: &str) -> Result<(), String> {
    let result = sqlx::query(
        "UPDATE slack_user_consents
         SET oauth_active = false,
             revoked_at = CASE
                 WHEN manual_revoked_at IS NOT NULL THEN manual_revoked_at
                 WHEN consent_source = 'slack_oauth' THEN now()
                 ELSE revoked_at
             END
         WHERE slack_user_id = $1 AND oauth_active",
    )
    .bind(slack_user_id)
    .execute(pool)
    .await
    .map_err(|e| e.to_string())?;
    if result.rows_affected() > 0 {
        sqlx::query("DELETE FROM user_scores WHERE user_id = $1")
            .bind(slack_user_id)
            .execute(pool)
            .await
            .map_err(|e| e.to_string())?;
        sqlx::query("DELETE FROM channel_scores")
            .execute(pool)
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

pub async fn sync_active_slack_oauth_consents(pool: &PgPool) -> Result<(), String> {
    let slack_ids: Vec<String> =
        sqlx::query_scalar("SELECT slack_id FROM slack_oauth_tokens WHERE disabled_at IS NULL")
            .fetch_all(pool)
            .await
            .map_err(|e| e.to_string())?;
    for slack_id in slack_ids {
        mark_slack_oauth_active(pool, &slack_id).await?;
    }
    Ok(())
}

pub async fn is_slack_user_consented(pool: &PgPool, slack_user_id: &str) -> bool {
    sqlx::query_scalar::<_, i32>(
        "SELECT 1 FROM slack_user_consents
         WHERE slack_user_id = $1 AND revoked_at IS NULL",
    )
    .bind(slack_user_id)
    .fetch_optional(pool)
    .await
    .is_ok_and(|row| row.is_some())
}

pub async fn backfill_main_channel_consents(
    pool: &PgPool,
    channel_id: &str,
) -> Result<u64, String> {
    let result = sqlx::query(
        "INSERT INTO slack_user_consents
             (slack_user_id, ship_talkers_id, consent_source)
         SELECT DISTINCT u.user_id, u.ship_talkers_id, 'main_channel_backfill'
         FROM slack_messages m
         JOIN slack_identities i ON i.internal_id = m.identity_id
         JOIN users u ON u.ship_talkers_id = i.ship_talkers_id
         JOIN slack_channels c ON c.internal_id = m.channel_id
         WHERE c.channel_id = $1 AND u.is_bot = 0
         ON CONFLICT (slack_user_id) DO NOTHING",
    )
    .bind(channel_id)
    .execute(pool)
    .await
    .map_err(|e| e.to_string())?;
    let count = result.rows_affected();
    if count > 0 {
        sqlx::query("DELETE FROM user_scores WHERE user_id IN (SELECT slack_user_id FROM slack_user_consents WHERE consent_source = 'main_channel_backfill' AND revoked_at IS NULL)")
            .execute(pool)
            .await
            .map_err(|e| e.to_string())?;
        sqlx::query("DELETE FROM channel_scores")
            .execute(pool)
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(count)
}

/// Linked-user state backing OAuth sign-in and hackatime linking.
#[derive(Clone)]
pub struct AuthDb {
    pool: PgPool,
}

impl AuthDb {
    pub async fn is_admin_user(&self, slack_id: &str) -> Result<bool, String> {
        sqlx::query_scalar::<_, i32>("SELECT 1 FROM admin_users WHERE slack_id = $1")
            .bind(slack_id)
            .fetch_optional(&self.pool)
            .await
            .map(|row| row.is_some())
            .map_err(|e| e.to_string())
    }

    pub async fn list_admin_users(
        &self,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<(String, String, String)>, String> {
        sqlx::query_as(
            "SELECT a.slack_id, COALESCE(u.username, ''), a.added_by
             FROM admin_users a
             LEFT JOIN users u ON u.user_id = a.slack_id
             ORDER BY a.slack_id LIMIT $1 OFFSET $2",
        )
        .bind(limit)
        .bind(offset)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| e.to_string())
    }

    pub async fn count_admin_users(&self) -> Result<i64, String> {
        sqlx::query_scalar("SELECT count(*) FROM admin_users")
            .fetch_one(&self.pool)
            .await
            .map_err(|e| e.to_string())
    }

    pub async fn add_admin_user(&self, slack_id: &str, added_by: &str) -> Result<(), String> {
        sqlx::query(
            "INSERT INTO admin_users (slack_id, added_by) VALUES ($1, $2)
             ON CONFLICT (slack_id) DO UPDATE SET added_by = EXCLUDED.added_by",
        )
        .bind(slack_id)
        .bind(added_by)
        .execute(&self.pool)
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
    }

    pub async fn remove_admin_user(&self, slack_id: &str) -> Result<(), String> {
        sqlx::query("DELETE FROM admin_users WHERE slack_id = $1")
            .bind(slack_id)
            .execute(&self.pool)
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn mark_linked(&self, slack_id: &str, display_name: &str) -> Result<(), String> {
        sqlx::query(
            "INSERT INTO linked_users (slack_id, display_name) VALUES ($1, $2)
             ON CONFLICT (slack_id) DO UPDATE SET display_name = EXCLUDED.display_name",
        )
        .bind(slack_id)
        .bind(display_name)
        .execute(&self.pool)
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
    }

    pub async fn is_linked(&self, slack_id: &str) -> bool {
        sqlx::query_scalar::<_, i32>("SELECT 1 FROM linked_users WHERE slack_id = $1")
            .bind(slack_id)
            .fetch_optional(&self.pool)
            .await
            .is_ok_and(|row| row.is_some())
    }

    pub async fn has_slack_oauth_token(&self, slack_id: &str) -> bool {
        sqlx::query_scalar::<_, i32>(
            "SELECT 1 FROM slack_oauth_tokens WHERE slack_id = $1 AND disabled_at IS NULL",
        )
        .bind(slack_id)
        .fetch_optional(&self.pool)
        .await
        .is_ok_and(|row| row.is_some())
    }

    pub async fn is_slack_oauth_blacklisted(&self, slack_id: &str) -> Result<bool, String> {
        sqlx::query_scalar::<_, i32>(
            "SELECT 1 FROM blacklisted_slack_users WHERE slack_user_id = $1",
        )
        .bind(slack_id)
        .fetch_optional(&self.pool)
        .await
        .map(|row| row.is_some())
        .map_err(|e| e.to_string())
    }

    pub async fn list_blacklisted_slack_users(
        &self,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<(String, String, String)>, String> {
        sqlx::query_as(
            "SELECT b.slack_user_id, COALESCE(u.merged_name, ''),
                    CASE
                        WHEN c.slack_user_id IS NULL THEN 'None'
                        WHEN c.revoked_at IS NULL THEN 'Active'
                        ELSE 'Revoked'
                    END
             FROM blacklisted_slack_users b
             LEFT JOIN users u ON u.user_id = b.slack_user_id
             LEFT JOIN slack_user_consents c ON c.slack_user_id = b.slack_user_id
             ORDER BY b.slack_user_id LIMIT $1 OFFSET $2",
        )
        .bind(limit)
        .bind(offset)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| e.to_string())
    }

    pub async fn count_blacklisted_slack_users(&self) -> Result<i64, String> {
        sqlx::query_scalar("SELECT count(*) FROM blacklisted_slack_users")
            .fetch_one(&self.pool)
            .await
            .map_err(|e| e.to_string())
    }

    pub async fn blacklist_slack_user(
        &self,
        slack_id: &str,
        disable_consent: bool,
    ) -> Result<(), String> {
        sqlx::query(
            "INSERT INTO blacklisted_slack_users (slack_user_id) VALUES ($1)
             ON CONFLICT (slack_user_id) DO NOTHING",
        )
        .bind(slack_id)
        .execute(&self.pool)
        .await
        .map_err(|e| e.to_string())?;
        self.disable_slack_oauth_token_only(slack_id).await?;
        if disable_consent {
            opt_out_slack_user(&self.pool, slack_id).await?;
        }
        Ok(())
    }

    pub async fn unblacklist_slack_user(&self, slack_id: &str) -> Result<(), String> {
        sqlx::query("DELETE FROM blacklisted_slack_users WHERE slack_user_id = $1")
            .bind(slack_id)
            .execute(&self.pool)
            .await
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    async fn disable_slack_oauth_token_only(&self, slack_id: &str) -> Result<(), String> {
        sqlx::query(
            "UPDATE slack_oauth_tokens SET disabled_at = now(), updated_at = now()
             WHERE slack_id = $1",
        )
        .bind(slack_id)
        .execute(&self.pool)
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
    }

    pub async fn upsert_slack_oauth_token(
        &self,
        slack_id: &str,
        team_id: &str,
        access_token: &str,
        scopes: &str,
    ) -> Result<(), String> {
        sqlx::query(
            "INSERT INTO slack_oauth_tokens (slack_id, team_id, access_token, scopes)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (slack_id) DO UPDATE SET team_id = EXCLUDED.team_id,
             access_token = EXCLUDED.access_token, scopes = EXCLUDED.scopes,
             updated_at = now(), disabled_at = NULL",
        )
        .bind(slack_id)
        .bind(team_id)
        .bind(access_token)
        .bind(scopes)
        .execute(&self.pool)
        .await
        .map_err(|e| e.to_string())?;
        mark_slack_oauth_active(&self.pool, slack_id).await
    }

    pub async fn disable_slack_oauth_token(&self, slack_id: &str) -> Result<(), String> {
        sqlx::query(
            "UPDATE slack_oauth_tokens SET disabled_at = now(), updated_at = now()
             WHERE slack_id = $1",
        )
        .bind(slack_id)
        .execute(&self.pool)
        .await
        .map_err(|e| e.to_string())?;
        revoke_slack_oauth_consent(&self.pool, slack_id).await
    }
}

/// Public metadata for a stored API key; the secret itself is never persisted.
#[derive(Clone, Serialize)]
pub struct ApiKeyRow {
    pub key_id: String,
    pub created_at: i64,
    pub last_used_at: Option<i64>,
}

impl AuthDb {
    pub async fn create_api_key(
        &self,
        slack_id: &str,
        created_at: i64,
    ) -> Result<(String, String), String> {
        let mut secret_bytes = [0u8; 32];
        rng().fill_bytes(&mut secret_bytes);
        let key = format!("shiptalkers_{}", URL_SAFE_NO_PAD.encode(secret_bytes));
        let key_id = format!("key_{}", URL_SAFE_NO_PAD.encode(&secret_bytes[..6]));
        let key_hash = sha256_hex(&key);
        sqlx::query(
            "INSERT INTO api_keys (key_id, slack_id, key_hash, created_at)
             VALUES ($1, $2, $3, $4)",
        )
        .bind(&key_id)
        .bind(slack_id)
        .bind(key_hash)
        .bind(created_at)
        .execute(&self.pool)
        .await
        .map(|_| (key, key_id))
        .map_err(|e| e.to_string())
    }

    pub async fn list_api_keys(&self, slack_id: &str) -> Result<Vec<ApiKeyRow>, String> {
        sqlx::query_as::<_, (String, i64, Option<i64>)>(
            "SELECT key_id, created_at, last_used_at
             FROM api_keys WHERE slack_id = $1 ORDER BY created_at DESC",
        )
        .bind(slack_id)
        .fetch_all(&self.pool)
        .await
        .map(|rows| {
            rows.into_iter()
                .map(|(key_id, created_at, last_used_at)| ApiKeyRow {
                    key_id,
                    created_at,
                    last_used_at,
                })
                .collect()
        })
        .map_err(|e| e.to_string())
    }

    pub async fn revoke_api_key(&self, slack_id: &str, key_id: &str) -> Result<bool, String> {
        sqlx::query("DELETE FROM api_keys WHERE slack_id = $1 AND key_id = $2")
            .bind(slack_id)
            .bind(key_id)
            .execute(&self.pool)
            .await
            .map(|result| result.rows_affected() > 0)
            .map_err(|e| e.to_string())
    }

    /// Looks up the owner of a full API key by its hash, touching `last_used_at` on success.
    pub async fn slack_id_for_key(&self, key: &str) -> Result<Option<String>, String> {
        self.resolve_key(key)
            .await
            .map(|row| row.map(|(_, slack_id)| slack_id))
    }

    /// Resolves a full API key to its `(key_id, owner_slack_id)`, touching `last_used_at` on success.
    pub async fn resolve_key(&self, key: &str) -> Result<Option<(String, String)>, String> {
        let row: Option<(String, String)> = sqlx::query_as(
            "UPDATE api_keys SET last_used_at = $2
             WHERE key_hash = $1 RETURNING key_id, slack_id",
        )
        .bind(sha256_hex(key))
        .bind(time::OffsetDateTime::now_utc().unix_timestamp())
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| e.to_string())?;
        Ok(row)
    }
}

/// A stored grant's public metadata: which key the grantor opened their data to.
#[derive(Clone, Serialize)]
pub struct ApiGrantRow {
    pub key_id: String,
    pub created_at: i64,
}

impl AuthDb {
    /// Grants the grantor's data to `key_id` when the key exists.
    /// Refreshing an existing grant is a no-op, and a missing key returns false.
    pub async fn create_grant(
        &self,
        grantor_id: &str,
        key_id: &str,
        created_at: i64,
    ) -> Result<bool, String> {
        sqlx::query(
            "INSERT INTO api_key_grants (grantor_id, key_id, created_at)
             SELECT $1, key_id, $3 FROM api_keys WHERE key_id = $2
             ON CONFLICT (grantor_id, key_id) DO UPDATE SET created_at = EXCLUDED.created_at",
        )
        .bind(grantor_id)
        .bind(key_id)
        .bind(created_at)
        .execute(&self.pool)
        .await
        .map(|result| result.rows_affected() > 0)
        .map_err(|e| e.to_string())
    }

    pub async fn revoke_grant(&self, grantor_id: &str, key_id: &str) -> Result<bool, String> {
        sqlx::query("DELETE FROM api_key_grants WHERE grantor_id = $1 AND key_id = $2")
            .bind(grantor_id)
            .bind(key_id)
            .execute(&self.pool)
            .await
            .map(|result| result.rows_affected() > 0)
            .map_err(|e| e.to_string())
    }

    pub async fn list_grants(&self, grantor_id: &str) -> Result<Vec<ApiGrantRow>, String> {
        sqlx::query_as::<_, (String, i64)>(
            "SELECT key_id, created_at FROM api_key_grants
             WHERE grantor_id = $1 ORDER BY created_at DESC",
        )
        .bind(grantor_id)
        .fetch_all(&self.pool)
        .await
        .map(|rows| {
            rows.into_iter()
                .map(|(key_id, created_at)| ApiGrantRow { key_id, created_at })
                .collect()
        })
        .map_err(|e| e.to_string())
    }

    /// Users who granted this key access to their data, newest first.
    pub async fn granted_users(&self, key_id: &str) -> Result<Vec<(String, i64)>, String> {
        sqlx::query_as(
            "SELECT grantor_id, created_at FROM api_key_grants
             WHERE key_id = $1 ORDER BY created_at DESC",
        )
        .bind(key_id)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| e.to_string())
    }

    pub async fn has_grant(&self, grantor_id: &str, key_id: &str) -> Result<bool, String> {
        sqlx::query_scalar::<_, i32>(
            "SELECT 1 FROM api_key_grants WHERE grantor_id = $1 AND key_id = $2",
        )
        .bind(grantor_id)
        .bind(key_id)
        .fetch_optional(&self.pool)
        .await
        .map(|row| row.is_some())
        .map_err(|e| e.to_string())
    }
}

fn sha256_hex(input: &str) -> String {
    let hash = Sha256::digest(input.as_bytes());
    hash.iter().map(|b| format!("{b:02x}")).collect()
}

/// Reconciles the maintained `message_count` with the real row count.
pub async fn seed_message_count(pool: &PgPool) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(total) =
        sqlx::query_scalar::<_, i64>("SELECT total FROM message_count WHERE id = 1")
            .fetch_optional(pool)
            .await?
    {
        tracing::debug!("Using maintained message count of {}", total.max(0));
        return Ok(());
    }
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM slack_messages")
        .fetch_one(pool)
        .await?;
    sqlx::query(
        "INSERT INTO message_count (id, total) VALUES (1, $1)
         ON CONFLICT (id) DO UPDATE SET total = EXCLUDED.total",
    )
    .bind(count.max(0))
    .execute(pool)
    .await?;
    tracing::info!("Reconciled message_count to {} messages", count.max(0));
    Ok(())
}

#[derive(Debug, Clone)]
pub struct SlackMessageRow {
    pub user_id: String,
    pub channel_id: String,
    pub message_ts: u64,
    pub char_count: i32,
    pub thread_ts: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct SlackReactionRow {
    pub channel_id: String,
    pub message_ts: u64,
    pub emoji: String,
    pub user_id: String,
}

/// Converts a Slack timestamp string ("seconds.microseconds") to microseconds.
pub fn slack_ts_to_micros(ts: &str) -> u64 {
    let (secs, frac) = match ts.split_once('.') {
        Some((s, f)) => (s, f),
        None => (ts, "0"),
    };
    let secs: u64 = secs.parse().unwrap_or(0);
    let micros: u64 = frac.parse().unwrap_or(0);
    secs.saturating_mul(1_000_000).saturating_add(micros)
}

/// Formats microseconds as a Slack timestamp string ("seconds.microseconds").
pub fn micros_to_slack_ts(micros: u64) -> String {
    format!("{}.{:06}", micros / 1_000_000, micros % 1_000_000)
}

static IDENTITY_CACHE: std::sync::OnceLock<std::sync::Mutex<HashMap<String, i32>>> =
    std::sync::OnceLock::new();
static CHANNEL_CACHE: std::sync::OnceLock<std::sync::Mutex<HashMap<String, i32>>> =
    std::sync::OnceLock::new();
pub async fn load_locator_caches(pool: &PgPool) -> Result<(), Box<dyn std::error::Error>> {
    let identities: Vec<(String, i32)> =
        sqlx::query_as("SELECT ship_talkers_id, internal_id FROM slack_identities")
            .fetch_all(pool)
            .await?;
    let channels: Vec<(String, i32)> =
        sqlx::query_as("SELECT ship_talkers_id, internal_id FROM slack_channels")
            .fetch_all(pool)
            .await?;
    IDENTITY_CACHE
        .get_or_init(Default::default)
        .lock()
        .map_err(|_| "locator cache poisoned")?
        .extend(identities);
    CHANNEL_CACHE
        .get_or_init(Default::default)
        .lock()
        .map_err(|_| "locator cache poisoned")?
        .extend(channels);
    Ok(())
}

async fn locator_id(
    pool: &PgPool,
    raw: &str,
    channel: bool,
) -> Result<i32, Box<dyn std::error::Error>> {
    let anonymous = crate::base36::encode(raw.as_bytes());
    let cache = if channel {
        CHANNEL_CACHE.get_or_init(Default::default)
    } else {
        IDENTITY_CACHE.get_or_init(Default::default)
    };
    if let Some(id) = cache
        .lock()
        .map_err(|_| "locator cache poisoned")?
        .get(&anonymous)
        .copied()
    {
        return Ok(id);
    }
    let id = if channel {
        sqlx::query_scalar::<_, i32>("INSERT INTO slack_channels (ship_talkers_id, channel_id) VALUES ($1, $2) ON CONFLICT (ship_talkers_id) DO UPDATE SET ship_talkers_id = EXCLUDED.ship_talkers_id RETURNING internal_id")
            .bind(&anonymous).bind(raw).fetch_one(pool).await?
    } else {
        sqlx::query_scalar::<_, i32>("INSERT INTO slack_identities (ship_talkers_id) VALUES ($1) ON CONFLICT (ship_talkers_id) DO UPDATE SET ship_talkers_id = EXCLUDED.ship_talkers_id RETURNING internal_id")
            .bind(&anonymous).fetch_one(pool).await?
    };
    cache
        .lock()
        .map_err(|_| "locator cache poisoned")?
        .insert(anonymous, id);
    Ok(id)
}

/// Parses an ISO "YYYY-MM-DD" date string into a `time::Date`.
pub fn parse_date(s: &str) -> Option<time::Date> {
    let mut parts = s.split('-');
    let year: i32 = parts.next()?.parse().ok()?;
    let month: u8 = parts.next()?.parse().ok()?;
    let day: u8 = parts.next()?.parse().ok()?;
    time::Date::from_calendar_date(year, time::Month::try_from(month).ok()?, day).ok()
}

pub fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub async fn insert_messages(
    pool: &PgPool,
    messages: &[SlackMessageRow],
) -> Result<u64, Box<dyn std::error::Error>> {
    if messages.is_empty() {
        return Ok(0);
    }
    let count = messages.len() as u64;
    for chunk in messages.chunks(INSERT_CHUNK) {
        let mut sql = String::from(
            "INSERT INTO slack_messages (identity_id, channel_id, message_ts, char_count, thread_ts) VALUES ",
        );
        sql.push_str(&placeholders(chunk.len(), 5));
        sql.push_str(
            " ON CONFLICT (channel_id, message_ts) DO UPDATE SET identity_id = EXCLUDED.identity_id, char_count = EXCLUDED.char_count, thread_ts = EXCLUDED.thread_ts",
        );
        let mut q = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()));
        for msg in chunk {
            let identity_id = locator_id(pool, &msg.user_id, false).await?;
            let channel_id = locator_id(pool, &msg.channel_id, true).await?;
            q = q
                .bind(identity_id)
                .bind(channel_id)
                .bind(msg.message_ts as i64)
                .bind(msg.char_count)
                .bind(msg.thread_ts.map(|ts| ts as i64));
        }
        q.execute(pool).await?;
    }
    Ok(count)
}

pub async fn insert_reactions(
    pool: &PgPool,
    rows: &[SlackReactionRow],
) -> Result<u64, Box<dyn std::error::Error>> {
    if rows.is_empty() {
        return Ok(0);
    }
    let mut touched: Vec<(String, i64)> = rows
        .iter()
        .map(|r| (r.channel_id.clone(), r.message_ts as i64))
        .collect();
    touched.sort();
    touched.dedup();

    let mut tx = pool.begin().await?;
    for chunk in touched.chunks(INSERT_CHUNK) {
        let ids: Vec<String> = chunk.iter().map(|(id, _)| id.clone()).collect();
        let tss: Vec<i64> = chunk.iter().map(|(_, ts)| *ts).collect();
        sqlx::query(
            "DELETE FROM slack_reactions r
             USING unnest($1::text[], $2::bigint[]) AS t(channel_id, message_ts)
             WHERE r.channel_id = t.channel_id AND r.message_ts = t.message_ts",
        )
        .bind(&ids)
        .bind(&tss)
        .execute(&mut *tx)
        .await?;
    }
    for chunk in rows.chunks(INSERT_CHUNK) {
        let mut sql = String::from(
            "INSERT INTO slack_reactions (channel_id, message_ts, emoji, user_id) VALUES ",
        );
        sql.push_str(&placeholders(chunk.len(), 4));
        sql.push_str(" ON CONFLICT (channel_id, message_ts, emoji, user_id) DO NOTHING");
        let mut q = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()));
        for row in chunk {
            q = q
                .bind(&row.channel_id)
                .bind(row.message_ts as i64)
                .bind(&row.emoji)
                .bind(&row.user_id);
        }
        q.execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(rows.len() as u64)
}

pub async fn get_known_channel_ids(
    pool: &PgPool,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let rows: Vec<String> =
        sqlx::query_scalar("SELECT channel_id FROM slack_channels WHERE channel_id NOT IN (SELECT slack_channel_id FROM blacklisted_channels) ORDER BY channel_id")
            .fetch_all(pool)
            .await?;
    Ok(rows)
}

pub async fn get_existing_users(
    pool: &PgPool,
) -> Result<HashMap<String, SlackUserRow>, Box<dyn std::error::Error>> {
    let rows = sqlx::query(
        "SELECT user_id, merged_name, display_name, real_name, username, email, \
         title, status_text, status_emoji, tz, tz_label, locale, pfp, updated, \
         is_bot, is_deleted, is_admin, is_owner, is_restricted, is_app_user \
         FROM users",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let user = SlackUserRow {
                user_id: row.get("user_id"),
                merged_name: row.get("merged_name"),
                display_name: row.get("display_name"),
                real_name: row.get("real_name"),
                username: row.get("username"),
                email: row.get("email"),
                title: row.get("title"),
                status_text: row.get("status_text"),
                status_emoji: row.get("status_emoji"),
                tz: row.get("tz"),
                tz_label: row.get("tz_label"),
                locale: row.get("locale"),
                pfp: row.get("pfp"),
                updated: row.get::<i64, _>("updated").max(0) as u64,
                is_bot: u8::from(row.get::<i16, _>("is_bot") != 0),
                is_deleted: u8::from(row.get::<i16, _>("is_deleted") != 0),
                is_admin: u8::from(row.get::<i16, _>("is_admin") != 0),
                is_owner: u8::from(row.get::<i16, _>("is_owner") != 0),
                is_restricted: u8::from(row.get::<i16, _>("is_restricted") != 0),
                is_app_user: u8::from(row.get::<i16, _>("is_app_user") != 0),
            };
            (user.user_id.clone(), user)
        })
        .collect())
}

pub async fn get_max_message_ts(
    pool: &PgPool,
    channel_id: &str,
) -> Result<Option<u64>, Box<dyn std::error::Error>> {
    let row: Option<Option<i64>> =
        sqlx::query_scalar("SELECT max(m.message_ts) FROM slack_messages m JOIN slack_channels c ON c.internal_id = m.channel_id WHERE c.channel_id = $1")
            .bind(channel_id)
            .fetch_optional(pool)
            .await?;
    Ok(row.flatten().map(|v| v.max(0) as u64))
}

pub async fn get_scraped_channel_ids(
    pool: &PgPool,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let rows: Vec<String> = sqlx::query_scalar("SELECT channel_id FROM scraped_channels")
        .fetch_all(pool)
        .await?;
    Ok(rows)
}

pub async fn mark_channels_scraped(
    pool: &PgPool,
    channel_ids: &[String],
) -> Result<(), Box<dyn std::error::Error>> {
    if channel_ids.is_empty() {
        return Ok(());
    }
    for chunk in channel_ids.chunks(INSERT_CHUNK) {
        let mut sql = String::from("INSERT INTO scraped_channels (channel_id) VALUES ");
        sql.push_str(&placeholders(chunk.len(), 1));
        sql.push_str(" ON CONFLICT (channel_id) DO NOTHING");
        let mut q = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()));
        for id in chunk {
            q = q.bind(id);
        }
        q.execute(pool).await?;
    }
    tracing::info!("Recorded {} channels as scraped", channel_ids.len());
    Ok(())
}

pub async fn mark_channel_scraped(
    pool: &PgPool,
    channel_id: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query(
        "INSERT INTO scraped_channels (channel_id) VALUES ($1) ON CONFLICT (channel_id) DO NOTHING",
    )
    .bind(channel_id)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn backfill_scraped_channels(pool: &PgPool) -> Result<(), Box<dyn std::error::Error>> {
    let initialized: Option<i16> =
        sqlx::query_scalar("SELECT done FROM backfill_meta WHERE name = 'scraped_channels'")
            .fetch_optional(pool)
            .await?;
    if initialized == Some(1) {
        return Ok(());
    }
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT channel_id FROM (
            SELECT channel_id FROM scrape_checkpoints WHERE fully_scraped = 1
            UNION
            SELECT DISTINCT c.channel_id FROM slack_messages m JOIN slack_channels c ON c.internal_id = m.channel_id
        ) s
        WHERE channel_id NOT IN (SELECT channel_id FROM scraped_channels)",
    )
    .fetch_all(pool)
    .await?;

    if ids.is_empty() {
        sqlx::query(
            "INSERT INTO backfill_meta (name, done) VALUES ('scraped_channels', 1)
             ON CONFLICT (name) DO UPDATE SET done = EXCLUDED.done",
        )
        .execute(pool)
        .await?;
        return Ok(());
    }

    tracing::info!(
        "Backfilling {} previously-scraped channels into scraped_channels",
        ids.len()
    );
    mark_channels_scraped(pool, &ids).await?;
    sqlx::query(
        "INSERT INTO backfill_meta (name, done) VALUES ('scraped_channels', 1)
         ON CONFLICT (name) DO UPDATE SET done = EXCLUDED.done",
    )
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn is_fully_scraped(
    pool: &PgPool,
    channel_id: &str,
) -> Result<bool, Box<dyn std::error::Error>> {
    let count: Option<i64> = sqlx::query_scalar(
        "SELECT 1 FROM scrape_checkpoints WHERE channel_id = $1 AND fully_scraped = 1",
    )
    .bind(channel_id)
    .fetch_optional(pool)
    .await?;
    Ok(count.is_some())
}

pub async fn mark_fully_scraped(
    pool: &PgPool,
    channel_id: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query(
        "INSERT INTO scrape_checkpoints (channel_id, fully_scraped) VALUES ($1, 1)
         ON CONFLICT (channel_id) DO UPDATE SET fully_scraped = EXCLUDED.fully_scraped",
    )
    .bind(channel_id)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn clear_fully_scraped(
    pool: &PgPool,
    channel_id: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query("UPDATE scrape_checkpoints SET fully_scraped = 0 WHERE channel_id = $1")
        .bind(channel_id)
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn get_thread_rescan_at(
    pool: &PgPool,
    channel_id: &str,
) -> Result<u64, Box<dyn std::error::Error>> {
    let timestamp: Option<i64> =
        sqlx::query_scalar("SELECT thread_rescan_at FROM scrape_checkpoints WHERE channel_id = $1")
            .bind(channel_id)
            .fetch_optional(pool)
            .await?;
    Ok(timestamp.unwrap_or(0).max(0) as u64)
}

pub async fn mark_thread_rescan(
    pool: &PgPool,
    channel_id: &str,
    timestamp: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query(
        "INSERT INTO scrape_checkpoints (channel_id, fully_scraped, thread_rescan_at)
         VALUES ($1, 0, $2)
         ON CONFLICT (channel_id) DO UPDATE SET thread_rescan_at = EXCLUDED.thread_rescan_at",
    )
    .bind(channel_id)
    .bind(timestamp as i64)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn get_archived_channel_ids(
    pool: &PgPool,
    channel_ids: &[String],
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    if channel_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(
        "SELECT channel_id FROM slack_channels WHERE channel_id = ANY($1) AND is_archived = 1",
    )
    .bind(channel_ids)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.get(0)).collect())
}

pub async fn get_archived_scraped_channel_ids(
    pool: &PgPool,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let rows = sqlx::query(
        "SELECT c.channel_id
         FROM slack_channels c
         JOIN scrape_checkpoints s ON s.channel_id = c.channel_id
         WHERE c.is_archived = 1 AND s.fully_scraped = 1",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.get(0)).collect())
}

pub async fn is_thread_fully_scraped(
    pool: &PgPool,
    channel_id: &str,
    thread_ts: &str,
) -> Result<bool, Box<dyn std::error::Error>> {
    let row: Option<i16> = sqlx::query_scalar(
        "SELECT fully_scraped FROM thread_checkpoints WHERE channel_id = $1 AND thread_ts = $2",
    )
    .bind(channel_id)
    .bind(thread_ts)
    .fetch_optional(pool)
    .await?;
    Ok(row == Some(1))
}

pub async fn mark_thread_fully_scraped(
    pool: &PgPool,
    channel_id: &str,
    thread_ts: &str,
    latest_reply_ts: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query(
        "INSERT INTO thread_checkpoints
             (channel_id, thread_ts, fully_scraped, latest_reply_ts)
         VALUES ($1, $2, 1, $3)
         ON CONFLICT (channel_id, thread_ts) DO UPDATE SET
             fully_scraped = EXCLUDED.fully_scraped,
             latest_reply_ts = EXCLUDED.latest_reply_ts",
    )
    .bind(channel_id)
    .bind(thread_ts)
    .bind(latest_reply_ts as i64)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn get_thread_high_water_mark(
    pool: &PgPool,
    channel_id: &str,
    thread_ts: &str,
) -> Result<Option<u64>, Box<dyn std::error::Error>> {
    let stored: Option<i64> = sqlx::query_scalar(
        "SELECT latest_reply_ts FROM thread_checkpoints
         WHERE channel_id = $1 AND thread_ts = $2",
    )
    .bind(channel_id)
    .bind(thread_ts)
    .fetch_optional(pool)
    .await?;
    if let Some(timestamp) = stored.filter(|&timestamp| timestamp > 0) {
        return Ok(Some(timestamp as u64));
    }
    get_max_thread_reply_ts(pool, channel_id, thread_ts).await
}

pub async fn get_thread_activities(
    pool: &PgPool,
    channel_id: &str,
    thread_ts: &[String],
) -> Result<HashMap<String, (bool, i64, u64)>, Box<dyn std::error::Error>> {
    if thread_ts.is_empty() {
        return Ok(HashMap::new());
    }
    let rows: Vec<(String, i16, i64, i64)> = sqlx::query_as(
        "SELECT thread_ts, fully_scraped, slack_reply_count, slack_latest_reply_ts
         FROM thread_checkpoints
         WHERE channel_id = $1 AND thread_ts = ANY($2)",
    )
    .bind(channel_id)
    .bind(thread_ts)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(ts, fully_scraped, reply_count, latest_reply)| {
            (
                ts,
                (fully_scraped == 1, reply_count, latest_reply.max(0) as u64),
            )
        })
        .collect())
}

pub async fn upsert_thread_activities(
    pool: &PgPool,
    channel_id: &str,
    activities: &[(String, i64, u64)],
) -> Result<(), Box<dyn std::error::Error>> {
    if activities.is_empty() {
        return Ok(());
    }
    let timestamps: Vec<String> = activities.iter().map(|(ts, _, _)| ts.clone()).collect();
    let reply_counts: Vec<i64> = activities.iter().map(|(_, count, _)| *count).collect();
    let latest_replies: Vec<i64> = activities.iter().map(|(_, _, ts)| *ts as i64).collect();
    sqlx::query(
        "INSERT INTO thread_checkpoints
             (channel_id, thread_ts, fully_scraped, latest_reply_ts,
              slack_reply_count, slack_latest_reply_ts)
         SELECT $1, thread_ts, 0, 0, reply_count, latest_reply_ts
         FROM unnest($2::text[], $3::bigint[], $4::bigint[])
              AS activity(thread_ts, reply_count, latest_reply_ts)
         ON CONFLICT (channel_id, thread_ts) DO UPDATE SET
             slack_reply_count = EXCLUDED.slack_reply_count,
             slack_latest_reply_ts = EXCLUDED.slack_latest_reply_ts",
    )
    .bind(channel_id)
    .bind(&timestamps)
    .bind(&reply_counts)
    .bind(&latest_replies)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn get_max_thread_reply_ts(
    pool: &PgPool,
    channel_id: &str,
    thread_ts: &str,
) -> Result<Option<u64>, Box<dyn std::error::Error>> {
    let row: Option<Option<i64>> = sqlx::query_scalar(
        "SELECT max(m.message_ts) FROM slack_messages m JOIN slack_channels c ON c.internal_id = m.channel_id WHERE c.channel_id = $1 AND m.thread_ts = $2",
    )
    .bind(channel_id)
    .bind(slack_ts_to_micros(thread_ts) as i64)
    .fetch_optional(pool)
    .await?;
    Ok(row.flatten().map(|v| v.max(0) as u64))
}

/// Distinct thread roots for a channel, used by the thread-reply recovery pass.
pub async fn get_thread_roots(
    pool: &PgPool,
    channel_id: &str,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let rows: Vec<i64> = sqlx::query_scalar(
        "SELECT DISTINCT thread_ts FROM slack_messages m JOIN slack_channels c ON c.internal_id = m.channel_id \
         WHERE c.channel_id = $1 AND thread_ts IS NOT NULL",
    )
    .bind(channel_id)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|ts| micros_to_slack_ts(ts.max(0) as u64))
        .collect())
}

/// The channel id to resume the incremental sweep from.
pub async fn get_sweep_resume(pool: &PgPool) -> Result<Option<String>, Box<dyn std::error::Error>> {
    let row: Option<String> =
        sqlx::query_scalar("SELECT resume_channel FROM scrape_sweep WHERE id = 1")
            .fetch_optional(pool)
            .await?;
    Ok(row.filter(|r| !r.is_empty()))
}

/// Records the current sweep position as the last fully-processed channel.
pub async fn set_sweep_resume(
    pool: &PgPool,
    channel_id: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query(
        "INSERT INTO scrape_sweep (id, resume_channel, updated) VALUES (1, $1, now())
         ON CONFLICT (id) DO UPDATE SET resume_channel = EXCLUDED.resume_channel, updated = now()",
    )
    .bind(channel_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Clears the resume cursor so the next sweep starts fresh from the start.
pub async fn clear_sweep_resume(pool: &PgPool) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query(
        "INSERT INTO scrape_sweep (id, resume_channel, updated) VALUES (1, '', now())
         ON CONFLICT (id) DO UPDATE SET resume_channel = '', updated = now()",
    )
    .execute(pool)
    .await?;
    Ok(())
}
