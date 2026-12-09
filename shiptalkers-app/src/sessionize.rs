//! Slack Time sessionizer used by ranking, reports, and the stats bot card.

/// Sessionizer parameters shared by the SQL queries and this reference implementation.
pub const SESSION_GAP_BOUNDARY_SECS: u64 = 2100;
pub const MESSAGE_TYPING_CHARS_PER_SEC: u64 = 5;
pub const MESSAGE_READ_OVERHEAD_SECS: u64 = 10;
pub const SESSION_MAX_SECS: u64 = 43200;

/// Per-user metrics produced by `sessionize`.
pub struct SessionStats {
    pub total_seconds: u64,
    pub longest_seconds: u64,
    pub session_count: u64,
    pub day_count: u64,
}

/// Reference implementation of the SQL sessionizer; the tests here are the spec.
///
/// Events are `(timestamp_seconds, chars)`.
/// Each session's credit is its span plus the first message's typing and reading time, capped at `SESSION_MAX_SECS`.
pub fn sessionize(events: &[(u64, u64)]) -> SessionStats {
    let mut events = events.to_vec();
    events.sort_unstable();

    let mut merged: Vec<(u64, u64, u64)> = Vec::new();
    for &(t, chars) in &events {
        match merged.last_mut() {
            Some((last_ts, last_chars, last_msgs)) if *last_ts == t => {
                *last_chars += chars;
                *last_msgs += 1;
            }
            _ => merged.push((t, chars, 1)),
        }
    }

    let mut sessions: Vec<(u64, u64, u64, u64)> = Vec::new();
    let mut start = None;
    let mut prev = 0;
    for &(t, chars, msgs) in &merged {
        match start {
            None => start = Some((t, chars, msgs)),
            Some((s, first_chars, first_msgs)) => {
                if t - prev > SESSION_GAP_BOUNDARY_SECS {
                    sessions.push((s, prev, first_chars, first_msgs));
                    start = Some((t, chars, msgs));
                }
            }
        }
        prev = t;
    }
    if let Some((s, first_chars, first_msgs)) = start {
        sessions.push((s, prev, first_chars, first_msgs));
    }

    let mut total_seconds = 0u64;
    let mut longest_seconds = 0u64;
    let mut min_start = u64::MAX;
    let mut max_start = 0u64;
    for &(s, e, first_chars, first_msgs) in &sessions {
        let first_duration = first_chars.div_ceil(MESSAGE_TYPING_CHARS_PER_SEC)
            + first_msgs * MESSAGE_READ_OVERHEAD_SECS;
        let secs = (e - s + first_duration).min(SESSION_MAX_SECS);
        total_seconds += secs;
        longest_seconds = longest_seconds.max(secs);
        min_start = min_start.min(s);
        max_start = max_start.max(s);
    }

    let day_count = if sessions.is_empty() {
        0
    } else {
        (max_start / 86400).saturating_sub(min_start / 86400) + 1
    };

    SessionStats {
        total_seconds,
        longest_seconds,
        session_count: sessions.len() as u64,
        day_count,
    }
}
