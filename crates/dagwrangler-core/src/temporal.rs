//! Deterministic UTC temporal conversion, parsing, truncation, diff, and formatting helpers.

use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, NaiveTime, Timelike};

use crate::error::CoreError;

pub const MICROS_PER_SECOND: i64 = 1_000_000;
pub const MICROS_PER_MINUTE: i64 = 60 * MICROS_PER_SECOND;
pub const MICROS_PER_HOUR: i64 = 3_600 * MICROS_PER_SECOND;
pub const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SECOND;
const UNIX_EPOCH_CE_DAYS: i32 = 719_163;

/// Converts days since 1970-01-01 to a [`NaiveDate`].
pub fn days_to_naive_date(days: i32) -> Option<NaiveDate> {
    days.checked_add(UNIX_EPOCH_CE_DAYS)
        .and_then(NaiveDate::from_num_days_from_ce_opt)
}

/// Converts a [`NaiveDate`] to days since 1970-01-01.
pub fn naive_date_to_days(date: NaiveDate) -> i32 {
    date.num_days_from_ce() - UNIX_EPOCH_CE_DAYS
}

/// Converts UTC microseconds since Unix epoch to a [`NaiveDateTime`].
pub fn micros_to_naive_datetime(us: i64) -> Option<NaiveDateTime> {
    let secs = us.div_euclid(MICROS_PER_SECOND);
    let rem_us = us.rem_euclid(MICROS_PER_SECOND) as u32;
    DateTime::from_timestamp(secs, rem_us * 1_000).map(|dt| dt.naive_utc())
}

/// Converts a [`NaiveDateTime`] (interpreted as UTC) to microseconds since Unix epoch.
pub fn naive_datetime_to_micros(dt: NaiveDateTime) -> i64 {
    dt.and_utc().timestamp_micros()
}

/// Formats days since epoch as ISO-8601 `YYYY-MM-DD`.
pub fn format_date_days(days: i32) -> String {
    match days_to_naive_date(days) {
        Some(d) => d.format("%Y-%m-%d").to_string(),
        None => days.to_string(),
    }
}

/// Formats UTC microseconds as `YYYY-MM-DD HH:MM:SS` (with fractional seconds only when non-zero).
pub fn format_timestamp_micros(us: i64) -> String {
    match micros_to_naive_datetime(us) {
        Some(dt) => {
            let base = dt.format("%Y-%m-%d %H:%M:%S").to_string();
            let frac_us = dt.and_utc().timestamp_subsec_micros();
            if frac_us == 0 {
                base
            } else {
                let frac = format!("{frac_us:06}");
                let trimmed = frac.trim_end_matches('0');
                format!("{base}.{trimmed}")
            }
        }
        None => us.to_string(),
    }
}

/// Parses a date string into days since 1970-01-01 using an optional `strftime` format.
pub fn parse_date_str(raw: &str, fmt: Option<&str>) -> Option<i32> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    if let Some(pattern) = fmt {
        if let Ok(d) = NaiveDate::parse_from_str(s, pattern) {
            return Some(naive_date_to_days(d));
        }
        if let Ok(dt) = NaiveDateTime::parse_from_str(s, pattern) {
            return Some(naive_date_to_days(dt.date()));
        }
        return None;
    }
    for pattern in ["%Y-%m-%d", "%Y/%m/%d"] {
        if let Ok(d) = NaiveDate::parse_from_str(s, pattern) {
            return Some(naive_date_to_days(d));
        }
    }
    for pattern in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
    ] {
        if let Ok(dt) = NaiveDateTime::parse_from_str(s, pattern) {
            return Some(naive_date_to_days(dt.date()));
        }
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Some(naive_date_to_days(dt.naive_utc().date()));
    }
    None
}

/// Parses a timestamp/date string into UTC microseconds since Unix epoch.
pub fn parse_timestamp_str(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Some(dt.naive_utc().and_utc().timestamp_micros());
    }
    for pattern in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
    ] {
        if let Ok(dt) = NaiveDateTime::parse_from_str(s, pattern) {
            return Some(naive_datetime_to_micros(dt));
        }
    }
    for pattern in ["%Y-%m-%d", "%Y/%m/%d"] {
        if let Ok(d) = NaiveDate::parse_from_str(s, pattern) {
            let dt = NaiveDateTime::new(d, NaiveTime::MIN);
            return Some(naive_datetime_to_micros(dt));
        }
    }
    None
}

/// Truncates a date (days since epoch) to `day`, `week` (ISO Monday), `month`, `quarter`, or `year`.
pub fn date_trunc_days(days: i32, unit: &str) -> Result<i32, CoreError> {
    let Some(d) = days_to_naive_date(days) else {
        return Err(CoreError::InvalidArgument(format!(
            "date value out of range: {days}"
        )));
    };
    let truncated = match unit {
        "day" => d,
        "week" => {
            let offset = i64::from(d.weekday().num_days_from_monday());
            d - chrono::Duration::days(offset)
        }
        "month" => NaiveDate::from_ymd_opt(d.year(), d.month(), 1)
            .ok_or_else(|| CoreError::InvalidArgument("invalid truncated month date".into()))?,
        "quarter" => {
            let q_month = ((d.month() - 1) / 3) * 3 + 1;
            NaiveDate::from_ymd_opt(d.year(), q_month, 1).ok_or_else(|| {
                CoreError::InvalidArgument("invalid truncated quarter date".into())
            })?
        }
        "year" => NaiveDate::from_ymd_opt(d.year(), 1, 1)
            .ok_or_else(|| CoreError::InvalidArgument("invalid truncated year date".into()))?,
        other => {
            return Err(CoreError::InvalidArgument(format!(
                "unsupported date_trunc unit '{other}'; expected day, week, month, quarter, or year"
            )))
        }
    };
    Ok(naive_date_to_days(truncated))
}

/// Extracts `year`, `quarter`, `month`, `day`, `hour`, `minute`, or `second` from UTC microseconds.
pub fn date_part_from_micros(us: i64, part: &str) -> Result<i64, CoreError> {
    let Some(dt) = micros_to_naive_datetime(us) else {
        return Err(CoreError::InvalidArgument(format!(
            "timestamp value out of range: {us}"
        )));
    };
    match part {
        "year" => Ok(i64::from(dt.year())),
        "quarter" => Ok(i64::from((dt.month() - 1) / 3 + 1)),
        "month" => Ok(i64::from(dt.month())),
        "day" => Ok(i64::from(dt.day())),
        "hour" => Ok(i64::from(dt.hour())),
        "minute" => Ok(i64::from(dt.minute())),
        "second" => Ok(i64::from(dt.second())),
        other => Err(CoreError::InvalidArgument(format!(
            "unsupported date_part '{other}'; expected year, quarter, month, day, hour, minute, or second"
        ))),
    }
}

/// Computes `end - start` in `day`, `hour`, `minute`, or `second` units.
pub fn date_diff_values(
    end_us: i64,
    start_us: i64,
    end_days: i32,
    start_days: i32,
    unit: &str,
) -> Result<i64, CoreError> {
    let diff_us = end_us - start_us;
    match unit {
        "day" => Ok(i64::from(end_days) - i64::from(start_days)),
        "hour" => Ok(diff_us / MICROS_PER_HOUR),
        "minute" => Ok(diff_us / MICROS_PER_MINUTE),
        "second" => Ok(diff_us / MICROS_PER_SECOND),
        other => Err(CoreError::InvalidArgument(format!(
            "unsupported date_diff unit '{other}'; expected day, hour, minute, or second"
        ))),
    }
}

/// Formats days-since-epoch using a `strftime` format string.
pub fn format_date_with(days: i32, fmt: &str) -> Option<String> {
    days_to_naive_date(days).map(|d| d.format(fmt).to_string())
}

/// Formats UTC microseconds using a `strftime` format string.
pub fn format_timestamp_with(us: i64, fmt: &str) -> Option<String> {
    micros_to_naive_datetime(us).map(|dt| dt.format(fmt).to_string())
}
