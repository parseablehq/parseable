/*
 * Parseable Server (C) 2022 - 2025 Parseable, Inc.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 *
 */

use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, TimeDelta, TimeZone, Timelike, Utc};

pub const DATE_BIN_EPOCH_ANCHOR: &str = "1970-01-01 00:00:00+00";

#[derive(Debug, thiserror::Error)]
pub enum TimeParseError {
    #[error("Parsing humantime")]
    HumanTime(#[from] humantime::DurationError),
    #[error("Out of Range")]
    OutOfRange(#[from] chrono::OutOfRangeError),
    #[error("Error parsing time: {0}")]
    Chrono(#[from] chrono::ParseError),
    #[error("Invalid start time: {0}")]
    InvalidStartTime(#[source] TimeExpressionError),
    #[error("Invalid end time: {0}")]
    InvalidEndTime(#[source] TimeExpressionError),
    #[error("Start time cannot be greater than the end time")]
    StartTimeAfterEndTime,
}

#[derive(Debug, thiserror::Error)]
pub enum TimeExpressionError {
    #[error("unsupported time expression `{0}`; expected RFC 3339, `now`, or `now+/-<duration>`")]
    Invalid(String),
    #[error("time expression `{0}` is outside the supported range")]
    OutOfRange(String),
}

#[derive(Debug, thiserror::Error)]
pub enum TimeBinError {
    #[error("num_bins must be greater than 0")]
    InvalidNumBins,
    #[error("time bin interval is out of range")]
    IntervalOutOfRange,
}

type Prefix = String;

#[derive(Clone, Copy)]
struct TimeBounds {
    start_date: NaiveDate,
    start_hour: u32,
    start_minute: u32,
    end_date: NaiveDate,
    end_hour: u32,
    end_minute: u32,
}

impl TimeBounds {
    fn spans_full_day(&self) -> bool {
        self.end_hour.saturating_sub(self.start_hour) >= 24
            || (self.start_hour == 0
                && self.start_minute == 0
                && self.end_hour == 23
                && self.end_minute == 60)
    }
}

/// Represents a range of time with a start and end point.
#[derive(Debug, Clone)]
pub struct TimeRange {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
}

pub fn count_api_bin_interval(start: &DateTime<Utc>, end: &DateTime<Utc>) -> &'static str {
    let dur = end.signed_duration_since(*start);

    if dur.num_minutes() <= 60 * 5 {
        "1m"
    } else if dur.num_minutes() <= 60 * 24 {
        "5m"
    } else if dur.num_minutes() < 60 * 24 * 10 {
        "1h"
    } else {
        "1d"
    }
}

pub fn interval_for_num_bins(
    start: &DateTime<Utc>,
    end: &DateTime<Utc>,
    num_bins: u64,
) -> Result<String, TimeBinError> {
    if num_bins == 0 {
        return Err(TimeBinError::InvalidNumBins);
    }

    let total_seconds = end.signed_duration_since(*start).num_seconds().max(1) as u64;
    let bin_seconds = (total_seconds / num_bins).max(1);
    Ok(format!("{bin_seconds} seconds"))
}

pub fn expected_time_bins(
    time_range: &TimeRange,
    num_bins: u64,
) -> Result<Vec<(String, String)>, TimeBinError> {
    if num_bins == 0 {
        return Err(TimeBinError::InvalidNumBins);
    }

    let total_seconds = time_range
        .end
        .signed_duration_since(time_range.start)
        .num_seconds()
        .max(1) as u64;
    let bin_seconds = (total_seconds / num_bins).max(1);
    let bin_seconds_i64 =
        i64::try_from(bin_seconds).map_err(|_| TimeBinError::IntervalOutOfRange)?;
    let first_bin_start =
        time_range.start.timestamp().div_euclid(bin_seconds_i64) * bin_seconds_i64;
    let first_bin_start =
        DateTime::from_timestamp(first_bin_start, 0).ok_or(TimeBinError::IntervalOutOfRange)?;

    let seconds_to_cover = time_range.end.timestamp() - first_bin_start.timestamp();
    let bins_to_cover_range = (seconds_to_cover + bin_seconds_i64 - 1) / bin_seconds_i64;
    let bins_to_cover_range =
        u64::try_from(bins_to_cover_range).map_err(|_| TimeBinError::IntervalOutOfRange)?;

    (0..bins_to_cover_range)
        .map(|i| {
            let offset = i64::try_from(i)
                .ok()
                .and_then(|i| i.checked_mul(bin_seconds_i64))
                .ok_or(TimeBinError::IntervalOutOfRange)?;
            let bin_start = first_bin_start
                .checked_add_signed(chrono::Duration::seconds(offset))
                .ok_or(TimeBinError::IntervalOutOfRange)?;
            let next_bin_start = bin_start
                .checked_add_signed(chrono::Duration::seconds(bin_seconds_i64))
                .ok_or(TimeBinError::IntervalOutOfRange)?;
            let bin_end = next_bin_start.min(time_range.end);
            Ok((bin_start.to_rfc3339(), bin_end.to_rfc3339()))
        })
        .collect()
}

pub fn match_time_bin_key(sql_bin_start: &str, expected_bins: &[(String, String)]) -> String {
    let has_timezone = sql_bin_start.ends_with('Z')
        || DateTime::parse_from_rfc3339(sql_bin_start).is_ok()
        || sql_bin_start
            .rsplit_once(['+', '-'])
            .is_some_and(|(_, suffix)| {
                suffix.len() == 5 && suffix.as_bytes().get(2) == Some(&b':')
            });
    let normalized = if !has_timezone {
        format!("{sql_bin_start}+00:00")
    } else {
        sql_bin_start.to_string()
    };

    if let Ok(sql_ts) = DateTime::parse_from_rfc3339(&normalized) {
        let sql_ts = sql_ts.with_timezone(&Utc);
        for (bs, _) in expected_bins {
            if let Ok(expected_ts) = DateTime::parse_from_rfc3339(bs) {
                let expected_ts = expected_ts.with_timezone(&Utc);
                if (sql_ts - expected_ts).num_seconds().abs() <= 1 {
                    return bs.clone();
                }
            }
        }
    }

    sql_bin_start.to_string()
}

impl TimeRange {
    pub fn new(start: DateTime<Utc>, end: DateTime<Utc>) -> Self {
        TimeRange { start, end }
    }

    /// Parses human-readable time strings into a `TimeRange` object.
    ///
    /// # Arguments
    /// - `start_time`: A human-readable duration (e.g., `"15m"`, equivalent to `"now-15m"`),
    ///   a relative expression, or an RFC 3339 formatted timestamp.
    /// - `end_time`: `"now"`, a relative expression (e.g., `"now-2m"`), or an RFC 3339
    ///   formatted timestamp.
    ///
    /// # Errors
    /// - `TimeParseError::StartTimeAfterEndTime`: Returned when the parsed start time is later than the end time.
    /// - Any error that might occur during parsing of durations or RFC 3339 timestamps.
    ///
    /// # Example
    /// ```ignore
    /// let range = TimeRange::parse_human_time("2 hours", "now");
    /// let range = TimeRange::parse_human_time("15m", "2023-01-01T15:00:00Z");
    /// let range = TimeRange::parse_human_time("now-15m", "2023-01-01T15:00:00Z");
    /// let range = TimeRange::parse_human_time("2023-01-01T12:00:00Z", "now-2m");
    /// let range = TimeRange::parse_human_time("2023-01-01T12:00:00Z", "2023-01-01T15:00:00Z");
    /// ```
    pub fn parse_human_time(start_time: &str, end_time: &str) -> Result<Self, TimeParseError> {
        Self::parse_human_time_at(start_time, end_time, Utc::now())
    }

    pub(crate) fn parse_human_time_at(
        start_time: &str,
        end_time: &str,
        now: DateTime<Utc>,
    ) -> Result<Self, TimeParseError> {
        let (start, end) = Self::resolve_bounds(start_time, end_time, now)?;

        // Truncate seconds, milliseconds, and nanoseconds to zero
        // to ensure that the time range is aligned to the minute
        Ok(Self {
            start: truncate_to_minute(start),
            end: truncate_to_minute(end),
        })
    }

    /// Resolves the time range of a row query: SQL over HTTP and Flight, PromQL
    /// scans and the query tools.
    ///
    /// It accepts and rejects the same input as [`Self::parse_human_time`], and
    /// truncates the start to its minute in the same way. Only the end differs,
    /// and only when it is in the current minute or later. Such an end is
    /// rounded up to the next minute boundary, so that rows of the current
    /// minute are inside `[start, end)`, when it is
    ///
    /// - written relative to the clock (`now`, `now-10s`, `now+2m`), or
    /// - a timestamp that is not on a minute boundary, such as a caller's own
    ///   clock.
    ///
    /// A timestamp on a minute boundary is the bound, whichever minute it names.
    /// `("5m", "now")` at `12:34:45` is `[12:29:00, 12:35:00)` here and
    /// `[12:29:00, 12:34:00)` from `parse_human_time`. See [`query_end_bound`].
    ///
    /// The result is always minute-aligned, so resolving it a second time, at
    /// any later moment and on any node, gives the same range.
    ///
    /// A start and end written in the wrong order inside one minute are accepted,
    /// as they are by `parse_human_time`.
    ///
    /// Use `parse_human_time` where the length of the range matters: the bin
    /// geometry of the counts API (`("5h", "now")` is 300 minutes there and 301
    /// here) and the window of a SQL alert.
    pub fn parse_query_time(start_time: &str, end_time: &str) -> Result<Self, TimeParseError> {
        Self::parse_query_time_at(start_time, end_time, Utc::now())
    }

    pub(crate) fn parse_query_time_at(
        start_time: &str,
        end_time: &str,
        now: DateTime<Utc>,
    ) -> Result<Self, TimeParseError> {
        let (start, end) = Self::resolve_bounds(start_time, end_time, now)?;
        // `parse_time_expression` reads exactly these as relative to `now`.
        let end = if end_time.trim().starts_with("now") {
            relative_query_end_bound(end, now)
        } else {
            query_end_bound(end, now)
        }
        .ok_or_else(|| {
            TimeParseError::InvalidEndTime(TimeExpressionError::OutOfRange(
                end_time.trim().to_string(),
            ))
        })?;

        Ok(Self {
            start: truncate_to_minute(start),
            end,
        })
    }

    /// Both bounds as written, before any rounding. A start whose minute is
    /// after the end's minute is rejected.
    fn resolve_bounds(
        start_time: &str,
        end_time: &str,
        now: DateTime<Utc>,
    ) -> Result<(DateTime<Utc>, DateTime<Utc>), TimeParseError> {
        let start = parse_start_time_expression(start_time, now)
            .map_err(TimeParseError::InvalidStartTime)?;
        let end = parse_time_expression(end_time, now).map_err(TimeParseError::InvalidEndTime)?;

        if truncate_to_minute(start) > truncate_to_minute(end) {
            return Err(TimeParseError::StartTimeAfterEndTime);
        }

        Ok((start, end))
    }

    /// Generates prefixes for the time period, e.g:
    /// 1. ("2022-06-11T23:00:01+00:00", "2022-06-12T01:59:59+00:00") => ["date=2022-06-11/hour=23/", "date=2022-06-12/hour=00/", "date=2022-06-12/hour=01/""]
    /// 2. ("2022-06-11T15:59:00+00:00", "2022-06-11T17:01:00+00:00") => ["date=2022-06-11/hour=15/minute=59/", "date=2022-06-11/hour=16/", "date=2022-06-11/hour=17/minute=00/"]
    pub fn generate_prefixes(self, data_granularity: u32) -> Vec<Prefix> {
        let mut prefixes = vec![];
        let time_bounds = self.calculate_time_bounds();
        let mut current_date = time_bounds.start_date;

        while current_date <= time_bounds.end_date {
            self.process_date(data_granularity, current_date, time_bounds, &mut prefixes);
            let Some(next_date) = current_date.succ_opt() else {
                break;
            };
            current_date = next_date;
        }

        prefixes
    }

    fn calculate_time_bounds(&self) -> TimeBounds {
        TimeBounds {
            start_date: self.start.date_naive(),
            start_hour: self.start.hour(),
            start_minute: self.start.minute(),
            end_date: self.end.date_naive(),
            end_hour: self.end.hour(),
            end_minute: self.end.minute()
                + u32::from(self.end.second() > 0 || self.end.nanosecond() > 0),
        }
    }

    fn process_date(
        &self,
        data_granularity: u32,
        date: NaiveDate,
        bounds: TimeBounds,
        prefixes: &mut Vec<String>,
    ) {
        let prefix = format!("date={date}/");
        let is_start = date == bounds.start_date;
        let is_end = date == bounds.end_date;

        if !is_start && !is_end {
            prefixes.push(prefix);
            return;
        }

        let time_bounds = self.get_time_bounds(is_start, is_end, bounds);
        if time_bounds.spans_full_day() {
            prefixes.push(prefix);
            return;
        }

        self.process_hours(data_granularity, prefix, time_bounds, prefixes);
    }

    fn process_hours(
        &self,
        data_granularity: u32,
        date_prefix: String,
        time_bounds: TimeBounds,
        prefixes: &mut Vec<String>,
    ) {
        for hour in time_bounds.start_hour..=time_bounds.end_hour {
            if hour == 24 {
                break;
            }

            let hour_prefix = format!("{date_prefix}hour={hour:02}/");
            let is_start_hour = hour == time_bounds.start_hour;
            let is_end_hour = hour == time_bounds.end_hour;

            if !is_start_hour && !is_end_hour {
                prefixes.push(hour_prefix);
                continue;
            }

            self.process_minutes(
                data_granularity,
                hour_prefix,
                is_start_hour,
                is_end_hour,
                time_bounds,
                prefixes,
            );
        }
    }

    fn process_minutes(
        &self,
        data_granularity: u32,
        hour_prefix: String,
        is_start_hour: bool,
        is_end_hour: bool,
        mut time_bounds: TimeBounds,
        prefixes: &mut Vec<String>,
    ) {
        if !is_start_hour {
            time_bounds.start_minute = 0;
        }
        if !is_end_hour {
            time_bounds.end_minute = 60;
        };

        if time_bounds.start_minute == time_bounds.end_minute {
            return;
        }

        let (start_block, end_block) = (
            time_bounds.start_minute / data_granularity,
            time_bounds.end_minute / data_granularity,
        );

        let forbidden_block = 60 / data_granularity;
        if end_block - start_block >= forbidden_block {
            prefixes.push(hour_prefix);
            return;
        }

        self.generate_minute_prefixes(
            data_granularity,
            hour_prefix,
            start_block,
            end_block,
            prefixes,
        );
    }

    fn generate_minute_prefixes(
        &self,
        data_granularity: u32,
        hour_prefix: String,
        start_block: u32,
        end_block: u32,
        prefixes: &mut Vec<String>,
    ) {
        let mut push_prefix = |block: u32| {
            if let Ok(minute) = Minute::try_from(block * data_granularity) {
                let prefix = format!("{hour_prefix}minute={}/", minute.to_slot(data_granularity));
                prefixes.push(prefix);
            }
        };

        for block in start_block..end_block {
            push_prefix(block);
        }

        // Handle last block for granularity > 1
        if data_granularity > 1 {
            push_prefix(end_block);
        }
    }

    fn get_time_bounds(
        &self,
        is_start: bool,
        is_end: bool,
        mut time_bounds: TimeBounds,
    ) -> TimeBounds {
        if !is_start {
            time_bounds.start_hour = 0;
            time_bounds.start_minute = 0;
        }

        if !is_end {
            time_bounds.end_hour = 24;
            time_bounds.end_minute = 60;
        }
        time_bounds
    }

    /// Returns a time range of `data_granularity` length which incorporates provided timestamp
    pub fn granularity_range(timestamp: DateTime<Utc>, data_granularity: u32) -> Self {
        let time = timestamp
            .time()
            .with_second(0)
            .and_then(|time| time.with_nanosecond(0))
            .expect("Within expected time range");
        let timestamp = timestamp.with_time(time).unwrap();
        let block_n = timestamp.minute() / data_granularity;
        let block_start = block_n * data_granularity;
        let start = timestamp
            .with_minute(block_start)
            .expect("Within minute range");
        let end = start + TimeDelta::minutes(data_granularity as i64);

        Self { start, end }
    }

    /// Returns true if the provided timestamp is within the timerange
    pub fn contains(&self, time: DateTime<Utc>) -> bool {
        self.start <= time && self.end > time
    }
}

/// Parses an RFC 3339 timestamp or a `now` expression against a fixed reference time.
///
/// Supported relative forms are `now`, `now-<duration>`, and `now+<duration>`.
/// Both range bounds should use the same `now` value so they resolve consistently.
pub fn parse_time_expression(
    value: &str,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>, TimeExpressionError> {
    let value = value.trim();
    if value == "now" {
        return Ok(now);
    }

    if let Some(math) = value.strip_prefix("now") {
        return parse_now_math(value, math, now);
    }

    DateTime::parse_from_rfc3339(value)
        .map(|timestamp| timestamp.with_timezone(&Utc))
        .map_err(|_| TimeExpressionError::Invalid(value.to_string()))
}

/// Parses a start-time expression. A bare duration is shorthand for that duration before `now`.
pub fn parse_start_time_expression(
    value: &str,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>, TimeExpressionError> {
    match parse_time_expression(value, now) {
        Ok(timestamp) => Ok(timestamp),
        Err(TimeExpressionError::Invalid(_)) => {
            let value = value.trim();
            let duration = humantime::parse_duration(value)
                .map_err(|_| TimeExpressionError::Invalid(value.to_string()))?;
            apply_time_offset(value, now, duration, false)
        }
        Err(error) => Err(error),
    }
}

fn parse_now_math(
    expression: &str,
    math: &str,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>, TimeExpressionError> {
    let math = math.trim_start();
    let (add, duration) = match math.as_bytes().first() {
        Some(b'+') => (true, math[1..].trim()),
        Some(b'-') => (false, math[1..].trim()),
        _ => return Err(TimeExpressionError::Invalid(expression.to_string())),
    };
    if duration.is_empty() {
        return Err(TimeExpressionError::Invalid(expression.to_string()));
    }

    let duration = humantime::parse_duration(duration)
        .map_err(|_| TimeExpressionError::Invalid(expression.to_string()))?;
    apply_time_offset(expression, now, duration, add)
}

fn apply_time_offset(
    expression: &str,
    base: DateTime<Utc>,
    duration: std::time::Duration,
    add: bool,
) -> Result<DateTime<Utc>, TimeExpressionError> {
    let duration = chrono::Duration::from_std(duration)
        .map_err(|_| TimeExpressionError::OutOfRange(expression.to_string()))?;
    let timestamp = if add {
        base.checked_add_signed(duration)
    } else {
        base.checked_sub_signed(duration)
    };

    timestamp.ok_or_else(|| TimeExpressionError::OutOfRange(expression.to_string()))
}

/// The exclusive, minute-aligned end bound of a row query whose end is the
/// timestamp `end`, resolved at `now`. `None` if it cannot be represented.
///
/// A row query filters `time < end`. The bound has to sit on a minute boundary
/// for the scan to treat it as exact (`filter_pushdown` in the stream schema
/// provider), which is what lets `LIMIT` reach the scan. Truncating gives such a
/// bound, but for an end in the current minute it cuts off the rows of that
/// minute, which are the newest rows there are. So:
///
/// - An end on a minute boundary is kept, in the past, the present or the
///   future. The caller named the bound, and a range that has been resolved
///   once always ends on one, so resolving it again cannot move it.
/// - Any other end before the current minute is truncated to its minute,
///   exactly as `parse_human_time` does. Historical ranges are not changed.
/// - Any other end in the current minute or later becomes the start of the
///   minute after it. This is a caller's own clock a few milliseconds behind
///   the server's.
///
/// For an end written relative to the clock use [`relative_query_end_bound`].
///
/// The cost of rounding up is that the range can reach up to a minute past the
/// requested end, so rows that arrive within that minute, or rows whose time
/// column is dated ahead of the clock, are included.
pub fn query_end_bound(end: DateTime<Utc>, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let end_minute = truncate_to_minute(end);
    if end == end_minute {
        return Some(end);
    }
    relative_query_end_bound(end, now)
}

/// The exclusive, minute-aligned end bound of a row query whose end was written
/// relative to the clock (`now`, `now-10s`, `now+2m`) and came to `end` at
/// `now`. `None` if it cannot be represented.
///
/// Before the current minute the end is truncated to its minute, as
/// `parse_human_time` does. In the current minute or later it becomes the start
/// of the minute after it, also when it falls exactly on a boundary: `now` at
/// `12:34:00.000` asks for the rows that exist at that instant, which
/// `time < 12:34:00` would leave out.
pub fn relative_query_end_bound(end: DateTime<Utc>, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let end_minute = truncate_to_minute(end);
    if end_minute < truncate_to_minute(now) {
        return Some(end_minute);
    }
    end_minute.checked_add_signed(TimeDelta::minutes(1))
}

/// The first minute boundary at or after `time`. `None` if it cannot be
/// represented.
///
/// A caller that filters exactly in its own SQL sends this as the end of its
/// request, so that the minute-aligned scan covers the last partial minute.
pub fn ceil_to_minute(time: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let minute = truncate_to_minute(time);
    if time == minute {
        return Some(minute);
    }
    minute.checked_add_signed(TimeDelta::minutes(1))
}

pub fn truncate_to_minute(dt: DateTime<Utc>) -> DateTime<Utc> {
    // Get the date and time components we want to keep
    let year = dt.year();
    let month = dt.month();
    let day = dt.day();
    let hour = dt.hour();
    let minute = dt.minute();

    // Create a new DateTime with seconds, milliseconds, and nanoseconds set to 0
    Utc.with_ymd_and_hms(year, month, day, hour, minute, 0)
        .unwrap() // This should never fail with valid components
}

/// Represents a minute value (0-59) and provides methods for converting it to a slot range.
///
/// # Examples
///
/// ```
/// use parseable::utils::time::Minute;
///
/// let minute = Minute::try_from(15).unwrap();
/// assert_eq!(minute.to_slot(10), "10-19");
/// ```
#[derive(Debug, Clone, Copy)]
pub struct Minute {
    block: u32,
}

impl TryFrom<u32> for Minute {
    type Error = u32;

    /// Returns a Minute if block is an acceptable minute value, else returns it as is
    fn try_from(block: u32) -> Result<Self, Self::Error> {
        if block >= 60 {
            return Err(block);
        }

        Ok(Self { block })
    }
}

impl From<NaiveDateTime> for Minute {
    fn from(timestamp: NaiveDateTime) -> Self {
        Self {
            block: timestamp.minute(),
        }
    }
}

impl Minute {
    /// Convert minutes to a slot range
    /// e.g. given minute = 15 and OBJECT_STORE_DATA_GRANULARITY = 10 returns "10-19"
    ///
    /// ### PANICS
    /// If the provided `data_granularity` value isn't cleanly divisble from 60
    pub fn to_slot(self, data_granularity: u32) -> String {
        assert!(60 % data_granularity == 0);
        let block_n = self.block / data_granularity;
        let block_start = block_n * data_granularity;
        if data_granularity == 1 {
            return format!("{block_start:02}");
        }

        let block_end = (block_n + 1) * data_granularity - 1;
        format!("{block_start:02}-{block_end:02}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use chrono::{Duration, SecondsFormat, TimeZone, Utc};
    use rstest::*;

    #[test]
    fn valid_rfc3339_timestamps() {
        let start_time = "2023-01-01T12:00:00Z";
        let end_time = "2023-01-01T13:00:00Z";

        let result = TimeRange::parse_human_time(start_time, end_time);
        let parsed = result.unwrap();

        assert_eq!(
            parsed.start.to_rfc3339_opts(SecondsFormat::Secs, true),
            start_time
        );
        assert_eq!(
            parsed.end.to_rfc3339_opts(SecondsFormat::Secs, true),
            end_time
        );
    }

    #[test]
    fn end_time_now_with_valid_duration() {
        let start_time = "1h";
        let end_time = "now";

        let result = TimeRange::parse_human_time(start_time, end_time);
        let parsed = result.unwrap();

        assert!(parsed.end <= Utc::now());
        assert_eq!(parsed.end - parsed.start, Duration::hours(1));

        let start_time = "30 minutes";
        let end_time = "now";

        let result = TimeRange::parse_human_time(start_time, end_time);
        let parsed = result.unwrap();

        assert!(parsed.end <= Utc::now());
        assert_eq!(parsed.end - parsed.start, Duration::minutes(30));
    }

    #[test]
    fn end_time_now_with_rfc3339_start_time() {
        let start_time = truncate_to_minute(Utc::now() - Duration::hours(1));

        let parsed = TimeRange::parse_human_time(&start_time.to_rfc3339(), "now").unwrap();

        assert_eq!(parsed.start, start_time);
        assert!(parsed.end <= Utc::now());
        assert!(parsed.start <= parsed.end);
    }

    #[test]
    fn mixed_relative_and_rfc3339_bounds() {
        let now = Utc.with_ymd_and_hms(2026, 8, 26, 12, 0, 0).unwrap();

        let relative_start =
            TimeRange::parse_human_time_at("now-15m", "2026-08-26T13:00:00Z", now).unwrap();
        assert_eq!(relative_start.start, now - Duration::minutes(15));
        assert_eq!(
            relative_start.end,
            Utc.with_ymd_and_hms(2026, 8, 26, 13, 0, 0).unwrap()
        );

        let duration_start =
            TimeRange::parse_human_time_at("15m", "2026-08-26T13:00:00Z", now).unwrap();
        assert_eq!(duration_start.start, relative_start.start);
        assert_eq!(duration_start.end, relative_start.end);

        let relative_end =
            TimeRange::parse_human_time_at("2026-08-26T10:00:00Z", "now-2m", now).unwrap();
        assert_eq!(
            relative_end.start,
            Utc.with_ymd_and_hms(2026, 8, 26, 10, 0, 0).unwrap()
        );
        assert_eq!(relative_end.end, now - Duration::minutes(2));

        let future_end =
            TimeRange::parse_human_time_at("2026-08-26T10:00:00Z", "now+2m", now).unwrap();
        assert_eq!(future_end.end, now + Duration::minutes(2));
    }

    /// A time on 2026-08-26.
    fn at(hour: u32, minute: u32, second: u32, millisecond: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 8, 26, hour, minute, second)
            .unwrap()
            + Duration::milliseconds(millisecond)
    }

    #[test]
    fn query_time_rounds_a_live_end_up_to_the_next_minute() {
        let now = at(12, 34, 45, 123);

        let range = TimeRange::parse_query_time_at("5m", "now", now).unwrap();
        assert_eq!(range.start, at(12, 29, 0, 0));
        assert_eq!(range.end, at(12, 35, 0, 0));
        assert!(range.contains(now));
        assert!(range.contains(at(12, 34, 0, 0)));

        // The bin-geometry parser still truncates, which excludes the current minute.
        let truncated = TimeRange::parse_human_time_at("5m", "now", now).unwrap();
        assert_eq!(truncated.start, at(12, 29, 0, 0));
        assert_eq!(truncated.end, at(12, 34, 0, 0));
        assert!(!truncated.contains(now));
    }

    #[test]
    fn query_time_includes_the_current_minute_when_now_is_on_its_boundary() {
        let now = at(12, 34, 0, 0);

        let range = TimeRange::parse_query_time_at("5m", "now", now).unwrap();
        assert_eq!(range.start, at(12, 29, 0, 0));
        assert_eq!(range.end, at(12, 35, 0, 0));
        assert!(range.contains(now));

        // Relative ends that land on a boundary behave the same way.
        let range = TimeRange::parse_query_time_at("5m", "now-0s", now).unwrap();
        assert_eq!(range.end, at(12, 35, 0, 0));
        let range = TimeRange::parse_query_time_at("5m", "now+2m", now).unwrap();
        assert_eq!(range.end, at(12, 37, 0, 0));
    }

    #[test]
    fn query_time_keeps_a_minute_aligned_timestamp_as_the_bound() {
        // The current minute's boundary, the next one and a later one, resolved
        // on the boundary and later in the minute.
        for now in [at(12, 34, 0, 0), at(12, 34, 45, 123)] {
            for (end, expected) in [
                ("2026-08-26T12:34:00Z", at(12, 34, 0, 0)),
                ("2026-08-26T12:34:00.000Z", at(12, 34, 0, 0)),
                ("2026-08-26T12:35:00Z", at(12, 35, 0, 0)),
                ("2026-08-26T12:36:00+00:00", at(12, 36, 0, 0)),
            ] {
                let range = TimeRange::parse_query_time_at("10m", end, now).unwrap();
                assert_eq!(range.end, expected, "{end} at {now}");
            }
        }

        // So a caller polling `[12:33, 12:34)` during 12:34 gets that minute only.
        let range = TimeRange::parse_query_time_at(
            "2026-08-26T12:33:00Z",
            "2026-08-26T12:34:00Z",
            at(12, 34, 10, 0),
        )
        .unwrap();
        assert_eq!(range.start, at(12, 33, 0, 0));
        assert_eq!(range.end, at(12, 34, 0, 0));
    }

    #[test]
    fn query_time_treats_a_client_clock_end_in_the_current_minute_as_live() {
        let now = at(12, 34, 45, 123);
        // What `new Date().toISOString()` gives a moment before the request arrives.
        let client_end = now - Duration::milliseconds(50);

        let range = TimeRange::parse_query_time_at(
            "2026-08-26T12:30:00.000Z",
            &client_end.to_rfc3339_opts(SecondsFormat::Millis, true),
            now,
        )
        .unwrap();
        assert_eq!(range.start, at(12, 30, 0, 0));
        assert_eq!(range.end, at(12, 35, 0, 0));
        assert!(range.contains(client_end));

        // A client whose clock runs ahead of the server's, in this minute and
        // in the next.
        let range = TimeRange::parse_query_time_at("5m", "2026-08-26T12:34:58.500Z", now).unwrap();
        assert_eq!(range.end, at(12, 35, 0, 0));
        let range = TimeRange::parse_query_time_at("5m", "2026-08-26T12:35:01.500Z", now).unwrap();
        assert_eq!(range.end, at(12, 36, 0, 0));
    }

    #[test]
    fn query_time_rounds_a_relative_future_end_up() {
        let now = at(12, 34, 45, 123);

        let range = TimeRange::parse_query_time_at("10m", "now+2m", now).unwrap();
        assert_eq!(range.start, at(12, 24, 0, 0));
        assert_eq!(range.end, at(12, 37, 0, 0));

        let range = TimeRange::parse_query_time_at("10m", " now + 20s ", now).unwrap();
        assert_eq!(range.end, at(12, 36, 0, 0));
    }

    #[test]
    fn query_time_resolved_again_gives_the_same_range() {
        // As when an alert or a tool forwards its range to the query API, or
        // one node forwards it to another.
        for resolved_at in [at(12, 34, 0, 0), at(12, 34, 45, 123), at(12, 34, 59, 900)] {
            for (start, end) in [
                ("5m", "now"),
                ("5m", "now+2m"),
                ("5m", "now-30s"),
                ("2026-08-26T12:00:00Z", "2026-08-26T12:34:20.500Z"),
            ] {
                let first = TimeRange::parse_query_time_at(start, end, resolved_at).unwrap();

                // The receiver's clock is behind, in the same minute, just past
                // the end of it, in the minute the range ends at, and well after.
                for offset_ms in [-90_000, -200, 0, 200, 5_000, 60_000, 120_000, 3_600_000] {
                    let again = TimeRange::parse_query_time_at(
                        &first.start.to_rfc3339(),
                        &first.end.to_rfc3339(),
                        resolved_at + Duration::milliseconds(offset_ms),
                    )
                    .unwrap();

                    assert_eq!(
                        again.start, first.start,
                        "{start} to {end} at {resolved_at}, again {offset_ms} ms later"
                    );
                    assert_eq!(
                        again.end, first.end,
                        "{start} to {end} at {resolved_at}, again {offset_ms} ms later"
                    );
                }
            }
        }
    }

    #[test]
    fn query_time_keeps_historical_ranges_as_parse_human_time_resolves_them() {
        let now = at(12, 34, 45, 123);

        for (start, end) in [
            // Minute-aligned.
            ("2026-08-26T10:00:00Z", "2026-08-26T11:00:00Z"),
            ("2026-08-25T00:00:00Z", "2026-08-26T12:33:00Z"),
            // Sub-minute, up to the last instant before the current minute.
            ("2026-08-26T12:00:10Z", "2026-08-26T12:33:30Z"),
            ("2026-08-26T12:30:00Z", "2026-08-26T12:33:59.999Z"),
            ("1h", "now-1m"),
            ("30m", "now-46s"),
        ] {
            let query = TimeRange::parse_query_time_at(start, end, now).unwrap();
            let truncated = TimeRange::parse_human_time_at(start, end, now).unwrap();
            assert_eq!(query.start, truncated.start, "{start} to {end}");
            assert_eq!(query.end, truncated.end, "{start} to {end}");
        }

        // A sub-minute end in the past is still truncated to its minute.
        let range =
            TimeRange::parse_query_time_at("2026-08-26T12:00:10Z", "2026-08-26T12:33:30Z", now)
                .unwrap();
        assert_eq!(range.start, at(12, 0, 0, 0));
        assert_eq!(range.end, at(12, 33, 0, 0));
    }

    #[test]
    fn query_time_rejects_what_parse_human_time_rejects() {
        let now = at(12, 34, 45, 123);

        for (start, end) in [
            ("2026-08-26T14:00:00Z", "2026-08-26T13:00:00Z"),
            ("now+2m", "now"),
            // The start is in the minute after the end's, though before the rounded end.
            ("now+40s", "now"),
        ] {
            assert!(
                matches!(
                    TimeRange::parse_query_time_at(start, end, now),
                    Err(TimeParseError::StartTimeAfterEndTime)
                ),
                "{start} to {end}"
            );
            assert!(
                matches!(
                    TimeRange::parse_human_time_at(start, end, now),
                    Err(TimeParseError::StartTimeAfterEndTime)
                ),
                "{start} to {end}"
            );
        }

        assert!(matches!(
            TimeRange::parse_query_time_at("not-a-duration", "now", now),
            Err(TimeParseError::InvalidStartTime(_))
        ));
        assert!(matches!(
            TimeRange::parse_query_time_at("5m", "not-a-valid-time", now),
            Err(TimeParseError::InvalidEndTime(_))
        ));
    }

    #[test]
    fn query_end_bound_reports_an_end_it_cannot_represent() {
        let now = at(12, 34, 45, 123);

        assert_eq!(query_end_bound(DateTime::<Utc>::MAX_UTC, now), None);
        assert_eq!(
            relative_query_end_bound(DateTime::<Utc>::MAX_UTC, now),
            None
        );
        assert_eq!(ceil_to_minute(DateTime::<Utc>::MAX_UTC), None);
        assert_eq!(
            query_end_bound(at(12, 34, 59, 999), now),
            Some(at(12, 35, 0, 0))
        );
    }

    #[test]
    fn ceil_to_minute_keeps_a_boundary_and_rounds_anything_else_up() {
        assert_eq!(ceil_to_minute(at(12, 34, 0, 0)), Some(at(12, 34, 0, 0)));
        assert_eq!(ceil_to_minute(at(12, 34, 0, 1)), Some(at(12, 35, 0, 0)));
        assert_eq!(ceil_to_minute(at(12, 34, 59, 999)), Some(at(12, 35, 0, 0)));
    }

    #[test]
    fn start_time_after_end_time() {
        let start_time = "2023-01-01T14:00:00Z";
        let end_time = "2023-01-01T13:00:00Z";

        let result = TimeRange::parse_human_time(start_time, end_time);
        assert!(matches!(result, Err(TimeParseError::StartTimeAfterEndTime)));
    }

    #[test]
    fn invalid_start_time_format() {
        let start_time = "not-a-valid-time";
        let end_time = "2023-01-01T13:00:00Z";

        let result = TimeRange::parse_human_time(start_time, end_time);
        assert!(matches!(result, Err(TimeParseError::InvalidStartTime(_))));
    }

    #[test]
    fn invalid_end_time_format() {
        let start_time = "2023-01-01T12:00:00Z";
        let end_time = "not-a-valid-time";

        let result = TimeRange::parse_human_time(start_time, end_time);
        assert!(matches!(result, Err(TimeParseError::InvalidEndTime(_))));
    }

    #[test]
    fn invalid_duration_with_end_time_now() {
        let start_time = "not-a-duration";
        let end_time = "now";

        let result = TimeRange::parse_human_time(start_time, end_time);
        assert!(matches!(result, Err(TimeParseError::InvalidStartTime(_))));
    }

    #[test]
    fn time_expression_arithmetic_is_checked() {
        assert!(matches!(
            parse_time_expression("now-1s", DateTime::<Utc>::MIN_UTC),
            Err(TimeExpressionError::OutOfRange(_))
        ));
        assert!(matches!(
            parse_time_expression("now+1s", DateTime::<Utc>::MAX_UTC),
            Err(TimeExpressionError::OutOfRange(_))
        ));
        assert!(matches!(
            parse_time_expression("15m", Utc::now()),
            Err(TimeExpressionError::Invalid(_))
        ));
    }

    #[test]
    fn interval_for_num_bins_rejects_zero_bins() {
        let start = Utc.with_ymd_and_hms(2023, 1, 1, 12, 0, 0).unwrap();
        let end = Utc.with_ymd_and_hms(2023, 1, 1, 12, 10, 0).unwrap();

        let result = interval_for_num_bins(&start, &end, 0);

        assert!(matches!(result, Err(TimeBinError::InvalidNumBins)));
    }

    #[test]
    fn expected_time_bins_rejects_zero_bins() {
        let time_range = time_period_from_str("2023-01-01T12:00:00Z", "2023-01-01T12:10:00Z");

        let result = expected_time_bins(&time_range, 0);

        assert!(matches!(result, Err(TimeBinError::InvalidNumBins)));
    }

    #[test]
    fn expected_time_bins_aligns_to_epoch_anchor() {
        let time_range = time_period_from_str("2023-01-01T12:02:00Z", "2023-01-01T12:12:00Z");

        let bins = expected_time_bins(&time_range, 2).unwrap();

        assert_eq!(bins.len(), 3);
        assert_eq!(bins[0].0, "2023-01-01T12:00:00+00:00");
        assert_eq!(bins[0].1, "2023-01-01T12:05:00+00:00");
        assert_eq!(bins[1].0, "2023-01-01T12:05:00+00:00");
        assert_eq!(bins[1].1, "2023-01-01T12:10:00+00:00");
        assert_eq!(bins[2].0, "2023-01-01T12:10:00+00:00");
        assert_eq!(bins[2].1, "2023-01-01T12:12:00+00:00");
    }

    #[test]
    fn expected_time_bins_covers_full_range_when_start_is_mid_bin() {
        let time_range = time_period_from_str("2026-06-01T05:56:00Z", "2026-06-04T05:56:00Z");

        let bins = expected_time_bins(&time_range, 60).unwrap();

        assert_eq!(bins.len(), 61);
        assert_eq!(bins.last().unwrap().0, "2026-06-04T04:48:00+00:00");
        assert_eq!(bins.last().unwrap().1, "2026-06-04T05:56:00+00:00");
    }

    #[test]
    fn match_time_bin_key_handles_negative_timezone_offsets() {
        let expected_bins = vec![(
            "2023-01-01T05:00:00+00:00".to_string(),
            "2023-01-01T06:00:00+00:00".to_string(),
        )];

        let matched = match_time_bin_key("2023-01-01T00:00:00-05:00", &expected_bins);

        assert_eq!(matched, "2023-01-01T05:00:00+00:00");
    }

    fn time_period_from_str(start: &str, end: &str) -> TimeRange {
        TimeRange {
            start: DateTime::parse_from_rfc3339(start).unwrap().into(),
            end: DateTime::parse_from_rfc3339(end).unwrap().into(),
        }
    }

    #[rstest]
    #[case::same_minute(
        "2022-06-11T16:30:00+00:00", "2022-06-11T16:30:59+00:00",
        &["date=2022-06-11/hour=16/minute=30/"]
    )]
    #[case::same_hour_different_minute(
        "2022-06-11T16:57:00+00:00", "2022-06-11T16:59:00+00:00",
        &[
            "date=2022-06-11/hour=16/minute=57/",
            "date=2022-06-11/hour=16/minute=58/"
        ]
    )]
    #[case::same_hour_with_00_to_59_minute_block(
        "2022-06-11T16:00:00+00:00", "2022-06-11T16:59:59+00:00",
        &["date=2022-06-11/hour=16/"]
    )]
    #[case::same_date_different_hours_coherent_minute(
        "2022-06-11T15:00:00+00:00", "2022-06-11T17:00:00+00:00",
       &[
            "date=2022-06-11/hour=15/",
            "date=2022-06-11/hour=16/"
        ]
    )]
    #[case::same_date_different_hours_incoherent_minutes(
        "2022-06-11T15:59:00+00:00", "2022-06-11T16:01:00+00:00",
        &[
            "date=2022-06-11/hour=15/minute=59/",
            "date=2022-06-11/hour=16/minute=00/"
        ]
    )]
    #[case::same_date_different_hours_whole_hours_between_incoherent_minutes(
        "2022-06-11T15:59:00+00:00", "2022-06-11T17:01:00+00:00",
        &[
            "date=2022-06-11/hour=15/minute=59/",
            "date=2022-06-11/hour=16/",
            "date=2022-06-11/hour=17/minute=00/"
        ]
    )]
    #[case::different_date_coherent_hours_and_minutes(
        "2022-06-11T00:00:00+00:00", "2022-06-13T00:00:00+00:00",
        &[
            "date=2022-06-11/",
            "date=2022-06-12/"
        ]
    )]
    #[case::different_date_incoherent_hours_coherent_minutes(
        "2022-06-11T23:00:01+00:00", "2022-06-12T01:59:59+00:00",
        &[
            "date=2022-06-11/hour=23/",
            "date=2022-06-12/hour=00/",
            "date=2022-06-12/hour=01/"
        ]
    )]
    #[case::different_date_incoherent_hours_incoherent_minutes(
        "2022-06-11T23:59:59+00:00", "2022-06-12T00:01:00+00:00",
        &[
            "date=2022-06-11/hour=23/minute=59/",
            "date=2022-06-12/hour=00/minute=00/"
        ]
    )]
    #[case::full_day_subsecond_end_collapses_to_date_prefix(
        "2022-06-11T00:00:00+00:00", "2022-06-12T23:59:59.999999999+00:00",
        &[
            "date=2022-06-11/",
            "date=2022-06-12/"
        ]
    )]
    #[case::subsecond_end_within_first_second_includes_minute(
        "2022-06-11T16:30:00+00:00", "2022-06-11T16:30:00.999999999+00:00",
        &["date=2022-06-11/hour=16/minute=30/"]
    )]
    #[case::exact_minute_plus_one_nanosecond_includes_boundary_minute(
        "2026-11-28T12:00:00+00:00", "2026-11-28T12:01:00.000000001+00:00",
        &[
            "date=2026-11-28/hour=12/minute=00/",
            "date=2026-11-28/hour=12/minute=01/"
        ]
    )]
    #[case::single_nanosecond_at_exact_minute_includes_minute(
        "2026-11-28T12:01:00+00:00", "2026-11-28T12:01:00.000000001+00:00",
        &["date=2026-11-28/hour=12/minute=01/"]
    )]
    #[case::midnight_exclusive_end_omits_boundary_date(
        "2026-11-28T23:59:00+00:00", "2026-11-29T00:00:00+00:00",
        &["date=2026-11-28/hour=23/minute=59/"]
    )]
    fn prefix_generation(#[case] start: &str, #[case] end: &str, #[case] right: &[&str]) {
        let time_period = time_period_from_str(start, end);
        let prefixes = time_period.generate_prefixes(1);
        let left = prefixes.iter().map(String::as_str).collect::<Vec<&str>>();
        assert_eq!(left.as_slice(), right);
    }

    #[test]
    fn prefix_generation_multiday_ending_at_midnight_omits_boundary_date() {
        let time_period =
            time_period_from_str("2026-11-27T04:28:00+00:00", "2026-11-29T00:00:00+00:00");
        let prefixes = time_period.generate_prefixes(1);

        assert!(
            prefixes.iter().all(|p| !p.starts_with("date=2026-11-29/")),
            "unexpected boundary date prefix in {prefixes:?}"
        );
        assert_eq!(
            prefixes.first().map(String::as_str),
            Some("date=2026-11-27/hour=04/minute=28/")
        );
        assert_eq!(
            prefixes.last().map(String::as_str),
            Some("date=2026-11-28/")
        );
        // 32 minutes in 2026-11-27 hour=04 (28..=59) + 19 hours (05..=23) + 1 full day (2026-11-28).
        assert_eq!(prefixes.len(), 52);
    }

    #[test]
    fn prefix_generation_at_max_naive_date_does_not_overflow() {
        let max_dt = NaiveDateTime::MAX.and_utc();
        let prefixes = TimeRange::new(max_dt, max_dt).generate_prefixes(1);
        assert_eq!(
            prefixes,
            vec![format!("date={}/hour=23/minute=59/", NaiveDate::MAX)]
        );
    }

    #[test]
    fn valid_minute_to_minute_slot() {
        let res = Minute::try_from(10);
        assert!(res.is_ok());
        assert_eq!(res.unwrap().to_slot(1), "10");
    }

    #[test]
    fn invalid_minute() {
        assert!(Minute::try_from(100).is_err());
    }

    #[test]
    fn minute_from_timestamp() {
        let timestamp =
            NaiveDateTime::parse_from_str("2025-01-01 02:03", "%Y-%m-%d %H:%M").unwrap();
        assert_eq!(Minute::from(timestamp).to_slot(1), "03");
    }

    #[test]
    fn slot_5_min_from_timestamp() {
        let timestamp =
            NaiveDateTime::parse_from_str("2025-01-01 02:03", "%Y-%m-%d %H:%M").unwrap();
        assert_eq!(Minute::from(timestamp).to_slot(5), "00-04");
    }

    #[test]
    fn slot_30_min_from_timestamp() {
        let timestamp =
            NaiveDateTime::parse_from_str("2025-01-01 02:33", "%Y-%m-%d %H:%M").unwrap();
        assert_eq!(Minute::from(timestamp).to_slot(30), "30-59");
    }

    #[test]
    #[should_panic]
    fn illegal_slot_granularity() {
        Minute::try_from(0).unwrap().to_slot(40);
    }

    #[test]
    fn test_granularity_one_minute() {
        // Test with 1-minute granularity
        let timestamp = Utc.with_ymd_and_hms(2023, 1, 1, 12, 30, 45).unwrap();
        let range = TimeRange::granularity_range(timestamp, 1);

        assert_eq!(range.start.minute(), 30);
        assert_eq!(range.end.minute(), 31);
        assert_eq!(range.start.hour(), 12);
        assert_eq!(range.end.hour(), 12);
    }

    #[test]
    fn test_granularity_five_minutes() {
        // Test with 5-minute granularity
        let timestamp = Utc.with_ymd_and_hms(2023, 1, 1, 12, 17, 45).unwrap();
        let range = TimeRange::granularity_range(timestamp, 5);

        // For minute 17, with granularity 5, block_n = 17 / 5 = 3
        // block_start = 3 * 5 = 15
        // block_end = (3 + 1) * 5 = 20
        assert_eq!(range.start.minute(), 15);
        assert_eq!(range.end.minute(), 20);
    }

    #[test]
    fn test_granularity_fifteen_minutes() {
        // Test with 15-minute granularity
        let timestamp = Utc.with_ymd_and_hms(2023, 1, 1, 12, 29, 0).unwrap();
        let range = TimeRange::granularity_range(timestamp, 15);

        // For minute 29, with granularity 15, block_n = 29 / 15 = 1
        // block_start = 1 * 15 = 15
        // block_end = (1 + 1) * 15 = 30
        assert_eq!(range.start.minute(), 15);
        assert_eq!(range.end.minute(), 30);
    }

    #[test]
    fn test_granularity_thirty_minutes() {
        // Test with 30-minute granularity
        let timestamp = Utc.with_ymd_and_hms(2023, 1, 1, 12, 31, 0).unwrap();
        let range = TimeRange::granularity_range(timestamp, 30);

        // For minute 31, with granularity 30, block_n = 31 / 30 = 1
        // block_start = 1 * 30 = 30
        // block_end = (1 + 1) * 30 = 60, which should wrap to 0 in the next hour
        assert_eq!(range.start.minute(), 30);
        assert_eq!(range.end.minute(), 0);
        assert_eq!(range.start.hour(), 12);
        assert_eq!(range.end.hour(), 13); // Should be next hour
    }

    #[test]
    fn test_granularity_edge_case() {
        // Test edge case where minute is exactly at granularity boundary
        let timestamp = Utc.with_ymd_and_hms(2023, 1, 1, 12, 15, 0).unwrap();
        let range = TimeRange::granularity_range(timestamp, 15);

        assert_eq!(range.start.minute(), 15);
        assert_eq!(range.end.minute(), 30);
    }

    #[test]
    fn test_granularity_hour_boundary() {
        // Test case where end would exceed hour boundary
        let timestamp = Utc.with_ymd_and_hms(2023, 1, 1, 12, 59, 59).unwrap();
        let range = TimeRange::granularity_range(timestamp, 20);

        // For minute 59, block_n = 59 / 20 = 2
        // block_start = 2 * 20 = 40
        // block_end = (2 + 1) * 20 = 60, which should wrap to 0 in the next hour
        assert_eq!(range.start.minute(), 40);
        assert_eq!(range.end.minute(), 0);
        assert_eq!(range.start.hour(), 12);
        assert_eq!(range.end.hour(), 13);
    }
}
