//! Shared HTTP, Subsonic, encoding, MBID, rate-limit, and UTC calendar helpers.

use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use extism_pdk::warn;
use nd_pdk::host::{http, subsonicapi};
use serde::de::DeserializeOwned;
use serde::Deserialize;

use crate::UserLink;

/// ListenBrainz API root.
pub(crate) const LB_ROOT: &str = "https://api.listenbrainz.org/1";
/// ListenBrainz requires a contactable User-Agent on every request.
pub(crate) const USER_AGENT: &str = concat!(
    "Navidrome-ListenBrainz-Plugin/",
    env!("CARGO_PKG_VERSION"),
    " ( ege@celikci.me )"
);
/// ListenBrainz allows at most one request per second per client application.
pub(crate) const MIN_REQUEST_DELAY_MS: i64 = 1000;
/// Per-request HTTP timeout (the host default) so one stalled call cannot consume the 30 s
/// plugin call budget.
pub(crate) const HTTP_TIMEOUT_MS: i32 = 10_000;

/// Why an API call stopped the pass instead of continuing.
pub(crate) enum Stop {
    /// Rate limited or server error. Retry on the next scheduled pass.
    RateLimited,
    /// Upstream returned a malformed non-JSON response (for example a gateway HTML page with
    /// HTTP 200). Retry shortly via the bounded scheduler retry.
    Transient(String),
    /// Permanent for this pass: authentication, malformed input, network failure.
    Fatal(String),
}

/// Per-pass API pacing plus whether an upstream JSON endpoint returned a malformed response.
/// A transient failure asks the scheduler callback to retry the whole pass once after a short
/// delay; it is never set for rate limits or 5xx responses, which wait for the next cron tick.
#[derive(Debug, Default)]
pub(crate) struct ApiState {
    called: bool,
    transient: bool,
}

impl ApiState {
    /// Sleeps `delay_ms` when a prior remote call already ran in this pass, then marks the pass
    /// as having called the network.
    pub(crate) fn mark_called(&mut self, delay_ms: u64) {
        if self.called {
            sleep_ms(delay_ms);
        }
        self.called = true;
    }

    /// Flags a malformed response from an upstream JSON endpoint for a bounded retry.
    pub(crate) fn mark_transient(&mut self) {
        self.transient = true;
    }

    /// True when the pass saw a transient malformed response and should be retried shortly.
    pub(crate) fn transient_seen(&self) -> bool {
        self.transient
    }
}

/// Parses an upstream JSON response body. A malformed body is treated as transient because
/// ListenBrainz gateways occasionally return HTML error pages with HTTP 200.
pub(crate) fn parse_json<T: DeserializeOwned>(
    body: &[u8],
    context: &str,
    api: &mut ApiState,
) -> Result<T, String> {
    let text = std::str::from_utf8(body).map_err(|e| {
        api.mark_transient();
        format!("invalid UTF-8 {context}: {e}")
    })?;
    serde_json::from_str(text).map_err(|e| {
        api.mark_transient();
        format!("malformed {context}: {e}")
    })
}

/// Sends one HTTP request through Navidrome's host client, sleeping `delay_ms` beforehand when
/// a prior remote call already ran in this pass.
pub(crate) fn send_request(
    method: &str,
    url: &str,
    auth: Option<&str>,
    body: Option<Vec<u8>>,
    delay_ms: u64,
    api: &mut ApiState,
) -> Result<http::HTTPResponse, String> {
    api.mark_called(delay_ms);

    let mut headers = HashMap::new();
    if let Some(auth) = auth {
        headers.insert("Authorization".to_string(), auth.to_string());
    }
    headers.insert("Accept".to_string(), "application/json".to_string());
    headers.insert("User-Agent".to_string(), USER_AGENT.to_string());
    if body.is_some() {
        headers.insert("Content-Type".to_string(), "application/json".to_string());
    }

    let request = http::HTTPRequest {
        method: method.to_string(),
        url: url.to_string(),
        headers,
        body: body.unwrap_or_default(),
        timeout_ms: HTTP_TIMEOUT_MS,
        ..Default::default()
    };
    http::send(request)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "empty HTTP response".to_string())
}

/// GETs a JSON endpoint, sending `auth` as the Authorization header when present.
/// Returns `(body, rate_limit_exhausted)`.
pub(crate) fn api_get(
    url: &str,
    auth: Option<&str>,
    delay_ms: u64,
    api: &mut ApiState,
) -> Result<(String, bool), Stop> {
    let response = send_request("GET", url, auth, None, delay_ms, api).map_err(Stop::Fatal)?;
    if response.status_code == 429 {
        log_rate_limit(&response.headers);
        return Err(Stop::RateLimited);
    }
    if !(200..300).contains(&response.status_code) {
        return Err(classify_stop(response.status_code));
    }
    let exhausted = rate_limit_exhausted(&response.headers);
    let body = match String::from_utf8(response.body) {
        Ok(body) => body,
        Err(e) => {
            api.mark_transient();
            return Err(Stop::Transient(format!("invalid UTF-8 response: {e}")));
        }
    };
    Ok((body, exhausted))
}

/// Derives the ListenBrainz username from a user token and reports whether the rate-limit window
/// was exhausted. `None` means the token is invalid.
pub(crate) fn resolve_lb_username(
    token: &str,
    delay_ms: u64,
    api: &mut ApiState,
) -> Result<(Option<String>, bool), Stop> {
    let url = format!("{LB_ROOT}/validate-token");
    let auth = format!("Token {token}");
    let (body, exhausted) = api_get(&url, Some(&auth), delay_ms, api)?;
    let parsed: TokenValidation =
        parse_json(body.as_bytes(), "validate-token response", api).map_err(Stop::Transient)?;
    if !parsed.valid {
        return Ok((None, exhausted));
    }
    match parsed.user_name {
        Some(name) if !name.is_empty() => Ok((Some(name), exhausted)),
        _ => Ok((None, exhausted)),
    }
}

/// Maps an HTTP status to the pass-stopping reason.
pub(crate) fn classify_stop(status: i32) -> Stop {
    if status == 429 || status >= 500 {
        Stop::RateLimited
    } else {
        Stop::Fatal(format!("HTTP {status}"))
    }
}

/// Case-insensitive header lookup; HTTP header casing is not guaranteed.
pub(crate) fn header_value<'a>(headers: &'a HashMap<String, String>, name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

/// Case-insensitive header lookup for multi-value `HTTPStreamResponse` headers.
pub(crate) fn stream_header_value<'a>(
    headers: &'a HashMap<String, Vec<String>>,
    name: &str,
) -> Option<&'a str> {
    headers
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .and_then(|(_, values)| values.first())
        .map(String::as_str)
}

/// True when the response reports no requests left in the current window.
pub(crate) fn rate_limit_exhausted(headers: &HashMap<String, String>) -> bool {
    header_value(headers, "X-RateLimit-Remaining")
        .and_then(|value| value.trim().parse::<i64>().ok())
        .map(|remaining| remaining <= 0)
        .unwrap_or(false)
}

/// Logs how long the rate-limit window has left, preferring the clock-skew-safe header.
pub(crate) fn log_rate_limit(headers: &HashMap<String, String>) {
    match header_value(headers, "X-RateLimit-Reset-In") {
        Some(reset) => warn!("ListenBrainz sync: rate limit reached, window resets in {reset}s"),
        None => warn!("ListenBrainz sync: rate limit reached"),
    }
}

/// Marks Navidrome items as Favorites in one batched Subsonic `star` call.
pub(crate) fn favorite_items(link: &UserLink, param: &str, ids: &[String], context: &str) -> bool {
    if ids.is_empty() {
        return true;
    }
    let mut query = String::from("star?");
    for id in ids {
        query.push_str(param);
        query.push('=');
        query.push_str(&percent_encode(id));
        query.push('&');
    }
    query.push_str("u=");
    query.push_str(&percent_encode(&link.nd_username));
    subsonic_call_ok(&query, "star", context)
}

/// Runs one Subsonic write and reports whether it succeeded. Failures are logged, never fatal.
pub(crate) fn subsonic_call_ok(uri: &str, action: &str, context: &str) -> bool {
    match subsonicapi::call(uri) {
        Ok(body) if subsonic_ok(&body) => true,
        Ok(body) => {
            warn!("{context}: {action} call failed: {body}");
            false
        }
        Err(e) => {
            warn!("{context}: {action} call error: {e}");
            false
        }
    }
}

/// Checks the Subsonic envelope status without assuming the body is well-formed.
pub(crate) fn subsonic_ok(body: &str) -> bool {
    serde_json::from_str::<SubsonicEnvelope>(body)
        .map(|envelope| envelope.response.status == "ok")
        .unwrap_or(false)
}

/// Sleeps before follow-up API requests so remote hosts are never hammered. Backed by WASI
/// `poll_oneoff`.
pub(crate) fn sleep_ms(ms: u64) {
    if ms > 0 {
        std::thread::sleep(Duration::from_millis(ms));
    }
}

/// Percent-encodes a string for safe use in a URL path or query. RFC 3986 unreserved set.
pub(crate) fn percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// Lowercase hex encoding used to derive collision-free, path-safe per-user storage folders.
pub(crate) fn hex_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len() * 2);
    for byte in input.as_bytes() {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

/// Accepts only UUID-shaped MusicBrainz IDs: 32 hex digits in 8-4-4-4-12 groups.
pub(crate) fn is_valid_mbid(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() == 36
        && bytes.iter().enumerate().all(|(index, byte)| match index {
            8 | 13 | 18 | 23 => *byte == b'-',
            _ => byte.is_ascii_hexdigit(),
        })
}

/// Current wall-clock time in Unix milliseconds.
pub(crate) fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

/// Current wall-clock time in Unix seconds.
pub(crate) fn now_unix_secs() -> i64 {
    now_unix_ms() / 1000
}

/// True when the scheduled pass has reached its soft wall-clock deadline.
pub(crate) fn deadline_reached(deadline_ms: i64) -> bool {
    now_unix_ms() >= deadline_ms
}

/// Parses `YYYY-MM-DD[T| ]HH:MM:SS[.frac][Z|+HH:MM|-HH:MM|+HHMM|-HHMM]` into UTC Unix seconds.
/// ListenBrainz emits ISO 8601 strings via Python's `datetime.isoformat()`.
pub(crate) fn parse_iso8601_utc(raw: &str) -> Option<i64> {
    let s = raw.trim();
    let bytes = s.as_bytes();
    if bytes.len() < 19 {
        return None;
    }
    let sep = *bytes.get(10)?;
    if *bytes.get(4)? != b'-'
        || *bytes.get(7)? != b'-'
        || (sep != b'T' && sep != b't' && sep != b' ')
        || *bytes.get(13)? != b':'
        || *bytes.get(16)? != b':'
    {
        return None;
    }
    let year = s.get(0..4)?.parse::<i32>().ok()?;
    let month = s.get(5..7)?.parse::<u32>().ok()?;
    let day = s.get(8..10)?.parse::<u32>().ok()?;
    let hour = s.get(11..13)?.parse::<u32>().ok()?;
    let minute = s.get(14..16)?.parse::<u32>().ok()?;
    let second = s.get(17..19)?.parse::<u32>().ok()?;
    let mut rest = s.get(19..)?;

    if let Some(after_dot) = rest.strip_prefix('.') {
        let digits = after_dot
            .bytes()
            .take_while(|b| b.is_ascii_digit())
            .count();
        if digits == 0 {
            return None;
        }
        rest = after_dot.get(digits..)?;
    }

    let offset_secs: i64 = if rest.is_empty() || rest == "Z" || rest == "z" {
        0
    } else {
        let (sign, tz) = if let Some(tz) = rest.strip_prefix('+') {
            (1i64, tz)
        } else if let Some(tz) = rest.strip_prefix('-') {
            (-1i64, tz)
        } else {
            return None;
        };
        let (tz_h, tz_m) = if let Some((h, m)) = tz.split_once(':') {
            (h, m)
        } else if tz.len() == 4 {
            (tz.get(0..2)?, tz.get(2..4)?)
        } else {
            return None;
        };
        let off_h = tz_h.parse::<i64>().ok()?;
        let off_m = tz_m.parse::<i64>().ok()?;
        if !(0..=23).contains(&off_h) || !(0..=59).contains(&off_m) {
            return None;
        }
        sign * (off_h * 3600 + off_m * 60)
    };

    let base = ymd_hms_to_unix_secs(year, month, day, hour, minute, second)?;
    base.checked_sub(offset_secs)
}

/// Returns inclusive UTC Unix-second bounds `[start, end]` covering `year`/`month`.
pub(crate) fn month_bounds_unix(year: i32, month: u32) -> Option<(i64, i64)> {
    if !(1..=12).contains(&month) {
        return None;
    }
    let start = ymd_hms_to_unix_secs(year, month, 1, 0, 0, 0)?;
    let (next_year, next_month) = if month == 12 {
        (year.checked_add(1)?, 1)
    } else {
        (year, month + 1)
    };
    let next_start = ymd_hms_to_unix_secs(next_year, next_month, 1, 0, 0, 0)?;
    Some((start, next_start.saturating_sub(1)))
}

/// Converts a proleptic Gregorian calendar UTC date/time into Unix seconds.
pub(crate) fn ymd_hms_to_unix_secs(
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
) -> Option<i64> {
    if !(1..=12).contains(&month) || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let max_day = days_in_month(year, month);
    if day < 1 || day > max_day {
        return None;
    }
    // Howard Hinnant's civil-to-days algorithm (epoch 1970-01-01 = day 0).
    let y = i64::from(year) - i64::from(month <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = i64::from(month);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    days.checked_mul(86_400)?
        .checked_add(i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second))
}

/// Returns the number of days in `year`/`month` in the Gregorian calendar.
fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Response from `/validate-token`.
#[derive(Debug, Deserialize)]
struct TokenValidation {
    #[serde(default)]
    valid: bool,
    #[serde(default)]
    user_name: Option<String>,
}

/// Top-level Subsonic response envelope.
#[derive(Debug, Deserialize)]
pub(crate) struct SubsonicEnvelope {
    #[serde(rename = "subsonic-response", default)]
    pub(crate) response: SubsonicResponse,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct SubsonicResponse {
    #[serde(default)]
    pub(crate) status: String,
    #[serde(default)]
    pub(crate) starred2: Option<Starred2>,
    #[serde(rename = "searchResult3", default)]
    pub(crate) search_result3: Option<SearchResult3>,
}

/// `search3` results, grouped by the kind of entity that matched the query.
#[derive(Debug, Deserialize)]
pub(crate) struct SearchResult3 {
    #[serde(default)]
    pub(crate) artist: Vec<SearchItem>,
    #[serde(default)]
    pub(crate) album: Vec<SearchItem>,
    #[serde(default)]
    pub(crate) song: Vec<SearchItem>,
}

/// One local item found by `search3`. `favorited` mirrors Subsonic's `starred` field: it is
/// absent unless the user marked the item as a Favorite, and `userRating` is absent unless it
/// is non-zero.
#[derive(Debug, Deserialize)]
pub(crate) struct SearchItem {
    #[serde(default)]
    pub(crate) id: String,
    #[serde(rename = "musicBrainzId", default)]
    pub(crate) mbid: String,
    #[serde(rename = "starred", default)]
    pub(crate) favorited: Option<String>,
    #[serde(rename = "userRating", default)]
    pub(crate) user_rating: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct Starred2 {
    #[serde(default)]
    pub(crate) song: Vec<StarredSong>,
}

/// A song from Subsonic's `starred2` list, i.e. one the user marked as a Favorite.
/// `musicBrainzId` carries the recording MBID.
#[derive(Debug, Deserialize)]
pub(crate) struct StarredSong {
    #[serde(rename = "musicBrainzId", default)]
    pub(crate) music_brainz_id: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_valid_mbid_accepts_uuids_and_rejects_malformed() {
        assert!(is_valid_mbid("63f689ce-a3bb-4c6c-b468-50a21e9c77a8"));
        assert!(is_valid_mbid("63F689CE-A3BB-4C6C-B468-50A21E9C77A8"));
        assert!(is_valid_mbid("63f689ce-A3BB-4c6c-B468-50a21e9c77A8"));

        assert!(!is_valid_mbid(""));
        assert!(!is_valid_mbid("63f689ce-a3bb-4c6c-b468-50a21e9c77a"));
        assert!(!is_valid_mbid("63f689ce-a3bb-4c6c-b468-50a21e9c77a89"));
        assert!(!is_valid_mbid("63f689cea3bb4c6cb46850a21e9c77a8"));
        assert!(!is_valid_mbid("63f689cea-3bb-4c6c-b468-50a21e9c77a8"));
        assert!(!is_valid_mbid("63f689ce-a3bb-4c6c-b468-50a21e9c77ag"));
        assert!(!is_valid_mbid("63f689ce_a3bb_4c6c_b468_50a21e9c77a8"));
    }

    #[test]
    fn percent_encode_preserves_unreserved_and_encodes_reserved_and_utf8() {
        assert_eq!(percent_encode("AZaz09-_.~"), "AZaz09-_.~");
        assert_eq!(percent_encode("a b/c?d&e%f"), "a%20b%2Fc%3Fd%26e%25f");
        assert_eq!(percent_encode("björk"), "bj%C3%B6rk");
    }

    #[test]
    fn rate_limit_exhausted_handles_case_whitespace_and_missing() {
        assert!(!rate_limit_exhausted(&HashMap::new()));

        let lower = HashMap::from([("x-ratelimit-remaining".to_string(), " 0 ".to_string())]);
        assert!(rate_limit_exhausted(&lower));

        let negative = HashMap::from([("X-RateLimit-Remaining".to_string(), "-1".to_string())]);
        assert!(rate_limit_exhausted(&negative));

        let remaining = HashMap::from([("X-RateLimit-Remaining".to_string(), "5".to_string())]);
        assert!(!rate_limit_exhausted(&remaining));

        let invalid = HashMap::from([("X-RateLimit-Remaining".to_string(), "abc".to_string())]);
        assert!(!rate_limit_exhausted(&invalid));
    }

    #[test]
    fn subsonic_envelope_parses_starred2_and_detects_error_status() {
        let ok_body = r#"{"subsonic-response":{"status":"ok","version":"1.16.1","starred2":{"song":[
            {"id":"s-1","title":"One","musicBrainzId":"11111111-1111-1111-1111-111111111111"},
            {"id":"s-2","title":"Untagged"}
        ]}}}"#;
        assert!(subsonic_ok(ok_body));
        let ok_env: SubsonicEnvelope = serde_json::from_str(ok_body).expect("valid starred2");
        let songs = ok_env.response.starred2.expect("starred2 present").song;
        assert_eq!(songs.len(), 2);
        assert_eq!(
            songs[0].music_brainz_id,
            "11111111-1111-1111-1111-111111111111"
        );
        assert_eq!(songs[1].music_brainz_id, "");

        let failed_body =
            r#"{"subsonic-response":{"status":"failed","error":{"code":40,"message":"Wrong user"}}}"#;
        assert!(!subsonic_ok(failed_body));
        let failed_env: SubsonicEnvelope =
            serde_json::from_str(failed_body).expect("valid error envelope");
        assert_eq!(failed_env.response.status, "failed");

        assert!(!subsonic_ok("not json"));
    }

    #[test]
    fn search3_response_parses_each_entity_kind() {
        let envelope: SubsonicEnvelope = serde_json::from_str(
            r#"{"subsonic-response":{"status":"ok","version":"1.16.1","searchResult3":{
                 "artist":[{"id":"ar-1","name":"A","albumCount":1,"userRating":4,
                            "musicBrainzId":"2ef8e9b2-5f7d-4cfb-899a-bc4544755371"}],
                 "album":[{"id":"al-1","name":"B","songCount":2,"duration":3,
                           "created":"2024-01-01T00:00:00Z","starred":"2024-05-05T00:00:00Z",
                           "musicBrainzId":"63f689ce-a3bb-4c6c-b468-50a21e9c77a8"}],
                 "song":[]}}}"#,
        )
        .expect("real Subsonic search3 shape");

        let result = envelope
            .response
            .search_result3
            .expect("searchResult3 present");
        assert_eq!(result.artist.first().and_then(|a| a.user_rating), Some(4));
        assert_eq!(
            result.artist.first().map(|a| a.favorited.is_none()),
            Some(true)
        );
        assert_eq!(
            result.album.first().and_then(|a| a.favorited.as_deref()),
            Some("2024-05-05T00:00:00Z")
        );
        assert!(result.song.is_empty());
    }

    #[test]
    fn parse_json_marks_gateway_html_as_transient_and_keeps_valid_responses_clean() {
        let mut api = ApiState::default();
        let err = parse_json::<TokenValidation>(
            b"<html><body>502 Bad Gateway</body></html>",
            "validate-token response",
            &mut api,
        )
        .err()
        .unwrap_or_default();
        assert!(err.contains("malformed validate-token response"));
        assert!(api.transient_seen());

        let mut api = ApiState::default();
        let err = parse_json::<TokenValidation>(b"\xff\xfe", "validate-token response", &mut api)
            .err()
            .unwrap_or_default();
        assert!(err.contains("invalid UTF-8 validate-token response"));
        assert!(api.transient_seen());

        let mut api = ApiState::default();
        let parsed: TokenValidation = match parse_json(
            br#"{"valid":true,"user_name":"alice"}"#,
            "validate-token response",
            &mut api,
        ) {
            Ok(value) => value,
            Err(e) => panic!("valid response rejected: {e}"),
        };
        assert!(parsed.valid);
        assert_eq!(parsed.user_name.as_deref(), Some("alice"));
        assert!(!api.transient_seen());
    }

    #[test]
    fn classify_stop_distinguishes_transient_and_fatal() {
        assert!(matches!(classify_stop(429), Stop::RateLimited));
        assert!(matches!(classify_stop(500), Stop::RateLimited));
        assert!(matches!(classify_stop(503), Stop::RateLimited));

        assert!(matches!(classify_stop(400), Stop::Fatal(ref msg) if msg == "HTTP 400"));
        assert!(matches!(classify_stop(401), Stop::Fatal(ref msg) if msg == "HTTP 401"));
        assert!(matches!(classify_stop(404), Stop::Fatal(ref msg) if msg == "HTTP 404"));
    }

    #[test]
    fn parse_iso8601_utc_handles_offsets_fractions_and_leap_years() {
        assert_eq!(parse_iso8601_utc("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(
            parse_iso8601_utc("2024-02-29T00:00:00.123456+00:00"),
            Some(1_709_164_800)
        );
        assert_eq!(
            parse_iso8601_utc("2024-02-29T03:00:00+03:00"),
            Some(1_709_164_800)
        );
        assert_eq!(
            parse_iso8601_utc("2024-02-28T19:00:00-05:00"),
            Some(1_709_164_800)
        );
        assert_eq!(
            parse_iso8601_utc("2024-02-29T00:00:00"),
            Some(1_709_164_800)
        );
        assert_eq!(parse_iso8601_utc("2023-02-29T00:00:00Z"), None);
        assert_eq!(parse_iso8601_utc("2024-02-29"), None);
        assert_eq!(parse_iso8601_utc("not a timestamp"), None);
    }

    #[test]
    fn month_bounds_unix_covers_leap_february_and_year_rollover() {
        let (feb24_start, feb24_end) = month_bounds_unix(2024, 2).expect("leap feb");
        assert_eq!(feb24_end - feb24_start + 1, 29 * 86_400);

        let (feb23_start, feb23_end) = month_bounds_unix(2023, 2).expect("non-leap feb");
        assert_eq!(feb23_end - feb23_start + 1, 28 * 86_400);

        let (dec_start, dec_end) = month_bounds_unix(2025, 12).expect("december rollover");
        assert_eq!(dec_end - dec_start + 1, 31 * 86_400);
        assert_eq!(
            dec_end + 1,
            parse_iso8601_utc("2026-01-01T00:00:00Z").expect("new year")
        );
        assert_eq!(month_bounds_unix(2025, 13), None);
    }
}
