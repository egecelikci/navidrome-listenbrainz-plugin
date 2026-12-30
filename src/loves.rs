//! Two-way sync between ListenBrainz Loves (`score: 1`) and Navidrome Favorites.

use std::collections::HashSet;

use extism_pdk::{debug, info, warn};
use nd_pdk::host::{kvstore, matcher, subsonicapi};
use nd_pdk::types::SongRef;
use serde::Deserialize;

use crate::http::{
    api_get, deadline_reached, favorite_items, is_valid_mbid, log_rate_limit, parse_json,
    percent_encode, rate_limit_exhausted, send_request, ApiState, Stop, SubsonicEnvelope, LB_ROOT,
};
use crate::{Settings, UserLink};

/// Feedback records requested per page. The API caps this value.
const PAGE_SIZE: i64 = 1000;

/// Outcome of a single ListenBrainz write.
enum Status {
    /// Applied successfully.
    Ok,
    /// Rejected for this record only; continue with the rest.
    Skip,
    /// Authentication failed for this user; stop only this user's outbound pass.
    AuthFailed,
    /// Rate limited or server error; stop ListenBrainz calls for the rest of the pass.
    RateLimited,
}

/// Reconciles one user's Loves and Favorites. Returns true when ListenBrainz asked the client to
/// stop making requests for the rest of the pass.
pub(crate) fn sync_user(
    settings: &Settings,
    link: &UserLink,
    lb_username: &str,
    api: &mut ApiState,
    deadline_ms: i64,
) -> bool {
    let mut settled = load_settled(&link.nd_username);
    let mut budget = settings.max_per_run;
    if settings.sync_inbound && budget > 0 && !deadline_reached(deadline_ms) {
        let (applied, rate_limited) = sync_inbound(
            settings,
            link,
            lb_username,
            &mut settled,
            budget,
            api,
            deadline_ms,
        );
        budget -= applied;
        if rate_limited {
            return true;
        }
    }
    if settings.sync_outbound && budget > 0 && !deadline_reached(deadline_ms) {
        return sync_outbound(settings, link, &mut settled, budget, api, deadline_ms);
    }
    false
}

/// KVStore key prefix for a user's already-reconciled recordings.
fn settled_prefix(nd_username: &str) -> String {
    format!("synced:{nd_username}:")
}

/// Loads a user's settled set once per pass, stripping the key prefix.
fn load_settled(nd_username: &str) -> HashSet<String> {
    let prefix = settled_prefix(nd_username);
    match kvstore::list(&prefix) {
        Ok(keys) => keys
            .into_iter()
            .filter_map(|key| {
                key.strip_prefix(&prefix)
                    .filter(|mbid| is_valid_mbid(mbid))
                    .map(|mbid| mbid.to_ascii_lowercase())
            })
            .collect(),
        Err(e) => {
            warn!("ListenBrainz sync: could not load settled state: {e}");
            HashSet::new()
        }
    }
}

/// Records a recording as reconciled for a user. Persistence is skipped in dry-run mode.
fn mark_settled(settings: &Settings, settled: &mut HashSet<String>, nd_username: &str, mbid: &str) {
    settled.insert(mbid.to_string());
    if settings.dry_run {
        return;
    }
    let key = format!("{}{mbid}", settled_prefix(nd_username));
    if let Err(e) = kvstore::set(&key, Vec::new()) {
        warn!("ListenBrainz sync: could not persist settled '{mbid}': {e}");
    }
}

/// Marks as Favorites every ListenBrainz Love that is not already settled. Returns `(applied,
/// rate_limited)`.
fn sync_inbound(
    settings: &Settings,
    link: &UserLink,
    lb_username: &str,
    settled: &mut HashSet<String>,
    budget: i64,
    api: &mut ApiState,
    deadline_ms: i64,
) -> (i64, bool) {
    let mut applied = 0i64;
    let mut rate_limited = false;
    let mut offset = 0i64;
    while applied < budget {
        if deadline_reached(deadline_ms) {
            warn!("ListenBrainz sync: inbound pausing before scheduler timeout; remaining work continues next pass");
            break;
        }
        let url = format!(
            "{LB_ROOT}/feedback/user/{}/get-feedback?score=1&count={PAGE_SIZE}&offset={offset}",
            percent_encode(lb_username)
        );
        let auth = format!("Token {}", link.token);
        let (body, exhausted) = match api_get(&url, Some(&auth), settings.request_delay_ms, api) {
            Ok(page) => page,
            Err(Stop::RateLimited) => {
                warn!("ListenBrainz sync: inbound pausing (rate limited or server error)");
                rate_limited = true;
                break;
            }
            Err(Stop::Transient(message)) => {
                warn!("ListenBrainz sync: inbound pausing on transient response: {message}");
                break;
            }
            Err(Stop::Fatal(message)) => {
                warn!("ListenBrainz sync: inbound stopped: {message}");
                break;
            }
        };
        let page: FeedbackPage = match parse_json(body.as_bytes(), "feedback page", api) {
            Ok(page) => page,
            Err(message) => {
                warn!("ListenBrainz sync: {message}");
                break;
            }
        };
        if page.feedback.is_empty() {
            if exhausted {
                warn!("ListenBrainz sync: inbound rate-limit window exhausted");
                rate_limited = true;
            }
            break;
        }

        let (candidates, malformed) = inbound_candidates(&page, settled);
        for mbid in malformed {
            warn!("ListenBrainz sync: skipping malformed MBID '{mbid}'");
        }
        let room = (budget - applied).max(0) as usize;
        if !candidates.is_empty() && room > 0 {
            applied += resolve_and_favorite(settings, link, settled, &candidates, room);
        }

        if exhausted {
            warn!("ListenBrainz sync: inbound rate-limit window exhausted");
            rate_limited = true;
            break;
        }
        offset += page.count.max(1);
        if page.count < PAGE_SIZE {
            break;
        }
        if page.total_count > 0 && offset >= page.total_count {
            break;
        }
    }
    (applied, rate_limited)
}

/// Selects the loved, not-yet-settled, valid recording MBIDs from a feedback page, returning any
/// malformed MBID strings separately so callers can log them without tying this helper to host FFI.
fn inbound_candidates<'a>(
    page: &'a FeedbackPage,
    settled: &HashSet<String>,
) -> (Vec<String>, Vec<&'a str>) {
    let mut seen = HashSet::new();
    let mut candidates = Vec::new();
    let mut malformed = Vec::new();
    for entry in &page.feedback {
        if entry.score != 1 {
            continue;
        }
        let Some(mbid) = entry.recording_mbid.as_deref() else {
            continue;
        };
        if !is_valid_mbid(mbid) {
            malformed.push(mbid);
            continue;
        }
        let mbid = mbid.to_ascii_lowercase();
        if settled.contains(&mbid) {
            continue;
        }
        if seen.insert(mbid.clone()) {
            candidates.push(mbid);
        }
    }
    (candidates, malformed)
}

/// Resolves MBIDs to local tracks and marks the unfavorited ones as Favorites in one batched
/// call.
fn resolve_and_favorite(
    settings: &Settings,
    link: &UserLink,
    settled: &mut HashSet<String>,
    candidates: &[String],
    limit: usize,
) -> i64 {
    let mut to_favorite = Vec::new();
    let mut to_favorite_mbids = Vec::new();
    let mut dry_run_count = 0usize;

    for chunk in candidates.chunks(settings.batch_size) {
        if to_favorite.len() + dry_run_count >= limit {
            break;
        }
        let songs: Vec<SongRef> = chunk
            .iter()
            .map(|mbid| SongRef {
                mbid: mbid.clone(),
                ..Default::default()
            })
            .collect();
        let options = matcher::MatchOptions {
            username: link.nd_username.clone(),
        };
        let results = match matcher::match_songs(songs, options) {
            Ok(results) => results,
            Err(e) => {
                warn!("ListenBrainz sync: matcher failed: {e}");
                continue;
            }
        };
        for (mbid, result) in chunk.iter().zip(results) {
            match result {
                Some(track) if !track.id.is_empty() => {
                    if track.starred {
                        mark_settled(settings, settled, &link.nd_username, mbid);
                    } else if settings.dry_run {
                        if dry_run_count < limit {
                            info!(
                                "ListenBrainz sync [dry-run]: would favorite '{}'",
                                track.title
                            );
                            dry_run_count += 1;
                        }
                    } else if to_favorite.len() < limit {
                        to_favorite.push(track.id);
                        to_favorite_mbids.push(mbid.clone());
                    }
                }
                _ => debug!("ListenBrainz sync: no local match for {mbid}"),
            }
        }
    }

    if settings.dry_run {
        return dry_run_count as i64;
    }
    if to_favorite.is_empty() || !favorite_items(link, "id", &to_favorite, "ListenBrainz sync") {
        return 0;
    }
    for mbid in &to_favorite_mbids {
        mark_settled(settings, settled, &link.nd_username, mbid);
    }
    to_favorite_mbids.len() as i64
}

/// Loves every locally favorited recording that is not already settled. Returns true when
/// ListenBrainz asked the client to stop making requests for the rest of the pass.
fn sync_outbound(
    settings: &Settings,
    link: &UserLink,
    settled: &mut HashSet<String>,
    budget: i64,
    api: &mut ApiState,
    deadline_ms: i64,
) -> bool {
    let uri = format!("getStarred2?u={}", percent_encode(&link.nd_username));
    let body = match subsonicapi::call(&uri) {
        Ok(body) => body,
        Err(e) => {
            warn!("ListenBrainz sync: getStarred2 failed: {e}");
            return false;
        }
    };
    let envelope = match serde_json::from_str::<SubsonicEnvelope>(&body) {
        Ok(envelope) => envelope,
        Err(e) => {
            warn!("ListenBrainz sync: malformed getStarred2 response: {e}");
            return false;
        }
    };
    if envelope.response.status != "ok" {
        warn!("ListenBrainz sync: getStarred2 failed: {body}");
        return false;
    }
    let songs = envelope
        .response
        .starred2
        .map(|starred| starred.song)
        .unwrap_or_default();

    let mut pushed = 0i64;
    let mut seen = HashSet::new();
    let mut rate_limited = false;
    for song in songs {
        if pushed >= budget {
            break;
        }
        if deadline_reached(deadline_ms) {
            warn!("ListenBrainz sync: outbound pausing before scheduler timeout; remaining work continues next pass");
            break;
        }
        let mbid = song.music_brainz_id;
        if mbid.is_empty() || !is_valid_mbid(&mbid) {
            continue;
        }
        let mbid = mbid.to_ascii_lowercase();
        if settled.contains(&mbid) || !seen.insert(mbid.clone()) {
            continue;
        }
        if settings.dry_run {
            info!("ListenBrainz sync [dry-run]: would love {mbid}");
            pushed += 1;
            continue;
        }
        let (status, exhausted) =
            match submit_love(&link.token, &mbid, settings.request_delay_ms, api) {
                Ok(result) => result,
                Err(e) => {
                    warn!("ListenBrainz sync: feedback request failed: {e}");
                    break;
                }
            };
        match status {
            Status::Ok => {
                mark_settled(settings, settled, &link.nd_username, &mbid);
                pushed += 1;
            }
            Status::Skip => {}
            Status::AuthFailed => {
                warn!("ListenBrainz sync: outbound authentication failed");
                break;
            }
            Status::RateLimited => {
                warn!("ListenBrainz sync: outbound pausing (rate limited or server error)");
                rate_limited = true;
                break;
            }
        }
        if exhausted {
            warn!("ListenBrainz sync: outbound rate-limit window exhausted");
            rate_limited = true;
            break;
        }
    }
    rate_limited
}

/// Submits love feedback for a single recording. One feedback per request is an API constraint.
/// The bool is true when the rate-limit window is exhausted.
fn submit_love(
    token: &str,
    mbid: &str,
    delay_ms: u64,
    api: &mut ApiState,
) -> Result<(Status, bool), String> {
    let payload = serde_json::json!({ "recording_mbid": mbid, "score": 1 });
    let body = serde_json::to_vec(&payload).map_err(|e| e.to_string())?;
    let url = format!("{LB_ROOT}/feedback/recording-feedback");
    let auth = format!("Token {token}");
    let response = send_request("POST", &url, Some(&auth), Some(body), delay_ms, api)?;

    if response.status_code == 429 {
        log_rate_limit(&response.headers);
    }
    let exhausted = rate_limit_exhausted(&response.headers);
    let status = match response.status_code {
        200..=299 => {
            // A 2xx HTML gateway page must not be mistaken for an accepted Love, or the
            // recording would be marked settled without ever reaching ListenBrainz.
            let ack: FeedbackResponse = parse_json(&response.body, "feedback response", api)?;
            if ack.status == "ok" {
                Status::Ok
            } else {
                return Err(format!("unexpected feedback response status '{}'", ack.status));
            }
        }
        401 | 403 => Status::AuthFailed,
        429 | 500..=599 => Status::RateLimited,
        400..=499 => Status::Skip,
        _ => Status::Skip,
    };
    Ok((status, exhausted))
}

/// One page of the ListenBrainz feedback endpoint.
#[derive(Debug, Deserialize)]
struct FeedbackPage {
    #[serde(default)]
    count: i64,
    #[serde(default)]
    total_count: i64,
    #[serde(default)]
    feedback: Vec<FeedbackEntry>,
}

/// A single love/hate feedback record. Unknown fields are ignored by design.
#[derive(Debug, Deserialize)]
struct FeedbackEntry {
    #[serde(default)]
    recording_mbid: Option<String>,
    #[serde(default)]
    score: i64,
}

/// Acknowledgement from `POST /1/feedback/recording-feedback`.
#[derive(Debug, Deserialize)]
struct FeedbackResponse {
    #[serde(default)]
    status: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inbound_candidates_filters_normalizes_and_deduplicates() {
        let page: FeedbackPage = serde_json::from_str(
            r#"{"count":7,"offset":0,"total_count":7,"feedback":[
                 {"user_id":"ege","created":1700000000,"recording_msid":null,"score":1,
                  "recording_mbid":"11111111-1111-1111-1111-111111111111"},
                 {"score":-1,"recording_mbid":"22222222-2222-2222-2222-222222222222"},
                 {"score":1,"recording_mbid":null},
                 {"score":1,"recording_mbid":"not-a-uuid"},
                 {"score":1,"recording_mbid":"AAAAAAAA-BBBB-CCCC-DDDD-EEEEEEEEEEEE"},
                 {"score":1,"recording_mbid":"aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"},
                 {"score":1,"recording_mbid":"BBBBBBBB-BBBB-BBBB-BBBB-BBBBBBBBBBBB"}]}"#,
        )
        .expect("real ListenBrainz feedback page shape");

        let settled = HashSet::from(["bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb".to_string()]);
        let (candidates, malformed) = inbound_candidates(&page, &settled);
        assert_eq!(
            candidates,
            vec![
                "11111111-1111-1111-1111-111111111111",
                "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            ]
        );
        assert_eq!(malformed, vec!["not-a-uuid"]);
    }
}
