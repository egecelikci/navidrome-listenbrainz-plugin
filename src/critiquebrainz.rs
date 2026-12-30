//! One-way CritiqueBrainz rating sync into Navidrome artists, albums, and songs.

use std::collections::HashMap;

use extism_pdk::{debug, info, warn};
use nd_pdk::host::{config, kvstore, subsonicapi};
use serde::Deserialize;

use crate::http::{
    api_get, deadline_reached, favorite_items, is_valid_mbid, parse_json, percent_encode,
    subsonic_call_ok, ApiState, SearchItem, Stop, SubsonicEnvelope,
};
use crate::{Settings, UserLink};

/// CritiqueBrainz API root.
const CB_ROOT: &str = "https://critiquebrainz.org/ws/1";
/// Ratings requested per CritiqueBrainz page. The API rejects anything above 50.
const CB_PAGE_SIZE: i64 = 50;
/// Local items requested per CritiqueBrainz entity lookup. One entity can cover several local
/// items (a release group may hold duplicate albums, a recording can sit on many
/// compilations), so the lookup asks for all of them rather than just the first.
const MATCH_COUNT: i64 = 50;

/// A CritiqueBrainz entity type that maps onto a Navidrome item.
#[derive(Clone, Copy)]
pub(crate) enum CbEntity {
    /// CritiqueBrainz `artist` → Navidrome artist.
    Artist,
    /// CritiqueBrainz `release_group` → Navidrome album.
    ReleaseGroup,
    /// CritiqueBrainz `recording` → Navidrome song.
    Recording,
}

impl CbEntity {
    /// The `entity_type` value the CritiqueBrainz API expects and returns.
    fn cb_name(self) -> &'static str {
        match self {
            CbEntity::Artist => "artist",
            CbEntity::ReleaseGroup => "release_group",
            CbEntity::Recording => "recording",
        }
    }

    /// The Subsonic `star` parameter carrying this entity's id; favoriting *is* the `star`
    /// endpoint. Only songs are named `id`.
    fn favorite_param(self) -> &'static str {
        match self {
            CbEntity::Artist => "artistId",
            CbEntity::ReleaseGroup => "albumId",
            CbEntity::Recording => "id",
        }
    }

    /// Whether Navidrome echoes back the same MusicBrainz id that was queried against it.
    ///
    /// Songs and artists do (`musicBrainzId` is the recording / artist MBID). Albums do not:
    /// Navidrome reports the *release* MBID, while CritiqueBrainz rates *release groups*, so
    /// for albums the two differ legitimately and must never be compared.
    fn echoes_queried_mbid(self) -> bool {
        match self {
            CbEntity::Artist | CbEntity::Recording => true,
            CbEntity::ReleaseGroup => false,
        }
    }
}

/// What to apply to one CritiqueBrainz entity type. `favorite_at == 0` disables favoriting,
/// so the two toggles independently cover rating-only, favorite-only, both, or neither.
#[derive(Clone, Copy, Deserialize)]
pub(crate) struct CbRule {
    #[serde(default)]
    pub(crate) sync_rating: bool,
    #[serde(default)]
    pub(crate) favorite_at: i64,
}

impl CbRule {
    /// True when the rule asks for no action, so the entity type is dropped entirely.
    fn is_disabled(self) -> bool {
        !self.sync_rating && self.favorite_at == 0
    }
}

/// Reads the per-entity CritiqueBrainz rules. Objects arrive JSON-encoded in the config map.
/// Disabled rules are dropped, so a pass touches CritiqueBrainz only once opted in.
pub(crate) fn read_cb_rules() -> Vec<(CbEntity, CbRule)> {
    let mut rules = Vec::new();
    for (entity, key) in [
        (CbEntity::Artist, "cb_sync_artists"),
        (CbEntity::ReleaseGroup, "cb_sync_albums"),
        (CbEntity::Recording, "cb_sync_recordings"),
    ] {
        let Some(raw) = config::get(key)
            .ok()
            .flatten()
            .filter(|value| !value.is_empty())
        else {
            continue;
        };
        let mut rule: CbRule = match serde_json::from_str(&raw) {
            Ok(rule) => rule,
            Err(e) => {
                warn!("CritiqueBrainz sync: invalid {key} config: {e}");
                continue;
            }
        };
        if !(0..=5).contains(&rule.favorite_at) {
            warn!("CritiqueBrainz sync: {key} favorite_at must be 0-5, favoriting stays off");
            rule.favorite_at = 0;
        }
        if !rule.is_disabled() {
            rules.push((entity, rule));
        }
    }
    rules
}

/// Copies CritiqueBrainz ratings into Navidrome for one user. Returns true when CritiqueBrainz
/// asked the client to stop making requests for the rest of the pass.
pub(crate) fn sync_critiquebrainz(
    settings: &Settings,
    link: &UserLink,
    lb_username: Option<&str>,
    budget: i64,
    api: &mut ApiState,
    deadline_ms: i64,
) -> bool {
    if deadline_reached(deadline_ms) {
        return false;
    }
    let username = match link.cb_username.as_deref().or(lb_username) {
        Some(username) => username,
        None => {
            warn!(
                "CritiqueBrainz sync: no username for '{}' and no ListenBrainz username to fall back on",
                link.nd_username
            );
            return false;
        }
    };
    let user_id = match resolve_cb_user_id(username, settings.request_delay_ms, api) {
        Ok((Some(user_id), exhausted)) => {
            if exhausted {
                warn!(
                    "CritiqueBrainz sync: rate-limit window exhausted while resolving '{username}'"
                );
                return true;
            }
            user_id
        }
        Ok((None, exhausted)) => {
            warn!("CritiqueBrainz sync: CritiqueBrainz user '{username}' has no id");
            return exhausted;
        }
        Err(Stop::RateLimited) => {
            warn!("CritiqueBrainz sync: rate limited while resolving '{username}'; stopping pass");
            return true;
        }
        Err(Stop::Transient(message)) => {
            warn!("CritiqueBrainz sync: transient error resolving '{username}': {message}");
            return false;
        }
        Err(Stop::Fatal(message)) => {
            warn!("CritiqueBrainz sync: could not resolve '{username}': {message}");
            return false;
        }
    };
    // The username can be inherited from the ListenBrainz link, and binding the wrong account
    // would sync a stranger's public ratings into this library, so the binding is always logged.
    info!(
        "CritiqueBrainz sync: using account '{username}' ({user_id}) for '{}'",
        link.nd_username
    );

    let mut settled = load_cb_settled(&link.nd_username, settings.dry_run);
    let mut changes = 0i64;
    for (entity, rule) in &settings.cb_rules {
        if changes >= budget || deadline_reached(deadline_ms) {
            break;
        }
        let (attempted, rate_limited) = sync_cb_entity(
            settings,
            link,
            &user_id,
            *entity,
            *rule,
            &mut settled,
            budget - changes,
            api,
            deadline_ms,
        );
        changes += attempted;
        if rate_limited {
            return true;
        }
    }
    false
}

/// Resolves a CritiqueBrainz username (or user id) to the id the reviews API filters on, along
/// with whether the rate-limit window was exhausted.
fn resolve_cb_user_id(
    username: &str,
    delay_ms: u64,
    api: &mut ApiState,
) -> Result<(Option<String>, bool), Stop> {
    let url = format!("{CB_ROOT}/user/{}", percent_encode(username));
    let (body, exhausted) = api_get(&url, None, delay_ms, api)?;
    let parsed: CbUserEnvelope =
        parse_json(body.as_bytes(), "user response", api).map_err(Stop::Transient)?;
    Ok((
        parsed.user.map(|user| user.id).filter(|id| !id.is_empty()),
        exhausted,
    ))
}

/// Pages one entity type's ratings and applies every state that is not already settled.
#[allow(clippy::too_many_arguments)]
fn sync_cb_entity(
    settings: &Settings,
    link: &UserLink,
    user_id: &str,
    entity: CbEntity,
    rule: CbRule,
    settled: &mut HashMap<String, String>,
    budget: i64,
    api: &mut ApiState,
    deadline_ms: i64,
) -> (i64, bool) {
    let mut changes = 0i64;
    let mut examined = 0i64;
    let mut unmatched = 0i64;
    let mut rate_limited = false;
    let mut offset = 0i64;
    loop {
        if changes >= budget {
            warn!(
                "CritiqueBrainz sync: {} change budget of {budget} reached; remaining ratings continue next pass",
                entity.cb_name()
            );
            break;
        }
        if deadline_reached(deadline_ms) {
            warn!(
                "CritiqueBrainz sync: {} pausing before scheduler timeout; remaining ratings continue next pass",
                entity.cb_name()
            );
            break;
        }
        // `entity_type` is validated against concrete types only, so each type is paged
        // separately; `review_type=rating` keeps reviews that carry a rating.
        let url = format!(
            "{CB_ROOT}/review/?user_id={}&entity_type={}&review_type=rating&limit={CB_PAGE_SIZE}&offset={offset}",
            percent_encode(user_id),
            entity.cb_name()
        );
        let (body, exhausted) = match api_get(&url, None, settings.request_delay_ms, api) {
            Ok(page) => page,
            Err(Stop::RateLimited) => {
                warn!(
                    "CritiqueBrainz sync: {} pausing (rate limited or server error)",
                    entity.cb_name()
                );
                rate_limited = true;
                break;
            }
            Err(Stop::Transient(message)) => {
                warn!(
                    "CritiqueBrainz sync: {} pausing on transient response: {message}",
                    entity.cb_name()
                );
                break;
            }
            Err(Stop::Fatal(message)) => {
                warn!(
                    "CritiqueBrainz sync: {} stopped: {message}",
                    entity.cb_name()
                );
                break;
            }
        };
        let context = format!("{} page", entity.cb_name());
        let page: CbReviewPage = match parse_json(body.as_bytes(), &context, api) {
            Ok(page) => page,
            Err(message) => {
                warn!("CritiqueBrainz sync: {message}");
                break;
            }
        };
        if page.reviews.is_empty() {
            if exhausted {
                warn!("CritiqueBrainz sync: rate-limit window exhausted");
                rate_limited = true;
            }
            break;
        }

        for review in &page.reviews {
            if changes >= budget || deadline_reached(deadline_ms) {
                break;
            }
            if review.entity_type != entity.cb_name() {
                warn!(
                    "CritiqueBrainz sync: skipping unexpected entity type '{}'",
                    review.entity_type
                );
                continue;
            }
            let Some(rating) = review.rating() else {
                continue;
            };
            if !(1..=5).contains(&rating) {
                warn!("CritiqueBrainz sync: skipping out-of-range rating {rating}");
                continue;
            }
            if !is_valid_mbid(&review.entity_id) {
                warn!(
                    "CritiqueBrainz sync: skipping malformed entity id '{}'",
                    review.entity_id
                );
                continue;
            }
            let entity_id = review.entity_id.to_ascii_lowercase();
            let entity_key = cb_entity_key(entity, &entity_id);
            let state = cb_state_value(rating, rule);
            if settled.get(&entity_key).map(String::as_str) == Some(state.as_str()) {
                continue;
            }
            examined += 1;
            match apply_cb_state(settings, link, entity, &entity_id, rating, rule, settled) {
                None => unmatched += 1,
                Some(attempted) => changes += attempted,
            }
        }

        if exhausted {
            warn!("CritiqueBrainz sync: rate-limit window exhausted");
            rate_limited = true;
            break;
        }
        match cb_next_offset(offset, page.reviews.len() as i64, page.count) {
            Some(next) => offset = next,
            None => break,
        }
    }
    info!(
        "CritiqueBrainz sync: {} ratings for '{}' (examined {examined}, changes {changes}, no local match {unmatched})",
        entity.cb_name(),
        link.nd_username
    );
    (changes, rate_limited)
}

/// The next CritiqueBrainz page offset, or `None` when the list is exhausted.
fn cb_next_offset(offset: i64, page_len: i64, count: i64) -> Option<i64> {
    if page_len <= 0 {
        return None;
    }
    let next = offset + page_len;
    if next >= count {
        None
    } else {
        Some(next)
    }
}

/// Applies one required state to every local Navidrome item matching the CritiqueBrainz entity.
fn apply_cb_state(
    settings: &Settings,
    link: &UserLink,
    entity: CbEntity,
    mbid: &str,
    rating: i64,
    rule: CbRule,
    settled: &mut HashMap<String, String>,
) -> Option<i64> {
    let entity_key = cb_entity_key(entity, mbid);
    let state = cb_state_value(rating, rule);
    let items = lookup_local_items(link, entity, mbid);
    if items.is_empty() {
        debug!(
            "CritiqueBrainz sync: no local match for {} {mbid}",
            entity.cb_name()
        );
        return None;
    }

    let rating_targets = if rule.sync_rating {
        pending_rating(&items, rating)
    } else {
        Vec::new()
    };
    let favorite_targets = if rule.favorite_at > 0 && rating >= rule.favorite_at {
        pending_favorite(&items)
    } else {
        Vec::new()
    };

    if settings.dry_run {
        if !rating_targets.is_empty() {
            info!(
                "CritiqueBrainz sync [dry-run]: would set {} '{mbid}' rating to {rating} on {} item(s)",
                entity.cb_name(),
                rating_targets.len()
            );
        }
        if !favorite_targets.is_empty() {
            info!(
                "CritiqueBrainz sync [dry-run]: would favorite {} '{mbid}' ({} item(s))",
                entity.cb_name(),
                favorite_targets.len()
            );
        }
        mark_cb_settled(settings, settled, &link.nd_username, &entity_key, &state);
        return Some(rating_targets.len() as i64 + i64::from(!favorite_targets.is_empty()));
    }

    let mut attempted = 0i64;
    for item in &rating_targets {
        attempted += 1;
        if !set_rating(link, &item.id, rating) {
            return Some(attempted);
        }
    }
    if !favorite_targets.is_empty() {
        attempted += 1;
        let favorite_ids: Vec<String> = favorite_targets
            .iter()
            .map(|item| item.id.clone())
            .collect();
        if !favorite_items(
            link,
            entity.favorite_param(),
            &favorite_ids,
            "CritiqueBrainz sync",
        ) {
            return Some(attempted);
        }
    }
    if attempted > 0 {
        info!(
            "CritiqueBrainz sync: {} '{mbid}' -> {state} (rating on {}, favorite on {} item(s))",
            entity.cb_name(),
            rating_targets.len(),
            favorite_targets.len()
        );
    }
    mark_cb_settled(settings, settled, &link.nd_username, &entity_key, &state);
    Some(attempted)
}

/// The local items that do not hold the wanted rating yet.
fn pending_rating(items: &[SearchItem], rating: i64) -> Vec<&SearchItem> {
    items
        .iter()
        .filter(|item| item.user_rating != Some(rating))
        .collect()
}

/// The local items that are not marked as a Favorite yet.
fn pending_favorite(items: &[SearchItem]) -> Vec<&SearchItem> {
    items
        .iter()
        .filter(|item| item.favorited.is_none())
        .collect()
}

/// Finds every local Navidrome item matching one CritiqueBrainz entity id.
fn lookup_local_items(link: &UserLink, entity: CbEntity, mbid: &str) -> Vec<SearchItem> {
    let uri = format!(
        "search3?query={}&artistCount={MATCH_COUNT}&albumCount={MATCH_COUNT}&songCount={MATCH_COUNT}&u={}",
        percent_encode(mbid),
        percent_encode(&link.nd_username)
    );
    let body = match subsonicapi::call(&uri) {
        Ok(body) => body,
        Err(e) => {
            warn!("CritiqueBrainz sync: search3 failed for {mbid}: {e}");
            return Vec::new();
        }
    };
    let envelope = match serde_json::from_str::<SubsonicEnvelope>(&body) {
        Ok(envelope) => envelope,
        Err(e) => {
            warn!("CritiqueBrainz sync: malformed search3 response for {mbid}: {e}");
            return Vec::new();
        }
    };
    if envelope.response.status != "ok" {
        warn!("CritiqueBrainz sync: search3 failed for {mbid}: {body}");
        return Vec::new();
    }
    let Some(result) = envelope.response.search_result3 else {
        return Vec::new();
    };
    let mut items = match entity {
        CbEntity::Artist => result.artist,
        CbEntity::ReleaseGroup => result.album,
        CbEntity::Recording => result.song,
    };
    items.retain(|item| {
        if item.id.is_empty() {
            return false;
        }
        if entity.echoes_queried_mbid()
            && !item.mbid.is_empty()
            && !item.mbid.eq_ignore_ascii_case(mbid)
        {
            debug!(
                "CritiqueBrainz sync: search3 returned {} '{}' for {mbid}, skipping",
                entity.cb_name(),
                item.mbid
            );
            return false;
        }
        true
    });
    items
}

/// Sets one Navidrome rating through Subsonic.
fn set_rating(link: &UserLink, id: &str, rating: i64) -> bool {
    let uri = format!(
        "setRating?id={}&rating={rating}&u={}",
        percent_encode(id),
        percent_encode(&link.nd_username)
    );
    subsonic_call_ok(&uri, "setRating", "CritiqueBrainz sync")
}

/// KVStore key prefix for the CritiqueBrainz states already applied for one user.
fn cb_settled_prefix(nd_username: &str) -> String {
    format!("cbsynced:{nd_username}:")
}

/// True when `suffix` (after `cbsynced:<user>:`) is a current `<entity>:<mbid>` key.
fn is_current_cb_suffix(suffix: &str) -> bool {
    let Some((entity, mbid)) = suffix.split_once(':') else {
        return false;
    };
    matches!(entity, "artist" | "release_group" | "recording") && is_valid_mbid(mbid)
}

/// True when `suffix` (after `cbsynced:<user>:`) matches the exact v0.2.0 legacy key shape
/// `<entity>:<valid_mbid>:<state>` so another user whose name contains `:` is never pruned.
fn is_legacy_cb_suffix(suffix: &str) -> bool {
    let mut parts = suffix.split(':');
    let Some(entity) = parts.next() else {
        return false;
    };
    let Some(mbid) = parts.next() else {
        return false;
    };
    let Some(state) = parts.next() else {
        return false;
    };
    matches!(entity, "artist" | "release_group" | "recording")
        && is_valid_mbid(mbid)
        && (state.starts_with('r') || state.starts_with('f'))
}

/// Loads a user's applied CritiqueBrainz states once per pass, keyed by `<entity>:<mbid>`.
/// Legacy keys from 0.2.0 (`<entity>:<mbid>:r...`) are pruned when not in dry-run mode.
fn load_cb_settled(nd_username: &str, dry_run: bool) -> HashMap<String, String> {
    let prefix = cb_settled_prefix(nd_username);
    let keys = match kvstore::list(&prefix) {
        Ok(keys) => keys,
        Err(e) => {
            warn!("CritiqueBrainz sync: could not load settled state: {e}");
            return HashMap::new();
        }
    };

    let mut current_keys = Vec::new();
    let mut legacy_keys = Vec::new();
    for key in keys {
        let Some(suffix) = key.strip_prefix(&prefix) else {
            continue;
        };
        if is_current_cb_suffix(suffix) {
            current_keys.push(key);
        } else if is_legacy_cb_suffix(suffix) {
            legacy_keys.push(key);
        }
    }

    if !dry_run {
        for key in legacy_keys {
            if let Err(e) = kvstore::delete(&key) {
                warn!("CritiqueBrainz sync: could not delete legacy key '{key}': {e}");
            }
        }
    }

    let mut settled = HashMap::new();
    // `nd-pdk`'s `KVStoreGetManyResponse` omits `base64_bytes` on `values` and fails on non-empty
    // base64 payloads, whereas `kvstore::get` handles `base64_bytes` properly.
    for key in current_keys {
        let Some(entity_key) = key.strip_prefix(&prefix) else {
            continue;
        };
        match kvstore::get(&key) {
            Ok(Some(raw)) => {
                if let Ok(state) = String::from_utf8(raw) {
                    settled.insert(entity_key.to_ascii_lowercase(), state);
                }
            }
            Ok(None) => {}
            Err(e) => {
                warn!("CritiqueBrainz sync: could not load settled value for '{entity_key}': {e}");
            }
        }
    }
    settled
}

/// Records one applied CritiqueBrainz state for a user. Persistence is skipped in dry-run mode.
fn mark_cb_settled(
    settings: &Settings,
    settled: &mut HashMap<String, String>,
    nd_username: &str,
    entity_key: &str,
    state: &str,
) {
    settled.insert(entity_key.to_string(), state.to_string());
    if settings.dry_run {
        return;
    }
    let key = format!("{}{entity_key}", cb_settled_prefix(nd_username));
    if let Err(e) = kvstore::set(&key, state.as_bytes().to_vec()) {
        warn!("CritiqueBrainz sync: could not persist settled '{entity_key}': {e}");
    }
}

/// Suffix identifying one CritiqueBrainz entity under `cbsynced:<user>:`.
fn cb_entity_key(entity: CbEntity, mbid: &str) -> String {
    format!("{}:{mbid}", entity.cb_name())
}

/// The applied state value of one entity under one rule.
fn cb_state_value(rating: i64, rule: CbRule) -> String {
    let mut value = String::new();
    if rule.sync_rating {
        value.push_str(&format!("r{rating}:"));
    }
    if rule.favorite_at > 0 {
        value.push_str(if rating >= rule.favorite_at {
            "f1"
        } else {
            "f0"
        });
    }
    value
}

/// Response from `/user/<username>`.
#[derive(Debug, Deserialize)]
struct CbUserEnvelope {
    #[serde(default)]
    user: Option<CbUser>,
}

#[derive(Debug, Deserialize)]
struct CbUser {
    #[serde(default)]
    id: String,
}

/// One page of the CritiqueBrainz review list.
#[derive(Debug, Deserialize)]
struct CbReviewPage {
    #[serde(default)]
    count: i64,
    #[serde(default)]
    reviews: Vec<CbReview>,
}

/// One rating or review. Unknown fields are ignored by design.
#[derive(Debug, Deserialize)]
struct CbReview {
    #[serde(default)]
    entity_id: String,
    #[serde(default)]
    entity_type: String,
    #[serde(default)]
    rating: Option<i64>,
    #[serde(default)]
    last_revision: Option<CbRevision>,
}

impl CbReview {
    /// The rating the CritiqueBrainz website shows. The newest revision wins, which is also
    /// what its own list endpoint filters on; the review row's copy is only a fallback.
    fn rating(&self) -> Option<i64> {
        self.last_revision
            .as_ref()
            .and_then(|revision| revision.rating)
            .or(self.rating)
    }
}

#[derive(Debug, Deserialize)]
struct CbRevision {
    #[serde(default)]
    rating: Option<i64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_key_encodes_exactly_what_the_rule_applies() {
        let rating_only = CbRule {
            sync_rating: true,
            favorite_at: 0,
        };
        let favorite_only = CbRule {
            sync_rating: false,
            favorite_at: 4,
        };
        let both = CbRule {
            sync_rating: true,
            favorite_at: 4,
        };

        assert_ne!(
            cb_state_value(4, rating_only),
            cb_state_value(5, rating_only)
        );
        assert_eq!(cb_state_value(3, favorite_only), "f0");
        assert_eq!(cb_state_value(4, favorite_only), "f1");
        assert_eq!(cb_state_value(4, rating_only), "r4:");
        assert_ne!(cb_state_value(3, both), cb_state_value(4, both));
        assert_ne!(
            cb_entity_key(CbEntity::Artist, "a"),
            cb_entity_key(CbEntity::Recording, "a")
        );

        let mut settled = HashMap::new();
        let key = cb_entity_key(CbEntity::ReleaseGroup, "m");
        settled.insert(key.clone(), cb_state_value(4, both));
        settled.insert(key.clone(), cb_state_value(5, both));
        assert_ne!(
            settled.get(&key).map(String::as_str),
            Some(cb_state_value(4, both).as_str())
        );
    }

    #[test]
    fn only_the_items_missing_the_state_are_touched() {
        let item = |id: &str, favorited: Option<&str>, user_rating: Option<i64>| SearchItem {
            id: id.to_string(),
            mbid: String::new(),
            favorited: favorited.map(str::to_string),
            user_rating,
        };
        let items = vec![
            item("unrated-unfavorited", None, None),
            item(
                "already-5-and-favorited",
                Some("2024-05-05T00:00:00Z"),
                Some(5),
            ),
            item("rated-4-unfavorited", None, Some(4)),
            item("rated-5-unfavorited", None, Some(5)),
        ];

        let rated: Vec<&str> = pending_rating(&items, 5)
            .iter()
            .map(|i| i.id.as_str())
            .collect();
        assert_eq!(rated, vec!["unrated-unfavorited", "rated-4-unfavorited"]);

        let favorited: Vec<&str> = pending_favorite(&items)
            .iter()
            .map(|i| i.id.as_str())
            .collect();
        assert_eq!(
            favorited,
            vec![
                "unrated-unfavorited",
                "rated-4-unfavorited",
                "rated-5-unfavorited"
            ]
        );
    }

    #[test]
    fn cb_next_offset_advances_by_the_rows_returned_and_stops_at_the_end() {
        assert_eq!(cb_next_offset(0, 50, 165), Some(50));
        assert_eq!(cb_next_offset(100, 50, 165), Some(150));
        assert_eq!(cb_next_offset(150, 15, 165), None);
        assert_eq!(cb_next_offset(0, 50, 50), None);
        assert_eq!(cb_next_offset(0, 0, 10), None);
    }

    #[test]
    fn rule_deserializes_from_the_manifest_keys() {
        let rule: CbRule = serde_json::from_str(r#"{"sync_rating":true,"favorite_at":4}"#)
            .expect("manifest key shape");
        assert!(rule.sync_rating);
        assert_eq!(rule.favorite_at, 4);
        let absent: CbRule = serde_json::from_str("{}").expect("absent keys default");
        assert!(absent.is_disabled());
    }

    #[test]
    fn favorite_param_matches_the_subsonic_endpoint() {
        assert_eq!(CbEntity::Recording.favorite_param(), "id");
        assert_eq!(CbEntity::ReleaseGroup.favorite_param(), "albumId");
        assert_eq!(CbEntity::Artist.favorite_param(), "artistId");
        assert_eq!(CbEntity::ReleaseGroup.cb_name(), "release_group");
        assert!(!CbEntity::ReleaseGroup.echoes_queried_mbid());
        assert!(CbEntity::Artist.echoes_queried_mbid());
        assert!(CbEntity::Recording.echoes_queried_mbid());
    }

    #[test]
    fn rule_is_disabled_only_when_both_actions_are_off() {
        assert!(CbRule {
            sync_rating: false,
            favorite_at: 0
        }
        .is_disabled());
        assert!(!CbRule {
            sync_rating: true,
            favorite_at: 0
        }
        .is_disabled());
        assert!(!CbRule {
            sync_rating: false,
            favorite_at: 5
        }
        .is_disabled());
    }

    #[test]
    fn review_rating_prefers_the_newest_revision() {
        let page: CbReviewPage = serde_json::from_str(
            r#"{"count":165,"limit":50,"offset":0,"reviews":[
                 {"entity_id":"63f689ce-a3bb-4c6c-b468-50a21e9c77a8","entity_type":"release_group","rating":4,
                  "last_revision":{"id":18060,"rating":5,"text":null}},
                 {"entity_id":"958b7ebf-163c-4d1b-a9bc-de394a2880be","entity_type":"event","rating":4,
                  "last_revision":{"id":18096,"rating":null,"text":null}},
                 {"entity_id":"e2bb3e11-2b48-4c71-b257-5e5ba79ce270","entity_type":"recording"}]}"#,
        )
        .expect("real CritiqueBrainz page shape");

        assert_eq!(page.count, 165);
        assert_eq!(page.reviews.len(), 3);
        assert_eq!(page.reviews[0].rating(), Some(5));
        assert_eq!(page.reviews[1].rating(), Some(4));
        assert_eq!(page.reviews[2].rating(), None);
        assert!(page.reviews[0].entity_type == CbEntity::ReleaseGroup.cb_name());
    }

    #[test]
    fn legacy_cb_suffix_only_matches_real_v020_keys_and_ignores_colon_usernames() {
        assert!(is_current_cb_suffix(
            "artist:63f689ce-a3bb-4c6c-b468-50a21e9c77a8"
        ));
        assert!(is_legacy_cb_suffix(
            "artist:63f689ce-a3bb-4c6c-b468-50a21e9c77a8:r4:f1"
        ));
        assert!(is_legacy_cb_suffix(
            "release_group:63f689ce-a3bb-4c6c-b468-50a21e9c77a8:f1"
        ));
        // Another user whose name starts with `a:` under prefix `cbsynced:a:` must not be pruned.
        assert!(!is_current_cb_suffix(
            "b:artist:63f689ce-a3bb-4c6c-b468-50a21e9c77a8"
        ));
        assert!(!is_legacy_cb_suffix(
            "b:artist:63f689ce-a3bb-4c6c-b468-50a21e9c77a8"
        ));
    }
}
