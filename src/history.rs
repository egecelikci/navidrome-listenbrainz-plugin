//! Opt-in two-stage ListenBrainz play-history sync.
//!
//! Stage 1 (initial backfill via `TaskQueue`): acquires a full-history ListenBrainz Export API
//! ZIP, streams it directly to `/storage` via `http::execute` + `stream::copy`, decompresses in
//! WASM, resolves exact recording MBIDs via `Matcher`, deduplicates against `ScrobbleRetriever`
//! and SQLite `history_fingerprints`, and submits missing plays via Subsonic `scrobble`.
//!
//! Stage 2 (ongoing incremental catch-up on the existing schedule): fetches small pages via
//! `GET /1/user/<user>/listens?min_ts=<cursor>&count=1000` with a 24-hour lookback window to
//! capture late-mapped and offline scrobbles, guarded by a short SQLite lease so overlapping
//! scheduler callbacks cannot double-count plays.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Seek};
use std::path::Path;

use extism_pdk::{debug, info, warn};
use nd_pdk::host::{
    http, matcher, scheduler, scrobbleretriever, sqlite, storage, subsonicapi, task, users,
};
use nd_pdk::types::{stream, SongRef};
use serde::Deserialize;
use zip::ZipArchive;

use crate::http::{
    api_get, deadline_reached, hex_encode, is_valid_mbid, log_rate_limit, month_bounds_unix,
    now_unix_ms, now_unix_secs, parse_iso8601_utc, percent_encode, rate_limit_exhausted,
    parse_json, send_request, sleep_ms, stream_header_value, subsonic_call_ok, subsonic_ok,
    ApiState, Stop, LB_ROOT, USER_AGENT,
};
use crate::{load_settings, Settings, UserLink};

/// Task queue name for long-running initial play-history backfill jobs.
pub(crate) const HISTORY_QUEUE: &str = "history-backfill";
/// Scheduler payload prefix used to wake up export polling when WASI sleep is a no-op.
pub(crate) const HISTORY_POLL_PREFIX: &str = "history-poll:";
/// Listens requested per incremental catch-up page. The API caps this value at 1000.
const HISTORY_LISTENS_PAGE_SIZE: i64 = 1000;
/// Maximum incremental catch-up pages per user per scheduled pass, keeping the pass safely inside
/// Navidrome's 30 s scheduler call budget and within ListenBrainz's bounded-paging guideline.
const HISTORY_INCREMENTAL_MAX_PAGES: usize = 3;
/// Lookback window (seconds) applied to the first incremental page so listens whose MBID mapping
/// lagged slightly or offline mobile scrobbles submitted late are still captured.
const HISTORY_INCREMENTAL_LOOKBACK_SECS: i64 = 24 * 60 * 60;
/// Maximum plays submitted per user in one scheduled incremental pass so Subsonic `scrobble`
/// transactions stay well inside the 30 s scheduler timeout.
const HISTORY_INCREMENTAL_MAX_SUBMISSIONS: usize = 200;
/// SQLite lease duration (seconds) protecting `sync_history_incremental` against concurrent
/// startup + cron overlap. Slightly longer than the 30 s scheduler hard kill.
const HISTORY_LEASE_TTL_SECS: i64 = 35;
/// Maximum plays submitted in one Subsonic `scrobble` call so each host transaction stays small.
const SCROBBLE_BATCH_SIZE: usize = 100;
/// Maximum fingerprints checked in one SQLite `IN (...)` query, well under the 500-row query cap.
const SQLITE_LOOKUP_CHUNK: usize = 200;
/// Maximum fingerprint rows inserted in one multi-row SQLite `INSERT`.
const SQLITE_INSERT_CHUNK: usize = 100;
/// Timestamp tolerance (seconds) when matching a ListenBrainz listen against an existing
/// Navidrome scrobble to absorb sub-second rounding without collapsing separate plays.
const HISTORY_DEDUP_WINDOW_SECS: i64 = 5;
/// Initial wait between ListenBrainz export status polls, in seconds.
const EXPORT_POLL_INITIAL_SECS: i64 = 30;
/// Maximum wait between ListenBrainz export status polls, in seconds.
const EXPORT_POLL_MAX_SECS: i64 = 120;
/// Maximum consecutive transient errors tolerated while polling an export job.
const EXPORT_POLL_MAX_ERRORS: usize = 3;
/// Maximum age of a completed full-history export that may be reused instead of requesting a new one.
const EXPORT_REUSE_MAX_AGE_SECS: i64 = 24 * 60 * 60;
/// Header timeout for streaming export ZIP downloads via `http::execute` (body read has no limit).
const EXPORT_DOWNLOAD_HEADER_TIMEOUT_MS: i32 = 60_000;
/// Guidance for the mandatory dry-run step before the first live play-history import.
const DRY_RUN_FIRST_HINT: &str =
    "run one pass with sync_history = true and dry_run = true until the preview completes";
/// Guidance for the explicit scrobble-echo acknowledgement required before live imports.
const CONFIRM_ECHO_HINT: &str = "set confirm_player_scrobbling_disabled after switching Scrobbling OFF for every linked user's 'navidrome-listenbrainz-plugin []' player (or '<installed .ndp filename> []' if the .ndp was renamed) in Navidrome Settings -> Players";

/// Persistent per-user play-history sync state stored in the plugin's private SQLite database.
#[derive(Debug, Clone, Default)]
struct HistoryState {
    watermark: i64,
    backfill_done: bool,
    dry_run_done: bool,
    active_task_id: String,
    active_export_id: Option<i64>,
    export_poll_delay_sec: i64,
    next_poll_at: i64,
    downloaded_export_id: Option<i64>,
    updated_at: i64,
}

/// Tallies reported at the end of a backfill or incremental play-history pass.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct HistoryStats {
    submitted: usize,
    already_imported: usize,
    already_in_navidrome: usize,
    unmatched: usize,
    unmapped: usize,
    malformed: usize,
}

/// A parsed, valid listen ready for deduplication, track resolution, and submission.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedListen {
    fingerprint: String,
    listened_at_sec: i64,
    listened_at_ms: i64,
    mbid: String,
}

/// Classification of one raw listen record from an export JSONL line or `/listens` response.
#[derive(Debug, PartialEq, Eq)]
enum ListenParse {
    Blank,
    Malformed,
    Unmapped { listened_at_sec: i64 },
    Ok(ParsedListen),
}

/// A matched play queued for Subsonic `scrobble` submission.
struct QueuedPlay {
    fingerprint: String,
    media_id: String,
    listened_at_ms: i64,
}

/// Existing Navidrome scrobbles indexed by both `media_file_id` and `recording_mbid` so a listen
/// already recorded in Navidrome is skipped even when a recording exists in multiple copies.
#[derive(Debug, Default)]
struct ExistingScrobbles {
    by_media_id: HashMap<String, Vec<i64>>,
    by_mbid: HashMap<String, Vec<i64>>,
}

impl ExistingScrobbles {
    /// Builds an index from raw `ScrobbleRef` rows plus a `media_file_id -> Option<mbid>` cache.
    fn build(
        scrobbles: &[scrobbleretriever::ScrobbleRef],
        media_to_mbid: &HashMap<String, Option<String>>,
    ) -> Self {
        let mut by_media_id: HashMap<String, Vec<i64>> = HashMap::new();
        let mut by_mbid: HashMap<String, Vec<i64>> = HashMap::new();
        for scrobble in scrobbles {
            if scrobble.media_file_id.is_empty() {
                continue;
            }
            by_media_id
                .entry(scrobble.media_file_id.clone())
                .or_default()
                .push(scrobble.submission_time);
            if let Some(Some(mbid)) = media_to_mbid.get(&scrobble.media_file_id) {
                by_mbid
                    .entry(mbid.clone())
                    .or_default()
                    .push(scrobble.submission_time);
            }
        }
        for times in by_media_id.values_mut() {
            times.sort_unstable();
        }
        for times in by_mbid.values_mut() {
            times.sort_unstable();
        }
        Self {
            by_media_id,
            by_mbid,
        }
    }

    /// True when Navidrome already has a scrobble for the same media file or recording MBID
    /// within `window_secs` of `listened_at_sec`.
    fn contains(&self, media_id: &str, mbid: &str, listened_at_sec: i64, window_secs: i64) -> bool {
        if let Some(times) = self.by_media_id.get(media_id) {
            if has_timestamp_near(times, listened_at_sec, window_secs) {
                return true;
            }
        }
        if let Some(times) = self.by_mbid.get(mbid) {
            if has_timestamp_near(times, listened_at_sec, window_secs) {
                return true;
            }
        }
        false
    }
}

/// Lazily loads one month's existing Navidrome scrobbles only when the month actually contains at
/// least one listen not yet recorded in SQLite `history_fingerprints`.
struct LazyMonthScrobbles<'a> {
    nd_username: &'a str,
    entry_name: &'a str,
    first_scrobble: Option<i64>,
    last_scrobble: Option<i64>,
    batch_size: usize,
    loaded: Option<ExistingScrobbles>,
}

impl<'a> LazyMonthScrobbles<'a> {
    fn new(
        nd_username: &'a str,
        entry_name: &'a str,
        first_scrobble: Option<i64>,
        last_scrobble: Option<i64>,
        batch_size: usize,
    ) -> Self {
        Self {
            nd_username,
            entry_name,
            first_scrobble,
            last_scrobble,
            batch_size,
            loaded: None,
        }
    }

    fn get_or_load(
        &mut self,
        media_to_mbid: &mut HashMap<String, Option<String>>,
    ) -> Result<&ExistingScrobbles, String> {
        if self.loaded.is_none() {
            let loaded = load_existing_scrobbles_for_month(
                self.nd_username,
                self.entry_name,
                self.first_scrobble,
                self.last_scrobble,
                self.batch_size,
                media_to_mbid,
            )?;
            self.loaded = Some(loaded);
        }
        // Safe without unwrap: populated immediately above when `None`.
        self.loaded
            .as_ref()
            .ok_or_else(|| "existing scrobbles failed to initialize".to_string())
    }
}

/// Result of acquiring an export ZIP for initial play-history backfill.
enum ExportAcquire {
    Ready { export_id: i64, zip_path: String },
    Waiting { export_id: i64, delay_secs: i64 },
    Failed(String),
}

/// Classification of one `GET /1/export/<id>` poll attempt.
enum PollStep {
    Export(LbExport),
    NotFound,
    Transient(String),
    Permanent(String),
}

/// Outcome of waiting for one ListenBrainz export job to complete.
enum PollWaitResult {
    Completed(LbExport),
    Rescheduled(i64),
    NotFound,
    Failed(String),
}

/// An entry returned by `/1/export/list`, `POST /1/export/`, or `GET /1/export/<id>`.
#[derive(Debug, Clone, Deserialize)]
struct LbExport {
    #[serde(default)]
    export_id: i64,
    #[serde(rename = "type", default)]
    export_type: String,
    #[serde(default)]
    status: String,
    #[serde(default)]
    progress: Option<serde_json::Value>,
    #[serde(default)]
    created: Option<String>,
    #[serde(default)]
    available_until: Option<String>,
    #[serde(default)]
    start_time: Option<LbTimeField>,
    #[serde(default)]
    end_time: Option<LbTimeField>,
}

/// Export `start_time` / `end_time` fields can arrive as integer/float seconds or timestamp strings.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
enum LbTimeField {
    Int(i64),
    Float(f64),
    Str(String),
}

/// Listen `listened_at` is an integer in `/listens` responses and may be a float in export JSONL.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
enum ListenTimestamp {
    Int(i64),
    Float(f64),
}

/// Response envelope from `GET /1/user/<user>/listens`.
#[derive(Debug, Deserialize)]
struct ListensEnvelope {
    #[serde(default)]
    payload: ListensPayload,
}

#[derive(Debug, Default, Deserialize)]
struct ListensPayload {
    #[serde(default)]
    count: i64,
    #[serde(default)]
    listens: Vec<RawListen>,
}

/// One listen record from either an export JSONL line or a `/listens` API page.
#[derive(Debug, Deserialize)]
struct RawListen {
    #[serde(default)]
    listened_at: Option<ListenTimestamp>,
    #[serde(default)]
    track_metadata: Option<ListenTrackMetadata>,
}

#[derive(Debug, Deserialize)]
struct ListenTrackMetadata {
    #[serde(default)]
    mbid_mapping: Option<ListenMbidMapping>,
    #[serde(default)]
    additional_info: Option<ListenAdditionalInfo>,
}

#[derive(Debug, Deserialize)]
struct ListenMbidMapping {
    #[serde(default)]
    recording_mbid: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ListenAdditionalInfo {
    #[serde(default)]
    recording_mbid: Option<String>,
}

/// Decision for an initial play-history backfill before it is enqueued or run.
#[derive(Debug, PartialEq, Eq)]
enum BackfillGate {
    Run,
    AlreadyDone,
    DryRunAlreadyDone,
    Blocked(&'static str),
}

/// Applies the dry-run-first and echo-confirmation gates to an initial backfill.
/// Dry-run previews are always allowed so a first-run admin can register the plugin player
/// and then disable Scrobbling on it before enabling live imports.
fn backfill_gate(settings: &Settings, state: &HistoryState) -> BackfillGate {
    if state.backfill_done {
        return BackfillGate::AlreadyDone;
    }
    if settings.dry_run {
        if state.dry_run_done {
            return BackfillGate::DryRunAlreadyDone;
        }
        return BackfillGate::Run;
    }
    if !state.dry_run_done {
        return BackfillGate::Blocked(DRY_RUN_FIRST_HINT);
    }
    if !settings.confirm_player_scrobbling_disabled {
        return BackfillGate::Blocked(CONFIRM_ECHO_HINT);
    }
    BackfillGate::Run
}

/// Applies the echo-confirmation gate to live incremental catch-up.
fn incremental_block(settings: &Settings) -> Option<&'static str> {
    (!settings.dry_run && !settings.confirm_player_scrobbling_disabled).then_some(CONFIRM_ECHO_HINT)
}

/// Runs play-history sync for one user during a scheduled pass: enqueues the one-time backfill
/// task if it has not completed yet (the Export API uses the token directly and does not need
/// `lb_username`), or runs incremental `/listens` catch-up once it has.
/// Returns true when ListenBrainz asked the client to pause for the rest of the pass.
pub(crate) fn sync_history_for_user(
    settings: &Settings,
    link: &UserLink,
    lb_username: Option<&str>,
    api: &mut ApiState,
    deadline_ms: i64,
) -> bool {
    let state = match load_history_state(&link.nd_username) {
        Ok(state) => state,
        Err(e) => {
            warn!(
                "Play-history sync: could not read SQLite state for '{}': {e}",
                link.nd_username
            );
            return false;
        }
    };
    if !state.backfill_done {
        match backfill_gate(settings, &state) {
            BackfillGate::Run => enqueue_backfill_if_idle(&link.nd_username, &state, false),
            BackfillGate::DryRunAlreadyDone => debug!(
                "Play-history sync [dry-run]: preview already completed for '{}'; turn off dry_run to import",
                link.nd_username
            ),
            BackfillGate::Blocked(reason) => warn!(
                "Play-history sync: skipped for '{}': {reason}",
                link.nd_username
            ),
            BackfillGate::AlreadyDone => {}
        }
        return false;
    }
    if let Some(reason) = incremental_block(settings) {
        warn!(
            "Play-history sync: incremental catch-up skipped for '{}': {reason}",
            link.nd_username
        );
        return false;
    }
    let Some(lb_username) = lb_username else {
        return false;
    };
    if deadline_reached(deadline_ms) {
        return false;
    }
    sync_history_incremental(settings, link, lb_username, state, api, deadline_ms)
}

/// Resumes a user's initial backfill after a one-time export-poll timer fires.
pub(crate) fn resume_history_backfill(nd_username: &str) {
    let Some(settings) = load_settings() else {
        return;
    };
    if !settings.sync_history {
        return;
    }
    let authorized = match users::get_users() {
        Ok(list) => list.into_iter().any(|u| u.user_name == nd_username),
        Err(e) => {
            warn!("Play-history sync: could not verify assigned users: {e}");
            return;
        }
    };
    if !authorized || !settings.links.iter().any(|l| l.nd_username == nd_username) {
        return;
    }
    let state = match load_history_state(nd_username) {
        Ok(state) => state,
        Err(e) => {
            warn!("Play-history sync: could not read SQLite state for '{nd_username}': {e}");
            return;
        }
    };
    match backfill_gate(&settings, &state) {
        BackfillGate::Run => enqueue_backfill_if_idle(nd_username, &state, true),
        BackfillGate::AlreadyDone | BackfillGate::DryRunAlreadyDone => {}
        BackfillGate::Blocked(reason) => {
            warn!("Play-history sync: backfill resume skipped for '{nd_username}': {reason}")
        }
    }
}

/// Pure guard deciding whether a periodic cron tick may enqueue a backfill task, or whether a
/// scheduled one-time export-poll timer is still pending.
fn poll_timer_pending(state: &HistoryState, now_secs: i64, bypass_poll_guard: bool) -> bool {
    !bypass_poll_guard && state.active_export_id.is_some() && now_secs < state.next_poll_at
}

/// Enqueues a backfill task on `HISTORY_QUEUE` unless one is already pending, running, or waiting
/// on an active one-time export-poll timer.
fn enqueue_backfill_if_idle(nd_username: &str, state: &HistoryState, bypass_poll_guard: bool) {
    if !state.active_task_id.is_empty() {
        match task::get(&state.active_task_id) {
            Ok(Some(info)) if info.status == "pending" || info.status == "running" => {
                debug!(
                    "Play-history sync: backfill task '{}' for '{}' is already {}",
                    state.active_task_id, nd_username, info.status
                );
                return;
            }
            Ok(_) => {}
            Err(e) => {
                debug!(
                    "Play-history sync: previous task '{}' lookup failed ({e}); enqueuing fresh task",
                    state.active_task_id
                );
            }
        }
    }
    let now = now_unix_secs();
    if poll_timer_pending(state, now, bypass_poll_guard) {
        debug!("Play-history sync: waiting for scheduled export poll timer for '{nd_username}'");
        return;
    }
    match task::enqueue(HISTORY_QUEUE, nd_username.as_bytes().to_vec()) {
        Ok(task_id) => {
            // Update only `active_task_id` and `updated_at` so a fast worker that finishes before
            // this call never has its `backfill_done` / `watermark` / `active_export_id` clobbered.
            if let Err(e) = record_active_task_id(nd_username, &task_id, now) {
                warn!("Play-history sync: could not save active task id for '{nd_username}': {e}");
            }
            info!(
                "Play-history sync: enqueued initial backfill task '{task_id}' for '{nd_username}'"
            );
        }
        Err(e) => {
            warn!("Play-history sync: could not enqueue backfill task for '{nd_username}': {e}");
        }
    }
}

/// Runs the initial full play-history backfill inside `nd_task_execute` for one user.
pub(crate) fn run_history_backfill_task(nd_username: &str) -> String {
    let Some(settings) = load_settings() else {
        return "no valid settings".to_string();
    };
    if !settings.sync_history {
        return "sync_history disabled".to_string();
    }
    let Some(link) = settings
        .links
        .iter()
        .find(|entry| entry.nd_username == nd_username)
    else {
        warn!("Play-history sync: no user link found for '{nd_username}'");
        return "user link not found".to_string();
    };
    let authorized = match users::get_users() {
        Ok(list) => list.into_iter().any(|u| u.user_name == nd_username),
        Err(e) => {
            warn!("Play-history sync: could not verify assigned users: {e}");
            return format!("users lookup failed: {e}");
        }
    };
    if !authorized {
        warn!("Play-history sync: Navidrome user '{nd_username}' is not assigned to this plugin");
        return "user not assigned".to_string();
    }

    let mut state = match load_history_state(nd_username) {
        Ok(state) => state,
        Err(e) => {
            warn!("Play-history sync: could not load SQLite state for '{nd_username}': {e}");
            return format!("sqlite load failed: {e}");
        }
    };
    match backfill_gate(&settings, &state) {
        BackfillGate::Run => {}
        BackfillGate::AlreadyDone => return "backfill already done".to_string(),
        BackfillGate::DryRunAlreadyDone => return "dry-run already completed".to_string(),
        BackfillGate::Blocked(reason) => {
            warn!("Play-history sync: backfill refused for '{nd_username}': {reason}");
            return format!("blocked: {reason}");
        }
    }

    // Ping registers this user's Subsonic player in Navidrome Settings -> Players even during a
    // dry run so administrators can disable Scrobbling on every linked user's player before live sync.
    if !ping_subsonic(link) {
        return "subsonic ping failed".to_string();
    }

    let mut api = ApiState::default();
    let (export_id, zip_path) = match acquire_export_zip(&settings, link, &mut state, &mut api) {
        ExportAcquire::Ready {
            export_id,
            zip_path,
        } => (export_id, zip_path),
        ExportAcquire::Waiting {
            export_id,
            delay_secs,
        } => {
            return format!("waiting for export {export_id} (next poll in {delay_secs}s)");
        }
        ExportAcquire::Failed(message) => {
            warn!("Play-history sync: export acquisition failed for '{nd_username}': {message}");
            state.active_task_id.clear();
            state.updated_at = now_unix_secs();
            let _ = save_history_state(nd_username, &state);
            return format!("export failed: {message}");
        }
    };

    info!(
        "Play-history sync: importing export {export_id} for '{nd_username}' (dry_run={})",
        settings.dry_run
    );
    let (stats, max_listened_at) = match process_export_zip(&settings, link, &zip_path) {
        Ok(outcome) => outcome,
        Err(ZipProcessError::CorruptArchive(message)) => {
            warn!("Play-history sync: corrupt archive for '{nd_username}': {message}");
            let _ = fs::remove_file(&zip_path);
            state.downloaded_export_id = None;
            state.active_task_id.clear();
            state.updated_at = now_unix_secs();
            let _ = save_history_state(nd_username, &state);
            return format!("corrupt archive: {message}");
        }
        Err(ZipProcessError::Runtime(message)) => {
            warn!("Play-history sync: backfill failed for '{nd_username}': {message}");
            state.active_task_id.clear();
            state.updated_at = now_unix_secs();
            let _ = save_history_state(nd_username, &state);
            return format!("import failed: {message}");
        }
    };

    let verb = if settings.dry_run {
        "would submit"
    } else {
        "submitted"
    };
    let summary = format!(
        "{} play(s) {verb}; {} already imported; {} already in Navidrome; {} not in library; {} without recording MBID; {} malformed",
        stats.submitted,
        stats.already_imported,
        stats.already_in_navidrome,
        stats.unmatched,
        stats.unmapped,
        stats.malformed
    );
    info!("Play-history sync: backfill for '{nd_username}' finished: {summary}");

    state.active_task_id.clear();
    state.active_export_id = None;
    state.export_poll_delay_sec = EXPORT_POLL_INITIAL_SECS;
    state.next_poll_at = 0;
    state.updated_at = now_unix_secs();
    if settings.dry_run {
        state.dry_run_done = true;
        info!(
            "Play-history sync [dry-run]: player 'navidrome-listenbrainz-plugin []' for '{nd_username}' is registered; switch Scrobbling OFF for every linked user's player in Navidrome Settings -> Players, then set confirm_player_scrobbling_disabled before turning off dry_run"
        );
        let _ = save_history_state(nd_username, &state);
    } else {
        let watermark = if max_listened_at > 0 {
            max_listened_at.max(state.watermark)
        } else {
            now_unix_secs().max(state.watermark)
        };
        state.watermark = watermark;
        state.backfill_done = true;
        state.dry_run_done = false;
        state.downloaded_export_id = None;
        if let Err(e) = save_history_state(nd_username, &state) {
            warn!(
                "Play-history sync: could not save completed backfill state for '{nd_username}': {e}"
            );
        }
        let _ = fs::remove_file(&zip_path);
    }
    summary
}

/// Acquires a completed full-history export ZIP for `link` and returns its path inside `/storage`.
fn acquire_export_zip(
    settings: &Settings,
    link: &UserLink,
    state: &mut HistoryState,
    api: &mut ApiState,
) -> ExportAcquire {
    let mut chosen: Option<LbExport> = None;

    if let Some(export_id) = state.active_export_id {
        let initial_delay = state
            .export_poll_delay_sec
            .clamp(EXPORT_POLL_INITIAL_SECS, EXPORT_POLL_MAX_SECS);
        match poll_export_until_ready(settings, link, state, export_id, initial_delay, api) {
            PollWaitResult::Completed(export) => {
                if is_full_history_export(&export) {
                    chosen = Some(export);
                } else {
                    info!(
                        "Play-history sync: polled export {export_id} was time-bounded; looking for a full-history export instead"
                    );
                    state.active_export_id = None;
                    state.next_poll_at = 0;
                    state.export_poll_delay_sec = EXPORT_POLL_INITIAL_SECS;
                }
            }
            PollWaitResult::Rescheduled(delay_secs) => {
                return ExportAcquire::Waiting {
                    export_id,
                    delay_secs,
                };
            }
            PollWaitResult::NotFound => {
                state.active_export_id = None;
                state.next_poll_at = 0;
                state.export_poll_delay_sec = EXPORT_POLL_INITIAL_SECS;
            }
            PollWaitResult::Failed(message) => {
                state.active_export_id = None;
                state.next_poll_at = 0;
                state.export_poll_delay_sec = EXPORT_POLL_INITIAL_SECS;
                return ExportAcquire::Failed(message);
            }
        }
    }

    if chosen.is_none() {
        let exports = match list_lb_exports(&link.token, settings.request_delay_ms, api) {
            Ok(exports) => exports,
            Err(message) => return ExportAcquire::Failed(message),
        };
        let now = now_unix_secs();

        // ListenBrainz permits only one pending export per user; wait for it instead of hitting 400.
        if let Some(pending) = exports.iter().find(|export| {
            (export.status == "waiting" || export.status == "in_progress")
                && is_history_export_type(&export.export_type)
        }) {
            let export_id = pending.export_id;
            info!(
                "Play-history sync: waiting on existing ListenBrainz export {export_id} ({}) for '{}'",
                pending.status, link.nd_username
            );
            match poll_export_until_ready(
                settings,
                link,
                state,
                export_id,
                EXPORT_POLL_INITIAL_SECS,
                api,
            ) {
                PollWaitResult::Completed(export) => {
                    if is_full_history_export(&export) {
                        chosen = Some(export);
                    } else {
                        info!(
                            "Play-history sync: existing export {export_id} was time-bounded; requesting a full-history export now that the slot is free"
                        );
                    }
                }
                PollWaitResult::Rescheduled(delay_secs) => {
                    return ExportAcquire::Waiting {
                        export_id,
                        delay_secs,
                    };
                }
                PollWaitResult::NotFound => {
                    return ExportAcquire::Failed(format!(
                        "export {export_id} vanished while polling"
                    ));
                }
                PollWaitResult::Failed(message) => return ExportAcquire::Failed(message),
            }
        }

        if chosen.is_none() {
            if let Some(reusable) = select_usable_export(&exports, now) {
                info!(
                    "Play-history sync: reusing completed ListenBrainz export {} for '{}'",
                    reusable.export_id, link.nd_username
                );
                chosen = Some(reusable);
            } else {
                info!(
                    "Play-history sync: requesting a new ListenBrainz data export for '{}'",
                    link.nd_username
                );
                let created =
                    match request_lb_export(&link.token, settings.request_delay_ms, api) {
                        Ok(export) => export,
                        Err(message) => return ExportAcquire::Failed(message),
                    };
                let export_id = created.export_id;
                match poll_export_until_ready(
                    settings,
                    link,
                    state,
                    export_id,
                    EXPORT_POLL_INITIAL_SECS,
                    api,
                ) {
                    PollWaitResult::Completed(export) => chosen = Some(export),
                    PollWaitResult::Rescheduled(delay_secs) => {
                        return ExportAcquire::Waiting {
                            export_id,
                            delay_secs,
                        };
                    }
                    PollWaitResult::NotFound => {
                        return ExportAcquire::Failed(format!(
                            "export {export_id} not found after creation"
                        ));
                    }
                    PollWaitResult::Failed(message) => return ExportAcquire::Failed(message),
                }
            }
        }
    }

    let Some(export) = chosen else {
        return ExportAcquire::Failed("no export available".to_string());
    };
    state.active_export_id = None;
    state.next_poll_at = 0;
    state.export_poll_delay_sec = EXPORT_POLL_INITIAL_SECS;

    let storage_root = match storage::get_storage_path() {
        Ok(path) if !path.is_empty() => path,
        Ok(_) => return ExportAcquire::Failed("empty storage path".to_string()),
        Err(e) => return ExportAcquire::Failed(format!("storage path error: {e}")),
    };
    let user_slug = hex_encode(&link.nd_username);
    let zip_rel = format!("history/{user_slug}/history.zip");
    let tmp_rel = format!("history/{user_slug}/history.zip.tmp");
    let zip_full = format!("{storage_root}/{zip_rel}");
    let tmp_full = format!("{storage_root}/{tmp_rel}");

    if state.downloaded_export_id == Some(export.export_id) && Path::new(&zip_full).is_file() {
        info!(
            "Play-history sync: reusing downloaded archive for export {} ('{}')",
            export.export_id, link.nd_username
        );
        return ExportAcquire::Ready {
            export_id: export.export_id,
            zip_path: zip_full,
        };
    }

    info!(
        "Play-history sync: streaming ListenBrainz export {} to storage for '{}'",
        export.export_id, link.nd_username
    );
    if let Err(message) = stream_export_download(
        &link.token,
        export.export_id,
        &tmp_rel,
        &tmp_full,
        &zip_full,
        settings.request_delay_ms,
        api,
    ) {
        return ExportAcquire::Failed(message);
    }

    state.downloaded_export_id = Some(export.export_id);
    state.updated_at = now_unix_secs();
    let _ = save_history_state(&link.nd_username, state);

    ExportAcquire::Ready {
        export_id: export.export_id,
        zip_path: zip_full,
    }
}

/// Polls `GET /1/export/<export_id>` with 30–120 s backoff and transient error retries.
///
/// If WASI sleep is a no-op (Navidrome <= v0.66.0), this yields to a host-managed one-time
/// scheduler callback so the plugin never spins or floods ListenBrainz.
fn poll_export_until_ready(
    settings: &Settings,
    link: &UserLink,
    state: &mut HistoryState,
    export_id: i64,
    initial_delay_secs: i64,
    api: &mut ApiState,
) -> PollWaitResult {
    let mut delay_secs = initial_delay_secs.clamp(EXPORT_POLL_INITIAL_SECS, EXPORT_POLL_MAX_SECS);
    let mut consecutive_errors = 0usize;

    loop {
        match fetch_lb_export(&link.token, export_id, settings.request_delay_ms, api) {
            PollStep::Export(export) => {
                consecutive_errors = 0;
                match export.status.as_str() {
                    "completed" => return PollWaitResult::Completed(export),
                    "failed" => {
                        let progress = export
                            .progress
                            .as_ref()
                            .map(|value| value.to_string())
                            .unwrap_or_else(|| "unknown error".to_string());
                        return PollWaitResult::Failed(format!(
                            "ListenBrainz export {export_id} failed: {progress}"
                        ));
                    }
                    status => {
                        info!(
                            "Play-history sync: export {export_id} is {status}; next poll in {delay_secs}s"
                        );
                    }
                }
            }
            PollStep::NotFound => return PollWaitResult::NotFound,
            PollStep::Permanent(message) => return PollWaitResult::Failed(message),
            PollStep::Transient(message) => {
                consecutive_errors += 1;
                if consecutive_errors >= EXPORT_POLL_MAX_ERRORS {
                    return PollWaitResult::Failed(format!(
                        "export {export_id} poll failed after {consecutive_errors} transient errors: {message}"
                    ));
                }
                warn!(
                    "Play-history sync: export {export_id} transient poll error ({message}); retrying in {delay_secs}s"
                );
            }
        }

        let next_delay = next_export_poll_delay(delay_secs);
        let before_ms = now_unix_ms();
        sleep_ms((delay_secs as u64).saturating_mul(1000));
        let elapsed_ms = now_unix_ms().saturating_sub(before_ms);

        // Navidrome <= v0.66.0 configures Wazero without nanosleep, so `sleep_ms` returns
        // immediately. Fall back to a real host timer instead of hammering ListenBrainz.
        if elapsed_ms < delay_secs.saturating_mul(500) {
            let now = now_unix_secs();
            state.active_export_id = Some(export_id);
            state.export_poll_delay_sec = next_delay;
            state.next_poll_at = now.saturating_add(delay_secs);
            state.active_task_id.clear();
            state.updated_at = now;
            let _ = save_history_state(&link.nd_username, state);

            let payload = format!("{HISTORY_POLL_PREFIX}{}", link.nd_username);
            // Pass an empty schedule ID so Navidrome assigns a fresh unique ID and never collides
            // with an in-flight one-time callback whose old ID is cleaned up after return.
            if let Err(e) = scheduler::schedule_one_time(delay_secs as i32, &payload, "") {
                return PollWaitResult::Failed(format!(
                    "could not schedule export poll timer: {e}"
                ));
            }
            info!(
                "Play-history sync: scheduled export {export_id} poll for '{}' in {delay_secs}s",
                link.nd_username
            );
            return PollWaitResult::Rescheduled(delay_secs);
        }

        delay_secs = next_delay;
    }
}

/// Computes the next export poll delay in seconds (30 → 45 → 67 → 100 → 120).
fn next_export_poll_delay(current_secs: i64) -> i64 {
    let grown = current_secs.saturating_mul(3) / 2;
    grown.clamp(EXPORT_POLL_INITIAL_SECS, EXPORT_POLL_MAX_SECS)
}

/// Lists all ListenBrainz exports for the token's user.
fn list_lb_exports(
    token: &str,
    delay_ms: u64,
    api: &mut ApiState,
) -> Result<Vec<LbExport>, String> {
    let url = format!("{LB_ROOT}/export/list");
    let auth = format!("Token {token}");
    let (body, _) = api_get(&url, Some(&auth), delay_ms, api).map_err(|stop| match stop {
        Stop::RateLimited => "rate limited while listing exports".to_string(),
        Stop::Transient(msg) => format!("listing exports: {msg}"),
        Stop::Fatal(msg) => format!("listing exports: {msg}"),
    })?;
    parse_json(body.as_bytes(), "/export/list response", api)
}

/// Requests a new full-history export (`POST /1/export/` with JSON body `{}`).
fn request_lb_export(
    token: &str,
    delay_ms: u64,
    api: &mut ApiState,
) -> Result<LbExport, String> {
    let url = format!("{LB_ROOT}/export/");
    let auth = format!("Token {token}");
    let response = send_request(
        "POST",
        &url,
        Some(&auth),
        Some(b"{}".to_vec()),
        delay_ms,
        api,
    )
    .map_err(|e| format!("POST /export/ failed: {e}"))?;

    if response.status_code == 429 {
        log_rate_limit(&response.headers);
        return Err("rate limited while requesting export".to_string());
    }
    if !(200..300).contains(&response.status_code) {
        return Err(format!("POST /export/ returned HTTP {}", response.status_code));
    }
    let context = "POST /export/ response";
    parse_json(&response.body, context, api)
}

/// Polls one ListenBrainz export job, classifying gateway HTML blips and 429/5xx as transient.
fn fetch_lb_export(
    token: &str,
    export_id: i64,
    delay_ms: u64,
    api: &mut ApiState,
) -> PollStep {
    let url = format!("{LB_ROOT}/export/{export_id}");
    let auth = format!("Token {token}");
    let response = match send_request("GET", &url, Some(&auth), None, delay_ms, api) {
        Ok(resp) => resp,
        Err(e) => return PollStep::Transient(e),
    };

    if response.status_code == 404 {
        return PollStep::NotFound;
    }
    if response.status_code == 429 {
        log_rate_limit(&response.headers);
        return PollStep::Transient("HTTP 429".to_string());
    }
    if response.status_code >= 500 {
        return PollStep::Transient(format!("HTTP {}", response.status_code));
    }
    if !(200..300).contains(&response.status_code) {
        return PollStep::Permanent(format!("HTTP {}", response.status_code));
    }
    if rate_limit_exhausted(&response.headers) {
        warn!("Play-history sync: ListenBrainz rate-limit window exhausted during export poll");
    }
    // ListenBrainz gateways occasionally return an HTML error page with HTTP 200; treat invalid
    // UTF-8 or JSON on poll as transient so the loop retries.
    let body = match String::from_utf8(response.body) {
        Ok(body) => body,
        Err(e) => return PollStep::Transient(format!("invalid UTF-8: {e}")),
    };
    match serde_json::from_str::<LbExport>(&body) {
        Ok(export) => PollStep::Export(export),
        Err(e) => PollStep::Transient(format!("invalid JSON: {e}")),
    }
}

/// Streams a completed ListenBrainz export ZIP straight from `http::execute` into `/storage`
/// without buffering the archive in WASM memory, validates that it opens as a ZIP archive, and
/// atomically renames it into place.
#[allow(clippy::too_many_arguments)]
fn stream_export_download(
    token: &str,
    export_id: i64,
    tmp_rel: &str,
    tmp_full: &str,
    zip_full: &str,
    delay_ms: u64,
    api: &mut ApiState,
) -> Result<(), String> {
    api.mark_called(delay_ms);

    let mut headers = HashMap::new();
    headers.insert("Authorization".to_string(), vec![format!("Token {token}")]);
    headers.insert("User-Agent".to_string(), vec![USER_AGENT.to_string()]);

    let request = http::HTTPStreamRequest {
        method: "GET".to_string(),
        url: format!("{LB_ROOT}/export/{export_id}/download"),
        headers,
        timeout_ms: EXPORT_DOWNLOAD_HEADER_TIMEOUT_MS,
        ..Default::default()
    };
    let response = http::execute(request)
        .map_err(|e| format!("download request failed: {e}"))?
        .ok_or_else(|| "empty stream response for export download".to_string())?;

    if response.status_code == 429 {
        if let Some(body) = response.body {
            let _ = body.close();
        }
        let reset = stream_header_value(&response.headers, "X-RateLimit-Reset-In").unwrap_or("?");
        return Err(format!(
            "ListenBrainz rate limit hit on export download (resets in {reset}s)"
        ));
    }
    if !(200..300).contains(&response.status_code) {
        if let Some(body) = response.body {
            let _ = body.close();
        }
        return Err(format!(
            "export download returned HTTP {}",
            response.status_code
        ));
    }
    let src = response
        .body
        .ok_or_else(|| "export download had no response body stream".to_string())?;
    let dst = match storage::create(tmp_rel) {
        Ok(Some(stream)) => stream,
        Ok(None) => {
            let _ = src.close();
            return Err("storage::create returned no stream".to_string());
        }
        Err(e) => {
            let _ = src.close();
            return Err(format!("could not create temp archive '{tmp_rel}': {e}"));
        }
    };

    let copy_res = stream::copy(&dst, &src);
    let dst_close = dst.close();
    let src_close = src.close();
    if let Err(e) = copy_res {
        let _ = fs::remove_file(tmp_full);
        return Err(format!("export download stream copy failed: {e}"));
    }
    if let Err(e) = dst_close {
        let _ = fs::remove_file(tmp_full);
        return Err(format!("closing temp archive failed: {e}"));
    }
    let _ = src_close;

    // Reject gateway HTML blips or truncated bodies before caching the archive as `history.zip`.
    let check_file = File::open(tmp_full).map_err(|e| {
        let _ = fs::remove_file(tmp_full);
        format!("opening downloaded temp archive failed: {e}")
    })?;
    if let Err(e) = ZipArchive::new(check_file) {
        let _ = fs::remove_file(tmp_full);
        return Err(format!("downloaded export {export_id} is not a valid ZIP: {e}"));
    }

    fs::rename(tmp_full, zip_full).map_err(|e| {
        let _ = fs::remove_file(tmp_full);
        format!("renaming downloaded archive failed: {e}")
    })
}

/// Distinguishes a corrupt ZIP archive (which must be discarded and re-downloaded) from a runtime
/// host/Subsonic failure (where keeping the local ZIP allows instant resume).
enum ZipProcessError {
    CorruptArchive(String),
    Runtime(String),
}

/// Processes every `listens/<year>/<month>.jsonl` entry in a downloaded export ZIP in
/// chronological order, returning overall tallies and the newest `listened_at` second seen.
fn process_export_zip(
    settings: &Settings,
    link: &UserLink,
    zip_path: &str,
) -> Result<(HistoryStats, i64), ZipProcessError> {
    let file =
        File::open(zip_path).map_err(|e| ZipProcessError::CorruptArchive(format!("opening archive: {e}")))?;
    let mut archive = ZipArchive::new(file)
        .map_err(|e| ZipProcessError::CorruptArchive(format!("reading zip archive: {e}")))?;

    let month_entries = sorted_listen_entries(&mut archive);
    if month_entries.is_empty() {
        // ListenBrainz omits `listens/` completely when a user has 0 listens, writing only `user.json`.
        if archive_is_empty_valid_export(&mut archive) {
            return Ok((HistoryStats::default(), 0));
        }
        return Err(ZipProcessError::CorruptArchive(
            "archive contains neither listens/<year>/<month>.jsonl nor user.json".to_string(),
        ));
    }

    let first_scrobble = scrobbleretriever::get_first_timestamp(&link.nd_username)
        .map_err(|e| ZipProcessError::Runtime(format!("scrobbleretriever get_first_timestamp failed: {e}")))?;
    let last_scrobble = scrobbleretriever::get_last_timestamp(&link.nd_username)
        .map_err(|e| ZipProcessError::Runtime(format!("scrobbleretriever get_last_timestamp failed: {e}")))?;

    let mut stats = HistoryStats::default();
    let mut max_listened_at: i64 = 0;
    // Per-run caches only: misses are never persisted so a later library scan can resolve them.
    let mut mbid_hits: HashMap<String, String> = HashMap::new();
    let mut mbid_misses: HashSet<String> = HashSet::new();
    let mut media_to_mbid: HashMap<String, Option<String>> = HashMap::new();
    let chunk_cap = settings.batch_size.max(SCROBBLE_BATCH_SIZE);

    info!(
        "Play-history sync: {} month file(s) to process for '{}'",
        month_entries.len(),
        link.nd_username
    );

    for (index, name) in month_entries {
        let mut lazy_existing = LazyMonthScrobbles::new(
            &link.nd_username,
            &name,
            first_scrobble,
            last_scrobble,
            settings.batch_size,
        );

        let entry = archive
            .by_index(index)
            .map_err(|e| ZipProcessError::CorruptArchive(format!("opening zip entry '{name}': {e}")))?;
        let mut reader = BufReader::with_capacity(64 * 1024, entry);
        let mut line_buf = Vec::new();
        let mut pending: Vec<ParsedListen> = Vec::with_capacity(chunk_cap);
        let mut seen_in_month: HashSet<String> = HashSet::new();

        loop {
            line_buf.clear();
            let bytes = reader
                .read_until(b'\n', &mut line_buf)
                .map_err(|e| ZipProcessError::CorruptArchive(format!("reading '{name}': {e}")))?;
            if bytes == 0 {
                break;
            }
            match parse_listen_bytes(&line_buf) {
                ListenParse::Blank => {}
                ListenParse::Malformed => stats.malformed += 1,
                ListenParse::Unmapped { listened_at_sec } => {
                    max_listened_at = max_listened_at.max(listened_at_sec);
                    stats.unmapped += 1;
                }
                ListenParse::Ok(parsed) => {
                    max_listened_at = max_listened_at.max(parsed.listened_at_sec);
                    if seen_in_month.insert(parsed.fingerprint.clone()) {
                        pending.push(parsed);
                        if pending.len() >= chunk_cap {
                            process_listen_chunk_lazy(
                                settings,
                                link,
                                &pending,
                                &mut lazy_existing,
                                &mut media_to_mbid,
                                &mut mbid_hits,
                                &mut mbid_misses,
                                &mut stats,
                                None,
                                None,
                            )
                            .map_err(ZipProcessError::Runtime)?;
                            pending.clear();
                        }
                    }
                }
            }
        }
        if !pending.is_empty() {
            process_listen_chunk_lazy(
                settings,
                link,
                &pending,
                &mut lazy_existing,
                &mut media_to_mbid,
                &mut mbid_hits,
                &mut mbid_misses,
                &mut stats,
                None,
                None,
            )
            .map_err(ZipProcessError::Runtime)?;
        }
        debug!(
            "Play-history sync: finished '{name}' for '{}' (submitted={}, unmatched={})",
            link.nd_username, stats.submitted, stats.unmatched
        );
    }

    Ok((stats, max_listened_at))
}

/// True when an archive with no `listens/` files still looks like a genuine ListenBrainz export
/// (a brand-new account with zero listens gets `user.json` only).
fn archive_is_empty_valid_export<R: Read + Seek>(archive: &mut ZipArchive<R>) -> bool {
    archive.by_name("user.json").is_ok()
}

/// Collects all `listens/<year>/<month>.jsonl` ZIP entry indices sorted numerically by `(year, month)`.
fn sorted_listen_entries<R: Read + Seek>(archive: &mut ZipArchive<R>) -> Vec<(usize, String)> {
    let mut entries = Vec::new();
    for idx in 0..archive.len() {
        let Ok(file) = archive.by_index_raw(idx) else {
            continue;
        };
        let name = file.name().to_string();
        if name.starts_with("listens/") && name.ends_with(".jsonl") {
            entries.push((idx, name));
        }
    }
    entries.sort_by(|(_, a), (_, b)| compare_month_names(a, b));
    entries
}

/// Loads existing Navidrome scrobbles overlapping one `listens/<year>/<month>.jsonl` file.
fn load_existing_scrobbles_for_month(
    nd_username: &str,
    entry_name: &str,
    first_scrobble: Option<i64>,
    last_scrobble: Option<i64>,
    batch_size: usize,
    media_to_mbid: &mut HashMap<String, Option<String>>,
) -> Result<ExistingScrobbles, String> {
    let (Some(first), Some(last)) = (first_scrobble, last_scrobble) else {
        return Ok(ExistingScrobbles::default());
    };
    let (from_ts, to_ts) = if let Some((year, month)) = month_sort_key(entry_name) {
        let Some((month_start, month_end)) = month_bounds_unix(year, month) else {
            return load_existing_scrobbles_in_range(
                nd_username,
                first,
                last,
                batch_size,
                media_to_mbid,
            );
        };
        let start = month_start.saturating_sub(HISTORY_DEDUP_WINDOW_SECS);
        let end = month_end.saturating_add(HISTORY_DEDUP_WINDOW_SECS);
        if end < first || start > last {
            return Ok(ExistingScrobbles::default());
        }
        (start.max(first), end.min(last))
    } else {
        (first, last)
    };
    load_existing_scrobbles_in_range(nd_username, from_ts, to_ts, batch_size, media_to_mbid)
}

/// Fetches existing Navidrome scrobbles in `[from_ts, to_ts]` and indexes them by both
/// `media_file_id` and recording MBID, reusing `media_to_mbid` across months.
fn load_existing_scrobbles_in_range(
    nd_username: &str,
    from_ts: i64,
    to_ts: i64,
    batch_size: usize,
    media_to_mbid: &mut HashMap<String, Option<String>>,
) -> Result<ExistingScrobbles, String> {
    let mut opts = scrobbleretriever::ScrobbleOptions {
        from_timestamp: Some(from_ts),
        to_timestamp: Some(to_ts),
        descending: false,
        max_items: 5000,
        offset: 0,
    };
    let mut scrobbles = Vec::new();
    loop {
        let (page, next) = scrobbleretriever::get_scrobbles(nd_username, opts)
            .map_err(|e| format!("scrobbleretriever get_scrobbles failed: {e}"))?;
        scrobbles.extend(page);
        match next {
            Some(next_opts) => opts = next_opts,
            None => break,
        }
    }
    if scrobbles.is_empty() {
        return Ok(ExistingScrobbles::default());
    }

    let mut unknown_ids: Vec<String> = Vec::new();
    let mut queued_ids: HashSet<&str> = HashSet::new();
    for scrobble in &scrobbles {
        if !scrobble.media_file_id.is_empty()
            && !media_to_mbid.contains_key(&scrobble.media_file_id)
            && queued_ids.insert(scrobble.media_file_id.as_str())
        {
            unknown_ids.push(scrobble.media_file_id.clone());
        }
    }

    for chunk in unknown_ids.chunks(batch_size.clamp(1, 1000)) {
        let refs: Vec<SongRef> = chunk
            .iter()
            .map(|id| SongRef {
                id: id.clone(),
                ..Default::default()
            })
            .collect();
        let options = matcher::MatchOptions {
            username: nd_username.to_string(),
        };
        let matched = matcher::match_songs(refs, options)
            .map_err(|e| format!("matcher lookup for existing scrobbles failed: {e}"))?;
        for (media_id, track_opt) in chunk.iter().zip(matched) {
            let mbid = track_opt
                .map(|track| track.mbz_recording_id)
                .filter(|id| is_valid_mbid(id))
                .map(|id| id.to_ascii_lowercase());
            media_to_mbid.insert(media_id.clone(), mbid);
        }
    }

    Ok(ExistingScrobbles::build(&scrobbles, media_to_mbid))
}

/// Processes one chunk during backfill, loading the month's existing Navidrome scrobbles only if
/// at least one listen in `listens` is not already in SQLite `history_fingerprints`.
#[allow(clippy::too_many_arguments)]
fn process_listen_chunk_lazy(
    settings: &Settings,
    link: &UserLink,
    listens: &[ParsedListen],
    lazy_existing: &mut LazyMonthScrobbles<'_>,
    media_to_mbid: &mut HashMap<String, Option<String>>,
    mbid_hits: &mut HashMap<String, String>,
    mbid_misses: &mut HashSet<String>,
    stats: &mut HistoryStats,
    deadline_ms: Option<i64>,
    max_submissions: Option<usize>,
) -> Result<bool, String> {
    let fresh = filter_unimported_listens(&link.nd_username, listens, stats)?;
    if fresh.is_empty() {
        return Ok(false);
    }
    let existing = lazy_existing.get_or_load(media_to_mbid)?;
    submit_fresh_listens(
        settings,
        link,
        &fresh,
        existing,
        mbid_hits,
        mbid_misses,
        stats,
        deadline_ms,
        max_submissions,
    )
}

/// Filters out listens whose fingerprints are already stored in SQLite `history_fingerprints`.
fn filter_unimported_listens<'a>(
    nd_username: &str,
    listens: &'a [ParsedListen],
    stats: &mut HistoryStats,
) -> Result<Vec<&'a ParsedListen>, String> {
    if listens.is_empty() {
        return Ok(Vec::new());
    }
    let candidate_fps: Vec<&str> = listens.iter().map(|l| l.fingerprint.as_str()).collect();
    let imported = load_existing_fingerprints(nd_username, &candidate_fps)?;
    let mut fresh = Vec::new();
    for listen in listens {
        if imported.contains(&listen.fingerprint) {
            stats.already_imported += 1;
        } else {
            fresh.push(listen);
        }
    }
    Ok(fresh)
}

/// Resolves MBIDs for `fresh` listens, deduplicates against `existing` Navidrome scrobbles,
/// submits missing plays via Subsonic `scrobble`, and records fingerprints in SQLite.
/// Returns `Ok(true)` if stopped early by `deadline_ms` or `max_submissions`.
#[allow(clippy::too_many_arguments)]
fn submit_fresh_listens(
    settings: &Settings,
    link: &UserLink,
    fresh: &[&ParsedListen],
    existing: &ExistingScrobbles,
    mbid_hits: &mut HashMap<String, String>,
    mbid_misses: &mut HashSet<String>,
    stats: &mut HistoryStats,
    deadline_ms: Option<i64>,
    max_submissions: Option<usize>,
) -> Result<bool, String> {
    let mut unknown_mbids: Vec<String> = Vec::new();
    let mut queued_mbids: HashSet<&str> = HashSet::new();
    for listen in fresh {
        if !mbid_hits.contains_key(&listen.mbid)
            && !mbid_misses.contains(&listen.mbid)
            && queued_mbids.insert(listen.mbid.as_str())
        {
            unknown_mbids.push(listen.mbid.clone());
        }
    }
    if !unknown_mbids.is_empty() {
        resolve_recording_mbids_batch(
            &link.nd_username,
            &unknown_mbids,
            settings.batch_size,
            mbid_hits,
            mbid_misses,
        )?;
    }

    let mut to_scrobble: Vec<QueuedPlay> = Vec::new();
    let mut existing_in_nd_fps: Vec<String> = Vec::new();
    for listen in fresh {
        let Some(media_id) = mbid_hits.get(&listen.mbid) else {
            // Misses are intentionally never recorded in SQLite so a later scan can resolve them.
            stats.unmatched += 1;
            continue;
        };
        if existing.contains(
            media_id,
            &listen.mbid,
            listen.listened_at_sec,
            HISTORY_DEDUP_WINDOW_SECS,
        ) {
            stats.already_in_navidrome += 1;
            existing_in_nd_fps.push(listen.fingerprint.clone());
        } else {
            to_scrobble.push(QueuedPlay {
                fingerprint: listen.fingerprint.clone(),
                media_id: media_id.clone(),
                listened_at_ms: listen.listened_at_ms,
            });
        }
    }

    if !settings.dry_run && !existing_in_nd_fps.is_empty() {
        let fps: Vec<&str> = existing_in_nd_fps.iter().map(String::as_str).collect();
        record_fingerprints(&link.nd_username, &fps)?;
    }

    let mut truncated = false;
    let scrobble_chunk_size = settings.batch_size.clamp(1, SCROBBLE_BATCH_SIZE);
    let mut remaining_budget = max_submissions.map(|cap| cap.saturating_sub(stats.submitted));
    for batch in to_scrobble.chunks(scrobble_chunk_size) {
        if let Some(deadline) = deadline_ms {
            if deadline_reached(deadline) {
                truncated = true;
                break;
            }
        }
        let slice = match remaining_budget {
            Some(0) => {
                truncated = true;
                break;
            }
            Some(rem) if batch.len() > rem => {
                truncated = true;
                batch.get(..rem).unwrap_or(batch)
            }
            _ => batch,
        };
        if settings.dry_run {
            stats.submitted += slice.len();
        } else {
            submit_scrobble_batch(link, slice)?;
            let fps: Vec<&str> = slice.iter().map(|p| p.fingerprint.as_str()).collect();
            record_fingerprints(&link.nd_username, &fps)?;
            stats.submitted += slice.len();
        }
        if let Some(ref mut rem) = remaining_budget {
            *rem = rem.saturating_sub(slice.len());
        }
        if truncated {
            break;
        }
    }

    Ok(truncated)
}

/// Resolves recording MBIDs in batches via `Matcher` using exact recording MBID matching only.
/// Misses stay in the in-memory `mbid_misses` set for the current run and are never persisted.
fn resolve_recording_mbids_batch(
    nd_username: &str,
    mbids: &[String],
    batch_size: usize,
    mbid_hits: &mut HashMap<String, String>,
    mbid_misses: &mut HashSet<String>,
) -> Result<(), String> {
    for chunk in mbids.chunks(batch_size.clamp(1, 1000)) {
        let songs: Vec<SongRef> = chunk
            .iter()
            .map(|mbid| SongRef {
                mbid: mbid.clone(),
                ..Default::default()
            })
            .collect();
        let options = matcher::MatchOptions {
            username: nd_username.to_string(),
        };
        let results = matcher::match_songs(songs, options)
            .map_err(|e| format!("matcher failed during history sync: {e}"))?;
        for (mbid, result) in chunk.iter().zip(results) {
            match result {
                Some(track)
                    if !track.id.is_empty()
                        && (track.mbz_recording_id.is_empty()
                            || track.mbz_recording_id.eq_ignore_ascii_case(mbid)) =>
                {
                    mbid_hits.insert(mbid.clone(), track.id);
                }
                _ => {
                    mbid_misses.insert(mbid.clone());
                }
            }
        }
    }
    Ok(())
}

/// Computes the initial `min_ts` query cursor using a 24-hour lookback so late-mapped listens and
/// offline mobile scrobbles are not skipped.
fn initial_incremental_cursor(watermark: i64) -> i64 {
    if watermark <= 1 {
        return watermark.max(0);
    }
    watermark
        .saturating_sub(HISTORY_INCREMENTAL_LOOKBACK_SECS)
        .max(1)
}

/// Computes the next `min_ts` cursor after processing a `/listens` page, stepping back 1 second
/// on full pages so multiple listens sharing `page_max_ts` across a 1000-item boundary are never
/// skipped. Returns `None` if no forward progress is possible.
fn next_incremental_cursor(cursor: i64, page_max_ts: i64, page_count: i64) -> Option<i64> {
    if page_max_ts <= cursor {
        return None;
    }
    if page_count >= HISTORY_LISTENS_PAGE_SIZE {
        let stepped = page_max_ts.saturating_sub(1);
        if stepped > cursor {
            Some(stepped)
        } else {
            Some(page_max_ts)
        }
    } else {
        Some(page_max_ts)
    }
}

/// Runs ongoing incremental play-history catch-up on the regular schedule by paging
/// `GET /1/user/<lb_username>/listens?min_ts=<cursor>&count=1000`.
/// Guarded by a short SQLite lease so overlapping startup/cron passes cannot double-count plays.
/// Returns true when ListenBrainz asked the client to pause for the rest of the pass.
fn sync_history_incremental(
    settings: &Settings,
    link: &UserLink,
    lb_username: &str,
    mut state: HistoryState,
    api: &mut ApiState,
    deadline_ms: i64,
) -> bool {
    match acquire_incremental_lease(&link.nd_username, now_unix_secs()) {
        Ok(true) => {}
        Ok(false) => {
            debug!(
                "Play-history sync: skipping overlapping incremental pass for '{}'",
                link.nd_username
            );
            return false;
        }
        Err(e) => {
            warn!(
                "Play-history sync: could not acquire incremental lease for '{}': {e}",
                link.nd_username
            );
            return false;
        }
    }

    let mut cursor = initial_incremental_cursor(state.watermark);
    let mut stats = HistoryStats::default();
    let mut mbid_hits: HashMap<String, String> = HashMap::new();
    let mut mbid_misses: HashSet<String> = HashSet::new();
    let mut media_to_mbid: HashMap<String, Option<String>> = HashMap::new();
    let mut rate_limited = false;

    for _ in 0..HISTORY_INCREMENTAL_MAX_PAGES {
        if deadline_reached(deadline_ms) || stats.submitted >= HISTORY_INCREMENTAL_MAX_SUBMISSIONS {
            break;
        }
        let url = format!(
            "{LB_ROOT}/user/{}/listens?min_ts={cursor}&count={HISTORY_LISTENS_PAGE_SIZE}",
            percent_encode(lb_username)
        );
        let auth = format!("Token {}", link.token);
        let (body, exhausted) =
            match api_get(&url, Some(&auth), settings.request_delay_ms, api) {
                Ok(page) => page,
                Err(Stop::RateLimited) => {
                    warn!("Play-history sync: incremental catch-up pausing (rate limited or server error)");
                    rate_limited = true;
                    break;
                }
                Err(Stop::Transient(message)) => {
                    warn!(
                        "Play-history sync: incremental catch-up pausing on transient response for '{}': {message}",
                        link.nd_username
                    );
                    break;
                }
                Err(Stop::Fatal(message)) => {
                    warn!(
                        "Play-history sync: incremental catch-up stopped for '{}': {message}",
                        link.nd_username
                    );
                    break;
                }
            };
        let envelope: ListensEnvelope = match parse_json(body.as_bytes(), "/listens page", api) {
            Ok(envelope) => envelope,
            Err(message) => {
                warn!("Play-history sync: {message}");
                break;
            }
        };
        if envelope.payload.listens.is_empty() {
            if exhausted {
                warn!("Play-history sync: rate-limit window exhausted");
                rate_limited = true;
            }
            break;
        }

        // ListenBrainz selects the oldest `count` listens after `min_ts` and reverses them to
        // descending order; reverse back so plays are processed chronologically.
        let mut page_parsed: Vec<ParsedListen> = Vec::new();
        let mut seen_in_page: HashSet<String> = HashSet::new();
        let mut page_min_ts: Option<i64> = None;
        let mut page_max_ts: i64 = cursor;
        for raw in envelope.payload.listens.iter().rev() {
            match parse_raw_listen(raw) {
                ListenParse::Blank => {}
                ListenParse::Malformed => stats.malformed += 1,
                ListenParse::Unmapped { listened_at_sec } => {
                    page_min_ts =
                        Some(page_min_ts.map_or(listened_at_sec, |m| m.min(listened_at_sec)));
                    page_max_ts = page_max_ts.max(listened_at_sec);
                    stats.unmapped += 1;
                }
                ListenParse::Ok(parsed) => {
                    page_min_ts = Some(
                        page_min_ts
                            .map_or(parsed.listened_at_sec, |m| m.min(parsed.listened_at_sec)),
                    );
                    page_max_ts = page_max_ts.max(parsed.listened_at_sec);
                    if seen_in_page.insert(parsed.fingerprint.clone()) {
                        page_parsed.push(parsed);
                    }
                }
            }
        }

        let mut truncated = false;
        if !page_parsed.is_empty() {
            let fresh = match filter_unimported_listens(&link.nd_username, &page_parsed, &mut stats)
            {
                Ok(fresh) => fresh,
                Err(e) => {
                    warn!(
                        "Play-history sync: stopping incremental catch-up for '{}': {e}",
                        link.nd_username
                    );
                    break;
                }
            };
            if !fresh.is_empty() {
                let from_ts = page_min_ts
                    .unwrap_or(cursor)
                    .saturating_sub(HISTORY_DEDUP_WINDOW_SECS);
                let to_ts = page_max_ts.saturating_add(HISTORY_DEDUP_WINDOW_SECS);
                let existing = match load_existing_scrobbles_in_range(
                    &link.nd_username,
                    from_ts,
                    to_ts,
                    settings.batch_size,
                    &mut media_to_mbid,
                ) {
                    Ok(existing) => existing,
                    Err(e) => {
                        warn!(
                            "Play-history sync: stopping incremental catch-up for '{}': {e}",
                            link.nd_username
                        );
                        break;
                    }
                };
                match submit_fresh_listens(
                    settings,
                    link,
                    &fresh,
                    &existing,
                    &mut mbid_hits,
                    &mut mbid_misses,
                    &mut stats,
                    Some(deadline_ms),
                    Some(HISTORY_INCREMENTAL_MAX_SUBMISSIONS),
                ) {
                    Ok(was_truncated) => truncated = was_truncated,
                    Err(e) => {
                        warn!(
                            "Play-history sync: stopping incremental catch-up for '{}': {e}",
                            link.nd_username
                        );
                        break;
                    }
                }
            }
        }

        if truncated {
            warn!(
                "Play-history sync: incremental catch-up for '{}' pausing before scheduler limit; remaining listens continue next pass",
                link.nd_username
            );
            break;
        }

        let Some(next_cursor) = next_incremental_cursor(cursor, page_max_ts, envelope.payload.count)
        else {
            break;
        };
        cursor = next_cursor;
        if !settings.dry_run && page_max_ts > state.watermark {
            state.watermark = page_max_ts;
            state.updated_at = now_unix_secs();
            if let Err(e) = update_watermark(&link.nd_username, state.watermark, state.updated_at) {
                warn!(
                    "Play-history sync: could not persist watermark for '{}': {e}",
                    link.nd_username
                );
                break;
            }
        }

        if exhausted {
            warn!("Play-history sync: rate-limit window exhausted");
            rate_limited = true;
            break;
        }
        if envelope.payload.count < HISTORY_LISTENS_PAGE_SIZE {
            break;
        }
    }

    release_incremental_lease(&link.nd_username);

    if stats.submitted > 0 || stats.already_in_navidrome > 0 || stats.unmatched > 0 {
        let verb = if settings.dry_run {
            "would submit"
        } else {
            "submitted"
        };
        info!(
            "Play-history sync: incremental catch-up for '{}' ({} {verb}, {} already imported, {} already in Navidrome, {} not in library, {} unmapped)",
            link.nd_username,
            stats.submitted,
            stats.already_imported,
            stats.already_in_navidrome,
            stats.unmatched,
            stats.unmapped
        );
    }
    rate_limited
}

/// Calls Subsonic `ping` to verify access and register the plugin's player in Navidrome.
fn ping_subsonic(link: &UserLink) -> bool {
    let uri = format!("ping?u={}", percent_encode(&link.nd_username));
    subsonic_call_ok(&uri, "ping", "Play-history sync")
}

/// Submits a batch of matched plays to Navidrome via Subsonic `scrobble` with millisecond
/// timestamps and `submission=true`.
fn submit_scrobble_batch(link: &UserLink, batch: &[QueuedPlay]) -> Result<(), String> {
    if batch.is_empty() {
        return Ok(());
    }
    let uri = build_scrobble_uri(&link.nd_username, batch);
    match subsonicapi::call(&uri) {
        Ok(body) if subsonic_ok(&body) => Ok(()),
        Ok(body) => Err(format!("subsonic scrobble rejected batch: {body}")),
        Err(e) => Err(format!("subsonic scrobble call error: {e}")),
    }
}

/// Builds the Subsonic `scrobble` query URI for a batch of plays.
fn build_scrobble_uri(nd_username: &str, batch: &[QueuedPlay]) -> String {
    let mut uri = String::from("scrobble?");
    for play in batch {
        uri.push_str("id=");
        uri.push_str(&percent_encode(&play.media_id));
        uri.push_str("&time=");
        uri.push_str(&play.listened_at_ms.to_string());
        uri.push('&');
    }
    uri.push_str("submission=true&u=");
    uri.push_str(&percent_encode(nd_username));
    uri
}

/// Atomically acquires a short-lived incremental sync lease for `nd_username`.
fn acquire_incremental_lease(nd_username: &str, now_secs: i64) -> Result<bool, String> {
    let until = now_secs.saturating_add(HISTORY_LEASE_TTL_SECS);
    let (rows_affected, _) = sqlite::exec(
        "INSERT INTO history_leases (nd_username, lease_until) VALUES (?, ?) ON CONFLICT(nd_username) DO UPDATE SET lease_until = excluded.lease_until WHERE history_leases.lease_until <= ?",
        vec![
            serde_json::Value::String(nd_username.to_string()),
            serde_json::json!(until),
            serde_json::json!(now_secs),
        ],
    )
    .map_err(|e| e.to_string())?;
    Ok(rows_affected > 0)
}

/// Releases the incremental sync lease for `nd_username`.
fn release_incremental_lease(nd_username: &str) {
    let _ = sqlite::exec(
        "UPDATE history_leases SET lease_until = 0 WHERE nd_username = ?",
        vec![serde_json::Value::String(nd_username.to_string())],
    );
}

/// Loads per-user play-history sync state from SQLite.
fn load_history_state(nd_username: &str) -> Result<HistoryState, String> {
    let (_, rows) = sqlite::query(
        "SELECT watermark, backfill_done, dry_run_done, active_task_id, active_export_id, export_poll_delay_sec, next_poll_at, downloaded_export_id, updated_at FROM history_state WHERE nd_username = ?",
        vec![serde_json::Value::String(nd_username.to_string())],
    )
    .map_err(|e| e.to_string())?;
    let Some(row) = rows.first() else {
        return Ok(HistoryState {
            export_poll_delay_sec: EXPORT_POLL_INITIAL_SECS,
            ..Default::default()
        });
    };
    Ok(HistoryState {
        watermark: row.first().and_then(|v| v.as_i64()).unwrap_or(0),
        backfill_done: row.get(1).and_then(|v| v.as_i64()).unwrap_or(0) != 0,
        dry_run_done: row.get(2).and_then(|v| v.as_i64()).unwrap_or(0) != 0,
        active_task_id: row
            .get(3)
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string(),
        active_export_id: row.get(4).and_then(|v| v.as_i64()),
        export_poll_delay_sec: row
            .get(5)
            .and_then(|v| v.as_i64())
            .unwrap_or(EXPORT_POLL_INITIAL_SECS)
            .clamp(EXPORT_POLL_INITIAL_SECS, EXPORT_POLL_MAX_SECS),
        next_poll_at: row.get(6).and_then(|v| v.as_i64()).unwrap_or(0),
        downloaded_export_id: row.get(7).and_then(|v| v.as_i64()),
        updated_at: row.get(8).and_then(|v| v.as_i64()).unwrap_or(0),
    })
}

/// Persists per-user play-history sync state in SQLite.
fn save_history_state(nd_username: &str, state: &HistoryState) -> Result<(), String> {
    let args = vec![
        serde_json::Value::String(nd_username.to_string()),
        serde_json::json!(state.watermark),
        serde_json::json!(i64::from(state.backfill_done)),
        serde_json::json!(i64::from(state.dry_run_done)),
        serde_json::Value::String(state.active_task_id.clone()),
        state
            .active_export_id
            .map(|id| serde_json::json!(id))
            .unwrap_or(serde_json::Value::Null),
        serde_json::json!(state
            .export_poll_delay_sec
            .clamp(EXPORT_POLL_INITIAL_SECS, EXPORT_POLL_MAX_SECS)),
        serde_json::json!(state.next_poll_at),
        state
            .downloaded_export_id
            .map(|id| serde_json::json!(id))
            .unwrap_or(serde_json::Value::Null),
        serde_json::json!(state.updated_at),
    ];
    sqlite::exec(
        "INSERT INTO history_state (nd_username, watermark, backfill_done, dry_run_done, active_task_id, active_export_id, export_poll_delay_sec, next_poll_at, downloaded_export_id, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(nd_username) DO UPDATE SET watermark = excluded.watermark, backfill_done = excluded.backfill_done, dry_run_done = excluded.dry_run_done, active_task_id = excluded.active_task_id, active_export_id = excluded.active_export_id, export_poll_delay_sec = excluded.export_poll_delay_sec, next_poll_at = excluded.next_poll_at, downloaded_export_id = excluded.downloaded_export_id, updated_at = excluded.updated_at",
        args,
    )
    .map(|_| ())
    .map_err(|e| e.to_string())
}

/// Targeted upsert setting only `active_task_id` and `updated_at` so a racing background worker
/// cannot have its updated state overwritten.
fn record_active_task_id(nd_username: &str, task_id: &str, now_secs: i64) -> Result<(), String> {
    sqlite::exec(
        "INSERT INTO history_state (nd_username, active_task_id, updated_at) VALUES (?, ?, ?) ON CONFLICT(nd_username) DO UPDATE SET active_task_id = excluded.active_task_id, updated_at = excluded.updated_at",
        vec![
            serde_json::Value::String(nd_username.to_string()),
            serde_json::Value::String(task_id.to_string()),
            serde_json::json!(now_secs),
        ],
    )
    .map(|_| ())
    .map_err(|e| e.to_string())
}

/// Targeted update advancing `watermark` monotonically.
fn update_watermark(nd_username: &str, watermark: i64, now_secs: i64) -> Result<(), String> {
    sqlite::exec(
        "UPDATE history_state SET watermark = MAX(watermark, ?), updated_at = ? WHERE nd_username = ?",
        vec![
            serde_json::json!(watermark),
            serde_json::json!(now_secs),
            serde_json::Value::String(nd_username.to_string()),
        ],
    )
    .map(|_| ())
    .map_err(|e| e.to_string())
}

/// Queries SQLite for the subset of `candidates` already present in `history_fingerprints`.
fn load_existing_fingerprints(
    nd_username: &str,
    candidates: &[&str],
) -> Result<HashSet<String>, String> {
    let mut existing = HashSet::new();
    for chunk in candidates.chunks(SQLITE_LOOKUP_CHUNK) {
        if chunk.is_empty() {
            continue;
        }
        let mut placeholders = String::with_capacity(chunk.len() * 2);
        for idx in 0..chunk.len() {
            if idx > 0 {
                placeholders.push(',');
            }
            placeholders.push('?');
        }
        let sql = format!(
            "SELECT fingerprint FROM history_fingerprints WHERE nd_username = ? AND fingerprint IN ({placeholders})"
        );
        let mut args = Vec::with_capacity(chunk.len() + 1);
        args.push(serde_json::Value::String(nd_username.to_string()));
        for fp in chunk {
            args.push(serde_json::Value::String((*fp).to_string()));
        }
        let (_, rows) = sqlite::query(&sql, args).map_err(|e| e.to_string())?;
        for row in rows {
            if let Some(fp) = row.first().and_then(|v| v.as_str()) {
                existing.insert(fp.to_string());
            }
        }
    }
    Ok(existing)
}

/// Inserts accepted play fingerprints into SQLite in small multi-row batches.
fn record_fingerprints(nd_username: &str, fingerprints: &[&str]) -> Result<(), String> {
    for chunk in fingerprints.chunks(SQLITE_INSERT_CHUNK) {
        if chunk.is_empty() {
            continue;
        }
        let mut values = String::with_capacity(chunk.len() * 6);
        let mut args = Vec::with_capacity(chunk.len() * 2);
        for (idx, fp) in chunk.iter().enumerate() {
            if idx > 0 {
                values.push(',');
            }
            values.push_str("(?,?)");
            args.push(serde_json::Value::String(nd_username.to_string()));
            args.push(serde_json::Value::String((*fp).to_string()));
        }
        let sql = format!(
            "INSERT OR IGNORE INTO history_fingerprints (nd_username, fingerprint) VALUES {values}"
        );
        sqlite::exec(&sql, args).map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// True when `sorted_ts` contains a timestamp within `window_secs` of `target`.
fn has_timestamp_near(sorted_ts: &[i64], target: i64, window_secs: i64) -> bool {
    let low = target.saturating_sub(window_secs);
    let high = target.saturating_add(window_secs);
    let idx = sorted_ts.partition_point(|&ts| ts < low);
    sorted_ts.get(idx).is_some_and(|&ts| ts <= high)
}

/// Parses one JSONL line from a ListenBrainz export ZIP into a normalized listen.
fn parse_listen_bytes(raw: &[u8]) -> ListenParse {
    let Ok(text) = std::str::from_utf8(raw) else {
        return ListenParse::Malformed;
    };
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return ListenParse::Blank;
    }
    let Ok(listen) = serde_json::from_str::<RawListen>(trimmed) else {
        return ListenParse::Malformed;
    };
    parse_raw_listen(&listen)
}

/// Validates and normalizes a deserialized ListenBrainz listen record.
///
/// Prefers `track_metadata.mbid_mapping.recording_mbid` and falls back to
/// `track_metadata.additional_info.recording_mbid`.
fn parse_raw_listen(raw: &RawListen) -> ListenParse {
    let Some(ts) = raw.listened_at.as_ref() else {
        return ListenParse::Malformed;
    };
    let Some((sec_f64, sec_i64, ms_i64)) = parse_listen_timestamp(ts) else {
        return ListenParse::Malformed;
    };
    let mbid = raw
        .track_metadata
        .as_ref()
        .and_then(|meta| {
            let mapped = meta
                .mbid_mapping
                .as_ref()
                .and_then(|m| m.recording_mbid.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            mapped.or_else(|| {
                meta.additional_info
                    .as_ref()
                    .and_then(|info| info.recording_mbid.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
        })
        .map(str::to_ascii_lowercase)
        .filter(|candidate| is_valid_mbid(candidate));

    let Some(mbid) = mbid else {
        return ListenParse::Unmapped {
            listened_at_sec: sec_i64,
        };
    };

    let fingerprint = format!("{}|{mbid}", canonical_timestamp(sec_f64, ms_i64));
    ListenParse::Ok(ParsedListen {
        fingerprint,
        listened_at_sec: sec_i64,
        listened_at_ms: ms_i64,
        mbid,
    })
}

/// Converts an integer or fractional Unix-second `listened_at` into `(sec_f64, sec_i64, ms_i64)`.
fn parse_listen_timestamp(ts: &ListenTimestamp) -> Option<(f64, i64, i64)> {
    match *ts {
        ListenTimestamp::Int(sec) => {
            if sec <= 0 {
                return None;
            }
            let ms = sec.checked_mul(1000)?;
            Some((sec as f64, sec, ms))
        }
        ListenTimestamp::Float(sec) => {
            if !sec.is_finite() || sec <= 0.0 {
                return None;
            }
            let ms_f64 = (sec * 1000.0).round();
            if !ms_f64.is_finite() || ms_f64 <= 0.0 || ms_f64 > i64::MAX as f64 {
                return None;
            }
            let ms = ms_f64 as i64;
            Some((sec, ms / 1000, ms))
        }
    }
}

/// Formats a listen timestamp canonically so whole seconds omit `.0` (matching `ndlbbf`).
fn canonical_timestamp(sec: f64, ms: i64) -> String {
    if ms % 1000 == 0 {
        (ms / 1000).to_string()
    } else {
        format!("{sec}")
    }
}

/// Extracts `(year, month)` from a ListenBrainz export entry path `listens/<year>/<month>.jsonl`.
fn month_sort_key(name: &str) -> Option<(i32, u32)> {
    let trimmed = name.strip_prefix("listens/")?.strip_suffix(".jsonl")?;
    let (year_str, month_str) = trimmed.split_once('/')?;
    let year = year_str.parse::<i32>().ok()?;
    let month = month_str.parse::<u32>().ok()?;
    if !(1..=12).contains(&month) {
        return None;
    }
    Some((year, month))
}

/// Compares export month paths numerically because ListenBrainz emits unpadded month numbers
/// (`6.jsonl` before `10.jsonl`).
fn compare_month_names(a: &str, b: &str) -> std::cmp::Ordering {
    match (month_sort_key(a), month_sort_key(b)) {
        (Some(ka), Some(kb)) if ka != kb => ka.cmp(&kb),
        _ => a.cmp(b),
    }
}

/// True when an export entry represents a full-history data export rather than another export type.
fn is_history_export_type(export_type: &str) -> bool {
    export_type.is_empty() || export_type == "export_all_user_data"
}

/// True when an optional `start_time` / `end_time` field carries any non-empty bound.
/// Fails closed on unrecognized non-empty strings so a time-bounded export is never treated as full.
fn has_export_time_bound(field: Option<&LbTimeField>) -> bool {
    match field {
        None => false,
        Some(LbTimeField::Int(v)) => *v != 0,
        Some(LbTimeField::Float(v)) => !v.is_finite() || *v != 0.0,
        Some(LbTimeField::Str(s)) => !s.trim().is_empty(),
    }
}

/// True when an export covers the user's entire history (history type, no start/end time bounds).
fn is_full_history_export(export: &LbExport) -> bool {
    is_history_export_type(&export.export_type)
        && !has_export_time_bound(export.start_time.as_ref())
        && !has_export_time_bound(export.end_time.as_ref())
}

/// True when a completed ListenBrainz export covers full history and is fresh enough to reuse.
/// Fails closed if non-empty `available_until` or `created` strings cannot be parsed.
fn usable_export(export: &LbExport, now_secs: i64) -> bool {
    if export.status != "completed" || !is_full_history_export(export) {
        return false;
    }
    if let Some(raw_avail) = export
        .available_until
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let Some(avail) = parse_iso8601_utc(raw_avail) else {
            return false;
        };
        if avail <= now_secs {
            return false;
        }
    }
    if let Some(raw_created) = export
        .created
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let Some(created) = parse_iso8601_utc(raw_created) else {
            return false;
        };
        if now_secs.saturating_sub(created) > EXPORT_REUSE_MAX_AGE_SECS {
            return false;
        }
    }
    true
}

/// Selects the newest usable completed full-history export from `/1/export/list`.
fn select_usable_export(exports: &[LbExport], now_secs: i64) -> Option<LbExport> {
    let mut best: Option<&LbExport> = None;
    for export in exports {
        if !usable_export(export, now_secs) {
            continue;
        }
        let take = match best {
            None => true,
            Some(current) => newer_export(export, current),
        };
        if take {
            best = Some(export);
        }
    }
    best.cloned()
}

/// True when export `a` is newer than export `b`, comparing `created` timestamps then `export_id`.
fn newer_export(a: &LbExport, b: &LbExport) -> bool {
    let ta = a.created.as_deref().and_then(parse_iso8601_utc);
    let tb = b.created.as_deref().and_then(parse_iso8601_utc);
    match (ta, tb) {
        (Some(ta), Some(tb)) if ta != tb => ta > tb,
        _ => a.export_id > b.export_id,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Cursor, Write};
    use zip::write::SimpleFileOptions;
    use zip::{CompressionMethod, ZipWriter};

    fn test_settings(dry_run: bool, confirm_player_scrobbling_disabled: bool) -> Settings {
        Settings {
            links: Vec::new(),
            sync_inbound: false,
            sync_outbound: false,
            sync_history: true,
            confirm_player_scrobbling_disabled,
            dry_run,
            batch_size: 100,
            request_delay_ms: 1_000,
            max_per_run: 500,
            cb_rules: Vec::new(),
        }
    }

    #[test]
    fn backfill_gate_requires_dry_run_and_echo_confirmation_before_live_import() {
        let fresh = HistoryState::default();
        let dry_run_done = HistoryState {
            dry_run_done: true,
            ..Default::default()
        };
        let backfill_done = HistoryState {
            backfill_done: true,
            ..Default::default()
        };

        assert_eq!(
            backfill_gate(&test_settings(false, true), &fresh),
            BackfillGate::Blocked(DRY_RUN_FIRST_HINT)
        );
        assert_eq!(
            backfill_gate(&test_settings(false, false), &dry_run_done),
            BackfillGate::Blocked(CONFIRM_ECHO_HINT)
        );
        assert_eq!(
            backfill_gate(&test_settings(false, true), &dry_run_done),
            BackfillGate::Run
        );
        assert_eq!(
            backfill_gate(&test_settings(true, false), &fresh),
            BackfillGate::Run
        );
        assert_eq!(
            backfill_gate(&test_settings(true, false), &dry_run_done),
            BackfillGate::DryRunAlreadyDone
        );
        assert_eq!(
            backfill_gate(&test_settings(false, false), &backfill_done),
            BackfillGate::AlreadyDone
        );
    }

    #[test]
    fn incremental_gate_requires_echo_confirmation_only_for_live_runs() {
        assert!(incremental_block(&test_settings(false, false)).is_some());
        assert_eq!(incremental_block(&test_settings(false, true)), None);
        assert_eq!(incremental_block(&test_settings(true, false)), None);
    }

    #[test]
    fn parse_listen_prefers_mbid_mapping_and_falls_back_to_additional_info() {
        let mapped = br#"{"listened_at":1700000000.0,"track_metadata":{"mbid_mapping":{"recording_mbid":"11111111-1111-1111-1111-111111111111"},"additional_info":{"recording_mbid":"22222222-2222-2222-2222-222222222222"}}}"#;
        assert_eq!(
            parse_listen_bytes(mapped),
            ListenParse::Ok(ParsedListen {
                fingerprint: "1700000000|11111111-1111-1111-1111-111111111111".to_string(),
                listened_at_sec: 1_700_000_000,
                listened_at_ms: 1_700_000_000_000,
                mbid: "11111111-1111-1111-1111-111111111111".to_string(),
            })
        );

        let fallback = br#"{"listened_at":1700000000.5,"track_metadata":{"mbid_mapping":null,"additional_info":{"recording_mbid":"AAAAAAAA-BBBB-CCCC-DDDD-EEEEEEEEEEEE"}}}"#;
        assert_eq!(
            parse_listen_bytes(fallback),
            ListenParse::Ok(ParsedListen {
                fingerprint: "1700000000.5|aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_string(),
                listened_at_sec: 1_700_000_000,
                listened_at_ms: 1_700_000_000_500,
                mbid: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_string(),
            })
        );

        let unmapped = br#"{"listened_at":1700000123,"track_metadata":{"track_name":"No MBID"}}"#;
        assert_eq!(
            parse_listen_bytes(unmapped),
            ListenParse::Unmapped {
                listened_at_sec: 1_700_000_123
            }
        );

        assert_eq!(parse_listen_bytes(b"   \n"), ListenParse::Blank);
        assert_eq!(parse_listen_bytes(b"{not json"), ListenParse::Malformed);
        assert_eq!(parse_listen_bytes(&[0xff, 0xfe]), ListenParse::Malformed);
        assert_eq!(
            parse_listen_bytes(br#"{"listened_at":0,"track_metadata":{}}"#),
            ListenParse::Malformed
        );
    }

    #[test]
    fn canonical_timestamp_normalizes_whole_and_fractional_seconds() {
        assert_eq!(
            canonical_timestamp(1_700_000_000.0, 1_700_000_000_000),
            "1700000000"
        );
        assert_eq!(
            canonical_timestamp(1_700_000_000.25, 1_700_000_000_250),
            "1700000000.25"
        );
    }

    #[test]
    fn month_sorting_and_deflated_zip_reading_order_unpadded_months_numerically() {
        let mut buf = Cursor::new(Vec::new());
        {
            let mut writer = ZipWriter::new(&mut buf);
            let opts =
                SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
            writer
                .start_file("user.json", opts)
                .expect("start user.json");
            writer
                .write_all(br#"{"user_id":1,"username":"alice"}"#)
                .expect("write user.json");
            for (name, ts) in [
                ("listens/2024/10.jsonl", 1_728_000_000i64),
                ("listens/2024/2.jsonl", 1_707_000_000i64),
                ("listens/2024/6.jsonl", 1_717_500_000i64),
                ("listens/2023/12.jsonl", 1_702_000_000i64),
            ] {
                writer.start_file(name, opts).expect("start month file");
                let line = format!(
                    "{{\"listened_at\":{ts},\"track_metadata\":{{\"mbid_mapping\":{{\"recording_mbid\":\"11111111-1111-1111-1111-111111111111\"}}}}}}\n"
                );
                writer.write_all(line.as_bytes()).expect("write listen");
            }
            writer
                .start_file("feedback.jsonl", opts)
                .expect("start feedback");
            writer
                .write_all(b"{\"score\":1}\n")
                .expect("write feedback");
            writer.finish().expect("finish zip");
        }

        buf.set_position(0);
        let mut archive = ZipArchive::new(buf).expect("open zip");
        let sorted = sorted_listen_entries(&mut archive);
        let names: Vec<&str> = sorted.iter().map(|(_, n)| n.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "listens/2023/12.jsonl",
                "listens/2024/2.jsonl",
                "listens/2024/6.jsonl",
                "listens/2024/10.jsonl",
            ]
        );

        let mut timestamps = Vec::new();
        for (idx, _) in sorted {
            let entry = archive.by_index(idx).expect("read entry");
            let mut reader = BufReader::new(entry);
            let mut line = Vec::new();
            reader.read_until(b'\n', &mut line).expect("read line");
            match parse_listen_bytes(&line) {
                ListenParse::Ok(parsed) => timestamps.push(parsed.listened_at_sec),
                other => panic!("unexpected parse result: {other:?}"),
            }
        }
        assert_eq!(
            timestamps,
            vec![1_702_000_000, 1_707_000_000, 1_717_500_000, 1_728_000_000]
        );
    }

    #[test]
    fn empty_export_with_user_json_is_valid_and_missing_user_json_is_rejected() {
        let mut valid_empty = Cursor::new(Vec::new());
        {
            let mut writer = ZipWriter::new(&mut valid_empty);
            let opts =
                SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
            writer
                .start_file("user.json", opts)
                .expect("start user.json");
            writer
                .write_all(br#"{"user_id":1,"username":"brandnew"}"#)
                .expect("write user.json");
            writer.finish().expect("finish zip");
        }
        valid_empty.set_position(0);
        let mut archive = ZipArchive::new(valid_empty).expect("open empty export zip");
        assert!(sorted_listen_entries(&mut archive).is_empty());
        assert!(archive_is_empty_valid_export(&mut archive));

        let mut bogus = Cursor::new(Vec::new());
        {
            let mut writer = ZipWriter::new(&mut bogus);
            let opts =
                SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
            writer.start_file("notes.txt", opts).expect("start notes");
            writer.write_all(b"not an export").expect("write notes");
            writer.finish().expect("finish zip");
        }
        bogus.set_position(0);
        let mut bogus_archive = ZipArchive::new(bogus).expect("open bogus zip");
        assert!(!archive_is_empty_valid_export(&mut bogus_archive));
    }

    #[test]
    fn usable_export_enforces_type_expiry_bounds_age_and_fails_closed() {
        let now = parse_iso8601_utc("2026-12-30T12:00:00Z").expect("now");
        let make = |id: i64,
                    export_type: &str,
                    status: &str,
                    created: Option<&str>,
                    available_until: Option<&str>,
                    start_time: Option<LbTimeField>,
                    end_time: Option<LbTimeField>| LbExport {
            export_id: id,
            export_type: export_type.to_string(),
            status: status.to_string(),
            progress: None,
            created: created.map(str::to_string),
            available_until: available_until.map(str::to_string),
            start_time,
            end_time,
        };

        let valid_older = make(
            10,
            "export_all_user_data",
            "completed",
            Some("2026-12-30T08:00:00Z"),
            Some("2027-01-29T08:00:00Z"),
            None,
            None,
        );
        let valid_newer = make(
            11,
            "",
            "completed",
            Some("2026-12-30T11:00:00Z"),
            Some("2027-01-29T11:00:00Z"),
            None,
            None,
        );
        let wrong_type = make(
            12,
            "export_feedback",
            "completed",
            Some("2026-12-30T11:30:00Z"),
            Some("2027-01-29T11:30:00Z"),
            None,
            None,
        );
        let expired = make(
            13,
            "export_all_user_data",
            "completed",
            Some("2026-12-30T11:30:00Z"),
            Some("2026-12-30T11:59:59Z"),
            None,
            None,
        );
        let stale = make(
            14,
            "export_all_user_data",
            "completed",
            Some("2026-12-29T11:59:59Z"),
            Some("2027-01-28T11:59:59Z"),
            None,
            None,
        );
        let bounded_start = make(
            15,
            "export_all_user_data",
            "completed",
            Some("2026-12-30T11:30:00Z"),
            Some("2027-01-29T11:30:00Z"),
            Some(LbTimeField::Int(1_700_000_000)),
            None,
        );
        let bounded_unparseable_str = make(
            16,
            "export_all_user_data",
            "completed",
            Some("2026-12-30T11:30:00Z"),
            Some("2027-01-29T11:30:00Z"),
            None,
            Some(LbTimeField::Str("2026-12-01".to_string())),
        );
        let unparseable_created = make(
            17,
            "export_all_user_data",
            "completed",
            Some("not-a-date"),
            Some("2027-01-29T11:30:00Z"),
            None,
            None,
        );
        let unparseable_avail = make(
            18,
            "export_all_user_data",
            "completed",
            Some("2026-12-30T11:30:00Z"),
            Some("not-a-date"),
            None,
            None,
        );
        let waiting = make(
            19,
            "export_all_user_data",
            "waiting",
            Some("2026-12-30T11:59:00Z"),
            None,
            None,
            None,
        );

        assert!(usable_export(&valid_older, now));
        assert!(usable_export(&valid_newer, now));
        assert!(!usable_export(&wrong_type, now));
        assert!(!usable_export(&expired, now));
        assert!(!usable_export(&stale, now));
        assert!(!usable_export(&bounded_start, now));
        assert!(!is_full_history_export(&bounded_start));
        assert!(!usable_export(&bounded_unparseable_str, now));
        assert!(!is_full_history_export(&bounded_unparseable_str));
        assert!(!usable_export(&unparseable_created, now));
        assert!(!usable_export(&unparseable_avail, now));
        assert!(!usable_export(&waiting, now));

        let chosen = select_usable_export(
            &[
                valid_older,
                wrong_type,
                expired,
                stale,
                bounded_start,
                bounded_unparseable_str,
                unparseable_created,
                unparseable_avail,
                waiting,
                valid_newer,
            ],
            now,
        )
        .expect("should pick newest usable export");
        assert_eq!(chosen.export_id, 11);
    }

    #[test]
    fn poll_timer_pending_blocks_early_cron_but_allows_wakeup_and_bypass() {
        // Export scheduled at T=1000 for 30s (`next_poll_at = 1030`) with next backoff 45s.
        let state = HistoryState {
            active_export_id: Some(42),
            export_poll_delay_sec: 45,
            next_poll_at: 1030,
            updated_at: 1000,
            ..Default::default()
        };
        // Cron tick at T+15 is blocked so it does not double-enqueue.
        assert!(poll_timer_pending(&state, 1015, false));
        // Timer wakeup at T+30 is allowed even though `export_poll_delay_sec` is already 45.
        assert!(!poll_timer_pending(&state, 1030, false));
        // Explicit timer callback bypasses even if wall-clock ticks a second early.
        assert!(!poll_timer_pending(&state, 1029, true));
    }

    #[test]
    fn incremental_cursor_applies_lookback_and_steps_back_on_full_page_ties() {
        assert_eq!(initial_incremental_cursor(0), 0);
        assert_eq!(initial_incremental_cursor(100), 1);
        assert_eq!(
            initial_incremental_cursor(1_700_100_000),
            1_700_100_000 - HISTORY_INCREMENTAL_LOOKBACK_SECS
        );

        // Full 1000-item page steps back 1s so ties at `page_max_ts` are never skipped.
        assert_eq!(
            next_incremental_cursor(1_700_000_000, 1_700_000_500, HISTORY_LISTENS_PAGE_SIZE),
            Some(1_700_000_499)
        );
        // Full page where max_ts is cursor+1 still makes forward progress.
        assert_eq!(
            next_incremental_cursor(1_700_000_000, 1_700_000_001, HISTORY_LISTENS_PAGE_SIZE),
            Some(1_700_000_001)
        );
        // Partial page advances straight to `page_max_ts`.
        assert_eq!(
            next_incremental_cursor(1_700_000_000, 1_700_000_500, 42),
            Some(1_700_000_500)
        );
        // No progress stops paging.
        assert_eq!(
            next_incremental_cursor(1_700_000_500, 1_700_000_500, 1000),
            None
        );
    }

    #[test]
    fn existing_scrobbles_deduplicates_by_media_id_or_mbid_within_window() {
        let scrobbles = vec![
            scrobbleretriever::ScrobbleRef {
                id: 1,
                media_file_id: "mf-a".to_string(),
                submission_time: 1_700_000_000,
            },
            scrobbleretriever::ScrobbleRef {
                id: 2,
                media_file_id: "mf-b".to_string(),
                submission_time: 1_700_001_000,
            },
        ];
        let media_to_mbid = HashMap::from([(
            "mf-a".to_string(),
            Some("11111111-1111-1111-1111-111111111111".to_string()),
        )]);
        let index = ExistingScrobbles::build(&scrobbles, &media_to_mbid);

        assert!(index.contains(
            "mf-b",
            "22222222-2222-2222-2222-222222222222",
            1_700_001_000,
            5
        ));
        assert!(index.contains(
            "mf-copy",
            "11111111-1111-1111-1111-111111111111",
            1_700_000_004,
            5
        ));
        assert!(index.contains(
            "mf-copy",
            "11111111-1111-1111-1111-111111111111",
            1_699_999_995,
            5
        ));
        assert!(!index.contains(
            "mf-a",
            "11111111-1111-1111-1111-111111111111",
            1_700_000_060,
            5
        ));
        assert!(!index.contains(
            "mf-other",
            "33333333-3333-3333-3333-333333333333",
            1_700_000_000,
            5
        ));
    }

    #[test]
    fn build_scrobble_uri_encodes_batch_with_milliseconds_and_submission() {
        let batch = vec![
            QueuedPlay {
                fingerprint: "fp1".to_string(),
                media_id: "mf-1".to_string(),
                listened_at_ms: 1_700_000_000_000,
            },
            QueuedPlay {
                fingerprint: "fp2".to_string(),
                media_id: "mf/2".to_string(),
                listened_at_ms: 1_700_000_120_500,
            },
        ];
        assert_eq!(
            build_scrobble_uri("ege user", &batch),
            "scrobble?id=mf-1&time=1700000000000&id=mf%2F2&time=1700000120500&submission=true&u=ege%20user"
        );
    }

    #[test]
    fn next_export_poll_delay_ramps_from_30_to_120() {
        assert_eq!(next_export_poll_delay(30), 45);
        assert_eq!(next_export_poll_delay(45), 67);
        assert_eq!(next_export_poll_delay(67), 100);
        assert_eq!(next_export_poll_delay(100), 120);
        assert_eq!(next_export_poll_delay(120), 120);
        assert_eq!(next_export_poll_delay(1), 30);
    }

    #[test]
    fn listens_envelope_deserializes_real_api_shape() {
        let json = r#"{
            "payload": {
                "count": 2,
                "latest_listen_ts": 1700000200,
                "oldest_listen_ts": 1600000000,
                "user_id": "alice",
                "listens": [
                    {
                        "listened_at": 1700000200,
                        "recording_msid": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                        "track_metadata": {
                            "track_name": "Newer",
                            "artist_name": "Artist",
                            "mbid_mapping": {
                                "recording_mbid": "22222222-2222-2222-2222-222222222222"
                            }
                        }
                    },
                    {
                        "listened_at": 1700000100,
                        "track_metadata": {
                            "track_name": "Older",
                            "artist_name": "Artist",
                            "additional_info": {
                                "recording_mbid": "11111111-1111-1111-1111-111111111111"
                            }
                        }
                    }
                ]
            }
        }"#;
        let envelope: ListensEnvelope =
            serde_json::from_str(json).expect("valid /listens response");
        assert_eq!(envelope.payload.count, 2);
        let chronological: Vec<i64> = envelope
            .payload
            .listens
            .iter()
            .rev()
            .filter_map(|raw| match parse_raw_listen(raw) {
                ListenParse::Ok(parsed) => Some(parsed.listened_at_sec),
                _ => None,
            })
            .collect();
        assert_eq!(chronological, vec![1_700_000_100, 1_700_000_200]);
    }
}
