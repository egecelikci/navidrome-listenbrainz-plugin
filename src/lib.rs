//! Navidrome ListenBrainz loved-track sync, opt-in play-history sync, and CritiqueBrainz rating sync.
//!
//! ListenBrainz, for each Navidrome user linked by token:
//! - inbound: a recording loved on ListenBrainz is marked as a Favorite on the matching local
//!   track;
//! - outbound: a locally favorited recording is loved on ListenBrainz;
//! - play history (opt-in, off by default): runs a one-time full backfill via the ListenBrainz
//!   Export API inside `TaskQueue`, followed by ongoing incremental catch-up on the existing
//!   schedule via `/1/user/{user}/listens?min_ts=<cursor>`.
//!
//! CritiqueBrainz, one-way (ratings are read, never written), per entity type:
//! - the rating of a rated artist, release group, or recording is copied onto the matching
//!   Navidrome artist, album, or song;
//! - a rating at or above a configured threshold also marks that item as a Favorite.

mod critiquebrainz;
mod history;
mod http;
mod loves;

use std::collections::HashSet;

use extism_pdk::{info, warn};
use nd_pdk::host::{config, scheduler, task, users};
use nd_pdk::lifecycle::{Error as LifecycleError, InitProvider};
use nd_pdk::scheduler::{CallbackProvider, Error as SchedulerError, SchedulerCallbackRequest};
use nd_pdk::taskworker::{Error as TaskError, TaskExecuteProvider, TaskExecuteRequest};
use serde::Deserialize;

use crate::critiquebrainz::{read_cb_rules, sync_critiquebrainz, CbEntity, CbRule};
use crate::history::{
    resume_history_backfill, run_history_backfill_task, sync_history_for_user,
    HISTORY_POLL_PREFIX, HISTORY_QUEUE,
};
use crate::http::{
    deadline_reached, now_unix_ms, resolve_lb_username, ApiState, Stop, MIN_REQUEST_DELAY_MS,
};
use crate::loves::sync_user;

// Generating the capability exports. All three reference `SyncPlugin`, defined below.
nd_pdk::register_lifecycle_init!(SyncPlugin);
nd_pdk::register_scheduler_callback!(SyncPlugin);
nd_pdk::register_taskworker_task_execute!(SyncPlugin);

/// Payload identifying the sync job in scheduler callbacks.
const SYNC_JOB: &str = "like-sync";
/// Payload identifying the single bounded retry after a transient malformed response.
const SYNC_RETRY_JOB: &str = "like-sync-retry";
/// Delay before that retry, in seconds. One retry per scheduled pass gives the ListenBrainz
/// gateway time to recover without hammering it during an outage.
const SYNC_RETRY_DELAY_SECS: i32 = 60;
/// Soft wall-clock budget for one `nd_scheduler_callback` pass so work stops cleanly before
/// Navidrome's 30 s hard call kill and never starves subsequent passes or cuts off a batch mid-write.
const SCHEDULER_SOFT_BUDGET_MS: i64 = 22_000;

/// Plugin entry point. Kept stateless: every callback re-reads config, KVStore, and SQLite.
#[derive(Default)]
struct SyncPlugin;

impl InitProvider for SyncPlugin {
    fn on_init(&self) -> Result<(), LifecycleError> {
        let queue_cfg = task::QueueConfig {
            concurrency: 1,
            max_retries: 0,
            backoff_ms: 1000,
            delay_ms: 0,
            retention_ms: 3_600_000,
        };
        if let Err(e) = task::create_queue(HISTORY_QUEUE, queue_cfg) {
            warn!("Play-history sync: could not create task queue '{HISTORY_QUEUE}': {e}");
        }

        let cron = config::get("sync_schedule")
            .ok()
            .flatten()
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "*/30 * * * *".to_string());
        info!("ListenBrainz sync registering schedule: {cron}");
        scheduler::schedule_recurring(&cron, SYNC_JOB, SYNC_JOB)
            .map_err(|e| LifecycleError::new(format!("scheduling sync: {e}")))?;
        // Reconcile shortly after load so a fresh install or update does not wait for the
        // next cron tick. One-time, so it does not pile up on repeated reloads.
        let _ = scheduler::schedule_one_time(5, SYNC_JOB, "like-sync-startup");
        Ok(())
    }
}

impl CallbackProvider for SyncPlugin {
    fn on_callback(&self, req: SchedulerCallbackRequest) -> Result<(), SchedulerError> {
        if req.payload == SYNC_JOB {
            if run_sync() {
                if let Err(e) = scheduler::schedule_one_time(
                    SYNC_RETRY_DELAY_SECS,
                    SYNC_RETRY_JOB,
                    "",
                ) {
                    warn!("ListenBrainz sync: could not schedule transient retry: {e}");
                } else {
                    info!(
                        "ListenBrainz sync: retrying pass in {SYNC_RETRY_DELAY_SECS}s after a transient response"
                    );
                }
            }
        } else if req.payload == SYNC_RETRY_JOB {
            // The retry never schedules another retry; the next cron tick takes over if the
            // upstream is still returning malformed responses.
            let _ = run_sync();
        } else if let Some(nd_username) = req.payload.strip_prefix(HISTORY_POLL_PREFIX) {
            resume_history_backfill(nd_username);
        }
        Ok(())
    }
}

impl TaskExecuteProvider for SyncPlugin {
    fn on_task_execute(&self, req: TaskExecuteRequest) -> Result<String, TaskError> {
        if req.queue_name != HISTORY_QUEUE {
            return Ok(String::new());
        }
        let nd_username = match String::from_utf8(req.payload) {
            Ok(name) if !name.is_empty() => name,
            _ => {
                warn!("Play-history sync: ignoring task with invalid payload");
                return Ok("invalid payload".to_string());
            }
        };
        Ok(run_history_backfill_task(&nd_username))
    }
}

/// A Navidrome user linked to a ListenBrainz account by token, and optionally to a
/// CritiqueBrainz username that differs from the ListenBrainz one.
pub(crate) struct UserLink {
    pub(crate) nd_username: String,
    pub(crate) token: String,
    pub(crate) cb_username: Option<String>,
}

/// Global settings shared by every linked user.
pub(crate) struct Settings {
    pub(crate) links: Vec<UserLink>,
    pub(crate) sync_inbound: bool,
    pub(crate) sync_outbound: bool,
    pub(crate) sync_history: bool,
    pub(crate) confirm_player_scrobbling_disabled: bool,
    pub(crate) dry_run: bool,
    pub(crate) batch_size: usize,
    pub(crate) request_delay_ms: u64,
    pub(crate) max_per_run: i64,
    /// Enabled CritiqueBrainz entity rules, one per entity type the administrator opted into.
    pub(crate) cb_rules: Vec<(CbEntity, CbRule)>,
}

/// One entry of the `user_links` config array.
#[derive(Debug, Deserialize)]
struct LinkConfig {
    #[serde(default)]
    navidrome_username: String,
    #[serde(default)]
    listenbrainz_token: String,
    #[serde(default)]
    critiquebrainz_username: String,
}

/// Reads configuration and returns `None` (after logging) when nothing usable is set.
pub(crate) fn load_settings() -> Option<Settings> {
    let raw = match config::get("user_links").ok().flatten() {
        Some(value) if !value.is_empty() => value,
        _ => {
            warn!("ListenBrainz sync: no user_links configured");
            return None;
        }
    };
    let parsed: Vec<LinkConfig> = match serde_json::from_str(&raw) {
        Ok(parsed) => parsed,
        Err(e) => {
            warn!("ListenBrainz sync: invalid user_links config: {e}");
            return None;
        }
    };
    let links: Vec<UserLink> = parsed
        .into_iter()
        .filter_map(|entry| {
            let nd_username = entry.navidrome_username.trim().to_string();
            let token = entry.listenbrainz_token.trim().to_string();
            let cb_username = entry.critiquebrainz_username.trim().to_string();
            if nd_username.is_empty() || token.is_empty() {
                warn!("ListenBrainz sync: skipping incomplete user link");
                return None;
            }
            Some(UserLink {
                nd_username,
                token,
                cb_username: (!cb_username.is_empty()).then_some(cb_username),
            })
        })
        .collect();
    if links.is_empty() {
        warn!("ListenBrainz sync: no valid user links configured");
        return None;
    }
    Some(Settings {
        links,
        sync_inbound: read_bool("sync_inbound", true),
        sync_outbound: read_bool("sync_outbound", true),
        sync_history: read_bool("sync_history", false),
        confirm_player_scrobbling_disabled: read_bool("confirm_player_scrobbling_disabled", false),
        dry_run: read_bool("dry_run", true),
        batch_size: read_int("batch_size", 100).clamp(1, 1000) as usize,
        request_delay_ms: read_int("request_delay_ms", MIN_REQUEST_DELAY_MS)
            .clamp(MIN_REQUEST_DELAY_MS, 60_000) as u64,
        max_per_run: read_int("max_per_run", 500).max(1),
        cb_rules: read_cb_rules(),
    })
}

fn read_bool(key: &str, default: bool) -> bool {
    config::get(key)
        .ok()
        .flatten()
        .map(|value| value.eq_ignore_ascii_case("true"))
        .unwrap_or(default)
}

fn read_int(key: &str, default: i64) -> i64 {
    config::get_int(key).ok().flatten().unwrap_or(default)
}

/// Runs one reconciliation pass for every linked user within the 30 s scheduler call budget.
/// Returns true when an upstream JSON endpoint returned a transient malformed response.
fn run_sync() -> bool {
    let Some(settings) = load_settings() else {
        return false;
    };
    let authorized: HashSet<String> = match users::get_users() {
        Ok(list) => list.into_iter().map(|user| user.user_name).collect(),
        Err(e) => {
            warn!("ListenBrainz sync: could not list assigned users: {e}");
            return false;
        }
    };

    let deadline_ms = now_unix_ms().saturating_add(SCHEDULER_SOFT_BUDGET_MS);

    info!(
        "Sync start (links={}, inbound={}, outbound={}, history={}, critiquebrainz_rules={}, dry_run={})",
        settings.links.len(),
        settings.sync_inbound,
        settings.sync_outbound,
        settings.sync_history,
        settings.cb_rules.len(),
        settings.dry_run
    );

    let lb_enabled = settings.sync_inbound || settings.sync_outbound;
    let mut api = ApiState::default();
    let mut lb_stopped = false;
    let mut cb_stopped = false;
    for link in &settings.links {
        if deadline_reached(deadline_ms) {
            warn!("Sync pausing before scheduler timeout; remaining users continue next pass");
            break;
        }
        if !authorized.contains(&link.nd_username) {
            warn!(
                "ListenBrainz sync: Navidrome user '{}' is not assigned to this plugin",
                link.nd_username
            );
            continue;
        }
        let need_lb_username = lb_enabled
            || settings.sync_history
            || (!cb_stopped && !settings.cb_rules.is_empty() && link.cb_username.is_none());
        let lb_username = if lb_stopped || !need_lb_username {
            None
        } else {
            match resolve_lb_username(&link.token, settings.request_delay_ms, &mut api) {
                Ok((lb_username, exhausted)) => {
                    if lb_username.is_none() {
                        warn!(
                            "ListenBrainz sync: ListenBrainz token for '{}' is invalid",
                            link.nd_username
                        );
                    }
                    if exhausted {
                        warn!("ListenBrainz sync: rate-limit window exhausted; stopping ListenBrainz pass");
                        lb_stopped = true;
                    }
                    lb_username
                }
                Err(Stop::RateLimited) => {
                    warn!("ListenBrainz sync: rate limited while validating tokens; stopping ListenBrainz pass");
                    lb_stopped = true;
                    None
                }
                Err(Stop::Transient(message)) => {
                    warn!(
                        "ListenBrainz sync: transient token validation error for '{}': {message}",
                        link.nd_username
                    );
                    None
                }
                Err(Stop::Fatal(message)) => {
                    warn!(
                        "ListenBrainz sync: token validation failed for '{}': {message}",
                        link.nd_username
                    );
                    None
                }
            }
        };
        if !lb_stopped && lb_enabled {
            if let Some(lb_username) = lb_username.as_deref() {
                if sync_user(&settings, link, lb_username, &mut api, deadline_ms) {
                    lb_stopped = true;
                }
            }
        }
        if !lb_stopped && settings.sync_history {
            if sync_history_for_user(
                &settings,
                link,
                lb_username.as_deref(),
                &mut api,
                deadline_ms,
            ) {
                lb_stopped = true;
            }
        }
        if !cb_stopped
            && !settings.cb_rules.is_empty()
            && sync_critiquebrainz(
                &settings,
                link,
                lb_username.as_deref(),
                settings.max_per_run,
                &mut api,
                deadline_ms,
            )
        {
            cb_stopped = true;
        }
        if (lb_stopped || (!lb_enabled && !settings.sync_history))
            && (cb_stopped || settings.cb_rules.is_empty())
        {
            break;
        }
    }
    info!("Sync complete");
    api.transient_seen()
}
