# Agent Instructions: Navidrome ListenBrainz Sync Plugin

You are an expert software engineer specializing in high-reliability, small Rust binaries targeting WebAssembly (`wasm32-wasip1`) via the Extism plugin framework, using Navidrome's Rust PDK. Your goal is to deliver highly readable, deterministic code optimized for a non-Rust developer to understand and manage.

## 0. Source of Truth (Read Before Coding)
- **Navidrome plugin platform:** `https://github.com/navidrome/navidrome/blob/master/plugins/README.md` — authoritative manifest schema (`plugins/manifest-schema.json`), capability functions, host services, and permissions. If a local checkout exists at `$NAVIDROME_SRC` (default `~/Git/navidrome`), read it directly as read-only reference. Confirm exact names/signatures before calling them.
- **Rust PDK:** `https://github.com/navidrome/navidrome/blob/master/plugins/pdk/rust/README.md` (pinned to Navidrome `v0.66.0`, commit `759695ae53a36c004b48eb7ba3ddc2b87765c092`), with crates `nd-pdk` (umbrella), `nd-pdk-host` (host wrappers, `nd_pdk::host::*`), `nd-pdk-capabilities` (traits/macros), `nd-pdk-types` (`SongRef`, `Track`, `stream::Stream`). Read the actual source when a wrapper's behavior matters.
- **ListenBrainz data shapes:** `https://github.com/kellnerd/listenbrainz-ts` — `api_types.ts` and `listen.ts` are authoritative for listens, track metadata, MBID mappings, and API responses.
- **ListenBrainz server & HTTP API:** `https://listenbrainz.readthedocs.io/` and `https://github.com/metabrainz/listenbrainz-server` (or a local read-only checkout at `~/Git/listenbrainz-server` if present) — authoritative for `/1/export/*` (`webserver/views/export_api.py`, `db/user_data_export.py`, `background/export.py`), `/1/user/<user_name>/listens` (`webserver/views/api.py`, `listenstore/postgres_listenstore.py`), and feedback endpoints. Do not invent endpoints; confirm against the source/docs.
- **Backfill reference (`ndlbbf`):** if a local read-only checkout exists at `~/Git/ndlbbf`, its `main.go` documents verified ListenBrainz Export API quirks (`export_all_user_data` type, export reuse rules, transient gateway HTML blips, unpadded month sorting, `mbid_mapping` → `additional_info.recording_mbid` fallback, and normalized `<ts>|<mbid>` fingerprints).
- **Sample export data (read-only):** a ListenBrainz data export (Settings → Export) is a DEFLATE-compressed ZIP whose shape is verified in `listenbrainz/background/export.py`. If a local sample is provided, treat it as read-only and never modify it:
  - `user.json` — `user_id` (integer in practice) and `username`.
  - `listens/<year>/<month>.jsonl` — unpadded month filenames (`6.jsonl` before `10.jsonl`), one listen per line, with `listened_at` (may be a float JSON number), `track_metadata.mbid_mapping.recording_mbid` (may be null/absent), and `track_metadata.additional_info.recording_mbid` (fallback).
  - `feedback.jsonl` — `score`, `created`, `recording_mbid`, `recording_msid` (may be `null`).
  - `pinned_recording.jsonl` — `created`, `pinned_until`, `blurb_content` (may be `null`), `recording_mbid`, `recording_msid` (may be `null`).
- **Pristine handling:** Reference files and local checkouts outside this repo are external and read-only. Never copy, vendor, translate, import, or modify them. Read them to derive exact field names, nullability, and nesting, then mirror the shape in Rust `serde` types. If a reference file and an assumption disagree, the reference file wins; if the *sample data* disagrees with the TS types on nullability, the sample wins (see §3).
- **Missing references:** If any reference URL or local path is unavailable, stop and ask the user. Never guess a schema, endpoint, or host-function signature.

## 1. Mission & Scope

### Vocabulary (binding — use these words in code, config, logs, and docs)

Three systems, three words for the same gestures. Mixing them is the most common source of confusion in this project, so they are fixed here:

| System | Word | Means |
| --- | --- | --- |
| ListenBrainz | **Love** | the binary feedback (`score: 1`) on a recording |
| Navidrome / OpenSubsonic | **Favorite** | the heart on a track, album, or artist |
| Navidrome / OpenSubsonic | **Rating** | the 1–5 value the UI draws as stars |
| CritiqueBrainz | **Rating** | the 1–5 value the site draws as stars |

So the inbound half is **Love → Favorite**, outbound is **Favorite → Love**, and both rating syncs are **Rating → Rating**.

Never use "star" or "heart" for the Navidrome Favorite in prose, log messages, config text, or new identifiers — they are synonyms for the same thing and are what made an early draft of this spec ambiguous. The only surviving uses of "star" are **OpenSubsonic protocol names**, which must stay verbatim because they are an external contract: the `star` endpoint, its `artistId`/`albumId`/`id` parameters, the `starred2` download list and `getStarred2` method, the `starred` response field, the `starred` annotation column, the matcher's PDK `Track.starred` field, and this codebase's mirrors of that payload (`Starred2`, `StarredSong`). When one of those appears, say which it is (e.g. "mark as a Favorite via the `star` endpoint"), so a reader never has to guess whether "star" is the protocol or our domain word.

**Current deliverable (Phase 1): two-way Love sync** between Navidrome Favorites and ListenBrainz Loves. It is not the whole product, but it is the first thing to build.
- **Inbound:** A new loved recording on ListenBrainz → mark the matching local track as a Favorite in Navidrome.
- **Outbound:** A newly favorited track in Navidrome → submit Love feedback for it to ListenBrainz.
- **Convergent and incremental:** A scheduled pass reconciles both sides toward the union of both love sets, then only does delta work on later passes.

**Already shipped on top of Phase 1: one-way CritiqueBrainz rating sync** (§7, last subsection). It reads public CritiqueBrainz ratings and applies them to the matching Navidrome artist, album, or song, optionally marking items at or above a configured rating as Favorites. It is inbound-only and does not write to CritiqueBrainz. Do not remove it as out of scope — it is implemented, configured through `cb_sync_*`, and needs the `critiquebrainz.org` HTTP host and the `search3`/`setRating` Subsonic calls that §10 records.

**Opt-in play-history sync (§8):** requires Navidrome `v0.66.0+` (`HTTP.Execute`, `Storage`, `TaskQueue` with `maxTaskDuration`, `SQLite`, `ScrobbleRetriever`). Disabled by default (`sync_history: false`) and respects `dry_run`. Runs a one-time full backfill per user via `TaskQueue` using the ListenBrainz Export API (streamed directly to `/storage` and decompressed in WASM), followed by ongoing incremental catch-up on the existing schedule via `GET /1/user/<user>/listens?min_ts=<watermark>`. Uses `ScrobbleRetriever` to avoid double-counting plays already recorded in Navidrome. Live play-history import is gated on a completed dry-run pass for that user and `confirm_player_scrobbling_disabled: true`; users must disable Scrobbling for this plugin's player in Navidrome **Settings → Players** before confirming, to prevent scrobble echo back to ListenBrainz.

**Explicitly out of scope for now:** live-play scrobbling to ListenBrainz, hate (`-1`) propagation, and removal propagation (un-favorite/un-love) — see §7. No speculative capabilities, daemons, or UI.

**API citizenship is a hard requirement:** never flood ListenBrainz. Every request must carry a contactable `User-Agent` (`AppName/<version> ( contact )`) or it may be blocked. The API allows **at most one request per second** per client application, so `request_delay_ms` is floored at 1000 and applied between *all* API calls in a pass, not just writes. Read the `X-RateLimit-Remaining` / `X-RateLimit-Reset-In` response headers, stop the pass when the window is exhausted or on 429/5xx, and never `Retry-After`-spin. Full history backfill must always use the Export API (`/1/export/*`), never deep paging of `/1/user/<user>/listens`.

## 2. Structural Constraints
- **Flat Module Layout:** Keep code organized into five flat files under `src/` with no nested directories or speculative abstraction traits:
  - `src/lib.rs` — capability registrations (`nd_on_init`, `nd_scheduler_callback`, `nd_task_execute`), config loading, and `run_sync` orchestration (22 s soft deadline).
  - `src/http.rs` — shared HTTP, ListenBrainz token validation, Subsonic helpers, rate-limit handling, encoding, MBID validation, and ISO 8601 / UTC calendar helpers.
  - `src/loves.rs` — two-way ListenBrainz Love ↔ Navidrome Favorite sync and `synced:` KVStore state.
  - `src/critiquebrainz.rs` — one-way CritiqueBrainz rating sync and `cbsynced:` KVStore state.
  - `src/history.rs` — opt-in ListenBrainz play-history sync (`TaskQueue` Export API backfill, WASM ZIP reader, `ScrobbleRetriever` dedup, SQLite state/fingerprints/leases, and incremental `/listens` catch-up).

## 3. Type Fidelity (`serde` Strictness)
- **Explicit structs over loose values:** Model every ListenBrainz payload as a named `serde` struct. Never fall back to `serde_json::Value` for a field whose shape is known.
- **Mirror the TypeScript:** Use field names, casing, and nesting from `listen.ts` / `api_types.ts`. Required fields → concrete types; optional (`?`) → `Option<T>`; mirror unions (`T | U`, `0 | 1`) and arrays faithfully.
- **Strict on known fields, tolerant of extras:** Do **not** use `deny_unknown_fields` on inbound ListenBrainz payloads — the TS types intentionally allow unspecified extra fields, and rejecting them would violate the no-panic guarantee. Ignore extras safely.
- **Concrete data overrides TS nullability:** The sample exports prove the TS types are optimistic. Model these as `Option<T>` even where TS says required: `feedback.jsonl.recording_msid` (null observed), `user.json.user_id` (integer, not the TS `string`), and `track_metadata.mbid_mapping` (may be absent). In the feedback API payloads, `recording_mbid` may also be absent — skip such records.
- **Unions get explicit handling:** `AdditionalTrackInfo.tracknumber` is `number | string`. Model with an untagged enum, never with unchecked casts.
- **Validate after deserialization:** A successful parse is a floor, not a ceiling. Re-validate timestamps (positive Unix seconds) and MBIDs (non-empty, UUID-shaped) before use. Skip malformed records with a warning.

## 4. Safety & "No-Panic" Guarantee
- **Strictly No Panics:** No `.unwrap()`, `.expect()`, `panic!()`, `todo!()`, `unreachable!()`, or direct indexing that can crash (`list[0]`, `s[..n]`). Use `get`, `first`, `if let`, `match`, and `?` on `Result`/`Option`.
- **Explicit flow control:** Prefer `if let`, `match`, and fallbacks like `.unwrap_or_default()`.
- **Graceful fault tolerance:** A malformed record, bad config value, failed match, or failed HTTP call must log a warning via the host logger and `continue`/`return`. One bad record never halts the pass.

## 5. Idempotency & Sync State
- **Single "settled" set:** A recording is *settled* once both sides agree (it is a Favorite in Navidrome and Loved on ListenBrainz) or once we have just propagated it. Store settled recording MBIDs in KVStore under one prefix, e.g. `synced:<recording_mbid>`.
- **A second, differently-shaped prefix for CritiqueBrainz:** key `cbsynced:<nd_username>:<entity>:<mbid>` with value `[r<rating>:][f<0|1>]`. The value encodes the *state that was applied* rather than "both sides agree", and is overwritten in place under the single entity key so reverting a rating back to a prior score re-applies cleanly. Only the actions the rule enables are encoded, so a favorite-only rule is not re-run when a rating it ignores changes. Keep the two prefixes separate — the ListenBrainz set is matched on a bare recording MBID, so mixing shapes into one prefix would corrupt that lookup.
- **Per pass:** Load the set once with `nd_pdk::host::kvstore::list("synced:")` into an in-memory set; add entries with `kvstore::set` only after a side effect has actually succeeded.
- **Why one set, not two:** A single set prevents ping-pong. When inbound marks a track as a Favorite, it is already Loved on LB, so recording it as settled stops outbound from re-loving it; when outbound Loves a track, it was already a Favorite locally, so settled stops inbound from re-favoriting it.
- **Never settle an unmatched recording:** If a loved MBID has no local track yet, do not store it — a later library scan should still be able to pick it up.
- **Play-history state in private `SQLite`:** per-user sync state (`history_state`: `watermark`, `backfill_done`, `dry_run_done`, active task/export/poll tracking), deduplication fingerprints (`history_fingerprints`: `(nd_username, fingerprint)` with `WITHOUT ROWID`), and short-lived incremental sync leases (`history_leases`) live in the plugin's private SQLite database (`permissions.sqlite`, `maxSize: "128MB"`, schema via append-only manifest `migrations`). Keeping history fingerprints in SQLite rather than KVStore or WASM heap lets multi-hundred-thousand-play histories check and commit in small batches with flat memory. Library misses are never persisted so tracks added in a later library scan can resolve cleanly.
- **Keys:** `kvstore` keys must be ≤256 bytes UTF-8. Size math: ~50 B/key; assume up to ~50k loves/favorites → ~2.5 MB, so set `permissions.kvstore.maxSize` (e.g. `"32MB"`) rather than relying on the 1 MB default.

## 6. Platform Constraints (verified against Navidrome `v0.66.0` / `master`)
- **There is no "track starred" event exposed to plugins** (OpenSubsonic's name for the Favorite action is "star"). The Scrobbler capability delivers *playback* events only. Outbound Love sync must **poll** `getStarred2` and diff against state.
- **Plugins cannot read arbitrary host paths.** The plugin storage mount `/storage` is **read-write** (requires `storage` permission) and is used only to store downloaded ListenBrainz export ZIPs during initial play-history backfill (cleaned up after completion). `/libraries/<id>` filesystem access is not needed (`library.filesystem` stays `false`).
- **Regular plugin calls are killed at 30 s; `TaskQueue` tasks get `maxTaskDuration`.** `nd_scheduler_callback` is capped at 30 s (`defaultTimeout = 30 * time.Second`), so Love sync, CritiqueBrainz sync, and incremental history catch-up must fit within that budget. `nd_task_execute` runs up to `permissions.taskqueue.maxTaskDuration` seconds (capped by server `Plugins.MaxTaskDuration`, default `1h`), which is why initial play-history backfill runs on `TaskQueue`.
- **`http::send` caps response bodies at 10 MB (silently truncated); `http::execute` streams without a size cap.** Use `http::send` for small JSON API responses (default 10 s timeout) and `http::execute` + `storage::create` + `nd_pdk::types::stream::copy` to stream export ZIP downloads straight to `/storage` without loading bytes into WASM memory (`timeoutMs` covers response headers only).
- **Play-history sync injects plays via `SubsonicAPI /scrobble`.** `host_subsonicapi.go` sets `c = <pluginID>` (`navidrome-listenbrainz-plugin`) with an empty `User-Agent`, registering player `navidrome-listenbrainz-plugin []`. `core/scrobbler/play_tracker.go` always increments play counts (`incPlay`) and forwards to external scrobblers only when `player.ScrobbleEnabled` is true, so administrators must toggle Scrobbling OFF for that player in **Settings → Players** before enabling live play-history sync. Do not add the Scrobbler capability to this plugin.
- **`kvstore::get_many` still cannot deserialize non-empty values in `nd-pdk` at `v0.66.0`.** Navidrome's Go host JSON-encodes `map[string][]byte` values as base64 strings, and `nd-pdk-host`'s generated `KVStoreGetManyResponse` still omits `#[serde(with = "base64_bytes")]` on `values`, so keep reading values with `kvstore::get`.
- **WASI `sleep` was a no-op through Navidrome `v0.66.0` and was fixed after `v0.66.0` (PR `#6848`, commit `6bd16546`).** Post-`v0.66.0` wires `WithNanosleep(contextNanosleep(ctx))` so `std::thread::sleep` genuinely waits and respects cancellation. For compatibility with `v0.66.0`, export polling measures wall-clock elapsed time around `sleep_ms` and falls back to `scheduler::schedule_one_time` if sleep returned immediately, so it never spins or hammers ListenBrainz on `v0.66.0`.
- **SQLite constraints (`v0.66.0`).** `sqlite::query` fails above 500 rows or 2 MB (use small batches or `sqlite::open_rows`, max 2 open cursors). Every transaction in `sqlite::exec` must start and end in the same call (`BEGIN IMMEDIATE; ...; COMMIT`). Manifest `migrations` are append-only: never edit, remove, or reorder a released migration entry.

## 7. Two-Way Love Sync (Phase 1 — implement this)
Run one reconciliation pass inside the Scheduler callback (§10), once per configured user link. Read config first (§9); if `dry_run`, log intended actions and make no writes.

0. **Per-user linking:** Config is a `user_links` array of `{navidrome_username, listenbrainz_token}`. For each link: skip it unless the Navidrome user is assigned to the plugin (`host::users::get_users`), then derive the ListenBrainz username from the token with `GET https://api.listenbrainz.org/1/validate-token` (header `Authorization: Token <token>`; response `{valid, user_name}`). A separate ListenBrainz username is never configured.
1. **Inbound (ListenBrainz → Navidrome), if `sync_inbound`:**
   - Page `GET https://api.listenbrainz.org/1/feedback/user/<lb_username>/get-feedback?score=1&count=1000&offset=<n>` with header `Authorization: Token <token>` (confirm the exact path/params in the LB docs — §0). Read `count`, `offset`, and `total_count` to page; stop when the page is empty or `offset >= total_count`.
   - For each feedback entry with a non-empty `recording_mbid` not already settled: resolve it with `nd_pdk::host::matcher::match_songs(vec![SongRef { mbid, .. }], MatchOptions { username })`. The returned `Track` carries per-user annotations (`starred`), so skip if it is already a Favorite.
   - Collect matched media file IDs and mark them as Favorites in **one batched call**: `nd_pdk::host::subsonicapi::call("star?id=<id>&id=<id>&u=<navidrome_username>")` (the `star` endpoint is the Favorite action). Mark each MBID settled only after the call succeeds.
2. **Outbound (Navidrome → ListenBrainz), if `sync_outbound`:**
   - Fetch all Favorited songs: `nd_pdk::host::subsonicapi::call("getStarred2?u=<navidrome_username>")`; the JSON is `subsonic-response.starred2.song[]`, and the recording MBID is the `musicBrainzId` field on each song (verified: `childFromMediaFile` sets `MusicBrainzId` from `mbzRecordingID`).
   - For each Favorited song with a non-empty `musicBrainzId` not already settled: submit Love via `nd_pdk::host::http::send` → `POST https://api.listenbrainz.org/1/feedback/recording-feedback`, header `Authorization: Token <token>`, body `{"recording_mbid": "...", "score": 1}`. **One feedback per request** (API constraint). Mark settled after a 2xx.
3. **Politeness (mandatory):** send the `User-Agent` header on every ListenBrainz request; keep at least `request_delay_ms` (floored at 1000 ms) between all API calls in a pass; cap work per user per pass with `max_per_run`; read `X-RateLimit-Remaining` and stop the pass once it hits 0; on HTTP 429 or 5xx stop the pass (do not retry in a tight loop) and let the next scheduled pass continue. Never `Retry-After`-spin.
4. **Removals and hates are not propagated.** Un-favoriting locally or un-loving on LB is intentionally left untouched — we must not clobber a change the plugin did not make. If this is ever added, it must be snapshot-guarded to only revert what the plugin itself set, and it must be an explicit, opt-in feature.

### CritiqueBrainz rating sync (implemented — one-way, read-only)

Runs inside the same scheduled pass, once per enabled `cb_sync_*` rule. Nothing is ever written to CritiqueBrainz, so there is no OAuth flow and no token: the ratings sit on public reviews. The CritiqueBrainz username is inherited from the ListenBrainz link and may be overridden with `critiquebrainz_username`.

0. **Resolve, then page.** `GET {CB_ROOT}/user/<username>` → `user.id`, once per pass; log which account was bound, because inheriting the username can bind a different account than the administrator expects. Then `GET {CB_ROOT}/review/?user_id=<id>&entity_type=<type>&review_type=rating&limit=50&offset=<n>`, reading `count` (the total for that entity type, **not** the page size). Three API facts are load-bearing and were verified live: `limit` is capped at 50 (51 → 400); `entity_type=musicbrainz` is **rejected** with 400, so `artist` / `release_group` / `recording` are paged separately; and `?username=` is silently ignored, so only `user_id` filters.
1. **Mapping and resolution.** `artist` → Navidrome artist, `release_group` → Navidrome album, `recording` → Navidrome song. Resolve each `entity_id` with one `subsonicapi::call("search3?query=<mbid>&artistCount=N&albumCount=N&songCount=N")`: a UUID query is matched against Navidrome's MBID columns directly (it bypasses full-text search), so no library scan is needed. **One entity can span several local items** — a release group may hold duplicate albums, a recording may sit on many compilations — and every match receives the same state (fan-out).
2. **Two independent actions per rule.** `sync_rating` copies the rating (`setRating?id=…&rating=N`, one id per call); `favorite_at` ≥ 1 additionally marks items rated at least that high as Favorites (`star?artistId=…` / `albumId=…` / `id=…`, several ids per call). Both off ⇒ that entity type is ignored entirely, which is how rating-only, favorite-only, both, and neither are all expressed. Never un-favorite and never clear a rating.
3. **Never cross-check an album's `musicBrainzId`.** Navidrome reports the *release* MBID in that field while CritiqueBrainz rates *release groups*, so the two differ by design; the `search3` MBID match is authoritative for albums. Artists and songs do echo back the queried MBID and may be compared.
4. **Budget counts changes attempted, not rows.** Skipping an already-settled rating is free, and so is a rating with no local match, so the walk always reaches the end of the list. Do **not** "fix" the cost by charging settled rows to the budget: that pins every pass to the same first page and permanently starves the tail. The list is paged in full every pass (one request per 50 ratings per enabled type), which §12's README documents as a real cost.
5. **State.** `cbsynced:` keys, per §5. A rating with no local match is never settled so a later scan can still pick it up; a release group that *has* been settled is not re-examined, so a duplicate album appearing in a later scan is not marked as a Favorite until the rating changes. Documented, not fixed — re-checking would cost a `search3` per rating per pass.
6. **Known ceiling, not yet fixed.** Because the budget counts changes rather than rows, one pass walks the entity's whole rating list. The §6 30 s per-call kill therefore truncates the walk for an account with more than roughly **25 pages (~1250 unsettled ratings) in one entity type**, and the next pass restarts from offset 0. Settled rows are skipped without a lookup, so this converges for a rating history that is mostly matched — but a *permanent* backlog of more than ~1250 unmatched ratings ahead of newly added ones would starve the tail. The fix, when a library actually reaches that size, is a KVStore page cursor plus a per-pass page cap; it is deliberately not implemented while the largest real account is 4 pages.

## 8. Play-History Sync (opt-in, two-stage)
Play-history sync is opt-in (`sync_history: false` by default), respects `dry_run`, and runs per linked user in two stages. Live backfill and live incremental catch-up both require `confirm_player_scrobbling_disabled: true`; live initial backfill additionally requires a completed dry-run pass for that user (`history_state.dry_run_done == 1`). Dry-run previews are never blocked by the confirmation checkbox, so the first run can register the plugin player before the admin disables Scrobbling on it.

### Stage 1: Initial full backfill (runs once per user via `TaskQueue`)
1. **Register player:** call `subsonicapi::call("ping?u=<nd_username>")` upfront so the plugin's player (`navidrome-listenbrainz-plugin []`) appears in **Settings → Players** even on a dry run.
2. **Acquire export via ListenBrainz Export API (`/1/export/*`):**
   - `GET /1/export/list` first. If an `export_all_user_data` (or empty `type`) job is `waiting` or `in_progress`, poll it (ListenBrainz allows only one pending export per user; a second `POST /1/export/` returns HTTP 400).
   - Otherwise reuse the newest `completed` full-history export (`export_all_user_data` or empty `type`, `start_time` and `end_time` both absent/null, `available_until` in the future if present, `created` within 24 hours).
   - Otherwise `POST /1/export/` with JSON body `{}` and poll `GET /1/export/<export_id>` with 30–120 s backoff (`delay * 1.5`, capped at 120 s) and up to 3 consecutive transient error retries (5xx, 429, network, or malformed gateway HTML). If WASI sleep is a no-op (§6), persist poll state and reschedule via `scheduler::schedule_one_time`.
3. **Stream download & WASM decompression:**
   - Reuse `/storage/history/<user>/history.zip` when its recorded `export_id` already matches.
   - Otherwise stream `GET /1/export/<export_id>/download` via `http::execute` + `storage::create` + `stream::copy` to a temp file and atomically rename to `history.zip`.
   - Decompress in WASM directly from `/storage` using pure-Rust DEFLATE (`zip` crate), collecting `listens/<year>/<month>.jsonl` entries and sorting numerically by `(year, month)` because ListenBrainz emits unpadded month names (`6.jsonl` before `10.jsonl`).
4. **Parse, deduplicate, match, and submit:**
   - Parse each listen line (`listened_at` may be integer or float; recording MBID prefers `track_metadata.mbid_mapping.recording_mbid` and falls back to `track_metadata.additional_info.recording_mbid`). Normalized fingerprint: `<canonical_ts>|<lowercase_mbid>`.
   - Check existing `history_fingerprints` in SQLite in small batches; resolve unknown MBIDs in batches via `matcher::match_songs` (exact recording MBID only; cross-check `track.mbz_recording_id`; misses stay in memory for the current run only and are never cached permanently).
   - Deduplicate against Navidrome's existing scrobbles using `scrobbleretriever` (`get_first_timestamp`/`get_last_timestamp` to skip non-overlapping months, then `get_scrobbles` per overlapping month plus `matcher` ID→MBID resolution, matching within ±5 s on either `media_file_id` or `recording_mbid`).
   - Submit unmatched-in-Navidrome plays in batches via `subsonicapi::call("scrobble?id=...&time=<ms>&...&submission=true&u=<user>")` (`time` is milliseconds) and commit accepted fingerprints to SQLite `history_fingerprints` only after `scrobble` returns `status: "ok"`.
   - On clean completion (non-dry-run), mark `backfill_done = 1`, set `watermark` to the max integer `listened_at` seen in the export (or current Unix time if empty), and remove the temporary ZIP.

### Stage 2: Ongoing incremental catch-up (on the existing schedule)
- Runs in `nd_scheduler_callback` once `backfill_done == 1` for a user, guarded by a 35 s atomic SQLite lease (`history_leases`) so overlapping startup and cron ticks cannot double-count plays.
- Fetches up to 3 small pages per pass via `GET /1/user/<lb_username>/listens?min_ts=<cursor>&count=1000` (starting from a 24-hour lookback `watermark - 86400` so late-mapped listens and offline scrobbles are captured, stepping back 1 s on full 1000-item pages so same-second ties across page boundaries are never skipped, and capped at 200 submissions per pass / 22 s soft deadline to fit the 30 s scheduler budget).
- Note verified server behavior (`postgres_listenstore.py`): `min_ts` filters `listened_at > min_ts`, fetches the oldest `count` rows, and reverses them to descending order in `payload.listens`. Reverse each page to process chronologically, deduplicate against `history_fingerprints` and `scrobbleretriever`, resolve via `matcher`, submit via `/scrobble`, commit fingerprints, and advance `watermark` monotonically only after the page succeeds.

### Scrobble-echo warning (mandatory)
- `server/subsonic/media_annotation.go` `Scrobble` calls `play_tracker.Submit`, which always calls `incPlay` (updating play counts and history) and forwards to external scrobblers only when `player.ScrobbleEnabled` is true.
- The plugin's Subsonic player is named `<plugin-id> []` (`navidrome-listenbrainz-plugin []` by default) and defaults to `ScrobbleEnabled: true`. Administrators must switch Scrobbling OFF for that player in **Settings → Players** before enabling live play-history sync, or Navidrome will echo imported plays back to ListenBrainz as duplicates.
- The plugin cannot read or change `player.ScrobbleEnabled` through the Navidrome plugin API. `confirm_player_scrobbling_disabled` is therefore an explicit acknowledgement, not a technical verification; the dry-run-first gate ensures the player has been registered and the confirmation hint has been logged before any live import runs.

## 9. Configuration Blueprint
Configuration is JSON Schema (draft-07) + optional JSONForms `uiSchema` in the manifest, surfaced in Navidrome's UI. Read via `nd_pdk::host::config::{get, get_int, keys}` (or `pdk.GetConfig`). **Config is read-only to the plugin.** Phase 1 fields:

```json
{
  "config": {
    "schema": {
      "type": "object",
      "properties": {
        "user_links": {
          "type": "array",
          "title": "Linked users",
          "minItems": 1,
          "items": {
            "type": "object",
            "properties": {
              "navidrome_username": { "type": "string", "title": "Navidrome username", "minLength": 1 },
              "listenbrainz_token": { "type": "string", "title": "ListenBrainz token", "minLength": 1 },
              "critiquebrainz_username": {
                "type": "string",
                "title": "CritiqueBrainz username",
                "description": "Optional. Defaults to the ListenBrainz username."
              }
            },
            "required": ["navidrome_username", "listenbrainz_token"]
          }
        },
        "cb_sync_artists": {
          "type": "object",
          "default": { "sync_rating": false, "favorite_at": 0 },
          "properties": {
            "sync_rating": { "type": "boolean", "default": false },
            "favorite_at": { "type": "integer", "default": 0, "minimum": 0, "maximum": 5 }
          }
        },
        "cb_sync_albums": {
          "type": "object",
          "default": { "sync_rating": false, "favorite_at": 0 },
          "properties": {
            "sync_rating": { "type": "boolean", "default": false },
            "favorite_at": { "type": "integer", "default": 0, "minimum": 0, "maximum": 5 }
          }
        },
        "cb_sync_recordings": {
          "type": "object",
          "default": { "sync_rating": false, "favorite_at": 0 },
          "properties": {
            "sync_rating": { "type": "boolean", "default": false },
            "favorite_at": { "type": "integer", "default": 0, "minimum": 0, "maximum": 5 }
          }
        },
        "sync_inbound": { "type": "boolean", "title": "Favorite tracks loved on ListenBrainz", "default": true },
        "sync_outbound": { "type": "boolean", "title": "Love tracks favorited in Navidrome", "default": true },
        "sync_history": { "type": "boolean", "title": "Sync play history from ListenBrainz", "default": false },
        "confirm_player_scrobbling_disabled": { "type": "boolean", "title": "Confirm Scrobbling is OFF for the plugin player", "default": false },
        "sync_schedule": { "type": "string", "title": "Sync cron expression", "default": "*/30 * * * *" },
        "dry_run": { "type": "boolean", "title": "Dry run (report only, write nothing)", "default": true },
        "batch_size": { "type": "integer", "title": "Items per matcher batch", "default": 100, "minimum": 1, "maximum": 1000 },
        "request_delay_ms": { "type": "integer", "title": "Delay between ListenBrainz API calls (ms, min 1000)", "default": 1000, "minimum": 1000 },
        "max_per_run": { "type": "integer", "title": "Max changes per user per pass", "default": 500, "minimum": 1 }
      },
      "required": ["user_links"]
    },
    "uiSchema": {
      "type": "VerticalLayout",
      "elements": [
        {
          "type": "Control",
          "scope": "#/properties/user_links",
          "options": {
            "elementLabelProp": "navidrome_username",
            "detail": {
              "type": "VerticalLayout",
              "elements": [
                { "type": "Control", "scope": "#/properties/navidrome_username" },
                { "type": "Control", "scope": "#/properties/listenbrainz_token", "options": { "format": "password" } }
              ]
            }
          }
        },
        { "type": "Control", "scope": "#/properties/sync_inbound" },
        { "type": "Control", "scope": "#/properties/sync_outbound" },
        { "type": "Control", "scope": "#/properties/sync_history" },
        { "type": "Control", "scope": "#/properties/confirm_player_scrobbling_disabled" },
        { "type": "Control", "scope": "#/properties/sync_schedule" },
        { "type": "Control", "scope": "#/properties/dry_run" },
        { "type": "Control", "scope": "#/properties/batch_size" },
        { "type": "Control", "scope": "#/properties/request_delay_ms" },
        { "type": "Control", "scope": "#/properties/max_per_run" }
      ]
    }
  }
}
```

- **UI schema must be a real JSONForms layout:** Navidrome passes `uiSchema` straight to JSONForms (`ui/src/plugin/SchemaConfigEditor.jsx`), so a bare property map is invalid and renders "No applicable renderer found." Always use a root `VerticalLayout` of `Control`s; array item fields are configured via `options.detail`. The password mask is `options.format: "password"` (the custom renderer checks `format`, not `ui:widget`).
- **Non-string config values arrive JSON-encoded:** Navidrome stores config as `map[string]string`, marshalling arrays/objects to JSON (`plugins/manager_loader.go`). Parse `user_links` with `serde_json::from_str`.
- **Defaults must be safe:** `dry_run` defaults to `true`, `sync_history` defaults to `false`, and `confirm_player_scrobbling_disabled` defaults to `false`; a first run reports what it would do and writes nothing until the administrator opts in, completes the dry-run, and confirms Scrobbling is OFF for the plugin player.

## 10. Platform Contract (capabilities, host services, permissions)
Confirm names/signatures against the PDK source before calling.
- **Capabilities:** Lifecycle (`nd_on_init`; `nd_pdk::lifecycle::InitProvider` + `register_lifecycle_init!`) creates the `history-backfill` task queue, registers the recurring sync, and schedules a one-shot reconciliation ~5 s after load; Scheduler callback (`nd_scheduler_callback`; `nd_pdk::scheduler::CallbackProvider` + `register_scheduler_callback!`) runs periodic sync and export-poll wakeups; TaskWorker (`nd_task_execute`; `nd_pdk::taskworker::TaskExecuteProvider` + `register_taskworker_task_execute!`) runs initial play-history backfill. No Scrobbler capability.
- **Host services (Rust paths):** `host::http::{send, execute}` (the only network path; Extism's built-in HTTP is disabled); `host::subsonicapi::call` (`ping` / `star` / `getStarred2` / `search3` / `setRating` / `scrobble`); `host::matcher::match_songs`; `host::kvstore::{list, get, set, delete}`; `host::sqlite::{exec, query, open_rows}`; `host::storage::{get_storage_path, create}`; `host::task::{create_queue, enqueue, get}`; `host::scrobbleretriever::{get_first_timestamp, get_last_timestamp, get_scrobbles}`; `host::scheduler::{schedule_recurring, schedule_one_time}`; `host::config::{get, get_int, keys}`; `host::users::get_users`; `types::stream::copy`.
- **Manifest permissions (exact keys):** `http` (`requiredHosts: ["api.listenbrainz.org", "critiquebrainz.org"]`), `users`, `subsonicapi` (requires `users`), `matcher` (requires `library`), `library`, `kvstore` (`maxSize`), `scheduler`, `storage`, `taskqueue` (`maxConcurrency`, `maxTaskDuration`), `sqlite` (`maxSize`, append-only `migrations`), `scrobbleRetriever` (requires `users`). Each needs a `reason`.
- **Dependencies:** `nd-pdk` (pinned to Navidrome `v0.66.0` commit `759695ae53a36c004b48eb7ba3ddc2b87765c092`), `extism-pdk = "1.2"`, `serde`, `serde_json`, and pure-Rust `zip` (`default-features = false, features = ["deflate"]`) for decompressing ListenBrainz export ZIPs in WASM. No other crates. `[lib] crate-type = ["cdylib"]`, `edition = "2021"`.

## 11. Security & Data Safety
- **Secrets:** Treat the ListenBrainz token as a secret. Use the `password` UI widget, never log it, never echo it in errors, never write it to KVStore or `/storage`.
- **Least privilege:** Declare only the permissions the features use, each with a clear `reason`. Restrict HTTP to the ListenBrainz host.
- **User scoping:** Only operate on users assigned to the plugin; never touch other users' data.
- **Read-only library:** Never modify, move, or delete media files.
- **No data loss:** Additions only; never un-favorite, un-love, or clear feedback (see §7.4). Writes are idempotent by the settled set (§5).
- **Rate limiting:** Honor 429/`Retry-After`; cap per-pass work; avoid unbounded retries.
- **No clank-slop:** No dead code, placeholder `TODO`s, speculative abstractions, commented-out blocks, or comments that merely restate code. Comments explain *why*. Deterministic behavior only.

## 12. Build & Test
```bash
rustup target add wasm32-wasip1
cargo build --release --target wasm32-wasip1
zip -j navidrome-listenbrainz-plugin.ndp manifest.json target/wasm32-wasip1/release/plugin.wasm
navidrome plugin validate navidrome-listenbrainz-plugin.ndp
```
- The plugin ID is the `.ndp` filename (minus extension); it determines the storage/KV paths, so keep the filename stable.
- `./release.sh --build` runs the four steps above in one go, signs the package with the git SSH signing key when one is configured (Navidrome ignores the signature; it is only for users who verify downloads), and validates it with the `navidrome` binary or, failing that, `go run . plugin validate` in the checkout at `$NAVIDROME_SRC` (default `~/Git/navidrome`). `./release.sh X.Y.Z` also bumps `manifest.json` and `Cargo.toml`, commits `chore(release): X.Y.Z`, tags, pushes to both remotes, and publishes the GitHub release with the notes `git-cliff` groups by conventional-commit type.
- The release asset keeps the plugin ID as its filename, so a user upgrades by replacing the file; a version in the filename would install a second plugin with its own config and KVStore.
- Verify the parser against real ListenBrainz feedback JSON before touching live data; run with `dry_run = true` first.

## 13. Commit Messages
Conventional Commits, and no bodies in this repository: the subject is the entire message, with no bullet list and no trailers. A decision's rationale belongs in the source, not in `git show`.

## 14. Documentation Layout
- **Rustdoc over JSDoc:** Document all functions and struct declarations with `///` or file-level `//!`.
- **No verbose type comments:** Do not restate types in comments (e.g. avoid `@param {string} mbid`). Let the static types declare themselves; comments describe intent and logic paths.
