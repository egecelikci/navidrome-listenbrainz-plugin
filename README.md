# Navidrome ListenBrainz Sync

> [!WARNING]
> This plugin was fully written by LLMs (DeepSeek V4.1 Flash, Gemini 4 Neon), not by hand.
> No person has thoroughly reviewed the design.
> Expect rough edges and use at your own risk.

Two-way sync between Navidrome Favorites (the heart) and ListenBrainz Loves, opt-in play-history sync from ListenBrainz into Navidrome, plus a one-way Rating sync from CritiqueBrainz into Navidrome.

Requires Navidrome **v0.66.0** or newer.

## ListenBrainz

- ListenBrainz Love → mark the matching track as a Favorite in Navidrome
- Navidrome Favorite → Love the recording on ListenBrainz
- **Play-history sync (opt-in, off by default):**
  - Initial full backfill runs once per user in the background (`TaskQueue`) via the ListenBrainz Export API, streaming the ZIP archive to plugin storage, decompressing in WASM, matching exact recording MBIDs against your library, skipping plays already recorded in Navidrome (`ScrobbleRetriever`), and submitting missing plays with their original timestamps.
  - Ongoing incremental catch-up runs on the existing sync schedule via `/1/user/{user}/listens?min_ts=<watermark>` instead of requesting new exports.

> [!IMPORTANT]
> **Prevent scrobble echo before enabling live play-history sync:** Navidrome forwards Subsonic `/scrobble` submissions to external scrobblers (such as Navidrome's built-in ListenBrainz scrobbler) whenever a player has **Scrobbling** enabled.
> Live play-history import refuses to run until two steps are complete: a dry-run preview must finish for the user, and `confirm_player_scrobbling_disabled` must be set.
> Run once with `sync_history = true` and `dry_run = true` so this plugin registers a `navidrome-listenbrainz-plugin []` player (or `<installed .ndp filename> []` if you renamed the file) for each linked user.
> Navidrome creates players per user, so open **Settings → Players** and switch **Scrobbling OFF** on **every linked user's** `navidrome-listenbrainz-plugin []` player. Then set `confirm_player_scrobbling_disabled = true` and turn `dry_run` off.
> The plugin cannot verify this Navidrome setting itself, so the checkbox is an acknowledgement rather than a technical guarantee.
> Turning Scrobbling off for the player suppresses external forwarding only; Navidrome still records the imported play counts and scrobble history locally.

## CritiqueBrainz

- CritiqueBrainz artist / release group / recording rating → Navidrome artist / album / song rating
- optionally, a rating at or above a threshold → also mark that item as a Favorite in Navidrome

Each of those two CritiqueBrainz actions is toggled per entity type, so you can copy ratings only, Favorite only, both or neither—and only for the entity types you actually rate.

Runs on a schedule and only propagates additions. Un-favoriting and un-loving are ignored, and a rating is never cleared.

Each Navidrome user is linked to a ListenBrainz account by token. The ListenBrainz username is read from the token; the CritiqueBrainz username defaults to it and can be overridden.

## Install

Follow the [Navidrome plugin installation guide](https://www.navidrome.org/docs/usage/features/plugins/#installing-plugins) to install `navidrome-listenbrainz-plugin.ndp` from the latest release.

Then:

1. Enable the plugin and assign the user(s) it may act for.
2. Add a user link: Navidrome username and ListenBrainz token.
3. Leave `dry_run` on for the first pass and review the log. If you enabled `sync_history`, wait for the dry-run preview to finish so the plugin player is registered, then switch **Scrobbling OFF** for every linked user's `navidrome-listenbrainz-plugin []` player in Navidrome **Settings → Players**, set `confirm_player_scrobbling_disabled`, and only then turn `dry_run` off.

## Verify

Each release includes an SSH signature (`navidrome-listenbrainz-plugin.ndp.sig`).
Get and verify `allowed_signers` from [ege.celikci.me/keys/#signing](https://ege.celikci.me/keys/#signing), then verify the plugin archive:

```sh
ssh-keygen -Y verify -f allowed_signers -I ege@celikci.me -n file -s navidrome-listenbrainz-plugin.ndp.sig < navidrome-listenbrainz-plugin.ndp
```

When verifying an older release signed with a rotated key, pass `-O verify-time=YYYYMMDDHHMMSSZ` set to the release timestamp.

## Configuration

| key | default | description |
| --- | --- | --- |
| `user_links` | | required, `[{navidrome_username, listenbrainz_token, critiquebrainz_username?}]` |
| `sync_inbound` | `true` | favorite tracks loved on ListenBrainz |
| `sync_outbound` | `true` | love tracks favorited in Navidrome |
| `sync_history` | `false` | opt-in ListenBrainz play-history sync (initial Export API backfill + incremental catch-up); live import requires a completed dry-run and `confirm_player_scrobbling_disabled` |
| `confirm_player_scrobbling_disabled` | `false` | acknowledgement that Scrobbling is OFF for every linked user's plugin player in **Settings → Players**; required before live play-history import |
| `sync_schedule` | `*/30 * * * *` | cron for the sync pass |
| `dry_run` | `true` | log only, write nothing |
| `batch_size` | `100` | matcher batch size |
| `request_delay_ms` | `1000` | delay between API calls (min 1000) |
| `max_per_run` | `500` | max changes per user per pass for Love sync and CritiqueBrainz sync (play-history sync uses its own per-pass limits) |
| `cb_sync_artists` | both off | `{sync_rating, favorite_at}` applied to artist ratings |
| `cb_sync_albums` | both off | `{sync_rating, favorite_at}` applied to release group (album) ratings |
| `cb_sync_recordings` | both off | `{sync_rating, favorite_at}` applied to track ratings |

In each `cb_sync_*` rule, `sync_rating` copies the CritiqueBrainz rating onto the Navidrome item and `favorite_at` marks it as a Favorite once the rating is at least that value (`0` never favorites). Examples:

- favorite albums rated 4 or 5, without touching ratings: `{"sync_rating": false, "favorite_at": 4}`
- copy every album rating, never favorite: `{"sync_rating": true, "favorite_at": 0}`
- both, favoriting albums rated 5: `{"sync_rating": true, "favorite_at": 5}`
- ignore albums entirely: `{"sync_rating": false, "favorite_at": 0}`

Tracking which ratings have already been applied is keyed on the rating itself, so changing a rating on CritiqueBrainz re-applies it on the next pass. Copying a rating overwrites a rating you set by hand in Navidrome for that item; favoriting only ever adds.

`max_per_run` counts *changes*, not items: favoriting one release group can cover several local albums, so a single change may write to more than one item. Ratings with no local match cost no budget, which is what keeps a large unmatched backlog from blocking everything behind it.

## Build

    rustup target add wasm32-wasip1
    cargo build --release --target wasm32-wasip1
    zip -j navidrome-listenbrainz-plugin.ndp manifest.json target/wasm32-wasip1/release/plugin.wasm

The `nd-pdk` dependency is fetched from the Navidrome repository, pinned to the commit for the v0.66.0 release ([759695a](https://github.com/navidrome/navidrome/commit/759695ae53a36c004b48eb7ba3ddc2b87765c092)).

## Notes

Sync is keyed on MusicBrainz IDs. A love or rating with no local match is retried on later passes, and play-history sync never caches library misses permanently (so any interrupted/resumed backfill or incremental lookback resolves newly added tracks). Nothing is ever un-favorited, un-loved, or left unrated. The one exception is a copied rating, which overwrites a hand-set Navidrome rating for that item.

Play-history deduplication checks both the plugin's private SQLite database (`history_fingerprints`) and Navidrome's existing scrobble history (`ScrobbleRetriever`, within ±5 seconds by track ID or recording MBID) so plays that originated in Navidrome are not double-counted.
Ongoing incremental catch-up re-reads a 24-hour lookback window before the watermark so offline scrobbles and newly mapped recordings are not missed, and uses a short SQLite lease to prevent overlapping scheduled passes from double-counting.
If a very large initial backfill exceeds Navidrome's 1-hour default `Plugins.MaxTaskDuration`, the plugin commits fingerprints after every batch and resumes from SQLite on the next pass without duplicating already-imported plays.
Note two deduplication limits: plays recorded on Navidrome before v0.55.0 (when Navidrome added per-play timestamp rows to its `scrobbles` table) only exist as aggregate `play_count` totals and are invisible to `ScrobbleRetriever`, so importing ListenBrainz history from that pre-v0.55.0 period will add to those older counts; likewise, plays submitted separately to ListenBrainz and Navidrome more than 5 seconds apart (for example track start vs track end) are treated as distinct plays.

The plugin cannot read Navidrome's player Scrobbling setting, so it cannot verify that `confirm_player_scrobbling_disabled` is actually true in **Settings → Players**. It enforces the dry-run-first sequence and requires the explicit confirmation, but the admin remains responsible for turning Scrobbling OFF on the plugin player.

One CritiqueBrainz entity can cover several local items: a release group may hold multiple releases. Every one of them receives the same rating or Favorite, up to 50 per entity.

Two costs worth knowing before pointing this at a large library:

- The CritiqueBrainz rating list is paged on every pass to find new ratings — one request per 50 ratings per enabled entity type, at the politeness floor. A few thousand ratings therefore costs tens of seconds per pass even when nothing changed. Already-applied ratings are skipped without a lookup.
- A release group that has already been synced is not looked at again, so a duplicate album that a *later* library scan adds for it will not be marked as a Favorite until your CritiqueBrainz rating for that release group changes.
