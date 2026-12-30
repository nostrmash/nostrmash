# API surfaces

Use this page to decide which NostrMash surface you should integrate with. It is intentionally the map, not the full contract: start here for surface selection and consistency expectations, then move to [openapi.yaml](openapi.yaml) or the compatibility matrix for exact shapes.

## On this page

- [Surface selection](#surface-selection)
- [Native API](#native-api)
- [Open Ranking provider](#open-ranking-provider)
- [Compatibility API](#compatibility-api)
- [Admin API](#admin-api)
- [Consistency model](#consistency-model)
- [OpenAPI](#openapi)
- [Pagination, cursors, and errors](#pagination-cursors-and-errors)

NostrMash serves native, compatibility, and admin APIs and can operate as an Open Ranking provider.

## Surface selection

| Use case | Primary surface | Why |
| --- | --- | --- |
| Durable product-facing reads owned by this repo | `/api/v1` | This is the native contract and the preferred home for new first-class capabilities |
| Existing Primal-oriented clients | `/primal/v1` and `/primal/ws` | Compatibility behavior stays at the boundary without reshaping core storage and derivation layers |
| Clients reading Open Ranking scores | `/.well-known/open-ranking.json` | Discover the provider's scoring endpoints and algorithms |
| Operator inspection and control | `/admin/v1` | Admin routes expose system state, operational controls, and runtime visibility |

```mermaid
%%{init: {"theme":"base","themeVariables":{"fontFamily":"-apple-system, BlinkMacSystemFont, Segoe UI, sans-serif","primaryColor":"#eff6ff","primaryTextColor":"#0f172a","primaryBorderColor":"#93c5fd","lineColor":"#2563eb","secondaryColor":"#ecfeff","secondaryTextColor":"#0f172a","secondaryBorderColor":"#67e8f9","tertiaryColor":"#f0fdf4","tertiaryTextColor":"#0f172a","tertiaryBorderColor":"#86efac","clusterBkg":"#ffffff","clusterBorder":"#dbe7f5","mainBkg":"#ffffff","edgeLabelBackground":"#ffffff"},"flowchart":{"curve":"basis","nodeSpacing":30,"rankSpacing":44,"htmlLabels":false}}}%%
flowchart LR
    ReaderNeed[Reader need] --> SurfaceChoice{Choose the surface}
    SurfaceChoice -->|"Native product reads"| NativeAPI[/api/v1]
    SurfaceChoice -->|"Primal compatibility"| CompatAPI[/primal/v1 or /primal/ws]
    SurfaceChoice -->|"Operational control"| AdminAPI[/admin/v1]

    classDef support fill:#f8fafc,stroke:#cbd5e1,color:#0f172a;
    classDef decision fill:#eff6ff,stroke:#93c5fd,color:#0f172a;
    classDef api fill:#ecfeff,stroke:#67e8f9,color:#0f172a;
    classDef compat fill:#f5f3ff,stroke:#c4b5fd,color:#0f172a;
    classDef trust fill:#f0fdf4,stroke:#86efac,color:#0f172a;

    class ReaderNeed support;
    class SurfaceChoice decision;
    class NativeAPI api;
    class CompatAPI compat;
    class AdminAPI trust;
```

### Example: choosing a surface

Use this quick rule of thumb:

1. If you are building a NostrMash-native client, start with `/api/v1`.
2. If you are replacing or mirroring a Primal-oriented integration, start with `/primal/v1` or `/primal/ws`.
3. If you need system inspection, rebuild control, or operator visibility, use `/admin/v1`.
4. If you are still unsure, choose the surface whose response model you want to preserve rather than the one that merely looks familiar.

## Native API

The native API lives under `/api/v1` and is the primary contract for this repository.

It serves:

- canonical raw event reads
- relay provenance
- projected profile reads
- batch event/profile lookups
- author event/reply views
- thread and ancestor/reply views
- relay health summaries
- event provenance reads such as `seen-on`
- projected interaction counts
- kind-scoped user event reads such as `bookmarks`, `highlights`, `long-form`, and `zaps`
- `mentions` (p-tag reference events)
- `followers` (derived follower edges from latest kind:3 contact lists)
- mute-list reads (`mute-list` for who a user mutes, `muted-by` for the inverse)
- author activity reads (`zaps` and `reactions` sent by an author)
- author analytics rollups (summary, topics, grouped notes, media mix, activity windows, posting patterns, top notes, performance summary, recycle candidates)
- note-level summaries and related-note discovery
- public profile summaries
- trust score reads for a single pubkey or the current top-ranked set
- account status and hydration triggers (`/api/v1/accounts/{pubkey}/...`)

### Directed follow evidence

`POST /api/v1/relationships/batch` reads up to 50 pairs, subject to the deployment's public batch cap. Each input has distinct lowercase hexadecimal `follower_pubkey` and `followed_pubkey`. The first identifies the author of the signed kind-3 contact list. The response deduplicates pairs in request order and reports `present`, `absent` or `unknown` in one PostgreSQL statement snapshot with `coverage: locally_indexed`.

For either a positive or negative answer, the newest undeleted accepted kind-3 event must agree with the replaceable coordinate and contact-list projection. Its signed tags, projected list and directed edge must agree on membership. A known valid empty list yields `absent`. An older publication remains usable when it is the locally supported winner.

An `unknown` result includes a reason such as `missing_contact_list`, `accepted_winner_ahead`, `projection_pending`, `winner_conflict`, `deleted_winner`, `raw_contact_list_missing`, `projection_inconsistent` or `verification_over_budget`. Equal timestamps favor the lowest event ID. The bounded history lookup can withhold an answer when it cannot resolve a large tie or find an undeleted event within its read budget. A 503 or incomplete response leaves all unreturned pairs unresolved. The response includes the accepted candidate's event ID, publication and first-indexed time when available. `as_of` is the server read time. These dates describe local evidence and cannot establish relay freshness or the network-wide state of the relationship. Existing Primal boolean checks and native cursor reads keep their original response shapes.

The native followers and same-account mutual-follows routes support `snapshot=true` without a cursor and label their response with `coverage: locally_indexed` and `consistency: snapshot`.

- Followers return up to 1,000 indexed candidates with `evidence: projected_edges`. `complete: true` means the current edge projection fit within the cap. A signed list pending derivation can change that roster. Treat it as projected candidate discovery and verify actionable directed relationships separately.
- Same-account mutuals start with the owner's verified accepted list and check the reciprocal lists in the same read-only snapshot. An owner with up to 1,000 outgoing candidates can return `evidence: verified_relationships` and `complete: true` only when all candidates were resolved. An incomplete result can include the subset verified as mutual.
- `incomplete_reason: roster_limit` identifies a roster or candidate set beyond the endpoint budget. Retries with unchanged data will hit the same limit. `relationship_evidence_pending` identifies missing or inconsistent evidence in a mutual snapshot. A 503 signals a failed read, including the 1.5-second snapshot deadline.

Ordinary requests use their existing `limit` and keyset cursor. Subsequent requests can observe different evidence. Local snapshots do not establish completeness across Nostr relays.

### Ranked followers

`GET /api/v1/users/{pubkey}/ranked-followers` returns the exact first top-K page from the local follower projection and a single fresh score generation. The limit is 1–100. Scores descend and pubkeys break ties. Unranked local followers carry `ranked: false` and score zero. The response includes the publication time and run ID. A total is optional and appears only when the edge probe establishes it.

The native route uses the discovery request budget and is disabled by default. It returns 503 when the score publication is stale, unavailable, or bounded probes fail to prove the requested top K. The route has no continuation. Ordinary chronological follower pages retain their existing cursor and behavior.

### Exact verified NIP-05 search

With `SEARCH_VERIFIED_NIP05_ENABLED` enabled, a full address on a relevance-sorted profile search can resolve directly to its unique locally verified current identity. The result has no continuation. The lookup checks the verified address against current profile metadata and detects an accepted metadata winner awaiting projection. If no current verification exists it falls back to ordinary lexical search. Conflicting proof, an oversized claim set or an unavailable proof read produces a degraded response. Prefixes and other approximate queries retain their existing ranking.

The option defaults to disabled. Exact hexadecimal and npub lookups retain their existing behavior.

### Popular relays

`GET /api/v1/relays/popular?scope=public` ranks canonical public relay URLs by distinct accounts declaring them for inbox or outbox. The other scopes are `public_inbox`, `public_outbox`, and `dm_inbox`. An unmarked kind 10002 entry counts toward both public roles and once in their union. A current kind 10002 replaces kind 3, including when its list is empty. A current kind 10050 supplies DM inbox membership.

Each scoped response echoes the requested scope. The three-account minimum applies to that scope before computing `total` and slicing the page. Unregistered endpoints can qualify. Registry policy and endpoint eligibility still apply, and probe health is separate. A missing scoped snapshot returns `503 not_available`. An available snapshot can return an empty list. Omitting `scope` keeps the Registry discovery ranking.

Discovery-oriented native reads have an explicit namespace under `/api/v1/discovery/...`.

- keep discovery surfaces grouped under `/api/v1/discovery/...` (for example notes/profiles/hashtags trending and network/content stats)
- keep discovery ranking endpoints projection-backed (for example note and hashtag trending windows) instead of on-demand joins over raw event graphs
- keep search under `/api/v1/search` so full-text querying remains a dedicated surface
- add new discovery routes through the central declared route list and OpenAPI contract so drift checks protect them

Representative implemented native routes include:

- `GET /api/v1/events/{id}`
- `POST /api/v1/events/batch`
- `GET /api/v1/events/{id}/seen-on`
- `GET /api/v1/events/{id}/counts`
- `GET /api/v1/events/{id}/replies`
- `GET /api/v1/profiles/{pubkey}`
- `GET /api/v1/profiles/{pubkey}/topics`
- `POST /api/v1/profiles/batch`
- `GET /api/v1/authors/{pubkey}/events`
- `GET /api/v1/authors/{pubkey}/replies`
- `GET /api/v1/authors/{pubkey}/zaps`
- `GET /api/v1/authors/{pubkey}/reactions`
- `GET /api/v1/authors/{pubkey}/analytics/summary` (plus `topics`, `grouped-notes`, `media-mix`, `activity-windows`, `posting-patterns`, `top-notes`, `performance-summary`, `recycle-candidates`)
- `GET /api/v1/threads/{eventId}`
- `GET /api/v1/threads/{root_event_id}/summary`
- `GET /api/v1/threads/{root_event_id}/activity`
- `GET /api/v1/notes/{event_id}/summary`
- `GET /api/v1/notes/{event_id}/related`
- `GET /api/v1/relays/catalog` and `GET /api/v1/relays/info`
- `GET /api/v1/relays/roles`, `GET /api/v1/relays/rankings`, and `GET /api/v1/relays/capabilities` (role-aware catalog, precomputed rankings, and stored capability evidence; no live dial)
- `GET /api/v1/profiles/{pubkey}/relay-config`, `GET /api/v1/profiles/{pubkey}/relay-diagnostics`, and `GET /api/v1/profiles/{pubkey}/relay-recommendations`
- `POST /api/v1/relays/optimize` and `POST /api/v1/relays/verify` (unsigned proposals and read-only propagation checks; the server does not sign or publish)
- `GET /api/v1/users/{pubkey}/summary`
- `GET /api/v1/users/{pubkey}/mute-list`
- `GET /api/v1/users/{pubkey}/muted-by`
- `GET /api/v1/search` accepts text or an exact 64-character hexadecimal identifier. An exact search checks both the event ID and the profile public key. If either matches locally, the response includes all local matches. On a local miss, the configured relay fallback can supply an event and, with `include=suggest`, a profile. Suggested profiles reuse the exact match.
- `GET /api/v1/search/notes`
- `GET /api/v1/search/profiles` returns the exact profile first for a full hexadecimal public key or an `npub`. Follow `next_cursor` to request ranked related profiles from indexed profile metadata. A continuation can be empty. A missing exact profile falls through to ranked search.
- `GET /api/v1/search/suggest`
- `GET /api/v1/discovery/home`
- `GET /api/v1/discovery/notes/trending`
- `GET /api/v1/discovery/notes/bookmarked` (kind 1 and kind 30023, current public saves, no time window)
- `GET /api/v1/discovery/notes/zapped` (sats received in the window; default `7d`)
- `GET /api/v1/discovery/long-form/trending`
- `GET /api/v1/discovery/media/trending` (`format` is `pictures`, `videos`, or `shorts`)
- `GET /api/v1/discovery/conversations/hot`
- `GET /api/v1/discovery/profiles/trending` (plus `rising`, `followed`, `supported`, and `{pubkey}/related`)
- `GET /api/v1/discovery/hashtags/trending` (plus `{hashtag}`, `{hashtag}/notes`, `{hashtag}/related`)
- `GET /api/v1/discovery/stats/network`
- `GET /api/v1/discovery/stats/content`
- `GET /api/v1/discovery/stats/relays`
- `GET /api/v1/discovery/stats/clients`, `/identity`, `/zaps`, and `/accounts`
- `GET /api/v1/relays/propagation` and `GET /api/v1/relays/overlap`

Direct event and profile lookups, their note and user summaries, and the
first page of a native thread with focus hydration enabled accept
`lookup_status=explicit`. A busy, failed, or incomplete relay lookup for the
primary entity returns `503` with error code `lookup_unavailable` and
`Cache-Control: no-store`. Clients can allow a later user-initiated retry.
Keep automatic retries bounded and avoid immediately requesting the same
entity through a second route after this response. The default response to
a temporary failure is a compatibility `404` with `Cache-Control: no-store`.
A regular `404` reflects the local index, configured fallback coverage, and
visibility policy. A thread checks local state again after the relay lookup.
A local result takes precedence. Ancestor gaps, later pages and Primal
requests keep their existing responses.

`/discovery/stats/accounts` keeps two populations apart. `new_authors` is pubkeys the index first saw, by day. `active_authors_1d`, `active_authors_7d`, and `active_authors_30d` count pubkeys who posted in that window, including pubkeys with no kind-0 profile. `profiles` is the kind-0 population and matches `/discovery/stats/identity` `profiles`. `profiles_posted_30d` is how many of those profiles posted in 30 days, and `dormant_30d` is the rest. `account_age` buckets the same profiles by their oldest stored event into under 1 day, 1–7 days, 7–30 days, 30–90 days, 90–365 days, and 1 year or more. A missing, future, or pre-2020 timestamp is counted in `account_age_unknown` instead of a bucket.
- `GET /api/v1/authors/{pubkey}/analytics/zaps`
- `GET /api/v1/profiles/{pubkey}/identity`
- `GET /api/v1/profiles/{pubkey}/external-identities`
- `GET /api/v1/events/{id}/labels`
- `GET /api/v1/discovery/stats/labels` and `GET /api/v1/discovery/stats/emoji`
- `GET /api/v1/groups`, `GET /api/v1/discovery/polls`, `GET /api/v1/discovery/goals`, `GET /api/v1/discovery/curation-sets`, `GET /api/v1/discovery/stats/kinds`, and `GET /api/v1/discovery/stats/media-hosts`
- `GET /api/v1/discovery/stats/conversations`, `/zaps/heatmap`, `/deletions`, `/moderation`, `/spam`, `/relay-lists`, and `/relay-software`
- `GET /api/v1/discovery/zaps/leaderboard`, `GET /api/v1/hashtags/emerging`, `GET /api/v1/discovery/domains/emerging`, `GET /api/v1/hashtags/{tag}/history`, `GET /api/v1/profiles/{pubkey}/moderation`, and `GET /api/v1/relays/{relayHost}/health/history`
- `GET /api/v1/discovery/archive` and `GET /api/v1/discovery/archive/{date}` (one stored 24-hour overview per UTC day; a missing or future day is 404)
- `GET /api/v1/relays/coverage-changes` (relays that entered or left the indexed set)
- `GET /api/v1/discovery/domains/trending`
- `GET /api/v1/discovery/domains/{domain}`
- `GET /api/v1/discovery/domains/{domain}/notes`
- `GET /api/v1/trust/scores` and `GET /api/v1/trust/scores/{pubkey}`
- `GET /api/v1/accounts/{pubkey}/status` and `POST /api/v1/accounts/{pubkey}/hydrate`

Most bookmarked notes (`/discovery/notes/bookmarked`) count distinct people who currently include the note on a public kind-10003 list or kind-30003 bookmark set. The author does not count. The response `window` is `all`. Most zapped notes (`/discovery/notes/zapped`) rank root notes and articles published inside `24h`, `7d` (the default), or `30d` by sats other people zapped onto them during that same window. A note older than the window stays off that list. The worker rewrites that table every few minutes. Most followed profiles (`/discovery/profiles/followed`) order accounts that have a profile by follows from the published trust graph (`trusted_follower_count`), including dormant accounts and accounts under 1000 raw followers, and ignore `lang`. `window` is `all`. `follower_count` is everyone on a latest contact list. `score` and the `reasons[0]` evidence value are the trust-graph count; the reason code stays `audience_size` and the unit stays `followers`. A trusted count of zero does not rank. Most supported profiles (`/discovery/profiles/supported`) order by sats received in the window after each sender is capped at 100000 sats (`sender_cap_sats`). The default window is `30d`. `sats_received` is the uncapped total and `supporter_count` is the number of senders. That list ignores `lang` and is refreshed with the zapped notes.

Those discovery rankings take an optional `lang` query parameter. Omit it to rank every language. A value is a lowercase 2–8 letter code, `und`, or `und-uncertain`. Responses echo `language` and include a global `top_languages` chart (`24h`, `7d`, and `30d`) for the selector, except most-followed and most-supported profiles, which stay global. Each window lists the 15 highest real language codes, plus `und` and `und-uncertain` when those buckets have notes. Notes, long-form, media, conversations, trending and rising profiles, hashtags, domains, and the home bundle all honor the filter. Bookmarked and zapped notes honor it too. Media trending also requires `format`. Pictures (kind 20), videos (kinds 21 and 34235), and shorts (kinds 22 and 34236) are ranked and cached separately, using the same note discovery score. A missing or unknown format is 400.

### Personalized view

The same ranking routes, including `GET /api/v1/discovery/home`, take an optional `viewer` query parameter. The value is a hex pubkey or an `npub`. There is no login: contact lists are already public. An invalid value is 400. When `DISCOVERY_PERSONALIZED_ENABLED` is false, a valid viewer is ignored and the response matches the global ranking.

The cohort is the accounts that viewer follows, one hop. A list longer than `DISCOVERY_PERSONALIZED_MAX_FOLLOWS` (default 2000) keeps the most trusted follows, ordered by `trust_pubkeys_latest.rank`, and sets `follows_truncated`. Each surface scores that cohort from the engagement those accounts already produced (reactions, reposts, replies, zaps, bookmarks, follows, support, hashtags, and link domains), then mixes it with the global score. Both sides are divided by their own maximum in the candidate set, then combined as `cohort_weight * cohort + (1 - cohort_weight) * global`. The default weight is 0.85 (`DISCOVERY_PERSONALIZED_COHORT_WEIGHT`). The candidate pool is the top `DISCOVERY_PERSONALIZED_CANDIDATES` rows from each side (default 300). Sort is the blended score, then how much of the cohort touched the row, then a stable id. `offset` on a viewer request is capped at 500.

The response adds `personalization`:

- `viewer` is the canonical hex pubkey
- `source` is `personalized` when the viewer follows anyone in the cap, or `global_fallback` when the follow list is empty
- `follow_count` and `follows_truncated` describe the cohort that was used
- `cohort_weight` is the mix above

A failed follow-list lookup does not use `global_fallback`. The homepage degrades a `viewer_cohort` section and serves the global lists without claiming they were personalized. The homepage network summary stays global either way. Hashtags on the homepage stay the global snapshot; the hashtag ranking route itself is personalized.

Ranking `score` on notes, trending profiles, rising profiles, most followed, most supported, bookmarks, and zaps is the blended score, so the order matches the number. Raw counts stay on their own fields (`bookmark_count`, `trusted_follower_count`, `capped_sats`, and the rest). Hashtags, domains, and hot conversations keep their displayed counts and velocity, and put the blend on `ranking.score`. A personalized row also gains a reason such as `followed_engagers`, `followed_zappers`, `followed_savers`, `followed_replies`, `followed_by`, `followed_supporters`, or `followed_authors`. Most followed keeps profiles the viewer already follows and sets `viewer_follows` on them. The viewer is left off the followed and rising lists.

Viewer responses use a separate in-process cache from the shared global pages, so one viewer's entries cannot evict the public lists. `Cache-Control` is `private`. The homepage warmer does not prebuild viewer variants. Requests that send `viewer` use the `HTTP_PERSONALIZED_RATE_LIMIT_RPM` bucket (default 30) instead of the shared discovery bucket.

Compatibility aliases also exist for `GET /api/v1/discovery/network/stats` and `GET /api/v1/discovery/content/stats`.

The authoritative route inventory is the declared route list in `internal/app/api/routes.go`; contract-owned routes are additionally covered by [openapi.yaml](openapi.yaml) and guarded by the one-way drift test (`make contract-drift`).

This is the surface to extend when NostrMash gains new first-class read capabilities.

### Profile explorer summary

`GET /api/v1/users/{pubkey}/summary` is now shaped for a public profile explorer flow rather than dashboard-style sections.

Response organization (top-to-bottom page composition) is:

- `hero` (single profile identity surface: avatar, display identity, compact counters, metadata strip, action links)
- `recent_notes` (authored notes list)
- `related_discovery` (`related_profiles` plus `rising_profiles`)
- `identity_details` (lower-level metadata, truncation- and copy-friendly)

Legacy compatibility fields remain available (`pubkey`, `metadata_event_id`, `metadata_created_at`, `profile`, `stats`) so existing consumers can migrate incrementally.

### Topic affinity primitives

Topic affinity is exposed as deterministic rollups over explicit content signals (primarily hashtags) and intentionally avoids opaque semantic labeling.

- `GET /api/v1/authors/{pubkey}/analytics/topics`
- `GET /api/v1/profiles/{pubkey}/topics`

Both endpoints support:

- `window`: `7d`, `30d`, or `90d` (default `30d`)
- `limit`: bounded item count (default `20`, max `100`)

Example response shape:

```json
{
  "pubkey": "npub1...",
  "window": "30d",
  "items": [
    { "hashtag": "nostr", "usage_count": 12, "active_days": 8 },
    { "hashtag": "bitcoin", "usage_count": 4, "active_days": 3 }
  ]
}
```

`POST /api/v1/relationships/witnesses/revalidate` accepts up to 8,000 unique directed witnesses and returns `checked`, `as_of` and the zero-based `mismatches` requiring a fresh signed-evidence read. It uses one local PostgreSQL statement snapshot, a 1.5-second database deadline, a 3 MiB body limit, and one in-flight request plus 12 requests per minute per API process. The route requires a dedicated `API_RELATIONSHIP_WITNESS_TOKEN`. An unset token leaves the route disabled.

`POST /api/v1/relationships/mutual-candidates` uses the same scoped token. It reads a page of at most 50 reciprocal candidates from the owner's locally authoritative signed contact list. The request starts with `owner_pubkey`. Continue with the returned `owner_event_id` and `next_after` as `owner_event_id` and `after`. A changed, missing or inconsistent winner returns an `incomplete_reason`, and a roster with more than 2,000 distinct valid outgoing candidates returns `candidate_limit`. `exhausted` confirms traversal of that owner version, with each candidate still individually `present`, `absent` or `unknown`. A request has a 1.5-second database deadline, 1 KiB body limit, and one in-flight request plus 30 requests per minute per API process.

For a complete mutual decision, send `mutual_owner: {pubkey, event_id}` and one definitive reciprocal witness from each candidate to the owner, including known absences. Witness revalidation verifies the whole candidate set, the current owner list and outgoing edge provenance, and all reciprocal witnesses in one repeatable-read snapshot. The zero-witness case is accepted only for an authoritative empty outgoing list. A response with `incomplete_reason` or any `mismatches` cannot authorize a complete decision. The returned `as_of` is the timestamp of the owner check that establishes the local read snapshot. An external sender still owns its transaction, candidate revision and decision expiry.


A trusted application must capture each witness from a definitive signed-evidence read and keep it bound to its own workflow and candidate set. The revalidation request carries that verdict and its immutable source event ID. The API checks the newest accepted list, projection, edge and provenance again. It does not authenticate a verdict or authorize an application action. Keep the token and witness state server-side. The returned timestamp describes the NostrMash snapshot. An application commit in another database can occur later and should record the decision timestamp and guard against changes to the candidate revision.

## Versioned profile audience

On an active lifecycle generation, user summaries supply incoming `graph_coverage` at the same database snapshot as the stored counters. The projected subset has a continuity break with the historical legacy series. Keep a gap in that series. The optional profile audience route provides independent bounded observations, including assessed zero. A change in the local count can reflect newly indexed sources. Only comparable signed list transitions support growth or loss analyses.

`GET /api/v1/profiles/{pubkey}/audience` is available with `API_VERSIONED_AUDIENCE_ENABLED=true`. The response has version `local-audience-v1` and separate `observed` and `qualified` objects. Each includes a status. Only a ready value has a count, and a known zero is returned as `0`. Observed followers count valid, non-self incoming edges in the local projection at the reported read time. Coverage varies and recent writes may still await projection. The direct reader checks at most 4,097 edges per target, including the sentinel. Larger audiences can use a sparse certified counter. The reported `computed_at` is the latest absolute baseline for that counter. Edge deltas are applied transactionally through the reported `observed_at` snapshot. An enrolled hub awaiting certification reports `pending`. Other over-budget targets report `unavailable`. Unassessed targets report `unknown`. An optional `follows` count reflects valid non-self targets in the verified locally authoritative outgoing list. Missing, pending or over-budget outgoing evidence leaves it absent. Qualified values require the separate `API_VERSIONED_QUALIFIED_AUDIENCE_ENABLED` switch. Only an unexpired, sealed and complete publication with matching lifecycle, active seeds and moderation can supply a value. A dirty target stays pending. The genuine electorate includes non-spam sources reachable within three steps from active seeds. Synthetic admission and engagement weights confer no vote. Observed reads continue independently if qualification fails. Existing audience fields keep their current definitions. The endpoint does not read relays.

## Open Ranking provider

Use `https://api.nostrmash.com` as the provider URL in an Open Ranking client. The public API serves the mandatory endpoints from [Open Ranking draft revision `337721ce`](https://github.com/Open-Ranking/protocol/tree/337721ce802dc2d4129610dcf2470cbf8cabba6f). All reads are anonymous.

| Method and path | Request or result |
| --- | --- |
| `GET /.well-known/open-ranking.json` | Advertises enabled routes and their algorithms, including `nostrmash-trust-v1` for stats and batch ranking |
| `POST /stats/pubkey` | Takes `pubkey` and returns `pubkey`, `rank`, and a positive `ttl`. It also returns `followers` when versioned observed audience is enabled and available. The optional `qualified_followers` extension requires the independent qualification switch and bounds the TTL by the remaining publication lifetime. Keys outside the trust projection return `404`. |
| `POST /rank/pubkeys` | Takes `pubkeys` and an optional positive `limit`. Supports up to 1,000 inputs. Results are ordered by descending score, then by ascending pubkey. Repeated inputs count separately toward the limit. |
| `POST /search/pubkeys` | Optional indexed profile search. Takes `query` (1–512 characters) and `limit` (1–100, default 20). Uses the same profile order as native search. It returns ordinal relevance within the result. Scores from different queries or the trust algorithm have different meanings. |
| `POST /followers` | Optional exact ranked page of local incoming relationships. Takes `pubkey` and `limit` (1–100, default 20). Sorts by published trust score, then pubkey. Unknown targets return `404`. |

The optional global recommendations route uses `nostrmash-global-profile-reputation-v1`. Enable it with `API_GLOBAL_RECOMMENDATIONS_ENABLED=true`. `POST /recommend/pubkeys` and `GET /api/v1/discovery/profiles/recommended` share a pool of at most 1,000 current positive published scores. Indexed profiles outside local abuse classification are eligible. Both return at most 100 results and use publication freshness limits. The provider route additionally requires `API_OPEN_RANKING_ENABLED=true`. This algorithm ranks by global reputation and has no topic or viewer inputs. Qualified audience and personalized variants require their own measured input services.

Use JSON with keys in 64-character lowercase hex format. Omit `algorithm` to use the default, or pass `nostrmash-trust-v1`. The provider ignores `pov` for its global algorithms. Search additionally accepts `nostrmash-profile-relevance-v1` on its own route. Unknown keys in batch results and known keys without a score receive `0`.

The score comes from NostrMash's PageRank-style trust computation over the indexed follow graph. Operators may anchor it to active seed accounts with `TRUST_ENABLE_SEED_TELEPORT` or include weighted interactions with `TRUST_ENABLE_INTERACTION_GRAPH`. Scores reflect the relays and events present in the deployment's index and are relative to its published graph. See the [trust subsystem](architecture/trust-subsystem.md#4-trust-runner) and [coverage methodology](https://nostrmash.com/methodology#what-the-index-covers).

```sh
origin=https://api.nostrmash.com
curl -fsS "$origin/.well-known/open-ranking.json"
curl -fsS "$origin/rank/pubkeys" -H 'Content-Type: application/json' --data \
  '{"pubkeys":["e5272de914bd301755c439b88e6959a43c9d2664831f093c51e9c799a16a102f"],"limit":1}'
```

Successful score responses include a positive `ttl` application-cache hint. It is at most 60 seconds and is rounded down to the remaining publication freshness. With less than one whole second of freshness the provider returns `503`. HTTP responses retain `Cache-Control: no-store`. A new generation can publish before the hint expires.

The search extension requires `API_OPEN_RANKING_SEARCH_ENABLED=true` as well as an enabled provider. Search reads the local projection and optional search index. A missing exact identity does not cause a network lookup. The route shares native search rate limits and uses a two-second request budget to leave time within the client deadline. Search has no trust-snapshot TTL because its index refresh is independent.

Enable exact ranking with `API_OPEN_RANKING_FOLLOWERS_ENABLED=true`. These pages exclude self-edges and score unranked followers zero. `total` is present when the read verified the complete local degree. A large audience may return an exact top page without `total`, or `503` if the capped candidate search cannot prove the requested order. A smaller requested page can fit where a larger page reached the cap. The route shares the native search request bucket and returns a freshness-bounded score TTL.

An initial build in progress returns `202` with `Retry-After`. Subsequent refreshes serve the last successful publication while it is within the configured maximum age. Retry the identical request after the delay given on `202`, `429`, or `503`. See [the Open Ranking runbook](operations.md#open-ranking-provider) for self-hosting and monitoring.

## Compatibility API

The compatibility surface currently lives under `/primal/v1` and `/primal/ws`.

Today it includes a substantial HTTP subset plus a WebSocket gateway:

- `GET /primal/v1/events/{id}`
- `POST /primal/v1/events/batch`
- `GET /primal/v1/profiles/{pubkey}`
- `POST /primal/v1/user_infos`
- `GET /primal/v1/threads/{eventId}`
- `GET /primal/v1/authors/{pubkey}/events`
- `GET /primal/v1/authors/{pubkey}/replies`
- `GET /primal/v1/events/{id}/actions`
- `GET /primal/v1/contact-lists/{pubkey}`
- `GET /primal/v1/relay-lists/{pubkey}`
- `POST /primal/v1/dms/messages`
- `POST /primal/v1/dms/contacts`
- `POST /primal/v1/dms/count`
- `POST /primal/v1/dms/count2`
- `POST /primal/v1/dms/reset-count`
- `POST /primal/v1/dms/reset-counts`
- `GET /primal/ws` (WebSocket `REQ`/`CLOSE` compatibility gateway)

How to think about compatibility:

- use it when you need Primal-oriented shapes and request names, not when you are designing new NostrMash-native capabilities
- expect boundary-specific response shaping, especially on WebSocket request kinds
- expect the supported surface to preserve the legacy-shaped compatibility behavior documented in this repository
- treat [primal_compatibility_matrix.md](primal_compatibility_matrix.md) as the current feature inventory
- treat [compatibility_rollout.md](compatibility_rollout.md) as the operational guide for running the already-supported surface

Current compatibility highlights:

- `thread_view` supports opaque cursor pagination (`cursor` input, `next_cursor` output)
- DM compatibility now exists on both transports: WebSocket cache calls plus strict-parity HTTP wrappers under `/primal/v1/dms/*`
- search behavior is intentionally unified between top-level WS `search` filters and `cache:search`
- compatibility cache groups also cover social graph, moderation, zaps, parameterized replaceables, and curated parity reads
- curated reads/topics/authors and LN lookup use Primal-like kind envelopes
- `creator_paid_tiers` prefers event-native output and falls back to curated normalized output when source events are absent

Use compatibility when preserving an external client contract matters more than exposing the cleanest native shape.

This implements the currently supported legacy-shaped compatibility surface documented in this repository. Compatibility logic remains boundary-only so protocol-specific models do not leak into core storage and derivation code.

HTTP compatibility contract coverage remains fixture-driven for compatibility routes including:

- `GET /primal/v1/events/{id}`
- `POST /primal/v1/events/batch`
- `GET /primal/v1/profiles/{pubkey}`
- `POST /primal/v1/dms/messages`
- `POST /primal/v1/dms/contacts`
- `POST /primal/v1/dms/count`
- `POST /primal/v1/dms/count2`

Contract fixtures and golden responses live under [`../internal/api_primal/testdata/primal_contracts`](../internal/api_primal/testdata/primal_contracts).
Run with strict comparison by default and update intentionally only with:

```bash
go test ./internal/api_primal -update
```

Current inventory and operational notes live in:

- [primal_compatibility_matrix.md](primal_compatibility_matrix.md)
- [compatibility_rollout.md](compatibility_rollout.md)

## Admin API

The admin surface lives under `/admin/v1` and is for operators, not public clients.

It exposes inspection and control for:

| Area | Routes |
| --- | --- |
| Relay state | `GET /admin/v1/relays`, `GET /admin/v1/relays/suggestions` |
| Relay registry | `GET /admin/v1/relay-registry`, `GET /admin/v1/relay-registry/desired`, `POST /admin/v1/relay-registry/policy`, `GET /admin/v1/relay-registry/diagnostics`, `GET /admin/v1/relay-registry/admission-dry-run` |
| Job backlog and failures | `GET /admin/v1/jobs` |
| Invalid events | `GET /admin/v1/invalid-events` |
| Projection/discovery/search status | `GET /admin/v1/status/projections`, `GET /admin/v1/status/discovery`, `GET /admin/v1/status/search` |
| Search sync | `POST /admin/v1/search/meilisearch/sync` |
| Rebuilds | `GET /admin/v1/rebuilds`, `POST /admin/v1/rebuilds` |
| Storage footprint | `GET /admin/v1/storage`, `GET /admin/v1/storage/indexes` |
| Account control | `POST /admin/v1/accounts/{pubkey}/state`, `POST /admin/v1/accounts/{pubkey}/hydrate` |
| Runtime/system status | `GET /admin/v1/system` |
| Derivation versions | `GET /admin/v1/derivation-versions` |
| Trust runs and scores | `GET /admin/v1/trust/runs`, `GET /admin/v1/trust/runs/{runID}`, `POST /admin/v1/trust/runs`, `GET /admin/v1/trust/scores` |

Admin endpoints require `ADMIN_BEARER_TOKEN`. If the token is unset, the admin surface is unavailable by design.

## Consistency model

- Raw event reads can be strong. Canonical event payloads and relay provenance come straight from durable storage.
- Projection reads may be eventually consistent. Counts, thread views, profiles, and similar higher-level reads depend on asynchronous worker jobs.

That split is intentional. Clients should treat canonical reads and projection reads differently.

## OpenAPI

Detailed request and response contracts live in [openapi.yaml](openapi.yaml).

This document is the map. The OpenAPI file is the schema.

The OpenAPI policy stays one-way: declared contract-owned routes must appear in the specification, and the runtime may still expose internal routes that are not part of the public contract. A missing response schema is incomplete documentation, not a claim that the route is absent.

Consumers should pin an exact source revision. Do not generate types from a mutable sibling checkout or from `main` at build time.

```bash
# From a NostrMash checkout of the intended commit:
python3 scripts/release/publish-contract.py --source-sha "$(git rev-parse HEAD)"

# Then generate types from the published file for that SHA:
# dist/contracts/<40-char-sha>/openapi.yaml
```

The published directory contains `openapi.yaml`, `manifest.json`, and sanitized response fixtures under `fixtures/`. GitHub Actions also uploads `nostrmash-openapi-<sha>` for the same revision, together with `publication.json` and the archive SHA-256.

NostrMash-web and SmartFlowSocial should download that SHA-pinned artifact. They should not generate types from a mutable sibling checkout or from the latest state of `main`.

```bash
# After the contract-artifact workflow has published the intended main revision:
SHA=<40-character-source-sha>
gh run download --repo nostrmash/nostrmash --name "nostrmash-openapi-${SHA}" --dir "./contracts/${SHA}"

# NostrMash-web
npx openapi-typescript "./contracts/${SHA}/${SHA}/openapi.yaml" -o lib/types/generated/api.d.ts

# SmartFlowSocial can parse the same openapi.yaml and fixtures without a NostrMash checkout.
```

## Pagination, cursors, and errors

Pagination in the current native API is simple and explicit:

- list endpoints use bounded `limit` query parameters
- reply/thread pagination uses opaque cursors
- cursor payloads are encoded ordering state, not stable business identifiers

Practical expectations:

- treat cursors as opaque values
- do not construct them manually
- expect deterministic ordering on paginated event lists
- expect `413` for oversized JSON POST bodies on batch/admin endpoints
- expect `429` when HTTP per-client rate limits are exceeded

Error responses use a consistent envelope:

```json
{
  "error": {
    "code": "not_found",
    "message": "event not found",
    "request_id": "..."
  }
}
```

Use `request_id` for tracing across logs. Use `code` for program logic. Use `message` for operator-facing context.

For deeper detail, use [openapi.yaml](openapi.yaml) for the native contract, [primal_compatibility_matrix.md](primal_compatibility_matrix.md) for the compatibility inventory, and [operations.md](operations.md) for operator-facing API/runtime expectations.
