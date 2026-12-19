# Deployment lifecycle policy

The API, ingestor, worker and trust worker load one versioned operator manifest, from the optional JSON environment variable `NOSTRMASH_LIFECYCLE_POLICY`. Leave it unset for existing deployments. An explicit manifest is a **preview**. The process evaluates its choices while the existing subscriptions, admission, projections, cleanup and guardrails continue to own writes. Balanced is the recommended fresh-install profile once its authority paths qualify for use.

```json
{
  "version": 1,
  "generation": 4,
  "preset": "balanced",
  "capacity": {
    "postgres_bytes": 100000000000,
    "search_bytes": 12000000000,
    "free_reserve_bytes": 25000000000
  },
  "retention": {
    "canonical_background": {"mode": "finite", "days": 180},
    "superseded_versions": {"mode": "inherit"}
  },
  "features": {
    "primal_compatibility": false,
    "live_activities": false
  },
  "acquisition": {
    "0": "current_state",
    "1311": "disabled"
  }
}
```

These example budgets are operator input, and the preview reports them without changing controls. `lifecycle-policy manifest.json` prints the normalized policy, its SHA-256 digest and ordered proposed subscription kinds. The release includes the CLI as a standalone artifact and at `/app/lifecycle-policy` in the container. A source checkout can run `go run ./cmd/lifecycle-policy manifest.json`. `-previous old.json` compares manifests and reports age, feature and background acquisition changes. Keep the same manifest across roles. A changed policy requires a newer generation. Duplicate, unknown, null and noncanonical input fails validation. Roles continue to use their existing admission and pressure configuration.

Set `NOSTRMASH_LIFECYCLE_EXPECTED_DIGEST` to the same resolved SHA-256 across all preview roles and the audit command to qualify a common configuration. A missing or mismatched manifest then fails startup before opening writers. This pin compares configuration. It does not elect or transfer a durable writer generation during a rolling restart.

The development and Coolify Compose files forward these two values to the four application roles. Set the manifest and optional digest together for a deliberate preview rollout. The migration and Meilisearch services have no lifecycle policy owner role.

## Three independent choices

| Dimension | Config and behavior |
|---|---|
| Acquisition | Per-kind `full`, `current_state`, `census`, `on_demand` or `disabled`. The catalog is the current 58 canonical and 76 census kinds. Current-only experiments cover 0, 3 and 10002. Census uses existing census kinds and ownership. On-demand resolution covers the audited profile and exact-ID lanes, where feature dependencies permit it. The on-demand target can return a signed validated response without creating a durable receipt under the future policy. |
| Materialisation | Features declare their signed and current-state prerequisites. Selecting a feature alone does not change subscription filters. Three audited surfaces, communities, live chat, polls and goals, count projected work for enabled or disabled preview intent. Canonical and historical work remain independent. |
| Retention | Compact proposes 30 days of ordinary canonical detail and Balanced proposes 90. Archive proposes unlimited eligible canonical detail. All three keep independent search (14 days), discovery (30), interaction detail (30), secondary provenance (30), historical analytics (120) and creator evidence (120) targets. Existing shorter clocks and owner-specific retention continue governing until each new policy is qualified. |

The four retention modes have distinct meanings. `finite` requires `days` from 1 to 36525. `unlimited` applies only to eligible canonical history and optionally superseded signed versions. `inherit` delegates to the existing owner. `inapplicable` applies to authoritative current state and protected evidence, which have separate ownership and expiration rules. Override a horizon without changing acquisition or enabling backfill. Creator evidence retains at least the existing 120-day correction contract. Resource limits apply independently of any retention horizon.

The available bundles are identity, graph and trust, conversations, engagement, creator analytics, search and discovery, relay intelligence, long-form and media, communities, live activities, polls and goals, messaging, network statistics and Primal compatibility. Identity and retained-content enforcement are mandatory. Canonical acquisition of 5, 1984, 1985 and 10000 remains required. Graph and trust need signed current kind 3. Creator analytics needs graph, threads, engagement and signed article editions. Only the catalog's listed dependencies pass validation. Optional enrichment and old independently owned effects need reader review before more runtime paths switch.

## Runtime coverage

`GET /api/v1/capabilities` describes the running deployment. It reports the existing policy and does not expose a preview as active. Its open vocabulary reserves unsupported, unavailable, outside retained coverage, partial, unknown and empty for versioned readers with measured coverage. Today it reports supported baseline surfaces and unknown history. The Primal v1 socket field records the existing socket setting separately. Use the existing query APIs for request-scoped results and failures.

The ingestor preview counter records verified canonical candidates, current-state candidates, census, on-demand and separately governed paths. This includes configured/dynamic input and the validated profile and exact-ID payload handoffs. Cached observations retain their existing counters. Existing alternate publication, account hydration, thread resolution, backfill, repair and projection behavior is unchanged by the preview. Statistics are local observations. Unlimited accepted history does not prove complete network history.

## Read-only kind-1 lifecycle audit

With an explicit manifest and a read-only database connection, run `lifecycle-audit -at <RFC3339 time> -pages 1 -size 64`. The release includes the CLI as a standalone artifact and at `/app/lifecycle-audit` in the container. A source checkout can use `go run ./cmd/lifecycle-audit` with the same arguments. The audit reads up to four pages, with at most 128 rows per page. It uses the existing kind and first-seen index, a two-clock cutoff and bounded point reads. Use a dedicated SELECT-only login. A database administrator can set `ALTER ROLE <audit_login> IN DATABASE <database> SET temp_file_limit = 0` and reconnect the login. Its queries have a zero-byte spill budget without permission to raise the limit. An existing operator connection with the appropriate permission can still set the same limit inside the audit transaction. The audit stops before reading if neither setup supplies the zero-byte limit.

The report includes byte counts for signed JSON and overlapping counts and bytes by protection reason. The reason totals can count the same signed JSON more than once. Known conversation links hold their immediate parents and roots. Applying this check to each page preserves known ancestry without a recursive graph walk. Projects with unresolved or externally owned relationships can hold additional dependencies. Missing evidence, including unprojected references and external creator and payment custody, keeps coverage partial. The audit also holds nonempty or unavailable signed tags and any live authoritative reference. A row clear of local markers is only an observation. There is no expiry consumer, and this result establishes neither filesystem savings nor recovery eligibility.

An optional local file passed with `-pins` supplies known protected references for a comparison. It contains `policy_digest`, `owner` (`smartflowsocial` or `operator`) and `event_ids` (1–256 lowercase hex IDs). Pins are additive and the owner is a caller attribution. The audit never reports the IDs, assumes the file is a complete inventory or transfers source ownership.

Repeated observations keep their original first-seen clock while the canonical row exists. A newly admitted historical event must pass both clocks before it reaches the old cohort. Re-entry after actual expiry will require an authority contract for the original clock and replay, deletion and correction fences.

Extending retention grants no historical recovery. Shortening retention requires a bounded dry run, complete protected dependencies, priced recovery and separate authority. Feature shutdown has distinct stages for acquisition, materialisation, serving and retirement. Re-enabling a feature starts a new coverage period with explicit gaps. A production writer switch requires a durable generation frontier and admission/replay parity across roles. Those paths remain staged.

## Disposable enforcement rehearsal

The PostgreSQL rehearsal tests use production schemas, signature validation, canonical insertion, census handling, and optional projectors inside a disposable `test_lifecycle_trial_` schema. The installer persists the generation, policy digest, reviewed custody and scan progress under the same schema check used by the writer. Serving roles and migrations have no entry point that creates or opens it. Run `go test ./internal/store -run TestLifecycleRehearsal` with the disposable `TEST_DATABASE_URL` used by normal integration tests.

- The rehearsal applies all five modes. It orders current-only arrivals by the highest accepted signed timestamp and the lower ID at equal timestamps, including pending derivation. It retains previously accepted signed versions. Exact kind-1 lookup can return a signed result without creating provenance or reopening canonical history. Blocked requests use existing visibility controls. Missing known parents and roots are reported as partial ancestry.
- Optional surface work uses the same generation through the normal worker bundle and scoped repair dispatchers. The store and worker bind to the same disposable pool. Mandatory enforcement and other projection owners keep their existing responsibilities. Re-enabling a projection can rebuild from a retained source. Previously unobserved coverage stays unknown.
- A finite rehearsal page examines at most 32 kind-1 rows using the same evidence checks as the audit. It requires both clocks, complete fixture custody, empty tags, and absence of protected effects, including explicit pins, indexed ancestor references, pending jobs and creator or historical receipts. Any re-entry after closure is subject to signed ID, visibility, moderation, and deletion checks. An exact fallback checks pending signed deletion evidence before returning a payload. If a bounded exact-reference probe saturates, coverage stays unresolved. Archive never expires canonical rows, and changing to Archive after a finite run preserves the prior closure boundary.
- The generation and normalized policy digest fence competing rehearsal writers. Installation compares the preceding authority and preserves its replay frontier. Expiry requires current creator, enforcement, financial and user-reference inventories that each cover the cutoff. The distinct protected IDs share one bound. A finite expiry call owns the fence exclusively and commits deletion, replay closure, the scan cursor and cumulative counts together. Reopening the generation resumes the committed cursor for the same cutoff. A policy transition discards unfinished scan progress and preserves closed history. Installers must account for evidence writers outside that lock before any live expiry can be proposed. Production external custody, late unresolved references, physical reuse, and all runtime handoffs remain separate qualification work.

The rehearsal uses the normal ingestor validation and guarded lookup socket. Profile receipts must match the requested signer, ID and signed timestamp. A previously retained version can record a new verified relay sighting without replacing the current winner. An unseen obsolete version cannot receive a persistence acknowledgement. The normal live checkpoint tracker and overlap resolver use a key derived from the primary and census kinds and their acquisition modes. A retention-only change can reuse a matching checkpoint, while an acquisition change starts at the configured bounded lookback. The generation lock rejects stale checkpoint writes even when the filter key stayed the same.

## Durable proposal authority

The authority migration initializes a legacy active generation (zero). The API, ingestor, worker and trust worker check that same stored active generation after the normal schema readiness check. The release supports legacy as its active mode. Missing or unsupported active authority stops startup. A bad proposed document fails operator inspection. Legacy serving remains independent of proposal contents.

The existing offline resolver is unchanged. Use `lifecycle-policy -inspect-store` to read the current database authority through `DATABASE_URL`. Use `lifecycle-policy -propose-store ./policy.json` for the first proposal. For subsequent proposals provide the inspected `-expected-generation` and `-expected-digest` of the preceding proposal. The proposal is normalized, immutable by application roles and compared transactionally. A retry of the same generation and digest returns its existing receipt. Inspection distinguishes actual active policy from proposed policy. Preparation grants neither activation nor historical backfill.

Proposal rights belong to the migration table owner or an authorized inherited owner role. Serving roles only need SELECT. Database enforcement refuses changes from a serving role even when generic table grants are reapplied. The proposal records database identity, timestamp, digest, predecessor and bounded effective policy. The 128-entry audit limit applies only to explicit operator proposals. Resolve custody of the audit before replacing that limit. Keep generation and digest together when reviewing a proposed cut.

The existing replacement and replay proofs continue to run in disposable schemas. The production database constraint still permits only legacy. Enabling another active generation requires audited acquisition, writers, and evidence custody across application versions together with a separately approved reversible rollout.

### Signed evidence for a proposed cut

Register one verified Ed25519 public key and an explicit pin limit per owner in `lifecycle_evidence_owners`. The owners are `creator`, `enforcement`, `financial`, and `user_references`. Verify each binding with its producer before an operational import. The authority table owner is the only role that can write bindings and evidence tables. No binding is installed by the migration.

`lifecycle-policy -import-evidence ./inventory.json` accepts one producer-signed inventory for the exact pending generation and digest. Its `attestation` contains the owner, generation, policy digest, increasing revision, exclusive UTC cutoff and expiry in Unix seconds, pin count, and lowercase SHA-256 digest of the ordered 32-byte IDs. `event_ids` contains sorted distinct lowercase hex IDs. `signature` is base64 Ed25519 over `LifecycleEvidenceAttestation.SigningPayload()`, including the fixed custody purpose. An empty inventory must also be signed. A signed inventory expires within 24 hours of import. Large, incomplete, duplicate, stale and wrongly signed submissions fail before any candidate is exposed. An exact accepted retry returns its existing receipt.

The import stores binary event keys with an indexed receipt reference and copies all keys in one bounded transaction. Current limits are 120,000 keys and 512 receipts across the pool, plus each owner's registered quota. These are engineering limits for the staged comparison. Measure live inventory size, renewal frequency, WAL, and any separate compaction before qualification. A full pool stops additional imports. Retiring prior evidence has a separate recovery decision.

`lifecycle-audit -registered-custody` requires all four current inventories for the exact proposed policy. A stale cutoff, absent receipt or superseded producer key fails the read. The query checks candidate IDs by index without loading the inventory as a Go array. Signed custody adds protection to the existing eligibility checks. Historical coverage remains partial because a signed inventory certifies only the supplying owner's stated scope. Promotion and destructive expiry remain separate.

### Renewal and producer key recovery

Migration 181 separates active pins from bounded signed receipt history. Each owner has one current inventory and up to 16 receipts for audit. The 120,000-pin limit applies across the active inventories. A renewal stages at most the owner's limit, writes only the difference to the persistent pin set, and commits the new receipt, pins and revision together. Renewing identical content leaves the permanent pin rows unchanged. An expired or previous-generation receipt cannot grant coverage. A producer revision increases across proposals and key changes. Operators should monitor physical pages and WAL independently of the logical cap.

Use `lifecycle-policy -rotate-evidence-key rotation.json` as the custody operator after verifying that the producer controls the new public key. The document carries `owner`, `previous_public_key` and `next_public_key` as JSON strings with base64-encoded public keys. A compare-and-swap prevents a concurrent stale rotation. The next signed receipt uses the incremented `key_epoch` and a higher `revision`. A key restored during recovery receives another epoch. Prior signatures and pins cannot attest fresh coverage after a rotation. Readers fail closed until the producer submits a current complete inventory. The audit remains read-only. Source producer completeness and reference creation fencing are separate requirements for destructive expiry.

A producer can reserve a known signed NostrMash event before committing an external creator, enforcement, financial or user-owned reference. The reservation's restrictive foreign key serializes it against canonical retirement. Releasing a reference requires the producer's exact prior receipt after it has removed its downstream dependency. Reservations share both the 120,000-row effective protection pool and each owner's current quota with signed inventories. They remain protected if the producer is unavailable. A missing canonical proof or concurrent retirement yields no receipt. Production can only rely on this boundary after the real producers adopt the reserve-before-reference protocol and existing references are reconciled.

In the staged schema, `lifecycle-audit -family superseded_versions -at <RFC3339 time>` inspects up to four pages from the indexed replaceable purge queue. Explicit finite policies compare both signed and observation clocks and check the recorded coordinate winner. Equal timestamps require the signed lower-ID winner. Known graph, creator and enforcement families remain held, along with queued work and recorded protection references. The result always has partial coverage. Unlimited and inherited policies perform no prospective finite scan. The existing worker retains its own authority and operating settings.

For the deployed schema-175 canonical audit, a database administrator can apply `scripts/ops/provision-lifecycle-audit-role.sql` in the target database with `-v audit_role=<dedicated_login>`. The script expects a separately managed LOGIN with `NOINHERIT` and its own authentication. It does not create credentials or change the serving login. It grants only the columns used by the bounded query, sets the database-scoped zero-spill default and rejects existing writer or parameter privileges. `raw_json` is required for signed-tag and byte checks, so treat this as an internal operator credential. Reconnect and verify `SHOW temp_file_limit` gives `0`, `SET temp_file_limit=-1` is denied, and a one-page read-only audit succeeds. Custody and additional families on newer schemas have separate authorization requirements. No extra SELECT grants from the staging tests apply to the deployed audit.
