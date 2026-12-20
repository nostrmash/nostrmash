# Exact application rollback

Keep the current known-good application and edge image pair in a private archive outside Docker storage before advancing the release. A tag and an image listing are inventory evidence. The archive is the recovery copy. This procedure complements independent PostgreSQL and Meilisearch recovery.

1. Establish the running source SHA, full app and edge image IDs, migration audit ID and worker-role agreement from the running deployment. Export the same release with `docker compose config --format json`, including its private runtime configuration and persistent volume and network mapping. Retain the canonical export's Compose escaping. Keep it on the recovery host and restrict access to the release operator.
2. Charge the archive limit, a fresh Docker image-store copy, concurrent build and recovery overhead to the approved operating budget. Check pressure, physical reserve and existing database and search recovery commitments before capture or retrieval.
3. Use `scripts/ops/release-rollback.py capture` with the approved private archive directory, exact identities, resolved Compose JSON and byte-denominated reservation. Set `--archive-limit` for the individual archive, `--pool-limit` for retained versions, and `--funding` for the capture plus a clean image-store copy. An exhausted pool holds the release without removing earlier artifacts. Check the printed `release.json` inventory. Keep the directory out of application build contexts and Docker-managed storage. Record its custody and funded lifetime in the operational handoff. A same-host archive covers deploy cleanup. A separately available approved copy covers host loss.
4. Use `verify` against the requested source and live migration audit ID. It verifies the archive hash, app and edge identities, referenced layer membership and private Compose hash. A mismatch requires recovery investigation before using the archive. `--restore-compose` writes a private, build-free Compose definition with exact image IDs and pull disabled. The script does not change running services.
5. In isolated recovery, load `images.tar.gz`, confirm both exact image identities and validate the role commands, network, persistent configuration, readiness and actual migration head. During an incident use the existing release recovery procedure and restore only the explicitly approved project. A different live schema requires explicit compatibility qualification. Do not recover secrets through GitHub artifacts or paste the resolved Compose definition into an incident transcript.

The hosted cold-restore workflow uses real application and edge builds and disposable PostgreSQL. It verifies archive retrieval after both tagged images and their IDs are gone from its image store. It checks API and edge readiness against the packaged schema. Production capture and actual artifact custody require independent evidence.

## Private configuration and safe diagnostic output

Use `scripts/ops/production-readback.py --project "$COMPOSE_PROJECT_NAME"` for serving identity and operational settings. It validates and returns a fixed set of fields. Full Docker environment, Compose output and health logs belong inside the private operator boundary. In particular, avoid rendering selected identity and an environment listing in the same Docker format string.

`scripts/ops/qualify-production.py --fixture DIR` judges a captured evidence directory and prints `correctness: pass|fail` separately from `operational: ok|warning`. The expected revision must be an exact 40-character source SHA in `expected_sha`, or an explicitly authorized `expected_revisions.json` map when production intentionally serves independently deployed role revisions. The checker never infers the expected revision from the observation. Required serving roles must report one running container, one exact source SHA, and healthy status. Health and readiness observations need RFC 3339 timestamps and must be no older than 15 minutes. Empty, stale, malformed, or missing operational records remain unavailable and produce an operational warning. Storage pressure, delayed worker progress, and independent upstream failures are operational warnings unless the deploy itself is wrong. A missing observation is unavailable, not healthy.

`scripts/ops/collect-production-evidence.py` is the read-only collection path. It requires `--expected-sha`, runs `production-readback.py --project`, and reads `/health` and `/ready` from the supplied API URL. Storage, worker-progress, and monitoring-coverage files may be supplied from existing operator observations. If those files are omitted, the collector writes unavailable records. The helper does not change Coolify, restart containers, or keep production credentials. If Docker project access or the API URL is unavailable, qualification stays offline and the missing observation is reported as a blocker. Public `/health` and `/ready` can be read from outside the host, but serving identities require `production-readback.py` on the operator host that owns the Compose project.

Alertmanager belongs to its separate observability deployment. App archive capture and generated recovery definitions exclude its `ALERTMANAGER_*` settings. The manifest contains the saved application's configuration hash and accepts only known receipt fields. Historical archives keep their original, verified contents under private custody. Generating a recovery definition from them excludes those alert transport settings. Rotation and current receiver verification remain separate from application rollback.

## Deployments with unchanged runtime code

`scripts/release/runtime-changes.py` compares the verified deployed SHA with a proposed SHA. The initial allowlist covers `docs/testing.md` and Go test files directly under `internal/query`; the build excludes the former and the serving binaries do not compile the latter. The classifier retains Compose, runtime code, edge configuration, images, migration inputs and every unreviewed path. It requests a deploy across divergent history.

The release host can derive the deployed SHA from its running Compose project instead of forwarding a revision from the new push.

```sh
python3 scripts/release/runtime-changes.py --compose-project "$COMPOSE_PROJECT_NAME" "$PROPOSED_SOURCE_SHA"
```

This preflight requires one healthy container for each serving role and edge, one common exact application commit, and the same container set at the end of the read. An incomplete or changing deployment exits with an error so the prospective controller can retry and alert. Use a repository checkout that knows both source revisions. The existing explicit deployed-SHA form remains available for an approved recovery when the application is unavailable.

Use the classifier in a deployment trigger only with a trusted source for the live SHA, serialized release handling and failure alerting. The operator path accepts an explicit `--force infrastructure`, `--force migration` or `--force rollback` for a known source commit, including a redeploy of the already deployed commit. Git diff across the deployed range catches outstanding runtime changes when the newest commit contains only test edits. A Coolify path filter on the newest push alone cannot establish that property. Retain the current automatic deploy until a replacement trigger passes those tests and has a manual recovery path.

## Archive custody and release funding

Inventory the private pool before scheduling another release. Provide the current and previous compatible source from verified deployment history. List every separate recovery hold with `--protect`. Repeat the flag for additional sources.

```sh
python3 scripts/ops/release-rollback.py inventory "$ARCHIVE_ROOT" \
  --deployed "$DEPLOYED_SOURCE" --previous "$PREVIOUS_COMPATIBLE_SOURCE" \
  --schema "$SCHEMA_AUDIT_ID" --protect "$PROTECTED_SOURCE" \
  --pool-limit 6000000000 --next-archive-limit 900000000
```

The inventory checks archive length, exact image identities and the configuration checksum. It retains the required releases and both sides of observed schema or runtime configuration changes. It distinguishes per-release container identities from the operational configuration used for rollback, and accounts for interrupted captures and temporary config exports. Exact archival configuration remains private. The comparison digest never replaces the exact configuration hash in recovery.

An empty `keep` list marks a review candidate. Check known incidents, first-known-good boundaries and ownership outside the archive directory before seeking authority to retire a candidate. Use full `verify` on the retained current and previous artifacts and other affected recovery dependencies. Only retire specifically approved exact sources. Investigate abandoned staging before clearing it. Automatic deletion is absent from both capture and inventory. Capture reserves metadata as well as payload and rechecks allocated bytes before publishing the archive.

## Serialized deployment qualification

The dispatcher accepts `--dispatch-state`, `--prepare-hook` and `--deploy-hook` together with `--compose-project`. The release operator owns the private state directory and both executable hooks. The prepare and deploy hooks receive the prior source, proposed source and deployment reason in that order. The prepare hook checks exact CI evidence, a fresh allowing lease, funded recovery and verified app and edge archives. The deploy hook queues the exact revision and waits for the deployment result. The dispatcher checks all serving roles and the edge before preparation, before dispatch and after completion. Connect nonzero dispatcher exits to the operator's release alerting.

A lock serializes dispatch through confirmation. A durable receipt records a dispatch before it calls a deployment hook. If the hook times out or the process restarts, a retry confirms a changed, healthy exact target or stops for operator reconciliation. An interrupted same-source operation requires configuration or migration evidence before the operator reconciles its receipt. A matching source cannot establish that the override ran. Confirm the deployment queue has cleared and record the serving and recovery sources before resolving an ambiguous receipt. Use skip, ordinary runtime, migration, infrastructure, hook timeout and duplicate delivery cases against a separate deployment target before replacing the native Coolify trigger. The native trigger and the dispatcher must share one deployment owner before either is allowed to enqueue production releases.

### Bounded retirement and exact Coolify staging

The `retire` command takes the same inventory arguments and one `--approved` per exact source. It also requires the active `--lease`, a `--reserve` in bytes and an absolute `--verify-live` hook receiving the deployed source, previous compatible source and schema. Confirm those values against the running roles and the candidate current recovery image before returning success. A pending retirement blocks capture. Recovery after interruption uses the same approval list and current identities, re-verifies retained hashes and only completes the recorded stage. The pool keeps one completed retirement receipt. Review required schema and configuration boundary holds explicitly before every operation.

Use `scripts/release/coolify-deploy.py` as the deployment hook for a separately configured Coolify staging target. It requires the origin, application ID, repository, branch and private token file through the `NOSTRMASH_COOLIFY_STAGING_*` environment. Give the staging credential only the permissions required to read, pin and deploy that target. The hook checks the exact source configuration and external deployment ownership before pinning. It validates the pin before queuing and verifies the returned deployment belongs to the expected application and exact commit. The controller's `--alert-hook` takes project, proposed source and a bounded failure class. Keep the current production trigger until the isolated staging application verifies pinning, restart recovery and alert delivery through the actual service. Coolify's application update, deployment and status APIs are version-specific contracts.
