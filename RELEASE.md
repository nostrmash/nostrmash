# Release Guide

Use this page when you are preparing, validating, or rolling back a release. It is intentionally lightweight: predictable release flow, clear validation expectations, and explicit rollback posture.

Migration safety expectations are documented in [docs/migrations.md](docs/migrations.md), and external behavior compatibility/deprecation expectations are documented in [docs/compatibility.md](docs/compatibility.md).
Operational rollout and alert-response references are in [docs/operations.md](docs/operations.md) and [docs/observability.md](docs/observability.md).

## High-level flow

1. Use PRs for `develop` and `main`. Where an existing isolated staging target
   is available, qualify on it before promotion. The current Coolify project
   has one production Compose application. Use the existing isolated and
   funded rehearsal procedures before changing the production controller.
2. Select an exact `main` SHA that passed the `ci` and `build` workflows.
3. Tag that commit with the appropriate stable version or numbered RC.
   The artifact workflow prepares a draft with the release binaries, signed
   security metadata and immutable container digest. Review the draft, then
   publish it explicitly. A versioned release is separate from merging a PR.
4. Publishing an eligible immutable release triggers the existing production
   dispatcher on its next five-minute reconciliation. Coolify push and
   preview deployments for the production application are disabled. The
   dispatcher verifies the exact tagged revision, CI, operating lease and
   recovery sets before pinning and deploying that revision.
5. Confirm the Coolify deployment finished, all Compose roles report the
   release SHA, and the dispatcher receipt shows `handled=true`. Verify public
   `/health` and `/ready`, database schema, ingestion, search and monitoring.
   If the app is already healthy on the release but recovery capture is held,
   follow the [published-release recovery procedure](docs/release-rollback.md#published-release-input).

Treat the API, edge, ingestion and worker processes in the production
`docker-compose.epoch.yml` as one rollout unit. Coolify currently manages them
through one application. Keep other repositories and independent resources
out of that deployment. Before any database or storage change, verify the
migration rehearsal, operating headroom, compatibility of the previous image
set and the exact recovery receipts. Preserve existing activation and capacity
holds.

Run `release.yml` manually for artifact rehearsal. It prepares publishable
assets only on version tags.

## Validation expectations before release

Minimum checks:

- `make ci`
- `make contract-drift` (already included by `make ci`; keep explicit if running targeted release checks outside full CI wrapper)
- targeted perf validation:
  - `make benchmark-protected`
  - run manual perf snapshot/comparison workflow if hot paths changed
- operator sanity:
  - `/health`, `/ready`, `/metrics` pass in staging-like environment
  - admin inspection routes needed for operations are healthy

If release touches compatibility-heavy surfaces, also run representative load scenarios from `loadtest/README.md`.

Maintainer confirmation item:

- define when release-candidate perf checks should be strictly blocking (for example, always for `release_candidate` or only for high-risk slices) and keep that decision aligned with `.github/workflows/perf.yml` inputs.

If release includes schema migrations or compatibility-surface changes, include an explicit risk note in release PR/release notes covering:

- rollout order and staging expectations
- rollback posture (binary-only vs requires DB/operator actions)
- deprecation window (if behavior is being phased out)

## Rollback expectations

Release notes should include:

- previous stable version tag
- any migration/config assumptions
- whether rollback is binary-only or requires operator action

Operational rollback references:

- health and triage flow: `docs/operations.md`
- rebuild/version recovery surfaces: `GET /admin/v1/rebuilds`, `GET /admin/v1/derivation-versions`

If rollback occurs, capture root cause and follow-up actions in the next patch release notes.

## Release security metadata

Release workflows generate the security metadata needed for practical artifact verification:

- Linux `amd64` tarball artifacts for `api`, `ingestor`, `worker`, and `trust_worker`
- `sha256sums.txt` covering those tarballs
- an SPDX JSON SBOM: `nostrmash.spdx.json`
- Sigstore keyless signatures and certificates for the checksum manifest and SBOM
- GitHub artifact attestations as build-provenance foundations

Verification path:

1. Verify checksums with `sha256sum --check sha256sums.txt`.
2. Verify the checksum manifest signature with `cosign verify-blob`.
3. Verify the SBOM signature with `cosign verify-blob`.
4. Optionally verify GitHub artifact attestations with `gh attestation verify`.

This is intentionally lightweight: enough integrity, inventory, and provenance signal for operators without turning the release guide into a compliance manual.
