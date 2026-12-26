# NIP-05 search consistency

On upstream `544d2957`, disposable PostgreSQL 18.7 with the deployed writer barrier enabled rejected an unbound dirty insert with SQLSTATE 55000. The same call had already committed `verified` and left zero dirty rows. Retrying the claim did not recover that invalidation. Rejected inserts do not contribute to pending age or depth.

The worker now binds the same startup generation it uses for its other projection writes. HTTP verification finishes before the transaction begins. The result still requires an exact identifier and claim timestamp. A rejected write leaves the prior state and the existing short claim lease intact. After expiry the current worker can claim it again. A result from the prior generation is fenced. A changed identifier and its dirty mark share one transaction, including during the profile-fields projector when search is configured. The generic bundle marker already uses serving authority. The API fallback marker now uses it too, with canonical derivation remaining the durable work item. The search loaders associate the verification bit with the identifier currently on the profile.

Reproduce with `TEST_DATABASE_URL` pointing to a disposable database.

```sh
go test ./internal/nip05 ./internal/derivation ./internal/meili -run 'NIP05|VerificationAndSearchLifecycle|ProfileFields' -v -count=1
```

## Audit

1. Use a qualified read-only PostgreSQL session and read-only access to the current Meilisearch generation. Pin the dataset, build, active lifecycle generation and index identity. Gather a privacy-restricted cohort from the incident evidence, with at most 100 explicit pubkeys per sample. For an independent sample, page by the `profiles_latest` primary key with an explicit end key and a page limit before filtering by the incident interval. Record selection, sample size and coverage. Current timestamps cannot reconstruct every historical transition.
2. Run [audit-nip05-search.sql](../../scripts/ops/audit-nip05-search.sql) with the psql variable `profiles` set to the sampled JSON array. Use the profiles index document lookup by primary key, at most 100 document lookups per sample. Compare `metadata_event_id` and `nip05_verified`. Classify an unavailable index or authorization failure as an incomplete read. Report missing eligible documents, source changes, ineligible sources, existing pending marks and value mismatches separately.
3. Re-read unresolved comparisons after the normal drain interval and after any outstanding search tasks finish. Re-audit source changes. A persistent mismatch on the same eligible metadata is a repair candidate. Record aggregate evidence and keep the key-level manifest in the restricted incident ledger.

## Qualified repair

In the PostgreSQL 18.7 rehearsal, stale authority rolled back, one approved row was remarked while preserving its claim, and the same approval affected zero rows on immediate replay.

Run [requeue-nip05-search.sql](../../scripts/ops/requeue-nip05-search.sql) only after the coordinator approves the candidate manifest, release, storage envelope and writer. Supply `generation`, `digest` and `mismatches`. The latter is a JSON array of audit rows restricted to the confirmed candidates, with `pubkey`, `metadata_event_id`, `verification_updated_at` and `audited_at`. Each transaction holds the reviewed generation and rechecks the winner, verification version and index eligibility. Start with one profile. Use batches up to 100 only within the existing queue and storage budgets. On a timeout or changed authority, stop the batch and re-audit.

The pending key coalesces repeats. The first run refreshes a mark that predates the audit and preserves the active claim token so the normal claim trigger protects the new mark. Re-execution while queued preserves a newer mark. Re-execution after a drain can enqueue the same projection once more. Search upserts are idempotent and completion is verified by document readback. Stop after convergence. The repair writes no events or verification state and does not request domain verification.

Watch `nostrmash_db_operation_errors_total{operation="nip05_mark_search_dirty"}` and `nostrmash_worker_background_loop_errors_total{loop="nip05_verification"}` as well as pending depth, oldest age and search task completion. During seven days of stable qualified code, require zero lifecycle enqueue failures and convergence on sampled eligible documents. Stop the repair independently for authority or visibility changes, search task failures, sustained queue growth or storage guard pressure. Revert the code via the approved compatible release if the new path diverges. Pause the verification loop if rollback would resume the non-atomic writer.
