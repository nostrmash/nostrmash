# Replay malformed-recipient bundles

On disposable PostgreSQL 18.7, signed notes with 1,494- and 1,559-byte malformed p-tags reproduced index entries of 3,088 and 3,216 bytes, both above the 2,704-byte limit of `idx_primal_notifications_pubkey_created`. After the patch, each complete bundle and its replay succeed, retain the original signed tags and emit one unread notice per distinct eligible recipient. Single-recipient notifications select the first valid p-tag. A valid lower- or uppercase hex key resolves to the same canonical pubkey. Wrong lengths, whitespace and non-hex characters do not produce recipient keys.

```sh
TEST_DATABASE_URL=... go test ./internal/derivation -run 'Primal|MixedNotification|FollowNotifications' -v -count=1
```

## Identify and qualify

1. Obtain the three exact event IDs and job receipts from the coordinator's restricted incident evidence. The report contains sizes and aggregate counts. For each receipt use an indexed `jobs.id` and `events.id` point read in a read-only transaction with a 2.5 s statement and 150 ms lock timeout. Preserve the job ID, idempotency key, payload, status, attempt count, finished timestamp and error signature in the incident ledger before touching the job. Verify the source is kind 1 with the reported malformed p-tag and a valid signature. Inspect counts of valid recipients and existing effects privately. If the job or source aged out, record it as unavailable.
2. On the qualified build and policy, verify the canonical intake and serving visibility for each source and target. Include the current account and spam policy, signed deletion evidence and expiry. Check that the source is still retained, eligible and outside compact-reply mode. Withhold replay on uncertain evidence. Approval covers the specific receipt and any previously missing user-visible notifications.
3. Rehearse one row on an isolated database under the same policy. Verify all already completed bundle effects remain deduplicated and only currently eligible new notification rows and unread deltas appear. Record aggregate result and stop conditions before selecting a production receipt.

## Requeue one approved receipt at a time

Begin an authorized transaction with `SET LOCAL statement_timeout = '2500ms'` and `SET LOCAL lock_timeout = '150ms'`. Bind to the exact approved generation and digest through the serving writer helper. Keep the existing worker pool and retry cap. Apply this parameterized update after eligibility and receipt verification.

```sql
WITH src AS MATERIALIZED (
    SELECT e.id FROM events e
    WHERE e.id = $2 AND e.kind = 1 AND NOT e.compact_reply
      AND NOT relay_intel_deleted(e.pubkey, 1, '', e.id, e.created_at)
      AND NOT EXISTS (SELECT FROM account_states a WHERE a.pubkey = e.pubkey AND a.state = 'blocked')
      AND NOT EXISTS (SELECT FROM spam_accounts a WHERE a.pubkey = e.pubkey)
    FOR KEY SHARE OF e NOWAIT
)
UPDATE jobs j
SET status = 'pending', attempts = 0, run_after = now(), updated_at = now(),
    locked_at = NULL, locked_by = NULL, last_error = NULL, finished_at = NULL
FROM src
WHERE j.id = $1 AND j.idempotency_key = 'derive_event_bundle:' || src.id
  AND j.job_type = 'derive_event_bundle' AND j.payload->>'event_id' = src.id
  AND j.status = 'dead' AND j.locked_by IS NULL
  AND j.finished_at = $3::timestamptz AND j.attempts = j.max_attempts
  AND j.last_error LIKE '%idx_primal_notifications_pubkey_created%SQLSTATE 54000%'
RETURNING j.id;
```

Use the reviewed job ID, event ID and original finished timestamp as the three arguments. Commit exactly one affected row. Zero rows indicates an already changed or ineligible receipt. Re-audit before proceeding. The original terminal timestamp makes a duplicate request harmless, even if a fresh attempt later ends in a new dead letter. The normal worker poll services the queue. A successful replay must reach durable `succeeded`, with expected per-recipient dedupe and unread state. Check canonical and policy visibility again after completion. Allow the bundle's own retries. A new dead result requires investigation and fresh approval.

Track `NostrMashDeriveEventBundleDeadLettered` and SQLSTATE 54000 attempts independently of the global dead-letter rate. Qualify through seven stable days with zero repeat oversized rows or permanent bundle failures. Stop the replay immediately on new terminal failures, incorrect delivery, policy changes or pressure guard activation. A compatible code rollback does not undo a notification already emitted.
