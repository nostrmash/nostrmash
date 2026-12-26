# Verify author and profile projection differences

Field counts and sampled author counts are different units. The following fixture evidence is from PostgreSQL 18.7 on the verified upstream. The production contribution of each mechanism needs an approved readback.

| Fixture | Upstream | Patched |
| --- | --- | --- |
| Same snapshot, UTC cutoff, compact reply and gift-wrap in source history | 7-day counts 3 incremental and 5 recomputed | 3 and 3 |
| Same snapshot and cutoff, session in America/Los_Angeles | 24-hour counts 2 incremental and 1 recomputed | 2 and 2 |
| Same source rows with cutoff advanced one hour | The window legitimately drops a day and the full comparison still has a visibility mismatch | Both 7-day calculations move from 3 to 2 |
| One eligible hourly bucket removed, same cutoff and source history | Clock and visibility differences obscure the size of the gap | The removed day is reported in all three windows |
| Identical source and cutoff with three compact replies | The full reference counts seven authored posts against four deltas and includes hidden source timestamps | Both count four and use eligible timestamps |
| Normal superseded kind-0 purge removes the oldest retained event | Stored `time_joined` still cites the older timestamp | The existing bounded reconciliation repairs the field from the current retained minimum |

```sh
TEST_DATABASE_URL=... go test ./internal/derivation -run 'PinnedAuthoredDay|ReconciliationTimeJoined|ReconcileIncrementalAuthorStatsSample' -v -count=1
```

The reconciliation pass pins one UTC hour boundary. It reads each author's projection and source in the same read-only repeatable-read transaction. The authored window scan uses UTC dates. Authored counters and timestamps in the recompute use the same compact-reply and gift-wrap exclusions as the incremental writer. It retains the existing source and attribution rules for engagement, zaps and followers. Moving the cutoff is a separate observation. The fixture fixes the visibility difference at the same cutoff and demonstrates an actual missing delta with the cutoff and visibility held constant.

The existing capped self-heal can now refresh an isolated `time_joined` from the exact per-author source minimum without recomputing the rest of the profile fields. A fresh row lock and source read protect against applying stale sampled values. The test reproduces this divergence through the real replaceable purge and verifies repair can run twice. It leaves the retention path to its separate owner. The reproduction does not establish how many of the observed production rows came from this purge.

## Bounded qualification and repair

1. Use the existing sampler caps and a reviewed cohort. For an operator check use at most 25 explicit pubkeys per sample, read-only snapshot transactions, and the 2.5 s statement and 150 ms lock budgets. Record the UTC hour, lifecycle and visibility scope, projection flags, observed eligibility and completion of relevant derivations. Use indexed author lookups. Defer sources still in the active bundle queue and repeat persistent differences at the same cutoff once inputs settle. For unsampled or timed-out authors report coverage as incomplete.
2. Compare `profile_public_stats.time_joined` to `SELECT min(created_at) FROM events WHERE pubkey = $1 AND NOT compact_reply AND kind <> 1059` under the same snapshot. A departed oldest source is a retained-source mismatch, even with no clock change. Compare discovery with the two code paths at a pinned hour and verify excluded source rows independently. A missing canonical source cannot establish a missed delta. A missing hourly bucket with eligible, fully derived canonical facts is an actual divergence.
3. Use the existing eight-repair cap after approval. An isolated `time_joined` can use the existing indexed minimum refresh after taking the profile row lock. Re-run the audit after commit. For missing hourly deltas, identify the exact event and its apply or reversal ledger before proposing a row-level repair. Replaying a bundle whose ledger already acknowledged the delta will not recreate an absent counter. Keep those cases read-only until the coordinator approves a separately rehearsed repair. Do not clear whole ledgers or rebuild global projections.

Track `nostrmash:worker:author_projection_mismatches:increase2h` by projection and field alongside sampled author, failed/skipped and heal counts. Compare snapshots from qualified builds only. For seven days require explained window changes, stable sample coverage, convergence of approved fixes, and no new persistent same-input divergence. Stop repairs independently on coverage loss, lifecycle changes or sustained lock waits. Revert calculation changes if identical-cut parity fails.
