# Social graph storage benchmark

Run `psql -X -f benchmarks/social-graph/edge-storage.sql` once against a fresh disposable PostgreSQL 18 database named `social_graph_bench`. The script stages three edge tables, requests checkpoints and measures cumulative WAL between isolated mutation batches. Run it on a separate server or local container with no concurrent clients. Reserve several GiB for data, WAL and scratch. The script checks the database name before creating the benchmark schema.

The deterministic fixture contains 374,656 edges from 1,500 authors, with 32, 192, 384 and 4,096 outgoing edges. All authors share 16 hub targets. Text keys and event IDs have the production widths. Each variant rewrites the same 207 lists. The workload repairs provenance on retained edges, adds 19,541 relationships and includes 29 empty lists plus whole-list replacements. All three tables end with identical edge sets, source IDs, publication times and derivation versions. A parity check aborts on mismatch.

## Local PostgreSQL 18.7 measurements

| Mutation strategy | Transaction duration | WAL generated |
| --- | ---: | ---: |
| Full delete and row-at-a-time insert | 7.81 s | 500.9 MB |
| Full delete and set-based insert | 5.03 s | 500.9 MB |
| Delta delete, insert and retained provenance update | 10.48 s | 752.9 MB |

The row loop ran inside PostgreSQL, excluding application round trips. Set-based replacement won on elapsed time and leaves the disk/WAL expansion gate unchanged. Rewriting the indexed event and age keys on retained edges made this delta implementation expensive. This run does not measure source normalization, production lock waits, retained WAL or a production duty cycle. Clone and checkpoint time are excluded. Compare repeated churn, cold I/O, vacuum, recovery and simultaneous ingest on the deployment-shaped staging host before assigning a capacity budget.

Fresh edge storage was 95.9 MB heap and 307.3 MB in indexes. One row averaged 248 B. The initial ordered lookup index occupied 130.7 MB for 374,656 edges. The query benchmark asks for the first 50 chronological followers on a hub after the mutation run.

| Index option | Plan and sample read |
| --- | --- |
| Current four-column ordered index | Index-only scan. Six shared buffer reads and zero heap fetches. |
| Remove ordered index | Bitmap heap scan over roughly 1,499 heap blocks, followed by a top-N sort. |
| Two-column target and publication-time prefix | Newly built size 36.6 MB against the original 130.7 MB before churn. The sample incremental sort read 51 index entries to return 50 rows and touched 59 shared buffers, of which five were reads. Different cache states and build times preclude a latency comparison. |

The large ordered index serves the exact timestamp/source-ID/pubkey ordering and keyset cursor in `GetFollowersByPubkeyPage`. Test nonempty cursors, cohorts with many identical timestamps, warm/cold latency, concurrent list churn and fallback plans at production-like hub sizes before replacing it. The primary key enforces one edge per pair and supports direct incoming membership. The outgoing prefix serves compact author lookup, while the two-key covering index serves index-only graph/cohort reads. The source-event index protects foreign-key cascades. Gain-event indexes serve distinct pair deduplication, discovery time windows, bounded insert-age retention, spam refresh and covering cohort reads. Test those paths and capture counter deltas over a known reset window before removing indexes.

The synthetic table excludes canonical-event payloads and gain/loss histories. Budget signed JSON, legacy retention, contact-list JSON, gain/loss churn, vacuum, free space and rebuild scratch separately using the [capacity model](../../docs/design/social-graph-integrity.md#phase-2--storage-efficiency-write-amplification-and-graph-computation-capacity). The current tag writer suppresses kind-3 p-tag duplication in `event_tags`. Residual older rows require a separate bounded sample before any cleanup. No migration or index removal is part of the set-based writer change.

### Deep follower pagination

Run `psql -d social_graph_pagination_bench -f benchmarks/social-graph/edge-pagination.sql` against a disposable PostgreSQL 18 instance. The fixture has 160,000 synthetic edges across two targets. One deep cursor covers 60,000 newer, distinct publication timestamps. The other cursor is 20,000 rows into a 30,000-edge equal-timestamp group. The test evicts shared buffers before each plan. Results may benefit from the OS cache and are single-run observations.

| Index keys after target | Bytes | Distinct times, current → bounded read blocks | Timestamp collision, current → bounded read blocks |
| --- | ---: | ---: | ---: |
| Time, event, follower | 41,754,624 | 1,881 → 6 | 2,194 → 632 |
| Time, event | 30,384,128 | 4,901 → 9 | 6,302 → 2,225 |
| Time | 13,959,168 | 4,296 → 8 | 5,370 → 1,796 |

The additional timestamp predicate is implied by the existing lexicographic seek and permits an index range start. A second hosted run added the equally implied bound on the time and source event pair. The existing follower-pubkey tie-break still defines the page. The benchmark checks identical ordered results for every layout and bound.

| Index keys after target | Distinct times, timestamp-only → pair-bound blocks read | Timestamp collision, timestamp-only → pair-bound blocks read |
| --- | ---: | ---: |
| Time, event, follower | 6 → 6 | 632 → 7 |
| Time, event | 9 → 9 | 2,225 → 58 |
| Time | 8 → 8 | 1,796 → 1,796 |

The pair bound improves the existing index without a layout change. Keep that index while testing the narrower alternative under wider workloads, retained-edge churn and measured production occupancy. Neither the synthetic sizes nor the production scan counter establish removable bloat. See [the isolated PostgreSQL run](https://github.com/nostrmash/nostrmash/actions/runs/49133991867).

### npub.world optional provider fields

Apply `npub-world-optional-fields.patch` in a disposable checkout of
`vertex-lab/npub.world` at `e9ea7ba5fbb2da07b5f5274f619fa7130024e10e`. Use
pnpm 10.32.1 with the frozen lockfile. The patch is for local compatibility
verification and upstream review. NostrMash's provider contract is unchanged.

Point a disposable app at a signed test metadata relay and an isolated
provider. Advertise the optional `/followers` route and then return HTTP 503
from that route. Supply `{ "followers": 6000 }` without `follows` from the
mandatory stats route. The profile must remain available, display 6,000
followers and label the missing following count unavailable. Repeat with
`followers` and `follows` both set to zero. Both counts must display zero.
No audience counts should be synthesized from a failed optional request.
