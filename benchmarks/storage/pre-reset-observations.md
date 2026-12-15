# Pre-reset storage fixture inputs · 15 December 2026

Sanitized aggregates for reproducing the current dataset’s behavior. GB and MB are decimal. PostgreSQL page samples are directional and affected by physical clustering. No event, author, relay URL or Redis key is present in this record.

## Capacity and access

At 18:37 UTC PostgreSQL occupied 404.32 GB, with 6.53 GB retained WAL. Root showed 137.92 GB available. Matched monitor samples showed 137.88 GB current, 130.28 GB one day earlier, 163.70 GB one week earlier, 121.68 GB trailing day low and 117.55 GB trailing week low. At 19:03 UTC root had 135.67 GB available, PostgreSQL occupied 404.38 GB and retained WAL was 8.59 GB. The operation reserve is 100 GB. The weekly low yields an 8.27 GB deficit when applying the matched seven-day growth hold before commitments. Keep the earlier 32.20 GB/week as a stress case.

Inventory anchors from the preceding pass include 75.21 GB events, 55.95 GB edges (46.80 GB indexes), 33.57 GB relay observations (28.92 GB indexes), 23.78 GB claims, 21.92 GB follower gains and 16.83 GB SQL search documents. Those numbers represent whole relations. Additional path attribution uses planner statistics and sample fan-out.

## Admission, retention and storage amplification

The previous 24h counters gave about 181k valid, 360k cached duplicates, 13k ordinary duplicates, 2.06M gated, 282k census and 139k bridged outcomes. They describe processing outcomes. Capture event-kind result counters and a narrower logical no-op estimate in the new epoch. The blend fixture uses 65/33/2 cached/valid/ordinary among those three labels and does not infer a production kind-specific deduplication rate.

The first sample used `events TABLESAMPLE SYSTEM(0.012) REPEATABLE(92) LIMIT 2000`. Use `pg_column_size(raw_json)`, `pg_column_size(content_tsv)`, and `octet_length(content)`. The second used seed 81 at 0.018%, 2000 rows and up to 24 events per kind. For child counts, use bounded event-id probes (maximum 64 rows per type) against materialized tags, relay observations and claims. Notes use the `(entity_type, entity_id)` document key. Reachable means a non-null `trust_pubkeys_latest.min_hops` at observation time.

| Kind | First sample n | Raw JSON / content / vector mean bytes | Under 30d / over 90d / reachable | Fan-out n | Tags / relays / claims per sampled event | Note doc |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 profile | 847 | 839 / 331 / 501 | 534 / 111 / 12 | 24 | 0 / 1.0 / 1.9 | 0 |
| 1 note | 747 | 929 / 391 / 656 | 133 / 398 / 698 | 24 | 3.7 / 1.0 / 4.0 | 24 |
| 3 contact list | 21 | 10,962 / 80 / 92 | 9 / 9 / 1 | 24 | 0 / 1.2 / 3.9 | 0 |
| 6 repost | 11 | 706 / 264 / 353 | 11 / 0 / 3 | 5 | 2.0 / 1.8 / 6.0 | 0 |
| 7 reaction | 63 | 647 / 3 / 6 | 56 / 0 / 57 | 24 | 2.9 / 2.0 / 7.0 | 0 |
| 9735 zap | 7 | 1,634 / 0 / 5 | 7 / 0 / 3 | 5 | 2.0 / 1.4 / 8.0 | 0 |
| 10002 relay list | 108 | 541 / 0 / 5 | 44 / 42 / 2 | 24 | 0 / 1.2 / 3.2 | 0 |

For a partial attribution, add a modeled 290 bytes of other event fields plus each row's sampled payload. Multiply measured fan-out by snapshot average allocation of ~345 B/tag, ~1,456 B/sighting, ~354 B/claim and ~1,034 B/document. This yields about 4.1 kB/profile event, 7.45 kB/note, 14.55 kB/contact event before edges, 7.05 kB/repost, 7.34 kB/reaction, 7.49 kB/zap and 3.72 kB/relay list. It omits canonical indexes, other projections, queues, conditional winner state and Meili. Whole-relation averages include existing churn and density. Do not treat the estimates as measured per-kind physical bytes or sum them into a reclamation forecast.

A 512-row sample (0.008%, seed 107) defined activity as any retained event by the author in the previous 30 days. Counts for unreachable inactive, unreachable active, reachable inactive and reachable active were 134, 32, 76 and 270. Respective counts older than 90 days were 74, 3, 48 and 120. There were zero selected engagement events over their nominal 32-day cutoff in this sample. Actual purge success varies across scopes and long-lived history has independent lifetimes. In a separate bounded relay sample, zero of 271 secondary sightings were older than 30 days. That age was exceeded by 475 of 747 first sightings. Model enduring first observations independently from the secondary TTL.

In 1,200 sampled follower-gain observations, all had no source-event reference and none was older than the 32-day retention horizon. No exact reconstruction from a retained source is assured. Preserve genuine observations in future, especially first-seen facts, creator milestones, notification receipts and exact historic distinct participants. A current catalog estimate gives 17.10M author hourly rows. Long-lived per-author resolution is a separate product choice from canonical expiration.

## Contact-list churn

Newest 32 lists selected by the indexed creation order. Check up to 64 earlier events from each author using the pubkey/creation index and select the first prior kind 3. Each side caps extraction at 2,048 tag positions. We matched 28 pairs with 8,992 old, 9,032 new and 8,914 retained distinct relationship keys, plus 118 added and 78 removed. A 2,048-position case clipped both sides. Median time between matched event creations was 300 seconds. This describes recent high-activity pairs, not population-wide replacement frequency. A separate seed-26 page sample found no prior list among the recent 64 events for 32 ordinary owners. Preserve both regimes in fixtures.

Previous contact-list p50/p90/p99 size was 2/185/944 in a 1,200-row sample. Keep the larger SGI hub and equal-timestamp fixtures. Repeated signed provenance and incoming ordering must remain indexed after a representation change. Use `edge-binary-aged.sql` as a prototype with the existing whole-list writer and approximately 1% membership replacement. It preserves current keys and provenance, and compares a tied incoming page after 12 churn cycles. Watch advancement, cold pagination, reverse graph work and replay in a reviewable application candidate.

## Search

Meilisearch reported 31.88 GB allocated and 21.29 GB used internally. Keep its ~10.59 GB internal difference out of filesystem reclamation estimates. It held 551,496 notes, 6,979,192 profiles and 1,980,761 general documents. Of the recent 80 completed tasks, 66 added or updated documents and 14 deleted documents. Counts do not measure write bytes or index churn per logical change.

- Dedicated note fields include content, creation time, author, language and event reference for a small subset.
- Approximately 1.26M profiles still carried legacy profile JSON. About 0.80M held an about field and 2.06M had an NIP-05 field.
- General docs carry aliases, body, entity identifiers, freshness, popularity, titles and identity tokens. Preserve exact identity and type-specific search while testing narrower fields.
- PostgreSQL document samples recorded 471 of 563 note documents beyond 30 days. Keep an explicit recent search and historical fallback contract. Compare NIP-05 exact identities, current profiles, note and thread fallback, typed general entities and cold missing coverage independently.

## Workload fingerprints and limits

Earlier sanitized top temporary-work fingerprints include PostgreSQL query IDs 1454357469827636955, 7276655774498458109 and 6154523053498968772. Compare lifetime counters only within a common reset interval. Lock timeouts at 02:53–03:04 UTC implicated note candidate retention. The blocker was absent from the later point sample. Preserve this failure class and concurrent refresh tests. Full historical blocker identity and exact row recreation were not retained.

Registry, graph provenance and search changes need further repeated reader, cold-cache and restore validation. Direct density probes and complete historical joint distributions were unsafe or unavailable. Model observed high/low regimes on new synthetic fixtures and measure by kind and epoch after restart. No additional precision from an unbounded production scan is required for the release decision.

## Prototype results

| Fixture | Disposable PostgreSQL 18.7 result |
| --- | --- |
| Claim code plus binary key | With 142,230 claims and ten skewed cycles, aged allocation 41.13 → 24.16 MB. Fresh-load WAL 62.30 → 43.84 MB. Arbitrary 997-row pages, an interrupted cursor transaction and a concurrent claim/reversal fixture passed. The sampled warm orphan read was 1.85 vs 1.73 ms. |
| Relay normalization preserving first marker | The final skewed prototype went 28.34 → 24.34 MB after retention and cascade, 40.61 → 37.50 MB fresh WAL, and 21.38 → 17.33 MB revisit WAL. First observations, lexical ties, shorter and longer aliases, and concurrent dictionary creation match the marker contract. The first prototype updated the winning marker after insertion and cost 36.32 MB and 58.33 MB fresh WAL. Rejected. |
| Binary follower keys | 48,384 pairs after 12 cycles, 75.98 → 51.86 MB heap/indexes, ordered index 29.16 → 20.72 MB. Exact relation and tied read order passed. Provenance event IDs deliberately remain text. |
| Author-generation lookup | A hot author had 8,000 candidate notes. Publication WAL 8.95 MB → 27.3 KB. Ranked output matched, but median warm read time increased from 2.51 ms to 5.31 ms. Retain the current read shape or pursue an exact bounded candidate rewrite. A transparent join is gated on tail latency and lifecycle semantics. |

| Narrow relay analytics intermediate | 180k synthetic rows at 512 KiB work memory. Exact output and trust/role parity. An integer relay mapping reduced temp writes **6,527 → 3,880 blocks** and median warm time **158 → 107 ms**. Measure concurrent high-water and test real query access paths before adopting. |

These are synthetic allocations and timings, without a production scale savings claim. Do not select or deploy a representation until product-specific tails, sustained pressure and recovery pass.
