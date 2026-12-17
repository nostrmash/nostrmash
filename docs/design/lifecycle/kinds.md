# Acquisition ledger · 17 December UTC

Read with [field evidence](admission.md) and [capabilities](products.md). This is an economic screen of every configured default kind. Each row currently requests signed detail and supports canonical lookup while retained. The last column gives the incremental use beyond exact lookup, historical kind/attribute effects, applicable author activity, references and provenance. Multiplicity follows tags, targets, coordinate members and recipients. No additional full-text or follow-edge write is assumed outside the indicated paths. Indirect profile, hashtag and relay refreshes can cross kinds. A reader does not establish a completeness promise.

**Left side, six hours ending 20:42.** A+/pass/out are rounded observed decision counts after parsing, excluding cache hits, malformed frames, some failures and bypasses. A+ is a lower-coverage proxy for attempts. Pass includes ordinary duplicates and can still expire or fail storage. Out includes bridge, trust and missing target decisions. For O, use the separated class outcomes instead (insert / bridged plus ordinary dup in A+), since gate telemetry pools open kinds. Dp is ordinary duplicate outcomes where uniquely identified, · means pooled. The cache's 16,174 hits have unknown kind. Missing series (—) and rounded zero are different. See [class and lane counts](class-outcomes.csv). Engagement has about one ordinary duplicate as a group. No fabricated allocation of unknowns.

**Right side, independent window sample.** N is distinct stored IDs present across eight disjoint seven-minute first-seen intervals. Au sums within-window distinct signers, an upper bound on distinct authors. Old exceeds one hour at receipt. Q is queued, W current, T within two hops now. J is mean stored JSONB bytes. R/C/X are total sightings, receipt pairs and expanded values. B is a partial cost per ID in bytes, J plus mean content length plus 1,391 event index bytes and (1,161R + 293C + 395X)/N using catalog allocation per estimated live row. Omits other heap fields, tuple overhead, downstream state, engine and free-page variation. JSONB compression differs from content storage. Do not add to capacity.stock. For N=0 there is no measured unit cost. For planning use the respective broad cohort price below until populated. N is neither a denominator for A+ nor a mature survival rate.

[Per-kind cost decomposition](prices.csv) is generated with `python3 -B benchmarks/durable/lifecycle_prices.py` from the receipt bins, decision columns below and the original model. It includes a cross-window signer interval (largest one-window count to sum), age, provisional nonqueued fraction, separate canonical field, index and auxiliary cost estimates, handler-equivalent cost, follow-tag ceiling, dedicated 0/1 search source candidates, compact count, WAL sensitivities and the broader capacity price. Zeros on empty samples measure sample totals only. Blank telemetry is unknown or pooled. The nonqueued fraction is mechanical for nonreplaceables. Actual paid search updates depend on visibility, coalescing and secondary triggers. Old signed lists can cost more to replace than their own insert. The handler range depends on payload size. No reliable live WAL split is available per kind.

**Admission** O open metadata, A trusted author, P stored note parent or comment root else A, T stored target (16 also address), L stored live address, R trusted recipient with per-recipient budget, Z target/address or trusted recipient, M relay metadata signer from NIP-11. All subject to shared controls. **Life** U 14-day dual-clock untrusted sweep with linked note exception, W displaced version queue with 24h minimum residence, E 32-day authored engagement incl additional 48h first-seen wrap path, D processed deletion raw 14d. All subject to expiry, visibility, job and separate ledger protections. No general TTL inferred for –. For W, (N−Q)/N is provisional nonqueued share, not future survival. Under U/E/D eligibility, author status, arrivals, holds and references can move survival anywhere in [0,1] absent closed cohort tracking.

**Next contract to evaluate** K retain existing admission and evidence. W keep exact signed winner and existing displacement grace, test suppressing only superseded projection work. C adds creator edition evidence holds through supported correction. B test 120-day detail plus dependency closure, existing shorter clocks still apply. D test scoped acquisition or no background only in a separately approved reduced product, losing freshness and generic lookup. Current relay fallback cannot substitute those kinds. Never convert these rows to aggregate-only under present contracts. Distinct signed evidence, deletion, current lists, mutable counters or external compatibility remain. For 10013/10051/10102, scope value is the least clear and measured benefit tiny or unknown. Neither obscurity nor sparse traffic warrants a cut.

|Kind|Gate|Life|Next|A+|Pass|Out|Dp|N|Au|Old|Q|W|T|J|R|C|X|B|Capability and marginal work|
|---:|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 0 | O | W | W | 12860 | 7641 | 3955 | 1264 | 1566 | 928 | 466 | 879 | 687 | 445 | 1345 | 1982 | 6861 | 116 | 6491 | identity + NIP05 / profiles Latest profile, parsed fields + verification per key, SQL and engine profile, trust enrich |
| 1 | P | U | B | 18349 | 1821 | 16527 | 7 | 283 | 227 | 41 | 0 | 0 | 269 | 806 | 435 | 2107 | 1429 | 8327 | conversations + feeds + creators Thread, references, counts, root feed, discovery, text fingerprint, SQL and engine note |
| 3 | O | W | W | 1952 | 1952 | 0 | 0 | 317 | 270 | 0 | 270 | 47 | 34 | 8088 | 392 | 1547 | 20 | 12397 | global graph + relay fallback Signed latest list, N current edges, transition pairs, notice, trust and SGI |
| 4 | A | U | K | 3384 | 12 | 3372 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | encrypted DM Primal contact, unread, volume and encrypted evidence |
| 5 | A | UD | K | 5806 | 79 | 5727 | 0 | 7 | 6 | 0 | 0 | 0 | 7 | 697 | 9 | 35 | 20 | 6174 | enforcement ID/address tombstones, relay fences, creator reversal and daily delay |
| 6 | T | E | K | 2101 | 104 | 1997 | · | 15 | 15 | 0 | 0 | 0 | 12 | 1273 | 21 | 84 | 59 | 8411 | repost Feed, source-target count, notification, creator timeline |
| 7 | T | E | K | 3337 | 805 | 2533 | · | 123 | 101 | 0 | 0 | 0 | 102 | 675 | 238 | 821 | 456 | 7737 | reactions Actor-target, emoji, totals, notification, creator history |
| 8 | A | U | K | 0 | 0 | 0 | · | 1 | 1 | 0 | 0 | 0 | 1 | 604 | 1 | 5 | 2 | 5452 | badge award Award-recipient pairs, badge stats |
| 9 | A | U | B | 2 | 2 | 0 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | group message Message, group author-day and activity |
| 11 | A | U | B | — | — | — | — | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | group thread Group message, group-day and thread context |
| 16 | T | – | B | 66 | 6 | 60 | · | 3 | 2 | 0 | 0 | 0 | 3 | 1224 | 4 | 15 | 14 | 8365 | generic repost ID/address contributions and counts, preserve original |
| 20 | A | U | B | 15 | 4 | 11 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | pictures Media feed, host/MIME, creator |
| 21 | A | U | B | 0 | 0 | 0 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | video Media feed and host/MIME |
| 22 | A | U | B | 1 | 0 | 1 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | short video Media feed and host/MIME |
| 1018 | T | E | K | 9 | 0 | 9 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | poll vote Latest voter and reversible option totals |
| 1059 | R | E | K | 24409 | 25 | 24384 | · | 6 | 6 | 0 | 0 | 0 | 0 | 7178 | 6 | 20 | 6 | 17820 | gift wrap Recipient reads, no recent author row, short encrypted detail |
| 1063 | A | U | B | 198 | 2 | 196 | · | 1 | 1 | 0 | 0 | 0 | 1 | 1092 | 1 | 5 | 3 | 6410 | file metadata File pointer, host and MIME |
| 1068 | A | U | K | 0 | 0 | 0 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | poll Poll, options, creator results |
| 1111 | P | – | B | 338 | 215 | 123 | 1 | 18 | 15 | 0 | 0 | 0 | 18 | 1094 | 38 | 81 | 86 | 8217 | comments NIP22 root/address, comment edges, creator evidence if applicable |
| 1311 | L | E | K | 97 | 75 | 22 | · | 2 | 2 | 0 | 0 | 0 | 1 | 712 | 5 | 11 | 7 | 8016 | live chat Chatters by address/day, live totals |
| 1984 | A | U | K | 43 | 22 | 21 | · | 2 | 2 | 0 | 0 | 0 | 2 | 696 | 2 | 11 | 8 | 6572 | reports Reporter-target pairs, report daily and summary |
| 1985 | A | U | K | 2 | 0 | 2 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | labels Label targets, label stats and moderation |
| 9041 | A | U | K | — | — | — | — | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | goals Goal state, monetary progress |
| 9321 | Z | E | K | — | — | — | — | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | nutzap Receipts, economic effects and participant state |
| 9735 | T | E | K | 384 | 90 | 294 | · | 7 | 5 | 0 | 0 | 0 | 4 | 1651 | 13 | 54 | 14 | 8250 | zaps Signed service receipt, payer/recipient, target, amount, creator |
| 9802 | A | U | B | 5 | 5 | 0 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | highlights Profile and Primal highlight timeline |
| 10000 | A | UW | W | 364 | 68 | 296 | · | 7 | 6 | 0 | 3 | 4 | 7 | 9605 | 7 | 31 | 656 | 53644 | mute list Mute edges, moderation, hidden status |
| 10001 | A | UW | W | 8 | 0 | 8 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | pins Profile pins and Primal list |
| 10002 | O | W | W | 11391 | 11349 | 0 | 42 | 2098 | 944 | 0 | 1508 | 590 | 122 | 494 | 3519 | 9233 | 0 | 5122 | relay preferences Public inbox/outbox, registry roles, optimization and keypackage lookup |
| 10003 | A | UW | W | 88 | 33 | 55 | · | 4 | 4 | 0 | 1 | 3 | 4 | 8954 | 12 | 18 | 413 | 57853 | bookmarks Bookmark edges, discovery, creator statistics |
| 10006 | A | UW | W | 14 | 0 | 14 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | blocked relays Negative evidence and avoidance |
| 10007 | A | UW | W | 52 | 0 | 52 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | search relays Search role, recommendations |
| 10009 | A | UW | W | 180 | 0 | 180 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | group list Group listing |
| 10012 | A | UW | W | 47 | 0 | 47 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | favorite relays Preferences and feed choices |
| 10013 | A | UW | D | 0 | 0 | 0 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | private storage Head only in intelligence, ciphertext, no extracted URL |
| 10015 | A | UW | W | 7 | 0 | 7 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | interests Hashtag interest counts |
| 10019 | A | UW | W | 13 | 0 | 13 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | nutzap config Info head, relay role and payment context |
| 10030 | A | UW | W | 1 | 0 | 1 | · | 1 | 1 | 0 | 0 | 1 | 1 | 600 | 1 | 4 | 2 | 5114 | emoji Profile sets, emoji stats |
| 10050 | A | UW | W | 1052 | 1 | 1051 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | DM inbox DM relay head and routing |
| 10051 | A | UW | D | 40 | 0 | 40 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | legacy keypackage Fallback when no modern head |
| 10063 | A | UW | W | 152 | 7 | 145 | · | 1 | 1 | 0 | 1 | 0 | 1 | 432 | 3 | 4 | 0 | 6478 | Blossom Media servers, outside relay registry |
| 10102 | A | UW | D | — | — | — | — | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | wiki relay Ranked role outside default optimizer |
| 30000 | A | UW | W | 723 | 28 | 694 | · | 5 | 1 | 0 | 0 | 5 | 5 | 1677 | 5 | 20 | 174 | 19147 | people set Named follows and Primal lists |
| 30002 | A | UW | W | 181 | 0 | 181 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | relay set Exact scoped membership and preference |
| 30004 | A | UW | W | — | — | — | — | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | curation set Items by coordinate |
| 30005 | A | UW | W | 0 | 0 | 0 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | video curation Items by coordinate |
| 30008 | A | UW | W | 0 | 0 | 0 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | accepted badges Profile badge selection |
| 30009 | A | UW | W | — | — | — | — | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | badge definition Definition and award joins |
| 30015 | A | UW | W | 0 | 0 | 0 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | interest set Named interest membership |
| 30023 | A | UW | C | 529 | 0 | 529 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | articles Edition, feed, address, creator comparisons and signed revision pins |
| 30311 | A | UW | W | 1064 | 761 | 303 | · | 105 | 23 | 0 | 105 | 0 | 105 | 1553 | 134 | 459 | 1297 | 10586 | live activity Live state, address and chats |
| 30315 | A | UW | W | 5671 | 34 | 5637 | · | 5 | 4 | 0 | 2 | 3 | 5 | 757 | 5 | 20 | 13 | 5543 | status Profile status and expiration |
| 34235 | A | UW | W | 0 | 0 | 0 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | addressable video Edition, media timeline |
| 34236 | A | UW | W | 2 | 0 | 2 | · | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | addressable short video Edition, media timeline |
| 39000 | M | W | W | — | — | — | — | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | group metadata Group state scoped to publishing relay |
| 39001 | M | W | W | — | — | — | — | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | group admins Group authority state |
| 39002 | M | W | W | — | — | — | — | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | group members Group membership state, separate from follows |
| 39003 | M | W | W | — | — | — | — | 0 | 0 | 0 | 0 | 0 | 0 | — | 0 | 0 | 0 | — | group roles Group roles and permissions |

## Unit assumptions and counterfactuals

Use 5,908 / 5,248 / 15,773 / 12,402 / 8,627 / 16,781 B for 0 / 10002 / 3 / 1 / 6,7,9735 / residual in the inherited M calibration. This residual includes expensive tags and a mix of very different clocks, including 1059 and 30311. Treat the residual as a cost sensitivity, never the number of purgeable rows. The model's content-heavy engagement aggregate uses the same pooled price. No individual row is a production WAL benchmark. First-order per-kind validation screen is A+ × 111 µs for a fixture-sized signed frame (roughly 2.7 handler-seconds for 1059 gates). Cache hits cost ~2 µs and still reach provenance. Neither estimate includes production database latency. B × N is the gross sampled partial allocation proxy. Stress WAL at 1×/3×/10× B per new ID plus graph replacements separately, solely as an offline workload range. This omits updates, checkpoints and vacuum. The observed cluster ratio is much larger and cannot be distributed by signature counts. One ordinary newly stored noncompact ID typically creates a bundle. R−N approximates extra origin rows except missing sightings. C receipts are evidence of effects, not their complete write counts. For 3 add up to the number of distinct valid followed keys, bounded above here by 36,614 raw tags across 317 lists, plus predecessor churn, side effects and proof checks. For 10002 price role delete/reinsert separately. For 0 and 1 test dedicated search streams. Shared profile updates and hashtag/general documents are many-to-many.

|Alternative evaluated across rows|Minimum remaining authority and failure mode|
|---|---|
|Full today|Keep payload, signature, extensions, proof, first origin and safety state while eligible. Existing retention already affects retrieval. All 58 have at least generic lookup.|
|Winner-only for W/C|Keep coordinate, ordered exact winner, signer, tie, notices, supersession fence and independently necessary historical effects. Immediate discard of losers loses replay/correction, prior snapshots, article evidence or recent lookup. Stage a projection test first. Nonreplaceables have no such order.|
|Bounded B or K|After eligibility keep source-target receipts for any reversible or lifetime effect, signed pins and transitively referenced proof. Support old local detail only where pinned. K includes payments, deletion, notifications, voting and proof-bearing detail with distinct clocks.|
|Aggregate-only|Permissible for the separate census, finalized statistics and explicitly withdrawn retrieval obligations. Requires exact open membership, sealed epoch, exclusions and independent safety records. Inadequate for any present default row as the sole representation.|
|Selective creator/domain scope|Keep enrolled work, surrounding sources, comparison baselines, full incoming evidence and coverage records. Explicitly lose unselected catalogs, rankings and hit rates. Discovering a follow requires the other signer.|
|Demand only / stop background|Bounded 0/1 detail can repair some misses. No guarantee for lists, alternate editions, payments, old history, actor intersections, real-time discovery or moderation. D rows are a price test only. No-background across all optional kinds would also break Explorer modules and external lists. No approved deletion.|

The disjoint 76-kind census is defined in `internal/config/census_kinds.go` (15 explicit, 19 DVM request/result pairs, 9000–9022). It includes calendar, git, wiki, publications, voice, marketplace, monitoring and group moderation statistics. It is an independent subscription, with ~6,940 new and 1,412 duplicate receipts in the six-hour configured-lane telemetry. Current H does not confer full retrieval of census events. Preserve the distinction from Primal writes, local settings, legacy fallback and explicit lookups described in [admission](admission.md).
