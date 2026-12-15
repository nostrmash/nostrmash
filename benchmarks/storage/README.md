# Pre-launch storage comparisons

Use disposable PostgreSQL 18.7 and a fresh database named `storage_v2_bench`. Execute each file once with `psql -X -v ON_ERROR_STOP=1 -d storage_v2_bench -f FILE`. The scripts generate synthetic data, create their own schemas, request checkpoints and measure cluster-level WAL. The input sizes are intentionally small. Schedule exclusive use of the test instance for WAL and timing comparison.

- `claim-keys.sql` separates projection code changes from validated 32-byte binary event keys. It tests equality of key and timestamp state, ages three layouts through seven fixed-population reversal/retry cycles, and checks a bounded mixed text/binary orphan lookup. Its single warm read plans are screening results. Concurrent claims, real orphan cursors and skewed claim counts need separate validation.
- `relay-keys.sql` uses 58 exact relay labels and deterministic time ties. It checks row equality and first relay selection using string tie-breaks through the dictionary. It screens a subset of index shapes, an earlier-observation update cohort and one relay participant lookup. Trigger, conflict and sustained read-path experiments remain separate.
- `event-vector.sql` isolates the stored canonical text vector from the signed event fields using a 30,000-row synthetic load and checks canonical field equality. It has no application schema changes.
- `trust-publication.sql` compares full rewrite with a keyed merge on a fully changing 50,000-row publication. Both preserve timestamps and all selected fields. Repeat with low and mixed change proportions before selecting a rewrite strategy.
- Run `benchmarks/social-graph/edge-density.sql` as documented in its header to measure the same index definition again after nine churn cycles.

Use measurements as screening evidence. They exclude sustained production growth, backup, epoch cutover, cross-service compatibility and current operational headroom.

The Go sighting benchmark in `internal/store` adds a 65% cached / 33% fresh / 2% ordinary duplicate sensitivity. Run `go test ./internal/store -run '^$' -bench '^BenchmarkCanonicalSightings$/^(new|sampled_mix)$' -benchtime=1000x -cpu=4` against a disposable cluster. Retain the broader mixed and contention checks.

The final pre-reset observations are in [pre-reset-observations.md](pre-reset-observations.md). Use `claim-skew.sql` for uneven projection counts, hot reversal cohorts, arbitrary orphan pages and interrupted cursor updates. Use `relay-skew.sql` for deployment-trigger baseline parity, first sightings, exact aliases, deletion and a compact URL write prototype. Then run `python3 benchmarks/storage/contended_keys.py` with the same disposable database connection. See `benchmarks/social-graph/edge-binary-aged.sql` for comparison of 32-byte public keys with unchanged signed source IDs and ordered queries after churn. Use a fresh `social_graph_bench` database for each graph fixture.

`trust-author-join.sql` separates the WAL cost of an author score change from the latency cost of joining the published generation on ranked reads.

`relay-analytics-narrow.sql` compares exact participant, trust and role counts using a compact temporary relay grouping. Run `relay-skew.sql` first in the same disposable database.

`canonical-residual.sql` separates residual JSONB from the binary key change on a fixture with kind-dependent content, author skew, ordered and repeated tags, positional empty values, large contact lists and extension values. It measures heap, local indexes, TOAST, load WAL and JSONB equality. This fixture assumes that the removed fields matched the structured columns on input. Legacy rows with absent, differently typed or unequal fields require a residual marker or the unchanged JSONB path. Verify stored signed reconstruction and real readers before selecting a layout.

`claim-packed.sql` reuses the skewed logical population from `claim-skew.sql`. It preserves the exact timestamp of each projection in a fixed array, reverses and reapplies one projection through multiple churn cycles, and compares allocation, WAL and age-lookup plans. The array has no equivalent age index, and this serial run does not cover hot-key locking or recovery. A smaller result is insufficient to displace independent claims.
