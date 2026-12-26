# Relay endpoint adoption qualification

The endpoint aggregate now groups nonblocked input by `(url_key, pubkey)` and records whether each key pair has any public inbox or public outbox membership. A second aggregation chooses `min(endpoint_url)` and `min(endpoint_type)` independently over the same nonblocked population. The query joins those results at endpoint cardinality. The existing effective-membership filter, ranking inputs and atomic publication transaction still govern the refresh. A first failed refresh cannot create a success marker. After a successful refresh, a subsequent failure can record the error without advancing the prior generation.

## Disposable PostgreSQL evidence

Run with a disposable PostgreSQL 18 database whose runtime settings use 64 MiB `work_mem` and 64 MiB `temp_file_limit`.

```sh
go test ./internal/relayintel -v -count=1
RELAY_INTEL_REFRESH_BENCH=1 RELAY_INTEL_REFRESH_BENCH_ACCOUNTS=35000 \
  go test ./internal/relayintel -run 'TestRelayStatsRefreshBenchmark/(active_authors_once|reuse_memberships|refresh_transaction)$' -v -count=1
```

Local PostgreSQL 18.7 Alpine applied the upstream schema. The direct staged fixtures exercise multi-role accounts, repeated key pairs, blocked-only and nonpublic endpoints, varied endpoint widths, and an endpoint that carries about 90% of the skewed fixture. Tests over the effective-membership view separately verify account exclusions, probe identities, deleted and hidden sources, and the modern/legacy source rules.

| Staged memberships | Baseline at 64 MiB | Baseline reference | Candidate at 64 MiB | Existing explicit staging |
|---|---|---|---|---|
| 300,002 representative | 53400 | 479 ms, 114,792 KiB external sort, 14,350 temp blocks written | 151 ms, 0 executor temp blocks | 155,721,728 bytes |
| 380,002 skewed | 53400 | 726 ms, 145,376 KiB external sort, 18,174 temp blocks written | 162 ms, 0 executor temp blocks | 196,091,904 bytes |

The reference-only transaction raises its executor cap after reproducing the production failure. Under the original cap the candidate uses no new temp relations. The largest candidate hash in the representative and skewed plans used 20,505 and 16,409 KiB respectively, each in one batch. The explicit staging measurements use `pg_total_relation_size` on the existing staged membership table. That relation does not count toward PostgreSQL's executor cap. The complete fixture staged 66,068,480 membership bytes, 6,299,648 live-head bytes, and 3,678,208 modern-key bytes.

Bidirectional `EXCEPT ALL` found zero differences across every adoption field, including generation time, on both large fixtures. A full-size schema-level benchmark with 280,000 physical memberships plus effective-role expansion preserved its published aggregate signature and committed 2,048 ranking rows in 2.08 s. The separate historical direct-view ranking comparison exceeded the 64 MiB cap before reaching adoption. The supported production staging path completed under the cap. The transaction tests defer an overlapping publisher, refresh a stale marker, and inject a failure on the second adoption row. Rankings, adoption rows, history, and the publication marker from the previous generation survive exactly.

## Production read-back and rollback

```sql
SELECT computed_at, popular_relays_computed_at, last_duration_ms, last_failure_at,
       now() - computed_at AS publication_age,
       (SELECT count(*) FROM relay_endpoint_adoption a
        WHERE a.computed_at = s.computed_at) AS current_endpoints,
       (SELECT count(*) FROM relay_endpoint_adoption a
        WHERE a.computed_at IS DISTINCT FROM s.computed_at) AS mismatched_endpoints,
       (SELECT count(*) FROM relay_role_stats r
        WHERE r.computed_at IS DISTINCT FROM s.computed_at) AS mismatched_rankings
FROM relay_intel_snapshot s
WHERE id;
```

```promql
quantile_over_time(0.99, nostrmash_relay_intel_stats_age_seconds[24h])
```

```promql
max_over_time(nostrmash_relay_intel_stats_age_seconds[24h])
```

Inspect worker errors and PostgreSQL logs for SQLSTATE 53400 on endpoint adoption. Correlate freshness with the durable marker, aggregate read-back, refresh durations, and existing temp, storage, and worker queue guards. Take `EXPLAIN (ANALYZE, BUFFERS)` and staging measurements on a disposable fixture only.

The coordinator should qualify at least 24 hours of ten-minute refreshes before the seven-day programme window. Require zero adoption 53400, p99 age at most 15 minutes, max age below 30 minutes, and publication parity. Revert on parity drift, work nearing the two-minute statement budget, missed intervals, or deterioration in existing resource guards. An aborted refresh leaves the previous valid generation available.
