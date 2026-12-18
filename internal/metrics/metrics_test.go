package metrics

import (
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func TestIngestRelaySlotAssignmentSeparatesCounterWindows(t *testing.T) {
	const slot = "20"
	t.Cleanup(func() {
		ingestRelaySlotAssignment.DeleteLabelValues(slot)
		ingestRelaySlotAttempts.DeleteLabelValues(slot)
		ingestRelaySlotOutcomes.DeleteLabelValues(slot, "note", "inserted")
	})
	SetIngestRelaySlotAssignment(slot, 3)
	IncIngestRelaySlotAttempt(slot)
	IncIngestRelaySlotOutcome(slot, "note", "inserted")
	SetIngestRelaySlotAssignment(slot, 0)
	SetIngestRelaySlotAssignment(slot, 4)
	IncIngestRelaySlotAttempt(slot)

	rec := httptest.NewRecorder()
	Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	for _, line := range []string{
		`nostrmash_ingest_live_relay_slot_assignment{slot="20"} 4`,
		`nostrmash_ingest_live_relay_slot_attempts_total{slot="20"} 2`,
		`nostrmash_ingest_live_relay_slot_outcomes_total{kind="note",outcome="inserted",slot="20"} 1`,
	} {
		if !strings.Contains(rec.Body.String(), line+"\n") {
			t.Fatalf("scrape omitted %q", line)
		}
	}
}

func TestRetentionFailureStreakClearsOnEmptySuccessfulBatch(t *testing.T) {
	const target = "test_retention_recovery"
	SetRetentionInterval(target, time.Hour)
	t.Cleanup(func() {
		retentionInterval.DeleteLabelValues(target)
		retentionConsecutiveFailures.DeleteLabelValues(target)
		retentionLastSuccess.DeleteLabelValues(target)
		retentionPurgeRunsTotal.DeleteLabelValues(target, "ok")
		retentionPurgeRunsTotal.DeleteLabelValues(target, "error")
	})
	IncRetentionPurgeRun(target, "error")
	IncRetentionPurgeRun(target, "error")
	scrape := func() string {
		rec := httptest.NewRecorder()
		Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
		return rec.Body.String()
	}
	if body := scrape(); !strings.Contains(body, `nostrmash_retention_consecutive_failures{target="test_retention_recovery"} 2`) ||
		strings.Contains(body, `nostrmash_retention_last_success_timestamp_seconds{target="test_retention_recovery"}`) {
		t.Fatal("incorrect metrics before recovery")
	}
	IncRetentionPurgeRun(target, "ok")
	if body := scrape(); !strings.Contains(body, `nostrmash_retention_consecutive_failures{target="test_retention_recovery"} 0`) ||
		!strings.Contains(body, `nostrmash_retention_last_success_timestamp_seconds{target="test_retention_recovery"}`) ||
		!strings.Contains(body, `nostrmash_retention_purge_runs_total{result="error",target="test_retention_recovery"} 2`) {
		t.Fatal("incorrect metrics after recovery")
	}
}

func TestTrustComputeStageMetrics(t *testing.T) {
	const stage = "test_compact_graph_scan"
	t.Cleanup(func() {
		trustComputeStageDuration.DeleteLabelValues(stage, "error")
		trustComputeStageDuration.DeleteLabelValues(stage, "success")
		trustComputeStageHeapBytes.DeleteLabelValues(stage)
	})
	ObserveTrustComputeStage(stage, time.Second, nil)
	ObserveTrustComputeStage(stage, time.Minute, errors.New("test cancellation"))
	rec := httptest.NewRecorder()
	Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	for _, line := range []string{
		`nostrmash_trust_compute_stage_duration_seconds_sum{outcome="success",stage="test_compact_graph_scan"} 1`,
		`nostrmash_trust_compute_stage_duration_seconds_sum{outcome="error",stage="test_compact_graph_scan"} 60`,
		`nostrmash_trust_compute_stage_heap_bytes{stage="test_compact_graph_scan"}`,
	} {
		if !strings.Contains(rec.Body.String(), line) {
			t.Fatalf("scrape omitted %q", line)
		}
	}
}

func TestCompletedWorkerJobExportsDeadLetterCounter(t *testing.T) {
	const jobType = "test_worker_job_outcome"
	t.Cleanup(func() {
		workerJobsTotal.DeleteLabelValues(jobType, "succeeded")
		workerJobsTotal.DeleteLabelValues(jobType, "dead")
	})
	scrape := func() string {
		rec := httptest.NewRecorder()
		Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
		return rec.Body.String()
	}
	const deadSeries = "nostrmash_worker_jobs_total{job_type=\"test_worker_job_outcome\",outcome=\"dead\"}"
	if strings.Contains(scrape(), deadSeries) {
		t.Fatal("dead-letter counter appeared before the worker recorded an outcome")
	}
	IncWorkerJob(jobType, "succeeded")
	if !strings.Contains(scrape(), deadSeries+" 0\n") {
		t.Fatal("a completed job did not initialize the dead-letter counter")
	}
	IncWorkerJob(jobType, "dead")
	IncWorkerJob(jobType, "succeeded")
	if !strings.Contains(scrape(), deadSeries+" 1\n") {
		t.Fatal("a successful job changed the recorded dead-letter count")
	}
}

func TestHandlerIncludesGoRuntimeMetrics(t *testing.T) {
	ObserveAPI("GET", "/health", 200, 5*time.Millisecond)
	ObserveDBOperation("get_event_raw_by_id", "ok", 2*time.Millisecond)
	ObserveQueueOperation("enqueue", "error", 3*time.Millisecond)
	ObserveWorkerJobExecution("derive_event_bundle", "succeeded", 10*time.Millisecond)
	IncWorkerBackgroundLoopError("relay_intel_stats_refresh")
	SetIngestCheckpointFreshness("live", "default_v1", 12)
	SetWorkerQueueBacklogOldestPendingAge(34)
	SetRebuildRunsActive(1)
	SetRebuildActiveOldestAge(56)
	AddStaleRecoveryRecovered("default", 1)
	AddStaleRecoveryDeadLettered("default", 1)
	ObserveStaleRecoveryDuration("default", "ok", 3*time.Millisecond)
	RegisterBuildInfo("api", "v1.2.3", "abc1234", "2026-04-06T00:00:00Z")
	RegisterDeploymentInfo("api", "nostrmash", "development")
	ObservePublicResponseCacheLookup("bundle", "discovery_home", true)
	ObserveMeiliSync("derivation", "success", 4*time.Millisecond)
	ObserveMeiliSearch("profiles", "success", 6*time.Millisecond)

	req := httptest.NewRequest("GET", "/metrics", nil)
	rec := httptest.NewRecorder()
	Handler().ServeHTTP(rec, req)

	body := rec.Body.String()
	if !strings.Contains(body, "go_goroutines") {
		t.Fatalf("expected go runtime metrics in /metrics output")
	}
	if !strings.Contains(body, "process_cpu_seconds_total") {
		t.Fatalf("expected process metrics in /metrics output")
	}
	if !strings.Contains(body, "nostrmash_api_requests_total") {
		t.Fatalf("expected nostrmash app metrics in /metrics output")
	}
	if !strings.Contains(body, "nostrmash_db_operation_duration_seconds") {
		t.Fatalf("expected db operation metrics in /metrics output")
	}
	if !strings.Contains(body, "nostrmash_queue_operation_errors_total") {
		t.Fatalf("expected queue operation metrics in /metrics output")
	}
	if !strings.Contains(body, "nostrmash_worker_job_execution_duration_seconds") {
		t.Fatalf("expected worker job execution metrics in /metrics output")
	}
	if !strings.Contains(body, "nostrmash_worker_background_loop_errors_total") {
		t.Fatalf("expected worker background loop error metrics in /metrics output")
	}
	if !strings.Contains(body, "nostrmash_ingest_checkpoint_freshness_seconds") {
		t.Fatalf("expected checkpoint freshness metrics in /metrics output")
	}
	if !strings.Contains(body, "nostrmash_worker_queue_backlog_oldest_pending_age_seconds") {
		t.Fatalf("expected queue backlog age metrics in /metrics output")
	}
	if !strings.Contains(body, "nostrmash_rebuild_active_oldest_age_seconds") {
		t.Fatalf("expected rebuild active age metrics in /metrics output")
	}
	if !strings.Contains(body, "nostrmash_build_info") {
		t.Fatalf("expected build info metrics in /metrics output")
	}
	if !strings.Contains(body, "nostrmash_deployment_info") {
		t.Fatalf("expected deployment info metrics in /metrics output")
	}
	if !strings.Contains(body, "nostrmash_worker_stale_recovery_recovered_total") {
		t.Fatalf("expected stale recovery recovered metrics in /metrics output")
	}
	if !strings.Contains(body, "nostrmash_worker_stale_recovery_dead_lettered_total") {
		t.Fatalf("expected stale recovery dead-lettered metrics in /metrics output")
	}
	if !strings.Contains(body, "nostrmash_worker_stale_recovery_duration_seconds") {
		t.Fatalf("expected stale recovery duration metrics in /metrics output")
	}
	if !strings.Contains(body, "nostrmash_public_response_cache_lookups_total") {
		t.Fatalf("expected public response cache metrics in /metrics output")
	}
	if !strings.Contains(body, "nostrmash_meili_sync_total") {
		t.Fatalf("expected meilisearch sync metrics in /metrics output")
	}
	if !strings.Contains(body, "nostrmash_meili_search_duration_seconds") {
		t.Fatalf("expected meilisearch search metrics in /metrics output")
	}
}

func TestDBPoolCollectorExportsSaturationSignals(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(newDBPoolCollector(fakeDBPoolProvider{
		stat: fakeDBPoolStat{
			totalConns:            8,
			acquiredConns:         6,
			idleConns:             2,
			maxConns:              10,
			acquireCount:          123,
			acquireDuration:       15 * time.Second,
			emptyAcquireCount:     7,
			canceledAcquireCount:  2,
			constructingConnCount: 1,
		},
	}))

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	got := map[string]bool{}
	for _, family := range families {
		got[family.GetName()] = true
	}

	wantNames := []string{
		"nostrmash_db_pool_open_connections",
		"nostrmash_db_pool_in_use_connections",
		"nostrmash_db_pool_idle_connections",
		"nostrmash_db_pool_max_open_connections",
		"nostrmash_db_pool_max_open_usage_ratio",
		"nostrmash_db_pool_acquire_count_total",
		"nostrmash_db_pool_acquire_duration_seconds_total",
		"nostrmash_db_pool_wait_count_total",
		"nostrmash_db_pool_canceled_acquire_count_total",
		"nostrmash_db_pool_constructing_connections",
	}
	for _, name := range wantNames {
		if !got[name] {
			t.Fatalf("expected metric %q to be exported", name)
		}
	}
}

type fakeDBPoolProvider struct {
	stat fakeDBPoolStat
}

func (p fakeDBPoolProvider) Stat() dbPoolStat {
	return p.stat
}

type fakeDBPoolStat struct {
	totalConns            int32
	acquiredConns         int32
	idleConns             int32
	maxConns              int32
	acquireCount          int64
	acquireDuration       time.Duration
	emptyAcquireCount     int64
	canceledAcquireCount  int64
	constructingConnCount int32
}

func (s fakeDBPoolStat) TotalConns() int32 {
	return s.totalConns
}

func (s fakeDBPoolStat) AcquiredConns() int32 {
	return s.acquiredConns
}

func (s fakeDBPoolStat) IdleConns() int32 {
	return s.idleConns
}

func (s fakeDBPoolStat) MaxConns() int32 {
	return s.maxConns
}

func (s fakeDBPoolStat) AcquireCount() int64 {
	return s.acquireCount
}

func (s fakeDBPoolStat) AcquireDuration() time.Duration {
	return s.acquireDuration
}

func (s fakeDBPoolStat) EmptyAcquireCount() int64 {
	return s.emptyAcquireCount
}

func (s fakeDBPoolStat) CanceledAcquireCount() int64 {
	return s.canceledAcquireCount
}

func (s fakeDBPoolStat) ConstructingConns() int32 {
	return s.constructingConnCount
}
