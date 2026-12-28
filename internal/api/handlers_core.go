package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/logging"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/query"
	"github.com/nostrmash/nostrmash/internal/relayintel"
	"github.com/nostrmash/nostrmash/internal/store/failure"
	"github.com/nostrmash/nostrmash/internal/traceutil"
	"github.com/nostrmash/nostrmash/internal/transport/httpx"
)

// Health is a liveness probe: process is up; no dependency checks.
func Health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// Ready returns 200 when Postgres accepts a ping, else 503.
func Ready(pool *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if pool == nil {
			writeError(r.Context(), w, http.StatusServiceUnavailable, "dependency_unavailable", "database is not configured")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		if err := pool.Ping(ctx); err != nil {
			writeError(r.Context(), w, http.StatusServiceUnavailable, "dependency_unavailable", "database is not reachable")
			return
		}
		if bound, ok := lifecycle.ServingFromContext(ctx); ok {
			var matches bool
			err := pool.QueryRow(ctx, `SELECT active_generation=$1 AND coalesce(active_digest,'')=$2
				FROM lifecycle_policy_state WHERE singleton`, bound.Generation, bound.Digest).Scan(&matches)
			if err != nil || !matches {
				writeError(ctx, w, http.StatusServiceUnavailable, "dependency_unavailable", "lifecycle generation requires a coordinated restart")
				return
			}
		}
		if r.URL.Query().Get("format") == "prometheus" {
			w.Header().Set("Content-Type", "text/plain; version=0.0.4")
			_, _ = w.Write([]byte("nostrmash_api_ready 1\n"))
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	}
}

// EventReader is the typed store-backed read surface wired into the query Service.
type EventReader = query.StoreReader

type Handlers struct {
	service                query.Service
	pool                   *pgxpool.Pool
	maxBatchSize           int
	discoveryCache         *discoveryResponseCache
	personalizedCache      *discoveryResponseCache
	accountStatsCache      *discoveryResponseCache
	publicStatsMemo        *publicStatsMemo
	cacheConfig            discoveryCacheConfig
	cacheLookupObserver    cacheLookupObserver
	hydration              config.HydrationConfig
	hydrationLimiter       *minuteRateLimiter
	relayCatalogFreshness  time.Duration
	openRankingMaxScoreAge time.Duration
	openRankingExtensions  OpenRankingExtensions
	audienceEnabled        bool
	audienceQualified      bool
	rankedFollowersEnabled bool
	relayIntel             *relayintel.Service
	optimizeGate           *optimizeGate

	relationshipWitnessToken string
	creatorAnalyticsToken    string
	creatorEvidenceAuthority creatorEvidenceAuthority
}

var apiErrLog = logging.New("api")

type HandlersOptions struct {
	MaxBatchSize           int
	Pool                   *pgxpool.Pool
	QueryOptions           query.ServiceOptions
	DiscoveryCache         *DiscoveryCacheOptions
	CacheLookupObserver    cacheLookupObserver
	Hydration              config.HydrationConfig
	RelayCatalogFreshness  time.Duration
	OpenRankingMaxScoreAge time.Duration
	OpenRankingExtensions  OpenRankingExtensions
	AudienceEnabled        bool
	AudienceQualified      bool
	RankedFollowersEnabled bool
	RelayIntel             config.RelayIntelConfig

	RelationshipWitnessToken string
	CreatorAnalyticsToken    string
}

func NewHandlers(reader EventReader, maxBatchSize int) (Handlers, error) {
	return NewHandlersWithOptions(reader, HandlersOptions{MaxBatchSize: maxBatchSize})
}

func NewHandlersWithOptions(reader EventReader, options HandlersOptions) (Handlers, error) {
	maxBatchSize := options.MaxBatchSize
	if maxBatchSize <= 0 {
		maxBatchSize = 200
	}
	cacheConfig := defaultDiscoveryCacheConfig()
	if options.DiscoveryCache != nil {
		cacheConfig = cacheConfig.withOverrides(*options.DiscoveryCache)
	}
	service, err := query.NewServiceFromStoreReader(reader, options.QueryOptions)
	if err != nil {
		return Handlers{}, err
	}
	var discoveryCache *discoveryResponseCache
	var personalizedCache *discoveryResponseCache
	var accountStatsCache *discoveryResponseCache
	var statsMemo *publicStatsMemo
	if cacheConfig.Enabled {
		discoveryCache = newDiscoveryResponseCache(cacheConfig.MaxEntries)
		personalizedCache = newDiscoveryResponseCache(cacheConfig.MaxEntries)
		// Keep the single global account summary independent of high-cardinality discovery reads.
		accountStatsCache = newDiscoveryResponseCache(1)
		statsMemo = &publicStatsMemo{}
	}
	lookupObserver := options.CacheLookupObserver
	if lookupObserver == nil {
		lookupObserver = func(family, endpoint string, hit bool) {
			metrics.ObservePublicResponseCacheLookup(family, endpoint, hit)
		}
	}
	var hydrationLimiter *minuteRateLimiter
	if options.Hydration.PublicEnabled && options.Hydration.RateLimitPerMinute > 0 {
		hydrationLimiter = newMinuteRateLimiter(options.Hydration.RateLimitPerMinute)
	}
	catalogFreshness := options.RelayCatalogFreshness
	if catalogFreshness <= 0 {
		catalogFreshness = time.Hour
	}
	var relayIntelService *relayintel.Service
	var optimizeGate *optimizeGate
	if options.RelayIntel.Enabled && options.Pool != nil {
		relayIntelService = relayintel.NewService(options.Pool, relayintel.Options{
			AllowPrivateNetwork: options.RelayIntel.AllowPrivateNetwork,
		})
		optimizeGate = newOptimizeGate(options.RelayIntel.OptimizeConcurrency)
	}
	return Handlers{
		service:                service,
		pool:                   options.Pool,
		maxBatchSize:           maxBatchSize,
		discoveryCache:         discoveryCache,
		personalizedCache:      personalizedCache,
		publicStatsMemo:        statsMemo,
		accountStatsCache:      accountStatsCache,
		cacheConfig:            cacheConfig,
		cacheLookupObserver:    lookupObserver,
		hydration:              options.Hydration,
		hydrationLimiter:       hydrationLimiter,
		relayCatalogFreshness:  catalogFreshness,
		openRankingMaxScoreAge: options.OpenRankingMaxScoreAge,
		openRankingExtensions:  options.OpenRankingExtensions,
		audienceEnabled:        options.AudienceEnabled,
		audienceQualified:      options.AudienceQualified,
		rankedFollowersEnabled: options.RankedFollowersEnabled,
		relayIntel:             relayIntelService,
		optimizeGate:           optimizeGate,

		relationshipWitnessToken: options.RelationshipWitnessToken,
		creatorAnalyticsToken:    options.CreatorAnalyticsToken,
	}, nil
}

type apiErrorEnvelope struct {
	Error apiErrorBody `json:"error"`
}

type apiErrorBody struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"request_id"`
}

func writeInternalError(ctx context.Context, w http.ResponseWriter, cause error) {
	logging.WithRequestID(ctx, apiErrLog).Error("unhandled_handler_error", "error", cause)
	writeError(ctx, w, http.StatusInternalServerError, "internal_error", "internal server error")
}

// Record the request state and returned error separately. An interrupted read
// can race an unrelated failure. Neither is grounds for changing the HTTP result.
func writeConversationError(ctx context.Context, w http.ResponseWriter, stage string, cause error) {
	log := conversationErrorLog(ctx, apiErrLog, stage, cause)
	writeErrorWithLogger(ctx, w, http.StatusInternalServerError, "internal_error", "internal server error", log)
}

func conversationErrorLog(ctx context.Context, log *slog.Logger, stage string, cause error) *slog.Logger {
	state := "active"
	switch ctx.Err() {
	case context.Canceled:
		state = "canceled"
	case context.DeadlineExceeded:
		state = "deadline"
	}
	var pgErr *pgconn.PgError
	return log.With("read_stage", stage, "request_state", state,
		"error_canceled", errors.Is(cause, context.Canceled),
		"error_deadline", errors.Is(cause, context.DeadlineExceeded),
		"error_postgres", errors.As(cause, &pgErr))
}

func writeError(ctx context.Context, w http.ResponseWriter, status int, code, message string) {
	writeErrorWithLogger(ctx, w, status, code, message, apiErrLog)
}

func writeErrorWithLogger(ctx context.Context, w http.ResponseWriter, status int, code, message string, log *slog.Logger) {
	if isOpenRankingRequest(ctx) {
		w.Header().Set("X-Reason", message)
	}
	class := failure.ClassifyHTTP(status, code)
	logging.WithRequestID(ctx, log).Info("api_error_response",
		"failure_class", class.Class,
		"failure_reason", class.Reason,
		"status", status,
		"code", code,
		"request_id", logging.RequestIDFromContext(ctx),
		"trace_id", traceutil.TraceID(ctx),
	)
	writeJSON(w, status, apiErrorEnvelope{
		Error: apiErrorBody{
			Code:      code,
			Message:   message,
			RequestID: logging.RequestIDFromContext(ctx),
		},
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func parseBoundedPositiveInt(r *http.Request, key string, defaultValue int, maxValue int) (int, error) {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return defaultValue, nil
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed <= 0 {
		return 0, errors.New(key + " must be a positive integer")
	}
	if parsed > maxValue {
		return 0, errors.New(key + " exceeds maximum allowed value")
	}
	return parsed, nil
}

func parseBoundedNonNegativeInt(r *http.Request, key string, defaultValue int, maxValue int) (int, error) {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return defaultValue, nil
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed < 0 {
		return 0, errors.New(key + " must be a non-negative integer")
	}
	if parsed > maxValue {
		return 0, errors.New(key + " exceeds maximum allowed value")
	}
	return parsed, nil
}

func encodeEventCursor(cursor *query.EventCursor) (string, error) {
	if cursor == nil {
		return "", nil
	}
	return httpx.EncodeEventCursorPayload(httpx.EventCursorPayload{
		CreatedAt: cursor.CreatedAt,
		ID:        cursor.ID,
	})
}

func decodeEventCursor(value string) (*query.EventCursor, error) {
	payload, err := httpx.DecodeEventCursorPayload(value)
	if err != nil {
		return nil, err
	}
	if payload == nil {
		return nil, nil
	}
	return &query.EventCursor{
		CreatedAt: payload.CreatedAt,
		ID:        payload.ID,
	}, nil
}

func (h Handlers) addDiscoveryTrustMetadata(payload map[string]any) {
	meta := h.service.DiscoveryTrustMetadata()
	payload["trust_mode"] = meta.TrustMode
	payload["trust_applied"] = meta.TrustApplied
	payload["result_scope"] = meta.ResultScope
}

func (h Handlers) addSearchTrustMetadata(payload map[string]any) {
	meta := h.service.SearchTrustMetadata()
	payload["trust_mode"] = meta.TrustMode
	payload["trust_applied"] = meta.TrustApplied
	payload["result_scope"] = meta.ResultScope
}

func addOpenTrustMetadata(payload map[string]any) {
	payload["trust_mode"] = "open"
	payload["trust_applied"] = false
	payload["result_scope"] = "open"
}
