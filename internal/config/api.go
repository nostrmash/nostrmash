package config

import (
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/nostrmash/nostrmash/internal/relaylookup"
	"github.com/nostrmash/nostrmash/internal/relayurl"
)

type APIConfig struct {
	Shared         SharedConfig
	HTTP           APIHTTPConfig
	PrimalWS       APIPrimalWSConfig
	Relay          APIRelayConfig
	RelayFallback  APIRelayFallbackConfig
	DiscoveryCache APIDiscoveryCacheConfig
	Meilisearch    MeilisearchConfig
	Hydration      HydrationConfig
	// RelayCatalogFreshness is how recently a read probe must have succeeded
	// for GET /api/v1/relays/catalog. Same env var as the worker probe loop.
	RelayCatalogFreshness time.Duration
	// TrustRedis optionally points the API at the trust Redis instance so the
	// personalized trust ranker can cache viewer rankings. Empty URL (the
	// default) disables the cache; rankings are then computed per request.
	TrustRedis RedisConfig
	// DiscoveryEngagement supplies the untrusted-follower weight an admin
	// rebuild uses when it recomputes trusted_follower_count. The count does
	// not consult TrustWeighted.
	DiscoveryEngagement WorkerDiscoveryEngagementConfig
	// Personalized ranks discovery lists toward accounts the viewer follows.
	Personalized      PersonalizedDiscoveryConfig
	OpenRanking       OpenRankingConfig
	AudienceEnabled   bool
	AudienceQualified bool
	// RelayIntel serves role-aware relay recommendations. The API copy of this
	// config never contains the probe secret.
	RelayIntel RelayIntelConfig
	// DeferredNoteRecovery controls background attempts after a failed guarded note write.
	DeferredNoteRecovery bool
}

type OpenRankingConfig struct {
	Enabled                bool
	SearchEnabled          bool
	FollowersEnabled       bool
	RecommendationsEnabled bool
	MaxScoreAge            time.Duration
}

// PersonalizedDiscoveryConfig controls viewer-scoped discovery rankings.
// A request without viewer keeps the global list. CohortWeight is how much
// of the blended score comes from engagement by accounts the viewer follows.
type PersonalizedDiscoveryConfig struct {
	Enabled      bool
	CohortWeight float64
	MaxFollows   int
	Candidates   int
	CacheTTL     time.Duration
}

type APIHTTPConfig struct {
	Addr                        string
	MaxBatchSize                int
	RateLimitRPM                int
	RateLimitBurst              int
	SearchRateLimitRPM          int
	RankedFollowersEnabled      bool
	SearchVerifiedNIP05Enabled  bool
	BatchRateLimitRPM           int
	DiscoveryRateLimitRPM       int
	SuggestRateLimitRPM         int
	PublicStatsRateLimitRPM     int
	PublicMaxResultLimit        int
	PublicMaxPageSize           int
	PublicMaxPageOffset         int
	PublicMaxSearchWindowHrs    int
	PublicMaxDiscoveryWindowHrs int
	PersonalizedRateLimitRPM    int
	AdminBearerToken            string
	RelationshipWitnessToken    string
	CreatorAnalyticsToken       string
}

type APIPrimalWSConfig struct {
	MaxSubscriptions      int
	RequestTimeout        time.Duration
	MaxMessageBytes       int64
	MaxReqPerMinute       int
	DMCompatRateLimitRPM  int
	MaxBroadcastPerMinute int
	AllowedOrigins        []string
	AllowAnyOrigin        bool
	V1Enabled             bool
	V1ServerPubkey        string
	DefaultRelays         []string
	DefaultSettingsPath   string
	ClientConfigPath      string
	RecommendedUsers      []string
	BlossomServers        []string
	MediaFetchEnabled     bool
}

// APIRelayConfig is read by API for admin diagnostics only.
type APIRelayConfig struct {
	URLs     []string
	Disabled []string
}

type APIRelayFallbackConfig struct {
	Enabled            bool
	ReadOnly           bool
	ThreadAdmission    bool
	URLs               []string
	ProfileURLs        []string
	ContactListURLs    []string
	ProfileRefreshURLs []string
	ProfileHedge       bool
	AdaptiveRanking    bool
	Timeout            time.Duration
	LookupSlots        int
	MaxFanout          int
	UseRegistry        bool
	RefreshInterval    time.Duration
}

type APIDiscoveryCacheConfig struct {
	Enabled        bool
	MaxEntries     int
	BundleTTL      time.Duration
	DiscoveryTTL   time.Duration
	SuggestionTTL  time.Duration
	TrendingTTL    time.Duration
	StatsTTL       time.Duration
	PublicStatsTTL time.Duration
}

type MeilisearchConfig struct {
	Enabled      bool
	URL          string
	MasterKey    string
	SearchAPIKey string
}

func LoadAPI() (APIConfig, error) {
	shared, err := loadSharedConfig("api")
	if err != nil {
		return APIConfig{}, err
	}
	// API serves /metrics on the main HTTP listener; dedicated METRICS_ADDR is worker/ingestor-only.
	shared.Observability.MetricsAddr = ""
	maxBatchSize, err := getEnvPositiveIntStrict("API_MAX_BATCH_SIZE", 200)
	if err != nil {
		return APIConfig{}, err
	}
	httpRateLimitRPM, err := getEnvPositiveIntStrict("HTTP_RATE_LIMIT_RPM", 240)
	if err != nil {
		return APIConfig{}, err
	}
	httpRateLimitBurst, err := getEnvPositiveIntStrict("HTTP_RATE_LIMIT_BURST", 60)
	if err != nil {
		return APIConfig{}, err
	}
	httpSearchRateLimitRPM, err := getEnvPositiveIntStrict("HTTP_SEARCH_RATE_LIMIT_RPM", 60)
	if err != nil {
		return APIConfig{}, err
	}
	httpBatchRateLimitRPM, err := getEnvPositiveIntStrict("HTTP_BATCH_RATE_LIMIT_RPM", 40)
	if err != nil {
		return APIConfig{}, err
	}
	httpDiscoveryRateLimitRPM, err := getEnvPositiveIntStrict("HTTP_DISCOVERY_RATE_LIMIT_RPM", 90)
	if err != nil {
		return APIConfig{}, err
	}
	httpSuggestRateLimitRPM, err := getEnvPositiveIntStrict("HTTP_SUGGEST_RATE_LIMIT_RPM", 120)
	if err != nil {
		return APIConfig{}, err
	}
	httpPublicStatsRateLimitRPM, err := getEnvPositiveIntStrict("HTTP_PUBLIC_STATS_RATE_LIMIT_RPM", 120)
	if err != nil {
		return APIConfig{}, err
	}
	httpPersonalizedRateLimitRPM, err := getEnvPositiveIntStrict("HTTP_PERSONALIZED_RATE_LIMIT_RPM", 30)
	if err != nil {
		return APIConfig{}, err
	}
	publicMaxResultLimit, err := getEnvPositiveIntStrict("HTTP_PUBLIC_MAX_RESULT_LIMIT", 100)
	if err != nil {
		return APIConfig{}, err
	}
	publicMaxPageSize, err := getEnvPositiveIntStrict("HTTP_PUBLIC_MAX_PAGE_SIZE", 100)
	if err != nil {
		return APIConfig{}, err
	}
	publicMaxPageOffset, err := getEnvPositiveIntStrict("HTTP_PUBLIC_MAX_PAGE_OFFSET", 5000)
	if err != nil {
		return APIConfig{}, err
	}
	publicMaxSearchWindowHours, err := getEnvPositiveIntStrict("HTTP_PUBLIC_MAX_SEARCH_WINDOW_HOURS", 30*24)
	if err != nil {
		return APIConfig{}, err
	}
	publicMaxDiscoveryWindowHours, err := getEnvPositiveIntStrict("HTTP_PUBLIC_MAX_DISCOVERY_WINDOW_HOURS", 30*24)
	if err != nil {
		return APIConfig{}, err
	}
	primalMaxSubscriptions, err := getEnvPositiveIntStrict("PRIMAL_WS_MAX_SUBSCRIPTIONS", 200)
	if err != nil {
		return APIConfig{}, err
	}
	primalMaxReqPerMinute, err := getEnvPositiveIntStrict("PRIMAL_WS_MAX_REQ_PER_MINUTE", 240)
	if err != nil {
		return APIConfig{}, err
	}
	dmCompatRateLimitRPM, err := getEnvPositiveIntStrict("HTTP_DM_COMPAT_RATE_LIMIT_RPM", 30)
	if err != nil {
		return APIConfig{}, err
	}
	primalMaxMessageBytes, err := getEnvPositiveInt64Strict("PRIMAL_WS_MAX_MESSAGE_BYTES", 1<<20)
	if err != nil {
		return APIConfig{}, err
	}
	primalRequestTimeout, err := getEnvPositiveDurationStrict("PRIMAL_WS_REQUEST_TIMEOUT", 10*time.Second)
	if err != nil {
		return APIConfig{}, err
	}
	primalBroadcastPerMinute, err := getEnvPositiveIntStrict("PRIMAL_WS_MAX_BROADCAST_PER_MINUTE", 30)
	if err != nil {
		return APIConfig{}, err
	}
	relayFallbackTimeout, err := getEnvPositiveDurationStrict("API_RELAY_FALLBACK_TIMEOUT", 2*time.Second)
	if err != nil {
		return APIConfig{}, err
	}
	relayFallbackMaxFanout, err := getEnvPositiveIntStrict("API_RELAY_FALLBACK_MAX_FANOUT", 3)
	if err != nil {
		return APIConfig{}, err
	}
	relayFallbackLookupSlots, err := getEnvPositiveIntStrict("API_RELAY_FALLBACK_LOOKUP_SLOTS", 2)
	if err != nil {
		return APIConfig{}, err
	}
	if relayFallbackLookupSlots < 2 || relayFallbackLookupSlots > 3 {
		return APIConfig{}, fmt.Errorf("API_RELAY_FALLBACK_LOOKUP_SLOTS must be 2 or 3")
	}
	discoveryCacheMaxEntries, err := getEnvPositiveIntStrict("API_DISCOVERY_CACHE_MAX_ENTRIES", 256)
	if err != nil {
		return APIConfig{}, err
	}
	discoveryTrendingTTL, err := getEnvPositiveDurationStrict("API_DISCOVERY_CACHE_TRENDING_TTL", 60*time.Second)
	if err != nil {
		return APIConfig{}, err
	}
	discoveryPublicStatsTTL, err := getEnvPositiveDurationStrict("API_DISCOVERY_CACHE_PUBLIC_STATS_TTL", 10*time.Minute)
	if err != nil {
		return APIConfig{}, err
	}
	discoveryBundleTTL, err := getEnvPositiveDurationStrict("API_DISCOVERY_CACHE_BUNDLE_TTL", 5*time.Minute)
	if err != nil {
		return APIConfig{}, err
	}
	discoveryDiscoveryTTL, err := getEnvPositiveDurationStrict("API_DISCOVERY_CACHE_DISCOVERY_TTL", discoveryTrendingTTL)
	if err != nil {
		return APIConfig{}, err
	}
	discoverySuggestionTTL, err := getEnvPositiveDurationStrict("API_DISCOVERY_CACHE_SUGGESTION_TTL", discoveryTrendingTTL)
	if err != nil {
		return APIConfig{}, err
	}
	discoveryStatsTTL, err := getEnvPositiveDurationStrict("API_DISCOVERY_CACHE_STATS_TTL", discoveryPublicStatsTTL)
	if err != nil {
		return APIConfig{}, err
	}
	fallbackURLs := parseCSVEnv("API_RELAY_FALLBACK_URLS")
	if len(fallbackURLs) == 0 {
		fallbackURLs = parseCSVEnv("INGESTOR_RELAY_URLS")
	}
	normalizedFallbackURLs, err := normalizeFallbackRelayURLs(fallbackURLs)
	if err != nil {
		return APIConfig{}, err
	}
	profileFallbackURLs := parseCSVEnv("API_RELAY_FALLBACK_PROFILE_URLS")
	normalizedProfileFallbackURLs, err := normalizeFallbackRelayURLs(profileFallbackURLs)
	if err != nil {
		return APIConfig{}, err
	}
	contactListURLs, err := normalizeFallbackRelayURLs(parseCSVEnv("API_RELAY_FALLBACK_CONTACT_LIST_URLS"))
	if err != nil {
		return APIConfig{}, fmt.Errorf("API_RELAY_FALLBACK_CONTACT_LIST_URLS: %w", err)
	}
	profileRefreshURLs, err := normalizeFallbackRelayURLs(parseCSVEnv("API_RELAY_FALLBACK_PROFILE_REFRESH_URLS"))
	if err != nil {
		return APIConfig{}, fmt.Errorf("API_RELAY_FALLBACK_PROFILE_REFRESH_URLS: %w", err)
	}
	fallbackRefreshInterval, err := getEnvPositiveDurationStrict("API_RELAY_FALLBACK_REFRESH_INTERVAL", 5*time.Minute)
	if err != nil {
		return APIConfig{}, err
	}
	relayCatalogFreshness, err := loadRelayCatalogFreshness()
	if err != nil {
		return APIConfig{}, err
	}
	personalized, err := loadPersonalizedDiscoveryConfig()
	if err != nil {
		return APIConfig{}, err
	}
	openRankingMaxScoreAge, err := getEnvPositiveDurationStrict("API_OPEN_RANKING_MAX_SCORE_AGE", 3*time.Hour)
	if err != nil {
		return APIConfig{}, err
	}

	cfg := APIConfig{
		Shared: shared,
		HTTP: APIHTTPConfig{
			Addr:                        getEnv("HTTP_ADDR", ":8080"),
			MaxBatchSize:                maxBatchSize,
			RateLimitRPM:                httpRateLimitRPM,
			RateLimitBurst:              httpRateLimitBurst,
			SearchRateLimitRPM:          httpSearchRateLimitRPM,
			RankedFollowersEnabled:      getEnvBool("API_RANKED_FOLLOWERS_ENABLED", false),
			SearchVerifiedNIP05Enabled:  getEnvBool("SEARCH_VERIFIED_NIP05_ENABLED", false),
			BatchRateLimitRPM:           httpBatchRateLimitRPM,
			DiscoveryRateLimitRPM:       httpDiscoveryRateLimitRPM,
			SuggestRateLimitRPM:         httpSuggestRateLimitRPM,
			PublicStatsRateLimitRPM:     httpPublicStatsRateLimitRPM,
			PublicMaxResultLimit:        publicMaxResultLimit,
			PublicMaxPageSize:           publicMaxPageSize,
			PublicMaxPageOffset:         publicMaxPageOffset,
			PublicMaxSearchWindowHrs:    publicMaxSearchWindowHours,
			PublicMaxDiscoveryWindowHrs: publicMaxDiscoveryWindowHours,
			PersonalizedRateLimitRPM:    httpPersonalizedRateLimitRPM,
			AdminBearerToken:            strings.TrimSpace(getEnv("ADMIN_BEARER_TOKEN", "")),
			RelationshipWitnessToken:    strings.TrimSpace(getEnv("API_RELATIONSHIP_WITNESS_TOKEN", "")),
			CreatorAnalyticsToken:       strings.TrimSpace(getEnv("API_CREATOR_ANALYTICS_TOKEN", "")),
		},
		PrimalWS: APIPrimalWSConfig{
			MaxSubscriptions:      primalMaxSubscriptions,
			RequestTimeout:        primalRequestTimeout,
			MaxMessageBytes:       primalMaxMessageBytes,
			MaxReqPerMinute:       primalMaxReqPerMinute,
			DMCompatRateLimitRPM:  dmCompatRateLimitRPM,
			MaxBroadcastPerMinute: primalBroadcastPerMinute,
			AllowedOrigins:        parseCSVEnv("PRIMAL_WS_ALLOWED_ORIGINS"),
			AllowAnyOrigin:        getEnvBool("PRIMAL_WS_ALLOW_ANY_ORIGIN", false),
			V1Enabled:             getEnvBool("PRIMAL_WS_V1_ENABLED", true),
			V1ServerPubkey:        strings.TrimSpace(getEnv("PRIMAL_WS_V1_SERVER_PUBKEY", "")),
			DefaultRelays:         parseCSVEnv("PRIMAL_DEFAULT_RELAYS"),
			DefaultSettingsPath:   strings.TrimSpace(getEnv("PRIMAL_DEFAULT_SETTINGS_PATH", "")),
			ClientConfigPath:      strings.TrimSpace(getEnv("PRIMAL_CLIENT_CONFIG_PATH", "")),
			RecommendedUsers:      parseCSVEnv("PRIMAL_RECOMMENDED_USERS"),
			BlossomServers:        parseCSVEnv("PRIMAL_BLOSSOM_SERVERS"),
			MediaFetchEnabled:     getEnvBool("PRIMAL_MEDIA_FETCH_ENABLED", false),
		},
		Relay: APIRelayConfig{
			URLs:     parseCSVEnv("INGESTOR_RELAY_URLS"),
			Disabled: parseCSVEnv("INGESTOR_RELAY_DISABLED"),
		},
		RelayFallback: APIRelayFallbackConfig{
			Enabled:            getEnvBool("API_RELAY_FALLBACK_ENABLED", false),
			ReadOnly:           getEnvBool("API_RELAY_FALLBACK_READ_ONLY", false),
			ThreadAdmission:    getEnvBool("NOSTRMASH_THREAD_ADMISSION_ENABLED", false),
			URLs:               normalizedFallbackURLs,
			ProfileURLs:        normalizedProfileFallbackURLs,
			ContactListURLs:    contactListURLs,
			ProfileRefreshURLs: profileRefreshURLs,
			ProfileHedge:       getEnvBool("API_RELAY_FALLBACK_PROFILE_HEDGE", false),
			AdaptiveRanking:    getEnvBool("API_RELAY_FALLBACK_ADAPTIVE_RANKING", false),
			Timeout:            relayFallbackTimeout,
			MaxFanout:          relayFallbackMaxFanout,
			LookupSlots:        relayFallbackLookupSlots,
			UseRegistry:        getEnvBool("API_RELAY_FALLBACK_USE_REGISTRY", true),
			RefreshInterval:    fallbackRefreshInterval,
		},
		DiscoveryCache: APIDiscoveryCacheConfig{
			Enabled:        getEnvBool("API_DISCOVERY_CACHE_ENABLED", true),
			MaxEntries:     discoveryCacheMaxEntries,
			BundleTTL:      discoveryBundleTTL,
			DiscoveryTTL:   discoveryDiscoveryTTL,
			SuggestionTTL:  discoverySuggestionTTL,
			TrendingTTL:    discoveryTrendingTTL,
			StatsTTL:       discoveryStatsTTL,
			PublicStatsTTL: discoveryPublicStatsTTL,
		},
		Meilisearch: MeilisearchConfig{
			Enabled:      getEnvBool("MEILI_ENABLED", false),
			URL:          strings.TrimSpace(getEnv("MEILI_URL", "")),
			MasterKey:    strings.TrimSpace(getEnv("MEILI_MASTER_KEY", "")),
			SearchAPIKey: strings.TrimSpace(getEnv("MEILI_SEARCH_API_KEY", "")),
		},
		TrustRedis: RedisConfig{
			URL:       strings.TrimSpace(getEnv("TRUST_REDIS_URL", "")),
			KeyPrefix: strings.TrimSpace(getEnv("TRUST_REDIS_KEY_PREFIX", "nostrmash")),
		},
		RelayCatalogFreshness: relayCatalogFreshness,
		Personalized:          personalized,
		AudienceEnabled:       getEnvBool("API_VERSIONED_AUDIENCE_ENABLED", false),
		DeferredNoteRecovery:  getEnvBool("NOSTRMASH_DEFERRED_NOTE_RECOVERY_ENABLED", true),
		AudienceQualified:     getEnvBool("API_VERSIONED_QUALIFIED_AUDIENCE_ENABLED", false),
		OpenRanking: OpenRankingConfig{
			Enabled:                getEnvBool("API_OPEN_RANKING_ENABLED", false),
			SearchEnabled:          getEnvBool("API_OPEN_RANKING_SEARCH_ENABLED", false),
			FollowersEnabled:       getEnvBool("API_OPEN_RANKING_FOLLOWERS_ENABLED", false),
			RecommendationsEnabled: getEnvBool("API_GLOBAL_RECOMMENDATIONS_ENABLED", false),
			MaxScoreAge:            openRankingMaxScoreAge,
		},
	}
	if cfg.Meilisearch.SearchAPIKey == "" {
		cfg.Meilisearch.SearchAPIKey = cfg.Meilisearch.MasterKey
	}
	hydrationCfg, err := loadHydrationConfig()
	if err != nil {
		return APIConfig{}, err
	}
	cfg.Hydration = hydrationCfg
	discoveryEngagement, err := loadWorkerDiscoveryEngagementConfig()
	if err != nil {
		return APIConfig{}, err
	}
	cfg.DiscoveryEngagement = discoveryEngagement
	relayIntel, err := LoadRelayIntel(false)
	if err != nil {
		return APIConfig{}, err
	}
	cfg.RelayIntel = relayIntel
	if err := validateAPIConfig(cfg); err != nil {
		return APIConfig{}, err
	}
	return cfg, nil
}

func validateAPIConfig(cfg APIConfig) error {
	if strings.TrimSpace(cfg.HTTP.Addr) == "" {
		return fmt.Errorf("HTTP_ADDR is required")
	}
	if cfg.PrimalWS.RequestTimeout <= 0 {
		return fmt.Errorf("PRIMAL_WS_REQUEST_TIMEOUT must be > 0")
	}
	if !cfg.PrimalWS.AllowAnyOrigin {
		for _, origin := range cfg.PrimalWS.AllowedOrigins {
			if err := validateAllowedOrigin(origin); err != nil {
				return fmt.Errorf("PRIMAL_WS_ALLOWED_ORIGINS contains invalid origin %q: %w", origin, err)
			}
		}
	}
	if cfg.RelayFallback.Enabled && len(cfg.RelayFallback.URLs) == 0 && !cfg.RelayFallback.UseRegistry {
		return fmt.Errorf("API_RELAY_FALLBACK_ENABLED requires registry selection or a configured API_RELAY_FALLBACK_URLS or INGESTOR_RELAY_URLS pool")
	}
	if cfg.RelayFallback.Enabled && cfg.RelayFallback.MaxFanout <= 0 {
		return fmt.Errorf("API_RELAY_FALLBACK_MAX_FANOUT must be > 0")
	}
	if len(cfg.RelayFallback.ContactListURLs) != 0 {
		fallback := cfg.RelayFallback
		fanout := min(fallback.MaxFanout, 3)
		if policyMax := cfg.Shared.TrustPolicy.FallbackFetchMaxRelaysPerAttempt; policyMax > 0 {
			fanout = min(fanout, policyMax)
		}
		if !fallback.Enabled || !fallback.ReadOnly || fallback.UseRegistry || len(fallback.ContactListURLs) > fanout {
			return fmt.Errorf("API_RELAY_FALLBACK_CONTACT_LIST_URLS requires bounded configured-only read-only fallback")
		}
		disabled, err := normalizeFallbackRelayURLs(cfg.Relay.Disabled)
		if err != nil {
			return err
		}
		for _, route := range fallback.ContactListURLs {
			public, err := relayurl.NormalizePublic(route)
			if err != nil || public != route || !strings.HasPrefix(route, "wss://") ||
				!slices.Contains(fallback.URLs, route) || slices.Contains(disabled, route) || relaylookup.IsDirectoryRelay(route) {
				return fmt.Errorf("API_RELAY_FALLBACK_CONTACT_LIST_URLS must use active public TLS routes from the configured fallback pool")
			}
		}
	}
	if cfg.Shared.EventAdmissionEnabled && (cfg.Shared.ProfileAdmissionSocket == "" ||
		!cfg.RelayFallback.Enabled || !cfg.RelayFallback.ReadOnly || cfg.RelayFallback.UseRegistry) {
		return fmt.Errorf("guarded event admission requires the lookup socket and bounded configured-only fallback")
	}
	if cfg.Meilisearch.Enabled {
		if cfg.Meilisearch.URL == "" {
			return fmt.Errorf("MEILI_ENABLED requires MEILI_URL")
		}
		parsed, err := url.Parse(cfg.Meilisearch.URL)
		if err != nil || parsed.Scheme == "" || parsed.Host == "" {
			return fmt.Errorf("MEILI_URL must be a valid http(s) URL")
		}
	}
	return nil
}

func validateAllowedOrigin(raw string) error {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("parse: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return fmt.Errorf("scheme must be http or https")
	}
	if parsed.Host == "" {
		return fmt.Errorf("host is required")
	}
	if parsed.Path != "" && parsed.Path != "/" {
		return fmt.Errorf("path is not allowed")
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" || parsed.User != nil {
		return fmt.Errorf("query, fragment, and userinfo are not allowed")
	}
	return nil
}

func normalizeFallbackRelayURLs(urls []string) ([]string, error) {
	out := make([]string, 0, len(urls))
	seen := make(map[string]struct{}, len(urls))
	for _, raw := range urls {
		normalized, err := normalizeRelayURL(raw, false)
		if err != nil {
			return nil, fmt.Errorf("invalid fallback relay URL %q: %w", raw, err)
		}
		if _, exists := seen[normalized]; exists {
			continue
		}
		seen[normalized] = struct{}{}
		out = append(out, normalized)
	}
	return out, nil
}

func loadPersonalizedDiscoveryConfig() (PersonalizedDiscoveryConfig, error) {
	weight, err := getEnvNonNegativeFloat64Strict("DISCOVERY_PERSONALIZED_COHORT_WEIGHT", 0.85)
	if err != nil {
		return PersonalizedDiscoveryConfig{}, err
	}
	if weight <= 0 || weight > 1 {
		return PersonalizedDiscoveryConfig{}, fmt.Errorf("DISCOVERY_PERSONALIZED_COHORT_WEIGHT must be greater than 0 and at most 1")
	}
	maxFollows, err := getEnvPositiveIntStrict("DISCOVERY_PERSONALIZED_MAX_FOLLOWS", 2000)
	if err != nil {
		return PersonalizedDiscoveryConfig{}, err
	}
	candidates, err := getEnvPositiveIntStrict("DISCOVERY_PERSONALIZED_CANDIDATES", 300)
	if err != nil {
		return PersonalizedDiscoveryConfig{}, err
	}
	cacheTTL, err := getEnvPositiveDurationStrict("DISCOVERY_PERSONALIZED_CACHE_TTL", 3*time.Minute)
	if err != nil {
		return PersonalizedDiscoveryConfig{}, err
	}
	return PersonalizedDiscoveryConfig{
		Enabled:      getEnvBool("DISCOVERY_PERSONALIZED_ENABLED", true),
		CohortWeight: weight,
		MaxFollows:   maxFollows,
		Candidates:   candidates,
		CacheTTL:     cacheTTL,
	}, nil
}
