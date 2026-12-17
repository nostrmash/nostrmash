package trust

import (
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Runtime struct {
	pool                           *pgxpool.Pool
	redis                          redisClient
	redisKeyPrefix                 string
	enableRedisSync                bool
	enableScoreCompute             bool
	enableCompactRanking           bool
	enableNeighborhoods            bool
	neighborhoodMaxMembers         int
	neighborhoodMaxHops            int
	enableInteractionGraph         bool
	enableSeedTeleport             bool
	trustedFollowerUntrustedWeight float64
}

func NewRuntime(pool *pgxpool.Pool, enableRedisSync, enableScoreCompute bool) *Runtime {
	return NewRuntimeWithRedis(pool, nil, "nostrmash", enableRedisSync, enableScoreCompute)
}

func NewRuntimeWithRedis(
	pool *pgxpool.Pool,
	redis redisClient,
	redisKeyPrefix string,
	enableRedisSync, enableScoreCompute bool,
) *Runtime {
	return &Runtime{
		pool:                   pool,
		redis:                  redis,
		redisKeyPrefix:         strings.TrimSpace(redisKeyPrefix),
		enableRedisSync:        enableRedisSync,
		enableScoreCompute:     enableScoreCompute,
		enableNeighborhoods:    false,
		neighborhoodMaxMembers: 5000,
		neighborhoodMaxHops:    3,
	}
}

// WithCompactRanking selects the lower-allocation PostgreSQL follow-only
// compute path. Redis snapshots and interaction weights keep the reference path.
func (r *Runtime) WithCompactRanking(enabled bool) *Runtime {
	if r != nil {
		r.enableCompactRanking = enabled
	}
	return r
}

// WithNeighborhoods configures optional seeded-neighborhood computation.
// maxMembers/maxHops <= 0 keep the runtime defaults (5000 / 3).
func (r *Runtime) WithNeighborhoods(enabled bool, maxMembers, maxHops int) *Runtime {
	if r == nil {
		return nil
	}
	r.enableNeighborhoods = enabled
	if maxMembers > 0 {
		r.neighborhoodMaxMembers = maxMembers
	}
	if maxHops > 0 {
		r.neighborhoodMaxHops = maxHops
	}
	return r
}

// WithInteractionGraph enables merging engagement-derived edge weights into
// ranking adjacency. Default off keeps global rank byte-compatible with the
// follow-only graph.
func (r *Runtime) WithInteractionGraph(enabled bool) *Runtime {
	if r == nil {
		return nil
	}
	r.enableInteractionGraph = enabled
	return r
}

// WithTrustedFollowerUntrustedWeight is the inclusion gate for the recount
// that follows a promote. Zero counts only followers inside
// neighborhoodMaxHops, which the trust worker sets from TRUST_MAX_HOPS.
func (r *Runtime) WithTrustedFollowerUntrustedWeight(weight float64) *Runtime {
	if r == nil {
		return nil
	}
	if weight < 0 {
		weight = 0
	}
	r.trustedFollowerUntrustedWeight = weight
	return r
}

// WithSeedTeleport switches the global rank teleport vector from uniform
// PageRank to seed-anchored TrustRank: teleport mass lands only on active
// trust_seeds, so scores measure trust flowing from the seed set instead of
// global popularity. Default off keeps ranking byte-compatible with uniform
// teleport. When no active seed is present in the ranked graph the compute
// phase falls back to uniform teleport rather than failing the run.
func (r *Runtime) WithSeedTeleport(enabled bool) *Runtime {
	if r == nil {
		return nil
	}
	r.enableSeedTeleport = enabled
	return r
}
