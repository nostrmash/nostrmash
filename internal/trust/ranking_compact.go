package trust

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/metrics"
)

// compactRankGraph is run-local CSR. Pubkeys and node IDs never reach storage.
// Neighbors retain occurrence counts for compatibility with the map ranker
// when legacy whitespace-normalized edges name the same destination.
type compactRankGraph struct {
	pubkeys []string
	offsets []uint32
	targets []uint32
}

// Fixed edge blocks avoid copying a growing multi-million-edge slice.
const rankEdgeBlockSize = 1 << 15

type compactGraphBuilder struct {
	binaryKeys bool
	nodeIDs    map[string]uint32
	pubkeys    []string
	degrees    []uint32
	edges      [][][2]uint32
	count      uint32
}

func (b *compactGraphBuilder) nodeID(raw []byte) uint32 {
	if id, found := b.nodeIDs[string(raw)]; found {
		return id
	}
	if b.nodeIDs == nil {
		b.nodeIDs = make(map[string]uint32)
	}
	key := string(raw)
	id := uint32(len(b.pubkeys))
	b.nodeIDs[key] = id
	if b.binaryKeys {
		b.pubkeys = append(b.pubkeys, hex.EncodeToString(raw))
	} else {
		b.pubkeys = append(b.pubkeys, key)
	}
	b.degrees = append(b.degrees, 0)
	return id
}

func (b *compactGraphBuilder) addEdge(follower, followed []byte) error {
	if b.binaryKeys {
		if len(follower) != 32 || len(followed) != 32 {
			return fmt.Errorf("invalid binary pubkey in compact graph")
		}
	} else {
		follower, followed = bytes.TrimSpace(follower), bytes.TrimSpace(followed)
	}
	if len(follower) == 0 || len(followed) == 0 {
		return nil
	}
	if b.count == math.MaxUint32 || uint64(len(b.pubkeys)) > math.MaxUint32-2 {
		return fmt.Errorf("follow graph exceeds the compact ranking representation")
	}
	source, target := b.nodeID(follower), b.nodeID(followed)
	b.degrees[source]++
	if b.count%rankEdgeBlockSize == 0 {
		b.edges = append(b.edges, make([][2]uint32, 0, rankEdgeBlockSize))
	}
	last := len(b.edges) - 1
	b.edges[last] = append(b.edges[last], [2]uint32{source, target})
	b.count++
	return nil
}

func (b *compactGraphBuilder) build(ctx context.Context) (compactRankGraph, error) {
	if err := ctx.Err(); err != nil {
		return compactRankGraph{}, err
	}
	graph := compactRankGraph{
		pubkeys: b.pubkeys,
		offsets: make([]uint32, len(b.pubkeys)+1),
		targets: make([]uint32, int(b.count)),
	}
	for node, degree := range b.degrees {
		graph.offsets[node+1] = graph.offsets[node] + degree
	}
	// Reuse the degree array as per-source write positions.
	copy(b.degrees, graph.offsets)
	for i, block := range b.edges {
		if err := ctx.Err(); err != nil {
			return compactRankGraph{}, err
		}
		for _, pair := range block {
			source, target := pair[0], pair[1]
			graph.targets[b.degrees[source]] = target
			b.degrees[source]++
		}
		b.edges[i] = nil
	}
	for node := range graph.pubkeys {
		if node%4096 == 0 && ctx.Err() != nil {
			return compactRankGraph{}, ctx.Err()
		}
		slices.Sort(graph.targets[graph.offsets[node]:graph.offsets[node+1]])
	}
	return graph, nil
}

func loadCompactGraphFromPostgres(ctx context.Context, pool *pgxpool.Pool) (compactRankGraph, error) {
	return loadCompactGraph(ctx, pool, false)
}

func loadCompactGraph(ctx context.Context, pool *pgxpool.Pool, binaryShadow bool) (compactRankGraph, error) {
	builder := compactGraphBuilder{binaryKeys: binaryShadow}
	started := time.Now()
	err := withHeavyStatementTimeout(ctx, pool, trustEdgeScanStatementTimeout, func(conn *pgxpool.Conn) error {
		var rows pgx.Rows
		var err error
		if binaryShadow {
			// bytea in binary protocol avoids an intermediate text
			// rendering on every edge. Encode each distinct node once.
			rows, err = conn.Query(ctx, "SELECT follower, followed FROM follower_edges_binary",
				pgx.QueryResultFormats{pgx.BinaryFormatCode, pgx.BinaryFormatCode})
		} else {
			rows, err = conn.Query(ctx, "SELECT follower_pubkey, followed_pubkey FROM follower_edges")
		}
		if err != nil {
			return fmt.Errorf("query follower edges for compact ranking: %w", err)
		}
		defer rows.Close()

		// Text columns are NOT NULL. The builder copies a pubkey only on
		// first sight, before advancing to the next pgx-owned row buffer.
		for rows.Next() {
			values := rows.RawValues()
			if err := builder.addEdge(values[0], values[1]); err != nil {
				return err
			}
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("read follower edges for compact ranking: %w", err)
		}
		return nil
	})
	metrics.ObserveTrustComputeStage("compact_postgres_scan", time.Since(started), err)
	if err != nil {
		return compactRankGraph{}, err
	}
	started = time.Now()
	graph, err := builder.build(ctx)
	metrics.ObserveTrustComputeStage("compact_adjacency", time.Since(started), err)
	return graph, err
}

func rankCompactGraph(ctx context.Context, graph compactRankGraph, teleport map[string]float64, uniform bool, damping float64, stats *rankIterationStats) ([]rankNode, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	n := len(graph.pubkeys)
	if n == 0 {
		return nil, nil
	}
	if damping <= 0 || damping >= 1 {
		damping = rankDamping
	}

	// Source order matches the map ranker so each target receives its
	// contributions in the same order, independent of edge scan order.
	order := make([]uint32, n)
	for id := range order {
		order[id] = uint32(id)
	}
	slices.SortFunc(order, func(a, b uint32) int { return strings.Compare(graph.pubkeys[a], graph.pubkeys[b]) })
	normalized := compactTeleport(graph.pubkeys, order, teleport, uniform)
	scores := slices.Clone(normalized)
	next := make([]float64, n)
	iterationStarted := time.Now()
	for i := 0; i < rankMaxIters; i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for id, weight := range normalized {
			next[id] = (1.0 - damping) * weight
		}
		danglingMass := 0.0
		for i, src := range order {
			if i%4096 == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			neighbors := graph.targets[graph.offsets[src]:graph.offsets[src+1]]
			if len(neighbors) == 0 {
				danglingMass += scores[src]
				continue
			}
			scaledScore := damping * scores[src]
			degree := float64(len(neighbors))
			unitWeight := 1.0 / degree
			for start := 0; start < len(neighbors); {
				dst := neighbors[start]
				end := start + 1
				for end < len(neighbors) && neighbors[end] == dst {
					end++
				}
				weight := unitWeight
				if end-start > 1 {
					weight = float64(end-start) / degree
				}
				next[dst] += scaledScore * weight
				start = end
			}
		}
		if danglingMass > 0 {
			distribute := damping * danglingMass
			for id, weight := range normalized {
				next[id] += distribute * weight
			}
		}
		delta := 0.0
		for _, id := range order {
			delta += math.Abs(next[id] - scores[id])
		}
		scores, next = next, scores
		if stats != nil {
			stats.iterations, stats.residual = i+1, delta
		}
		if delta < rankTolerance {
			break
		}
	}

	if stats != nil {
		stats.iterationTime = time.Since(iterationStarted)
	}
	sortStarted := time.Now()
	ranked := make([]rankNode, n)
	for id, pubkey := range graph.pubkeys {
		ranked[id] = rankNode{Pubkey: pubkey, Score: scores[id]}
	}
	sortRankNodes(ranked)
	if stats != nil {
		stats.sortTime = time.Since(sortStarted)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return ranked, nil
}

func compactTeleport(pubkeys []string, order []uint32, teleport map[string]float64, uniform bool) []float64 {
	weights := make([]float64, len(pubkeys))
	unit := 1.0 / float64(len(pubkeys))
	mass := 0.0
	for _, id := range order {
		weight := unit
		if !uniform {
			weight = teleport[pubkeys[id]]
			if weight < 0 || math.IsNaN(weight) || math.IsInf(weight, 0) {
				weight = 0
			}
		}
		weights[id] = weight
		mass += weight
	}
	for id := range weights {
		if mass <= 0 {
			weights[id] = unit
		} else {
			weights[id] /= mass
		}
	}
	return weights
}
