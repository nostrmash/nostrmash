package trust

import (
	"context"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"testing"
)

func TestCompactRankingMatchesReference(t *testing.T) {
	edges := [][2]string{
		{"seed", "a"}, {"seed", " a "}, {"seed", "b"}, {"a", "seed"},
		{"b", "seed"}, {"b", "dangling"}, {"x", "y"}, {"y", "x"}, {"y", "x"}, {"x", " "},
	}
	cases := []struct {
		name     string
		teleport map[string]float64
		uniform  bool
		damping  float64
	}{
		{name: "uniform", uniform: true, damping: 0.85},
		{name: "seed", teleport: map[string]float64{"seed": 1, "b": 2, "outside": 4}, damping: 0.85},
		{name: "absent seeds", teleport: map[string]float64{"absent": 1}, damping: 0.85},
		{name: "negative and non-finite mass", teleport: map[string]float64{"seed": math.Inf(1), "a": math.NaN(), "b": -2, "x": 1}, damping: 0.65},
		{name: "invalid damping", teleport: map[string]float64{"seed": 1}, damping: -1},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			builder := compactGraphBuilder{}
			adjacency := make(map[string][]string)
			nodes := make(map[string]struct{})
			load := func(follower, followed string) {
				t.Helper()
				if err := builder.addEdge([]byte(follower), []byte(followed)); err != nil {
					t.Fatal(err)
				}
				addReferenceEdge(adjacency, nodes, follower, followed)
			}
			for _, edge := range edges {
				load(edge[0], edge[1])
			}
			teleport := tt.teleport
			if tt.uniform {
				teleport = uniformTeleport(nodes)
			}
			want := ComputePersonalizedRank(adjacency, nodes, teleport, tt.damping)
			graph, err := builder.build(ctx)
			if err != nil {
				t.Fatal(err)
			}
			got, err := rankCompactGraph(ctx, graph, tt.teleport, tt.uniform, tt.damping, nil)
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("compact rank = %v, %v; reference = %v", got, err, want)
			}

			// Node IDs depend on encounter order and must not affect publication.
			reverse := compactGraphBuilder{}
			for i := len(edges) - 1; i >= 0; i-- {
				if err := reverse.addEdge([]byte(edges[i][0]), []byte(edges[i][1])); err != nil {
					t.Fatal(err)
				}
			}
			graph, err = reverse.build(ctx)
			if err != nil {
				t.Fatal(err)
			}
			got, err = rankCompactGraph(ctx, graph, tt.teleport, tt.uniform, tt.damping, nil)
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("compact rank with reversed edge order = %v, %v; reference = %v", got, err, want)
			}
		})
	}
}

func TestCompactRankingCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	builder := compactGraphBuilder{}
	if _, err := builder.build(ctx); err != context.Canceled {
		t.Fatalf("build error = %v", err)
	}
	if _, err := rankCompactGraph(ctx, compactRankGraph{}, nil, false, rankDamping, nil); err != context.Canceled {
		t.Fatalf("rank error = %v", err)
	}
}

func TestCompactRankingDegreeSkewedParity(t *testing.T) {
	nodeCount := skewedRankFixtureSize()
	pubkeys := fixtureRankPubkeys(nodeCount)

	reference := fixtureReferenceRanking(pubkeys)
	compact := fixtureCompactRanking(t, pubkeys)
	if len(compact) != len(reference) {
		t.Fatalf("ranked row counts differ: %d vs %d", len(compact), len(reference))
	}
	var maxError, totalError, mass float64
	for i, row := range compact {
		if row.Pubkey != reference[i].Pubkey {
			t.Fatalf("order mismatch at rank %d: compact = %v, reference = %v", i+1, row, reference[i])
		}
		scoreError := math.Abs(row.Score - reference[i].Score)
		maxError = max(maxError, scoreError)
		totalError += scoreError
		mass += row.Score
	}
	t.Logf("%d ranked nodes: L1 error %g, maximum score error %g, mass %.16g", len(compact), totalError, maxError, mass)
	if maxError > 1e-14 || totalError > 1e-12 || math.Abs(mass-1) > 1e-10 {
		t.Fatal("rank score or normalization tolerance exceeded")
	}
}

func BenchmarkTrustDegreeSkewedRanking(b *testing.B) {
	pubkeys := fixtureRankPubkeys(skewedRankFixtureSize())
	b.Run("reference", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			rows := fixtureReferenceRanking(pubkeys)
			if len(rows) == 0 {
				b.Fatal("reference returned no rows")
			}
		}
	})
	b.Run("compact", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			rows := fixtureCompactRanking(b, pubkeys)
			if len(rows) == 0 {
				b.Fatal("compact ranker returned no rows")
			}
		}
	})
}

func skewedRankFixtureSize() int {
	if os.Getenv("NOSTRMASH_RANK_BENCH_FULL") == "1" {
		return 667_840
	}
	return 10_000
}

func fixtureRankPubkeys(count int) []string {
	keys := make([]string, count)
	for i := range keys {
		keys[i] = fmt.Sprintf("%064x", i)
	}
	return keys
}

// Make 10 communities with local edges and one bridge from each active source
// into the next community's hubs. About 60% of sources are dangling, and a
// 0.2% tail follows 5,500 targets at full scale.
func walkSkewedRankFixture(pubkeys []string, visit func(follower, followed string)) {
	const communities = 10
	size := len(pubkeys) / communities
	for i, key := range pubkeys {
		var degree int
		switch bucket := i % 1000; {
		case bucket < 2:
			degree = 5500
		case bucket < 20:
			degree = 1024
		case bucket < 100:
			degree = 192
		case bucket < 400:
			degree = 24
		default:
			continue
		}
		community := i / size
		for j := 1; j < min(degree, size); j++ {
			visit(key, pubkeys[community*size+(i+j)%size])
		}
		visit(key, pubkeys[((community+1)%communities)*size+i%32])
	}
}

func fixtureRankTeleport(pubkeys []string) map[string]float64 {
	seeds := make(map[string]float64, 20)
	for i := 0; i < 20; i++ {
		seeds[pubkeys[i*len(pubkeys)/20]] = 1
	}
	return seeds
}

func addReferenceEdge(adjacency map[string][]string, nodes map[string]struct{}, follower, followed string) {
	follower, followed = strings.TrimSpace(follower), strings.TrimSpace(followed)
	if follower == "" || followed == "" {
		return
	}
	adjacency[follower] = append(adjacency[follower], followed)
	nodes[follower] = struct{}{}
	nodes[followed] = struct{}{}
}

func fixtureReferenceRanking(pubkeys []string) []rankNode {
	adjacency := make(map[string][]string)
	nodes := make(map[string]struct{})
	walkSkewedRankFixture(pubkeys, func(follower, followed string) {
		// Model fresh text strings decoded by pgx for each edge.
		addReferenceEdge(adjacency, nodes, strings.Clone(follower), strings.Clone(followed))
	})
	return ComputePersonalizedRank(adjacency, nodes, fixtureRankTeleport(pubkeys), rankDamping)
}

func fixtureCompactRanking(t testing.TB, pubkeys []string) []rankNode {
	t.Helper()
	builder := compactGraphBuilder{}
	walkSkewedRankFixture(pubkeys, func(follower, followed string) {
		if err := builder.addEdge([]byte(follower), []byte(followed)); err != nil {
			t.Fatal(err)
		}
	})
	ctx := context.Background()
	graph, err := builder.build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ranked, err := rankCompactGraph(ctx, graph, fixtureRankTeleport(pubkeys), false, rankDamping, nil)
	if err != nil {
		t.Fatal(err)
	}
	return ranked
}
