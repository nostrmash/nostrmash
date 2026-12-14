package appapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

// An optional smoke test through npub.world's pinned Ranking client and its
// installed JavaScript dependencies. No client dependency is required by CI.
func smokeNpubWorldClient(t *testing.T, handler http.Handler, pubkey string, method string) {
	t.Helper()
	path := os.Getenv("NOSTRMASH_NPUB_WORLD_RANKER")
	if path == "" {
		return
	}
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			calls.Add(1)
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	script := `
		import {pathToFileURL} from 'node:url';
		import assert from 'node:assert/strict';
		const {Ranker} = await import(pathToFileURL(process.argv[1]));
		const [url, pubkey, method, hubDegree] = process.argv.slice(2);
		const ranker = new Ranker();
		if (method === 'search') {
			const first = await ranker.searchPubkeys(url, {query:pubkey, limit:1});
			assert.equal(first.results[0].pubkey, pubkey);
			assert.equal(ranker.capabilities(url)['/search/pubkeys'].length, 1);
			assert.deepEqual(await ranker.searchPubkeys(url, {query:pubkey, limit:1}), first);
		} else if (method === 'followers') {
			const first = await ranker.followers(url, {pubkey, limit:1});
			assert.equal(first.results[0].pubkey, 'a'.repeat(64));
			assert.equal(first.total, 3);
			assert.ok(first.ttl > 0 && first.ttl <= 60);
			assert.equal(ranker.capabilities(url)['/followers'].length, 1);
			assert.deepEqual(await ranker.followers(url, {pubkey, limit:1}), first);
		} else if (method.startsWith('audience-') || method.startsWith('observed-')) {
			const first = await ranker.statsPubkey(url, {pubkey});
			assert.equal(first.pubkey, pubkey);
			assert.equal(first.followers, method.endsWith('-hub') ? Number(hubDegree) : 0);
			assert.equal(first.follows, undefined);
			assert.ok(Number.isInteger(first.ttl) && first.ttl > 0 && first.ttl <= (method.startsWith('observed-') ? 60 : 29));
			assert.deepEqual(await ranker.statsPubkey(url, {pubkey}), first);
		} else {
			const first = await ranker.statsPubkey(url, {pubkey});
			assert.equal(first.pubkey, pubkey);
			assert.ok(Number.isInteger(first.ttl) && first.ttl > 0 && first.ttl <= 60);
			assert.equal((ranker.capabilities(url)['/search/pubkeys'] ?? []).length, 0);
			assert.deepEqual(await ranker.statsPubkey(url, {pubkey}), first);
			const batch = await ranker.rankPubkeys(url, {pubkeys:[pubkey], limit:1});
			assert.equal(batch.results[0].pubkey, pubkey);
			assert.equal(batch.results[0].rank, first.rank);
			assert.ok(Number.isInteger(batch.ttl) && batch.ttl > 0 && batch.ttl <= 60);
		}
	`
	wantCalls := int32(1)
	if method == "scores" {
		wantCalls = 2
	}
	cmd := exec.CommandContext(ctx, "node", "--input-type=module", "-e", script, path, server.URL, pubkey, method, strconv.Itoa(audienceFixtureHubDegree))
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("npub.world client %s failed: %v\n%s", method, err, output)
	}
	if got := calls.Load(); got != wantCalls {
		t.Fatalf("npub.world %s client sent %d POSTs, want %d with cache", method, got, wantCalls)
	}
}
