import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { createRequire, registerHooks } from "node:module";
import { resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const backend = "http://127.0.0.1:18080";
const root = resolve(process.env.CUTOVER_SFS_SOURCE ?? "");
const deps = resolve(process.env.CUTOVER_SFS_DEPS ?? "");
const phase = process.argv[2];
assert.ok(process.env.GITHUB_ACTIONS === "true" && process.env.RUNNER_ENVIRONMENT === "github-hosted");
assert.ok(["cold", "recovered"].includes(phase));
assert.equal(process.env.TEST_REDIS_URL, "redis://localhost:6379/0");
const missingId = "7".repeat(64);
const partialId = "8".repeat(64);
const measuredPubkey = "9".repeat(64);
const zeros = { reaction_count: 0, reply_count: 0, repost_count: 0, zap_count: 0, zap_msats: 0 };
const require = createRequire(resolve(deps, "package.json"));
const Redis = require("ioredis");
const redis = new Redis("redis://127.0.0.1:6379/1", { maxRetriesPerRequest: 1 });
const trust = new Redis("redis://127.0.0.1:6379/0", { maxRetriesPerRequest: 1 });
const oldRankKey = "nm-rehearsal-old:trust:active_snapshot";
const newRankKey = "nm-rehearsal-fresh:trust:active_snapshot";
let responseMode = "passthrough";
let matchingRedisRead = false;
const savedObservations = [];

function sendJson(res, status, value) {
  res.writeHead(status, { "content-type": "application/json" });
  res.end(JSON.stringify(value));
}

const proxy = createServer(async (req, res) => {
  try {
    if (responseMode === "offline") {
      req.socket.destroy();
      return;
    }
    if (responseMode === "partial" && req.url.startsWith(`/api/v1/notes/${partialId}/summary`)) {
      sendJson(res, 200, { event: { id: partialId }, partial: true, counts: zeros });
      return;
    }
    if (responseMode === "partial" && req.url === `/api/v1/events/${partialId}/counts`) {
      sendJson(res, 503, { error: { code: "feature_unavailable" } });
      return;
    }
    if (["partial", "unknown", "ready"].includes(responseMode) && req.url.startsWith(`/api/v1/users/${measuredPubkey}/summary`)) {
      sendJson(res, 200, { pubkey: measuredPubkey, partial: responseMode === "partial",
        stats: { follower_count: 0, availability: responseMode === "ready" ? "ready" : "unknown" } });
      return;
    }
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const response = await fetch(backend + req.url, { method: req.method,
      ...(chunks.length && { body: Buffer.concat(chunks), headers: { "content-type": "application/json" } }) });
    res.writeHead(response.status, { "content-type": "application/json" });
    res.end(await response.text());
  } catch {
    sendJson(res, 502, { error: { code: "fixture_upstream_unavailable" } });
  }
});
proxy.listen(0, "127.0.0.1");
await once(proxy, "listening");

// Keep the real SmartFlowSocial adapters, HTTP client, parsers and JSON cache.
// Substitute application startup, telemetry, external fallback and the write
// sink so this process can only contact disposable services.
Object.assign(globalThis, { cutoverSfs: {
  env: { NODE_ENV: "development", NOSTRMASH_BASE_URL: `http://127.0.0.1:${proxy.address().port}` },
  redis,
  native: null,
  observations: savedObservations,
} });
const seams = new Map([
  ["~/lib/env.server", "export const env=globalThis.cutoverSfs.env"],
  ["~/lib/error-logger.server", "export const logWarning=()=>{},logError=()=>{}"],
  ["~/lib/sentry.server", "export const withSentrySpan=(_,run)=>run()"],
  ["~/infra/queue", "export const redis=globalThis.cutoverSfs.redis"],
  ["~/lib/metrics/cache-metrics.server", "export const recordRedisCacheLatency=()=>{},recordRedisCacheRequest=()=>{}"],
  ["./read-metrics.server", "export const recordReadCacheResult=()=>{}"],
  ["./read-service.server", "export const readNostrUpstreamsFromEnv=async (...args)=>({messages:await globalThis.cutoverSfs.native(...args)??[]})"],
  ["./data/follower-history.server", "export const saveFollowerObservation=async (...args)=>globalThis.cutoverSfs.observations.push(args)"],
]);
registerHooks({ resolve(specifier, context, next) {
  const seam = seams.get(specifier);
  if (seam !== undefined) return { url: `data:text/javascript,${encodeURIComponent(seam)}`, shortCircuit: true };
  if (specifier === "zod") return next(specifier, { ...context, parentURL: pathToFileURL(resolve(deps, "package.json")).href });
  const base = specifier.startsWith("~/") ? resolve(root, "app", specifier.slice(2)) :
    specifier.startsWith(".") && context.parentURL?.startsWith("file:") ? fileURLToPath(new URL(specifier, context.parentURL)) : null;
  if (base && existsSync(`${base}.ts`)) return next(pathToFileURL(`${base}.ts`).href, context);
  return next(specifier, context);
} });
const feature = (path) => import(pathToFileURL(resolve(root, "app/features", path)).href);

try {
  const api = await feature("nostrmash/api.server.ts");
  globalThis.cutoverSfs.native = (await feature("nostrmash/native-frames.server.ts")).tryNativePrimalFrames;
  const { createPostAnalyticsSource } = await feature("analytics/post-analytics-source.server.ts");
  const { captureFollowerObservation } = await feature("analytics/audience-history.server.ts");
  const { readCacheKey } = await feature("cache/cache-policy.ts");
  const { fetchFromCache } = await feature("cache/primalCache.server.ts");
  const source = createPostAnalyticsSource({ timeoutMs: 1200 });
  const pubkey = process.env.CUTOVER_FIXTURE_PUBKEY;
  assert.match(pubkey ?? "", /^[a-f0-9]{64}$/);
  // The actual client points at the new NostrMash namespace. Its own Redis
  // cache and business queue are independent of rank data in the old epoch.
  const businessKey = "bull:publishing:synthetic-scheduled-post";
  const businessValue = "signed fixture stays scheduled";
  await redis.set(businessKey, businessValue, "NX");
  assert.equal(await trust.get(oldRankKey), "synthetic-previous-epoch");
  assert.equal(await trust.get(newRankKey), null);
  assert.equal(await redis.get(oldRankKey), null);
  if (phase === "cold") {
    assert.deepEqual(await source.readSnapshot(missingId), { status: "missing" });
    const index = await api.readCanonicalIndexBatch([missingId]);
    assert.equal(index.get(missingId), null);
    responseMode = "partial";
    assert.deepEqual(await source.readSnapshot(partialId), { status: "unavailable" });
    await captureFollowerObservation("business-fixture", measuredPubkey);
    responseMode = "unknown";
    await captureFollowerObservation("business-fixture", measuredPubkey);
    assert.equal(savedObservations.length, 0);
    responseMode = "ready";
    await captureFollowerObservation("business-fixture", measuredPubkey);
    assert.equal(savedObservations.length, 1);
    assert.equal(savedObservations[0][1], 0);
    responseMode = "offline";
    assert.equal(await source.listAuthorPage(pubkey, "notes", null), null);
    assert.deepEqual(await source.readSnapshot(missingId), { status: "unavailable" });
    console.log("SFS cold: missing and partial stay unknown; ready zero recorded; disconnect stays unavailable.");
  } else {
    const id = process.env.CUTOVER_REHEARSAL_EVENT_ID;
    assert.match(id ?? "", /^[a-f0-9]{64}$/);
    const recovered = await api.nostrmashRead("/api/v1/search/notes?sort=latest&q=forest%20recovery%20rehearsal");
    assert.equal(recovered?.status, 200);
    assert.ok(JSON.stringify(recovered?.body).includes(id));
    const page = await source.listAuthorPage(pubkey, "notes", null);
    assert.ok(page?.events.some((event) => event.nostrEventId === id), "author discovery excludes recovered event");
    const index = await api.readCanonicalIndexBatch([id, missingId]);
    assert.equal(index.get(id)?.counts.reactionCount, 0);
    assert.equal(index.get(missingId), null);
    const query = { requestType: "events", params: { event_ids: [id] } };
    const key = readCacheKey(query);
    const frames = await fetchFromCache(query.requestType, query.params);
    assert.ok(JSON.stringify(frames).includes(id));
    matchingRedisRead = await redis.get(key) !== null;
    assert.ok(matchingRedisRead, "recovered SFS page was not cached by the real client");
    responseMode = "offline";
    assert.deepEqual(await fetchFromCache(query.requestType, query.params), frames);
    console.log("SFS recovered: signed note found by search and author discovery, measured zero preserved, real Redis cache read verified.");
  }
  assert.equal(await redis.get(businessKey), businessValue);
  assert.equal(await trust.get(oldRankKey), "synthetic-previous-epoch");
  console.log("SFS business queue fixture and old rank namespace preserved.");
} finally {
  proxy.closeAllConnections();
  await new Promise((done) => proxy.close(done));
  await Promise.all([redis.quit(), trust.quit()]);
}
