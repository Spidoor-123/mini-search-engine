// Load test for the search API.
//   RATE=500  open model: 500 requests/s arrive no matter how slow the API is (use for latency)
//   VUS=32    closed model: 32 clients send as fast as they can (use for maximum throughput)
import http from "k6/http";
import { check } from "k6";
import { Rate, Trend } from "k6/metrics";

const BASE = __ENV.BASE_URL || "http://localhost:8000";
const DURATION = __ENV.DURATION || "30s";
const RATE = parseInt(__ENV.RATE || "0");
const VUS = parseInt(__ENV.VUS || "32");

const hitTime = new Trend("search_cache_hit", true);
const missTime = new Trend("search_cache_miss", true);
const suggestTime = new Trend("suggest", true);
const hitRate = new Rate("cache_hit_rate");
const foundRate = new Rate("found_results");

export const options = {
  scenarios: {
    search: RATE
      ? {
          executor: "constant-arrival-rate",
          rate: RATE,
          timeUnit: "1s",
          duration: DURATION,
          preAllocatedVUs: 50,
          maxVUs: 500,
        }
      : { executor: "constant-vus", vus: VUS, duration: DURATION },
  },
  thresholds: {
    http_req_failed: ["rate<0.001"],
    checks: ["rate>0.999"],
    // Guards against measuring an empty index, which would look very fast.
    found_results: ["rate>0.9"],
  },
  summaryTrendStats: ["avg", "med", "p(95)", "p(99)", "max"],
};

const WORDS = (
  "distributed systems inverted index log compaction consumer group message queue load " +
  "balancing consistent hashing leader election write ahead bloom filter garbage collection " +
  "event loop rate limiting cache eviction query planner vector clock binary search hash table " +
  "skip list priority merge sort dynamic programming graph traversal memory page fault thread " +
  "pool connection circuit breaker pressure backoff commit snapshot isolation quorum gossip " +
  "protocol service mesh container runtime server client request response data system node"
).split(" ");
const PHRASES = [
  "distributed systems", "inverted index", "log compaction", "consumer group", "load balancing",
  "consistent hashing", "leader election", "write ahead log", "bloom filter", "event loop",
];

const pick = (list, random = Math.random) => list[Math.floor(random() * list.length)];

// Small deterministic generator, so query number i is the same text in every client and run.
function seeded(seed) {
  let s = (seed * 2654435761) >>> 0;
  return () => {
    s = (s + 0x6d2b79f5) >>> 0;
    let t = Math.imul(s ^ (s >>> 15), s | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

// Query popularity is roughly Zipfian: a few queries are very common, with a long tail.
const DISTINCT_QUERIES = 20000;
function nextQuery() {
  const rank = Math.floor(Math.pow(DISTINCT_QUERIES, Math.random()));
  const random = seeded(rank);
  if (random() < 0.15) return `"${pick(PHRASES, random)}" ${pick(WORDS, random)}`;
  const length = 1 + Math.floor(random() * 3);
  return Array.from({ length }, () => pick(WORDS, random)).join(" ");
}

export default function () {
  if (Math.random() < 0.2) {
    const prefix = pick(WORDS).slice(0, 1 + Math.floor(Math.random() * 4));
    const r = http.get(`${BASE}/suggest?q=${prefix}`, { tags: { name: "suggest" } });
    suggestTime.add(r.timings.duration);
    check(r, { "suggest ok": (r) => r.status === 200 });
    return;
  }
  const r = http.get(`${BASE}/search?q=${encodeURIComponent(nextQuery())}`, {
    tags: { name: "search" },
  });
  const hit = r.headers["X-Cache"] === "HIT";
  hitRate.add(hit);
  (hit ? hitTime : missTime).add(r.timings.duration);
  foundRate.add(r.json("total") > 0);
  check(r, { "search ok": (r) => r.status === 200 && r.json("total") !== undefined });
}
