"""A generated web of linked pages, so the pipeline can be loaded without bothering real sites.

One server answers for many host names (site0.demo, site1.demo, ...). Every page is derived from
its number, so each run produces the same corpus. It also serves the awkward cases a crawler
meets: robots.txt rules, tracking parameters, redirects, duplicate pages and noindex.
"""

import os
import random

from aiohttp import web

SITES = int(os.environ.get("DEMO_SITES", "32"))
PAGES = int(os.environ.get("DEMO_PAGES", "20000"))

TOPICS = [
    "distributed systems", "inverted index", "log compaction", "consumer group", "message queue",
    "load balancing", "consistent hashing", "leader election", "write ahead log", "bloom filter",
    "garbage collection", "event loop", "rate limiting", "cache eviction", "query planner",
    "garbage collector", "vector clock", "binary search", "hash table", "skip list",
    "priority queue", "merge sort", "dynamic programming", "graph traversal", "topological sort",
    "memory mapped file", "virtual memory", "page fault", "context switch", "thread pool",
    "connection pool", "circuit breaker", "back pressure", "exponential backoff",
    "two phase commit", "snapshot isolation", "quorum read", "gossip protocol", "service mesh",
    "container runtime",
]  # fmt: skip
COMMON = (
    "the of and to a in is for that with on as are by this it from or an be can data system "
    "server client request response time when each more than one first then which other between "
    "example value node process result stored large small fast slow read write key number"
).split()
SYLLABLES = "ba co di fu ga hi jo ka le mi no pu ra se ti vo wa xe yu zo".split()
_rng = random.Random(42)
RARE = ["".join(_rng.choices(SYLLABLES, k=_rng.randint(2, 4))) for _ in range(30_000)]
# Word frequencies follow Zipf's law, like natural language.
VOCAB = COMMON + [w for t in TOPICS for w in t.split()] + RARE
CUMULATIVE = []
_total = 0.0
for _i in range(len(VOCAB)):
    _total += 1 / (_i + 10)
    CUMULATIVE.append(_total)


def link(n: int) -> str:
    return f"http://site{n % SITES}.demo/page/{n}"


def render(n: int) -> str:
    rng = random.Random(n)
    topics = rng.sample(TOPICS, 2)
    words = rng.choices(VOCAB, cum_weights=CUMULATIVE, k=rng.randint(80, 500))
    for topic in topics * rng.randint(1, 4):
        words.insert(rng.randrange(len(words)), topic)
    body = " ".join(words)
    # A tree guarantees that every page is reachable; random links make the graph realistic.
    targets = [c for c in range(4 * n + 1, 4 * n + 5) if c < PAGES]
    targets += [rng.randrange(PAGES) for _ in range(6)]
    links = [f'<a href="{link(t)}">{t}</a>' for t in targets]
    links += [
        f'<a href="{link(targets[-1])}?utm_source=demo#top">tracked</a>',
        f'<a href="/old/{n}">moved</a>',
        f'<a href="/private/{n}">private</a>',
        f'<a href="/copy/{n % 50 * SITES + n % SITES}">copy</a>',
    ]
    return (
        f"<!doctype html><title>{topics[0]} and {topics[1]} {n}</title>"
        f"<script>ignored()</script><h1>{topics[0]}</h1><p>{body}</p>{' '.join(links)}"
    )


async def page(request: web.Request) -> web.Response:
    n = int(request.match_info["n"])
    if n >= PAGES:
        raise web.HTTPNotFound()
    return web.Response(text=render(n), content_type="text/html")


async def moved(request: web.Request) -> web.Response:
    raise web.HTTPMovedPermanently(f"/page/{request.match_info['n']}")


async def robots(request: web.Request) -> web.Response:
    return web.Response(text="User-agent: *\nDisallow: /private/\n")


async def private(request: web.Request) -> web.Response:
    return web.Response(
        text="forbiddenmarker: no crawler should index this", content_type="text/html"
    )


def create_app() -> web.Application:
    app = web.Application()
    app.add_routes(
        [
            web.get(r"/page/{n:\d+}", page),
            web.get(r"/copy/{n:\d+}", page),
            web.get(r"/old/{n:\d+}", moved),
            web.get(r"/private/{n:\d+}", private),
            web.get("/robots.txt", robots),
        ]
    )
    return app


if __name__ == "__main__":
    web.run_app(create_app(), port=80, access_log=None)
