# Mini Search Engine

A small distributed search engine in Python. A polite asyncio crawler publishes pages to Kafka,
indexer workers build a sharded, compressed inverted index, and a FastAPI service answers BM25 and
phrase queries with a Redis cache and autocomplete.

```mermaid
flowchart LR
    web((Websites)) --> crawler[Crawler] --> kafka[[Kafka]] --> indexers[Indexer workers]
    indexers --> index[(Sharded index)] --> api[FastAPI]
    redis[(Redis)] <--> api <--> user((User))
```

**[How it works: architecture, APIs, system design and ERD](docs/DESIGN.md)**

## Features

- **Crawler:** any number of processes share one crawl through Redis, and a crashed crawl resumes
  where it stopped. Keeps one rate limit per domain, respects `robots.txt` and `Crawl-delay`,
  removes duplicate URLs and duplicate content, and refuses private network addresses.
- **Indexing:** Kafka consumer workers, one shard per partition. Pages take effect exactly once,
  even when a worker crashes.
- **Index:** immutable segments with gap and variable-byte compressed posting lists, merged in the
  background.
- **Search:** BM25 with statistics across all shards, title boost, word variants, exact phrase
  queries, and "did you mean" for typos.
- **Autocomplete:** a trie ranked by how often each query was searched.
- **Cache:** Redis stores the results of popular queries. Search keeps working without it.

## Run it

You need Docker with about 4 GB of free memory.

```sh
docker compose up -d --build
```

Crawl something. `books.toscrape.com` is a site made for practicing crawling:

```sh
docker compose run --rm crawler https://books.toscrape.com --max-pages 100
```

Then open <http://localhost:8000>. Interactive API documentation is at <http://localhost:8000/docs>.

```sh
curl "http://localhost:8000/search?q=mystery"
curl "http://localhost:8000/suggest?q=my"
curl "http://localhost:8000/stats"
```

To speed up a crawl of many domains, run more crawlers with the same `--crawl-id`. The same command
also resumes a crawl that was interrupted:

```sh
docker compose run -d crawler https://books.toscrape.com --crawl-id books
```

More indexer workers can be added while it runs, up to one per shard:

```sh
docker compose up -d --scale indexer=4 --no-recreate
```

`docker compose down` stops everything and keeps the data; add `-v` to delete the data too.

## Measured results

Everything ran on one laptop (AMD Ryzen 7 7445HS, 16 GB RAM, Docker Desktop on Windows), including
the k6 load generator, so these numbers show relative effects rather than server capacity. The
corpus is 20,000 generated pages with 6.4 million words in 4 shards. The API ran as 4 processes.
The k6 traffic is 80% searches and 20% suggestions, with Zipf-like query popularity.

| Load | Cache | Throughput | p50 | p95 | p99 |
|---|---|---|---|---|---|
| 32 clients, as fast as possible | off | 1,439 req/s | 20.0 ms | 43.4 ms | 55.2 ms |
| 32 clients, as fast as possible | on | **3,122–3,250 req/s** | 8.2–8.4 ms | 23.1–23.4 ms | 33–34 ms |
| 500 req/s, fixed | off | 500 req/s | 2.9–3.0 ms | 5.2–5.8 ms | 8.6–10.3 ms |
| 500 req/s, fixed | on | 500 req/s | 1.5 ms | 5.3–5.4 ms | **7.6–8.2 ms** |
| 1,000 req/s, fixed | on | 999–1,000 req/s | 1.4–1.5 ms | 5.7–10.3 ms | 10–45 ms |

No request failed. Ranges cover two runs. Each run lasted 15 seconds on mains power, and cached runs
started with an empty Redis; 73% to 87% of searches were then served from it.

- **Garbage collection pauses:** the first version of the API was tested side by side with this one,
  without the cache. Maximum throughput was about the same, but at 500 req/s p99 fell from 59–92 ms
  to 11 ms. The likely reason is that the index is now kept out of Python's garbage collector, whose
  full collections paused each API process for about 74 ms.
- **Crawling:** 293 pages/s with one crawler and 500 pages/s with two sharing the crawl, with rate
  limiting turned off for the generated site. An earlier version with its queue in memory reached
  504 pages/s with one crawler, but could not share or resume a crawl.
- **Compression:** posting lists take 22 MB instead of 66 MB as plain 32-bit integers (3.0×).
- **Crawler crash:** two crawlers shared a crawl of 20,000 pages, and one was killed with `kill -9`
  after 15 seconds. The other finished it, and the index held exactly 20,000 pages.
- **Indexer crash:** one of two indexer workers was killed with `kill -9` while the index was being
  rebuilt from Kafka. The other took over its shards, and the finished index returned the same
  totals and scores for 14 test queries as before.

### Run the load test yourself

```sh
docker compose up -d --build
docker compose up -d demo-site
docker compose run --rm crawler http://site0.demo/page/0 --max-pages 20000 --max-pages-per-host 100000 --max-depth 50 --delay 0 --follow-external --allow-private
```

`RATE` sends a fixed number of requests per second, which is the right way to measure latency. `VUS`
sets a number of clients that send as fast as they can, which measures maximum throughput.

```sh
docker compose run --rm -e RATE=500 -e DURATION=20s k6
docker compose run --rm -e VUS=32 -e DURATION=20s k6
```

## Development

Needs [uv](https://docs.astral.sh/uv/). The unit tests do not need Docker.

```sh
uv sync
uv run pytest
uv run ruff check .
```

| Path | Contents |
|---|---|
| `minisearch/` | All services |
| `tests/` | Unit tests. GitHub Actions also runs the full pipeline |
| `loadtest/search.js` | k6 load test |
| `docs/DESIGN.md` | How it works |

## Configuration

Set these as environment variables or in a `.env` file next to `compose.yaml`.

| Variable | Default | Meaning |
|---|---|---|
| `NUM_SHARDS` | 4 | Shards and Kafka partitions. Changing it requires `docker compose down -v` |
| `API_WORKERS` | 4 | API processes |
| `API_PORT` | 8000 | Port on this machine |
| `CACHE_ENABLED` | 1 | `0` turns the result cache off |
