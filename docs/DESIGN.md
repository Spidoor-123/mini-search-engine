# How the Mini Search Engine works

A crawler downloads web pages and puts them on a Kafka queue. Indexer workers read the queue and
build a search index split into shards. A FastAPI service answers searches from that index, with
Redis in front of it for popular queries.

1. [Architecture](#1-architecture)
2. [What happens to a page](#2-what-happens-to-a-page)
3. [What happens to a search](#3-what-happens-to-a-search)
4. [API reference](#4-api-reference)
5. [Data model (ERD)](#5-data-model-erd)
6. [System design decisions](#6-system-design-decisions)
7. [What happens when something fails](#7-what-happens-when-something-fails)
8. [Limits, and how to go beyond them](#8-limits-and-how-to-go-beyond-them)

## 1. Architecture

```mermaid
flowchart LR
    web((Websites)) --> crawler[Crawlers<br/>asyncio, 1 or more]
    crawler <-- URL queue --> redis
    crawler -- pages --> kafka[[Kafka topic 'pages'<br/>1 partition = 1 shard]]
    kafka -- partitions 0, 1 --> ix1[Indexer worker 1]
    kafka -- partitions 2, 3 --> ix2[Indexer worker 2]
    ix1 --> index[(Sharded index<br/>files on a volume)]
    ix2 --> index
    index -- read only --> api[FastAPI service<br/>4 processes]
    api <-- results, query counts --> redis[(Redis)]
    user((User)) <-- search, suggest --> api
```

| Part | Job | Code |
|---|---|---|
| Crawler | Fetch pages politely, extract text and links, publish pages | `crawler.py`, `frontier.py`, `urls.py` |
| Kafka | Hold pages until they are indexed; divide the shards among workers | `kafka.py` |
| Indexer | Turn pages into compressed, searchable segments | `indexer.py`, `shard.py`, `segment.py`, `varbyte.py` |
| API | Rank results, suggest queries, serve the search page | `api.py`, `search.py`, `text.py`, `trie.py` |
| Redis | Hold the crawl queue, cache popular results, count queries | `frontier.py`, `popularity.py` |

The two halves never call each other. The crawler and indexers can stop, and search keeps working.
Search can be busy, and indexing carries on.

## 2. What happens to a page

```mermaid
sequenceDiagram
    participant C as Crawler
    participant S as Website
    participant K as Kafka
    participant I as Indexer
    participant D as Shard on disk
    C->>S: GET /robots.txt (once per domain)
    C->>S: GET /page, when the domain is due
    S-->>C: HTML
    C->>C: extract text and links, queue unseen links
    C->>K: publish to partition crc32(url) % shards
    K->>I: batch of pages
    I->>I: buffer up to 1000 pages or 2 seconds
    I->>D: write a new segment file
    I->>D: replace the manifest (segments + next offset)
    I->>K: commit the offset, for monitoring
```

1. **Pick a URL.** Each domain has its own queue in Redis. A sorted set holds the time at which each
   domain may be contacted next, so a slow domain never blocks the others. Any number of crawlers
   can take work from it, and rate limits hold across all of them.
2. **Be polite.** One request at a time per domain, at least 1 second apart by default. `robots.txt`
   rules, `Crawl-delay`, `nofollow`, `noindex` and `Retry-After` are respected.
3. **Avoid duplicates.** URLs are normalized (`HTTP://A.com:80/x?utm_source=y#z` becomes
   `http://a.com/x`) and each is fetched once. Pages with identical text are published once.
4. **Publish.** The URL decides the partition, so a page always goes to the same shard. A URL counts
   as done only once Kafka has confirmed the page.
5. **Index.** The worker splits the text into lowercase words and records, for every word, which
   documents contain it, how often, and at which positions. That is the *inverted index*.
6. **Make it searchable.** The buffer becomes an immutable *segment* file. API processes notice the
   new manifest within a second.

## 3. What happens to a search

```mermaid
sequenceDiagram
    participant U as User
    participant A as API
    participant R as Redis
    participant X as Index snapshot
    U->>A: GET /search?q=kafka "log compaction"
    A->>A: parse into terms and phrases
    A->>R: GET cached result
    alt cached
        R-->>A: result
    else not cached
        A->>X: search every shard
        X-->>A: best matches per segment
        A->>A: merge, keep the top 10, build snippets
        A->>R: store, if the query is popular
    end
    A-->>U: JSON
    A--)R: add query counts (background, once a second)
```

**Ranking.** Results are scored with BM25 (`k1 = 1.2`, `b = 0.75`):

```
score(doc) = Σ  idf(term) · tf · (k1 + 1) / (tf + k1 · (1 − b + b · length / average length))
```

In words: rare terms count more, repeating a term helps less each time, and long documents get no
unfair advantage. Term statistics are added up over all shards, so scores from different shards can
be compared directly.

Two things change how often a term counts as occurring (`tf`):

- A word in the **title** counts as two extra occurrences.
- **Word variants** share a stem: a search for `crawler` also finds `crawlers`, at 60% weight, so
  exact matches come first. Words in quotes are taken literally.

**Typos.** If a word is not in the index, the response suggests the closest known word, preferring
common ones: `kafak` gives `"did_you_mean": "kafka"`.

**Phrases.** `"log compaction"` requires the words side by side. For each word, the engine computes
where the phrase would have to start, then intersects those start positions.

**Autocomplete.** Queries that returned results are counted in Redis. Each API process keeps the
most popular ones in a trie, where every node stores its 10 best completions. A lookup only walks
the letters typed so far. Queries seen just once are never suggested, so one person's search is not
shown to others.

## 4. API reference

Interactive documentation is at `/docs` while the service runs.

### `GET /search`

| Parameter | Default | Meaning |
|---|---|---|
| `q` | required | Up to 256 characters. Bare words are ranked; `"quoted words"` must appear as a phrase |
| `page` | 1 | `page × size` may be at most 1000 |
| `size` | 10 | 1 to 50 |

```json
{
  "query": "kafka \"log compaction\"",
  "did_you_mean": null,
  "total": 42,
  "page": 1,
  "size": 10,
  "hits": [
    {
      "score": 7.1042,
      "url": "http://example.com/kafka",
      "title": "Kafka storage",
      "snippet": "… how <mark>log</mark> <mark>compaction</mark> works in <mark>Kafka</mark> …"
    }
  ]
}
```

`snippet` is escaped HTML that contains only `<mark>` tags. Response headers: `X-Cache` (`HIT` or
`MISS`) and `X-Took-Ms` (time spent in the service). Invalid requests get `400` or `422`.

### `GET /suggest`

`q` is the text typed so far, `limit` is 1 to 10 (default 8).

```json
{"suggestions": [{"query": "kafka log", "count": 31}, {"query": "kafka", "count": 12}]}
```

### Other endpoints

| Endpoint | Returns |
|---|---|
| `GET /stats` | Number of documents, shards, segments and postings, and the compression ratio |
| `GET /health` | `{"status": "ok"}` |
| `GET /` | The search page |

## 5. Data model (ERD)

There is no SQL database. This diagram shows the data that exists and where it lives.

```mermaid
erDiagram
    SHARD ||--|| MANIFEST : "is described by"
    SHARD ||--o{ PAGE_MESSAGE : "receives (Kafka)"
    MANIFEST ||--o{ SEGMENT : lists
    SEGMENT ||--|{ DOCUMENT : stores
    SEGMENT ||--|{ TERM : "has dictionary of"
    TERM ||--|{ POSTING : "occurs in"
    DOCUMENT ||--o{ POSTING : "is referenced by"
    CRAWL ||--|{ DOMAIN_QUEUE : "has (Redis)"
    DOMAIN_QUEUE ||--o{ PAGE_MESSAGE : "becomes"
    QUERY_COUNT ||--o{ CACHED_RESULT : "makes popular (Redis)"

    CRAWL {
        string crawl_id PK
        set seen "hashes of all known URLs"
        hash content "text hash to URL"
        string done "set when finished"
    }
    DOMAIN_QUEUE {
        string domain PK
        list tasks "URL, depth, attempt"
        int ready_at "next allowed contact, or end of lease"
        string in_flight "task being worked on"
    }
    PAGE_MESSAGE {
        string url PK "decides the partition"
        string title
        string text
        datetime fetched_at
    }
    SHARD {
        int number PK "same as the Kafka partition"
    }
    MANIFEST {
        int format "a new format triggers a rebuild"
        int epoch "changes with every new owner"
        int generation "changes with every update"
        int next_offset "next Kafka message to read"
        list segments "files and deleted doc ids"
    }
    SEGMENT {
        string file PK
        int num_docs
        int num_postings
        int num_tokens
    }
    DOCUMENT {
        int doc_id PK "local to the segment"
        string url UK
        string title
        string text
        int length
    }
    TERM {
        string term PK
        int document_frequency
    }
    POSTING {
        int doc_id FK "stored as gaps"
        int term_frequency
        list positions "stored as gaps"
    }
    QUERY_COUNT {
        string query PK
        int count "sorted set 'queries'"
    }
    CACHED_RESULT {
        string key PK "hash of query, page, size, index version"
        json body
        int ttl "300 seconds"
    }
```

**Compression.** Sorted numbers are stored as differences, using 7 bits per byte. Doc ids
`1000, 1003, 1010` become `1000, 3, 7`, which takes 4 bytes instead of 12.

## 6. System design decisions

| Decision | Why | Cost |
|---|---|---|
| Kafka between crawling and indexing | Either side can be slow, restarted or scaled alone; pages can be replayed | One more service to run |
| One partition per shard | Kafka's consumer group already assigns partitions and moves them when a worker dies, so no other coordination is needed | Changing the shard count means indexing again |
| Crawl queue in Redis, changed only by Lua scripts | Several crawlers can share one crawl, and each step happens completely or not at all | A network round trip per step |
| Leases on domains being crawled | If a crawler dies, its page is handed to another one | That page waits until the lease ends, about a minute |
| Kafka keeps the latest version of every page forever (log compaction) | The whole index can be rebuilt without crawling again | Disk space |
| Look up word variants when searching, not when indexing | Quoted phrases stay exact | A few more posting lists per word |
| Shard by document, not by term | A page is written to one place, and multi-word queries need no traffic between shards | Every query looks at every shard |
| Immutable segments, merged in the background | Readers need no locks, and a new file never disturbs a running search | Merging rewrites data; 8 similar-sized segments become one |
| Kafka offset saved inside the manifest | Index and offset change in one atomic rename, so each page takes effect exactly once | The offset in Kafka is only informational |
| Index version in the cache key | New pages make old cache entries unreachable at once; nothing has to be deleted | The cache starts cold after each index update |
| Cache only queries seen at least twice | One-off queries do not push popular ones out | The second request is still computed |
| Each API process keeps up to 64 MB of decoded posting lists | Searches with common words skip decompression | Cleared whenever the index changes |
| numpy for decoding and scoring | Whole posting lists are processed at once instead of in Python loops | Postings are not skipped early, as Lucene can |

## 7. What happens when something fails

| Failure | Result |
|---|---|
| A crawler dies | Its domains are released when their leases end, and the remaining crawlers continue. If none is left, start one with the same `--crawl-id` |
| An indexer dies | Kafka gives its shards to another worker, which resumes from the offset in each manifest. Unflushed pages are read again |
| A stalled indexer wakes up after losing its shard | It sees a newer epoch in the manifest and drops the shard instead of overwriting it |
| Crash in the middle of writing a segment | The file is not in the manifest, so it is ignored and later removed |
| The index format changes in a new version | Each shard is rebuilt from Kafka automatically |
| Redis is down | Crawling stops and can be resumed. Searches continue without cache; after an error Redis is skipped for 5 seconds |
| Kafka is down | Search is not affected; indexing resumes when Kafka returns |
| A message cannot be parsed | It is logged and skipped |
| `robots.txt` answers with a server error | The site is skipped, as RFC 9309 asks |

## 8. Limits, and how to go beyond them

- **The crawl queue lives in one Redis**, which is limited to 256 MB here. Very large crawls would
  need more memory, or several Redis servers with the domains divided among them.
- **API and indexers share a disk.** On several machines, each shard would get its own search
  servers, with the API sending every query to all of them and merging the answers.
- **Kafka and Redis run as single nodes** here. Production would use replicas.
- **Word variants are English only**, and follow simple rules: `crawler` finds `crawlers` but not
  `crawled`. Languages written without spaces, such as Chinese, would need their own tokenizer.
- **Ranking looks at text only**, not at links between pages (PageRank) or clicks.
