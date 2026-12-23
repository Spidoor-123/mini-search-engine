"""FastAPI search service. Stateless: run as many processes as you like on one index."""

import asyncio
import contextlib
import gc
import logging
import time
from collections.abc import Callable
from contextlib import asynccontextmanager
from dataclasses import asdict
from pathlib import Path
from typing import Annotated

import orjson
from fastapi import FastAPI, HTTPException, Query, Response
from fastapi.responses import FileResponse
from redis.asyncio import Redis

from .config import Settings
from .popularity import Breaker, QueryLog, ResultCache
from .search import IndexReader
from .text import parse_query

log = logging.getLogger("api")

MAX_RESULT_WINDOW = 1000
INDEX_HTML = Path(__file__).parent / "static" / "index.html"


def _settle_memory() -> None:
    """Take long-lived objects out of garbage collection.

    The autocomplete trie and the term dictionaries are hundreds of thousands of objects. Scanning
    them pauses the whole process for about 70 ms, which is most of the p99 latency.
    """
    gc.collect(1)
    gc.freeze()


async def _every(seconds: float, job: Callable) -> None:
    while True:
        await asyncio.sleep(seconds)
        try:
            await job()
        except Exception:
            log.exception("background job failed")


def create_app(settings: Settings | None = None, redis: Redis | None = None) -> FastAPI:
    settings = settings or Settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        client = redis or Redis.from_url(
            settings.redis_url, socket_timeout=0.25, socket_connect_timeout=0.25
        )
        breaker = Breaker()
        app.state.reader = await asyncio.to_thread(
            IndexReader, settings.index_dir, settings.num_shards
        )
        app.state.cache = ResultCache(client, breaker, settings.cache_ttl)
        app.state.queries = queries = QueryLog(client, breaker, settings.suggest_min_count)
        await queries.pull()
        gc.collect()
        _settle_memory()

        async def refresh():
            if await asyncio.to_thread(app.state.reader.refresh):
                _settle_memory()

        async def pull():
            await queries.pull()
            _settle_memory()

        jobs = [
            asyncio.create_task(_every(settings.refresh_seconds, refresh)),
            asyncio.create_task(_every(1.0, queries.push)),
            asyncio.create_task(_every(10.0, pull)),
        ]
        yield
        for job in jobs:
            job.cancel()
        await asyncio.gather(*jobs, return_exceptions=True)
        with contextlib.suppress(Exception):
            await queries.push()
        await client.aclose()

    app = FastAPI(title="Mini Search Engine", lifespan=lifespan)

    @app.get("/search")
    async def search(
        q: Annotated[str, Query(min_length=1, max_length=256)],
        page: Annotated[int, Query(ge=1)] = 1,
        size: Annotated[int, Query(ge=1, le=50)] = 10,
    ) -> Response:
        """Bare words are ranked with BM25; "quoted words" must appear as a phrase."""
        started = time.perf_counter()
        if page * size > MAX_RESULT_WINDOW:
            raise HTTPException(400, f"only the first {MAX_RESULT_WINDOW} results are available")
        query = parse_query(q)
        if not query.canonical:
            raise HTTPException(400, "the query contains no searchable words")

        state = app.state
        snapshot = state.reader.snapshot
        key = state.cache.key(snapshot.version, query.canonical, page, size)
        body = await state.cache.get(key) if settings.cache_enabled else None
        status = "HIT" if body else "MISS"
        if body is None:
            results = snapshot.search(query, size, (page - 1) * size)
            suggestion = None
            if results.unknown:
                suggestion = await asyncio.to_thread(snapshot.did_you_mean, query, results.unknown)
            body = orjson.dumps(
                {
                    "query": query.canonical,
                    "did_you_mean": suggestion,
                    "total": results.total,
                    "page": page,
                    "size": size,
                    "hits": [asdict(h) for h in results.hits],
                }
            )
            found = results.total > 0
            # One-off queries would only push popular ones out of the cache.
            popular = state.queries.count(query.canonical) + 1 >= settings.cache_min_count
            if settings.cache_enabled and found and popular:
                await state.cache.set(key, body)
        else:
            found = True  # only results with hits are cached
        if found and page == 1:
            state.queries.record(query.canonical)
        took = f"{(time.perf_counter() - started) * 1000:.2f}"
        return Response(
            body, media_type="application/json", headers={"X-Cache": status, "X-Took-Ms": took}
        )

    @app.get("/suggest")
    async def suggest(
        q: Annotated[str, Query(max_length=64)] = "",
        limit: Annotated[int, Query(ge=1, le=10)] = 8,
    ) -> Response:
        """Popular queries starting with `q`."""
        prefix = " ".join(q.lower().split())
        if prefix and q[-1].isspace():
            prefix += " "
        found = app.state.queries.suggest(prefix, limit)
        return Response(
            orjson.dumps({"suggestions": [{"query": s, "count": c} for s, c in found]}),
            media_type="application/json",
        )

    @app.get("/stats")
    async def stats() -> dict:
        snapshot = app.state.reader.snapshot
        segments = [v.segment for v in snapshot.views]
        postings = sum(s.num_postings for s in segments)
        tokens = sum(s.num_tokens for s in segments)
        compressed = sum(s.section_size("docs", "freqs", "pos") for s in segments)
        # As plain integers: doc id and frequency per posting, and every position.
        raw = 4 * (2 * postings + sum(s.num_positions for s in segments))
        return {
            "documents": snapshot.num_docs,
            "shards": snapshot.num_shards,
            "segments": len(segments),
            "postings": postings,
            "tokens": tokens,
            "postings_bytes": compressed,
            "postings_bytes_uncompressed": raw,
            "compression_ratio": round(raw / compressed, 2) if compressed else None,
            "suggestable_queries": len(app.state.queries.trie),
        }

    @app.get("/health")
    async def health() -> dict:
        return {"status": "ok"}

    @app.get("/", include_in_schema=False)
    async def home() -> FileResponse:
        return FileResponse(INDEX_HTML)

    return app
