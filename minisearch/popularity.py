"""Redis-backed result cache and query popularity, which also drives autocomplete."""

import asyncio
import hashlib
import logging
import time
from collections import Counter

from redis.asyncio import Redis
from redis.exceptions import RedisError

from .trie import SuggestTrie

log = logging.getLogger("popularity")

COUNTS_KEY = "queries"
MAX_TRACKED = 100_000  # least popular queries beyond this are forgotten
MAX_SUGGESTED = 20_000  # most popular queries loaded into the trie


class Breaker:
    """Redis is optional: after an error, skip it for a while instead of slowing every search."""

    def __init__(self, cooldown: float = 5.0):
        self.cooldown = cooldown
        self._until = 0.0

    @property
    def open(self) -> bool:
        return time.monotonic() < self._until

    def trip(self, error: Exception) -> None:
        log.warning("Redis unavailable, continuing without it: %r", error)
        self._until = time.monotonic() + self.cooldown


class ResultCache:
    def __init__(self, redis: Redis, breaker: Breaker, ttl: int):
        self.redis = redis
        self.breaker = breaker
        self.ttl = ttl

    @staticmethod
    def key(index_version: str, query: str, page: int, size: int) -> str:
        # The index version is part of the key, so new content makes old entries unreachable.
        digest = hashlib.sha1(f"{index_version}|{page}|{size}|{query}".encode()).hexdigest()
        return f"result:{digest}"

    async def get(self, key: str) -> bytes | None:
        if self.breaker.open:
            return None
        try:
            return await self.redis.get(key)
        except RedisError as error:
            self.breaker.trip(error)
            return None

    async def set(self, key: str, value: bytes) -> None:
        if self.breaker.open:
            return
        try:
            await self.redis.set(key, value, ex=self.ttl)
        except RedisError as error:
            self.breaker.trip(error)


class QueryLog:
    """Counts queries in memory and exchanges the counts with Redis in the background.

    Searches never wait for this. Counts are shared by all API processes through Redis.
    """

    def __init__(self, redis: Redis, breaker: Breaker, min_suggest: int):
        self.redis = redis
        self.breaker = breaker
        self.min_suggest = min_suggest
        self.trie = SuggestTrie()
        self._pending: Counter[str] = Counter()
        self._counts: dict[str, int] = {}

    def record(self, query: str) -> None:
        if len(self._pending) < MAX_TRACKED or query in self._pending:
            self._pending[query] += 1

    def count(self, query: str) -> int:
        return self._counts.get(query, 0) + self._pending.get(query, 0)

    def suggest(self, prefix: str, limit: int) -> list[tuple[str, int]]:
        return self.trie.suggest(prefix, limit)

    async def _learn(self, counts: list[tuple[str, int]]) -> None:
        for i, (query, count) in enumerate(counts):
            self._counts[query] = count
            if count >= self.min_suggest:
                self.trie.set(query, count)
            if i % 100 == 99:
                await asyncio.sleep(0)  # let searches run in between

    async def push(self) -> None:
        """Add local counts to Redis and learn the new global totals."""
        if not self._pending or self.breaker.open:
            return
        batch, self._pending = self._pending, Counter()
        try:
            async with self.redis.pipeline(transaction=False) as pipe:
                for query, n in batch.items():
                    pipe.zincrby(COUNTS_KEY, n, query)
                totals = await pipe.execute()
        except RedisError as error:
            self.breaker.trip(error)
            self._pending += batch
            return
        await self._learn([(q, int(c)) for q, c in zip(batch, totals, strict=True)])

    async def pull(self) -> None:
        """Learn what other API processes have counted."""
        if self.breaker.open:
            return
        try:
            await self.redis.zremrangebyrank(COUNTS_KEY, 0, -MAX_TRACKED - 1)
            rows = await self.redis.zrevrange(COUNTS_KEY, 0, MAX_SUGGESTED - 1, withscores=True)
        except RedisError as error:
            self.breaker.trip(error)
            return
        if len(self._counts) > MAX_TRACKED:
            self._counts.clear()
        known = self._counts
        changed = [(q.decode(), int(c)) for q, c in rows]
        await self._learn([(q, c) for q, c in changed if known.get(q) != c])
