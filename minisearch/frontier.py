"""The queue of URLs to crawl: global dedup, per-domain queues and rate limits."""

import asyncio
import heapq
import time
from collections import deque
from dataclasses import dataclass
from hashlib import blake2b

from .urls import origin


@dataclass(frozen=True)
class Task:
    url: str
    host: str
    depth: int
    attempt: int = 0


class Frontier:
    """Hands out at most one URL per domain at a time, and never before the domain is due.

    A heap orders domains by the time they may next be contacted, so one slow or heavily
    rate-limited domain never holds up the others.
    """

    def __init__(self, max_per_host: int = 10_000):
        self.max_per_host = max_per_host
        self._seen: set[bytes] = set()
        self._queues: dict[str, deque[Task]] = {}
        self._host_total: dict[str, int] = {}
        self._due: dict[str, float] = {}
        self._ready: list[tuple[float, str]] = []  # domains with work that are not in flight
        self._in_flight: set[str] = set()
        self._cond = asyncio.Condition()
        self._closed = False

    @property
    def seen(self) -> int:
        return len(self._seen)

    async def add(self, url: str, depth: int) -> bool:
        """Queue a canonical URL unless it was ever queued before."""
        key = blake2b(url.encode(), digest_size=8).digest()
        if key in self._seen:
            return False
        host = origin(url)
        if self._host_total.get(host, 0) >= self.max_per_host:
            return False
        self._seen.add(key)
        self._host_total[host] = self._host_total.get(host, 0) + 1
        async with self._cond:
            self._push(Task(url, host, depth))
        return True

    def _push(self, task: Task) -> None:
        queue = self._queues.setdefault(task.host, deque())
        idle = not queue and task.host not in self._in_flight
        queue.append(task)
        if idle:
            heapq.heappush(self._ready, (self._due.get(task.host, 0.0), task.host))
            self._cond.notify()

    async def next(self) -> Task | None:
        """Wait for a URL that may be fetched now; None once the crawl is finished."""
        async with self._cond:
            while not self._closed:
                if self._ready:
                    wait = self._ready[0][0] - time.monotonic()
                    if wait <= 0:
                        _, host = heapq.heappop(self._ready)
                        self._in_flight.add(host)
                        return self._queues[host].popleft()
                    try:
                        async with asyncio.timeout(wait):
                            await self._cond.wait()
                    except TimeoutError:
                        pass
                elif self._in_flight:
                    await self._cond.wait()
                else:
                    self._closed = True
                    self._cond.notify_all()
            return None

    async def release(self, task: Task, not_before: float, retry: Task | None = None) -> None:
        """Finish a task; its domain may be contacted again at `not_before` (monotonic time)."""
        async with self._cond:
            host = task.host
            self._in_flight.discard(host)
            self._due[host] = not_before
            queue = self._queues[host]
            if retry:
                queue.appendleft(retry)
            if queue:
                heapq.heappush(self._ready, (not_before, host))
                self._cond.notify()
            elif not self._in_flight and not self._ready:
                self._cond.notify_all()  # nothing left: let every worker finish

    async def close(self) -> None:
        async with self._cond:
            self._closed = True
            self._cond.notify_all()
