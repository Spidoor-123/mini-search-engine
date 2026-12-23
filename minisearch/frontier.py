"""The queue of URLs to crawl, kept in Redis so that several crawlers can share one crawl.

It removes duplicates, keeps one queue per domain and enforces rate limits across all crawlers.
Every step is one Lua script, which Redis runs atomically. Keys, all under crawl:<id>:

  seen      set      hashes of all URLs ever queued
  counts    hash     domain -> number of URLs ever queued
  q:<host>  list     waiting URLs of one domain
  ready     zset     domains with work, scored by the time they may next be contacted
  due       hash     domain -> that time, remembered while the domain has no work
  inflight  hash     domain -> the task a crawler is working on
  content   hash     text hash -> URL published with this text
  full      string   set once the page limit is reached
  done      string   set once the crawl has finished
"""

import asyncio
from collections.abc import Iterable
from dataclasses import dataclass
from hashlib import blake2b

import orjson
from redis.asyncio import Redis

from .urls import origin

DONE_TTL = 3600  # a crawler that starts late learns that the crawl is over

NOW = """
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local function key(name) return KEYS[1] .. name end
"""

# ARGV: max URLs per domain, then (hash, host, task) for each URL.
ADD = (
    NOW
    + """
if redis.call('EXISTS', key('done')) == 1 then return -1 end
local added = 0
for i = 2, #ARGV, 3 do
  local hash, host, task = ARGV[i], ARGV[i + 1], ARGV[i + 2]
  local count = tonumber(redis.call('HGET', key('counts'), host) or 0)
  if count < tonumber(ARGV[1]) and redis.call('SADD', key('seen'), hash) == 1 then
    redis.call('HINCRBY', key('counts'), host, 1)
    redis.call('RPUSH', key('q:' .. host), task)
    -- A domain in flight is already in 'ready'; NX keeps its lease.
    redis.call('ZADD', key('ready'), 'NX', redis.call('HGET', key('due'), host) or 0, host)
    added = added + 1
  end
end
return added
"""
)

# ARGV: lease in ms. A claimed domain stays in 'ready', scored by the end of its lease. If the
# crawler dies, the lease runs out and the same task is handed to another one.
CLAIM = (
    NOW
    + """
local lease = tonumber(ARGV[1])
if redis.call('EXISTS', key('done')) == 1 then return {'done'} end
local host, at
if redis.call('EXISTS', key('full')) == 1 then
  -- Page limit reached: only finish what has been started.
  for _, h in ipairs(redis.call('HKEYS', key('inflight'))) do
    local s = tonumber(redis.call('ZSCORE', key('ready'), h) or 0)
    if not at or s < at then host, at = h, s end
  end
else
  local first = redis.call('ZRANGE', key('ready'), 0, 0, 'WITHSCORES')
  host, at = first[1], tonumber(first[2])
end
if not host then
  redis.call('SET', key('done'), 1)
  return {'finished'}
end
if at > now then return {'wait', at - now} end
local old = redis.call('HGET', key('inflight'), host)
local task
if old then
  task = string.sub(old, string.find(old, '|', 1, true) + 1)
else
  task = redis.call('LPOP', key('q:' .. host))
end
local token = redis.call('INCR', key('token')) .. '|' .. task
redis.call('HSET', key('inflight'), host, token)
redis.call('ZADD', key('ready'), now + lease, host)
return {'task', host, token}
"""
)

# ARGV: host, token, delay in ms, retry task or ''.
RELEASE = (
    NOW
    + """
local host = ARGV[1]
-- After an expired lease the domain belongs to another crawler.
if redis.call('HGET', key('inflight'), host) ~= ARGV[2] then return 0 end
redis.call('HDEL', key('inflight'), host)
local due = now + tonumber(ARGV[3])
redis.call('HSET', key('due'), host, due)
if ARGV[4] ~= '' then redis.call('LPUSH', key('q:' .. host), ARGV[4]) end
if redis.call('LLEN', key('q:' .. host)) > 0 then
  redis.call('ZADD', key('ready'), due, host)
else
  redis.call('ZREM', key('ready'), host)
end
return 1
"""
)

# ARGV: text hash, URL, page limit.
RESERVE = (
    NOW
    + """
local owner = redis.call('HGET', key('content'), ARGV[1])
if owner then
  -- The same URL again means that a crawler died before it finished publishing.
  return owner == ARGV[2] and 'ok' or 'duplicate'
end
local pages = redis.call('HLEN', key('content'))
if pages >= tonumber(ARGV[3]) then return 'full' end
redis.call('HSET', key('content'), ARGV[1], ARGV[2])
if pages + 1 >= tonumber(ARGV[3]) then redis.call('SET', key('full'), 1) end
return 'ok'
"""
)


@dataclass(frozen=True)
class Task:
    url: str
    host: str
    depth: int
    attempt: int = 0
    token: str = ""

    def encode(self) -> bytes:
        return orjson.dumps([self.url, self.depth, self.attempt])


class Frontier:
    def __init__(
        self,
        redis: Redis,
        crawl_id: str,
        max_pages: int = 1000,
        max_per_host: int = 10_000,
        lease: float = 120.0,
    ):
        self.redis = redis
        self.max_pages = max_pages
        self.max_per_host = max_per_host
        self.lease = lease
        self._prefix = f"crawl:{crawl_id}:"
        self._add = redis.register_script(ADD)
        self._claim = redis.register_script(CLAIM)
        self._release = redis.register_script(RELEASE)
        self._reserve = redis.register_script(RESERVE)
        self._turn = asyncio.Lock()  # one worker polls Redis, the others wait for their turn
        self._wake = asyncio.Event()
        self._finished = False

    async def add(self, urls: Iterable[tuple[str, int]]) -> bool:
        """Queue (canonical URL, depth) pairs never queued before. False: the crawl is over."""
        args: list = [self.max_per_host]
        for url, depth in urls:
            host = origin(url)
            digest = blake2b(url.encode(), digest_size=8).digest()
            args += [digest, host, Task(url, host, depth).encode()]
        if len(args) == 1:
            return True
        added = await self._add(keys=[self._prefix], args=args)
        if added > 0:
            self._wake.set()
        return added >= 0

    async def next(self) -> Task | None:
        """Wait for a URL that may be fetched now; None once the whole crawl is finished."""
        async with self._turn:
            while not self._finished:
                self._wake.clear()
                kind, *rest = await self._claim(keys=[self._prefix], args=[int(self.lease * 1000)])
                if kind == b"task":
                    host, token = rest
                    url, depth, attempt = orjson.loads(token.split(b"|", 1)[1])
                    return Task(url, host.decode(), depth, attempt, token.decode())
                if kind == b"wait":
                    # Other crawlers may add work at any time, so look again soon.
                    try:
                        async with asyncio.timeout(min(max(rest[0], 1) / 1000, 0.2)):
                            await self._wake.wait()
                    except TimeoutError:
                        pass
                    continue
                self._finished = True
                if kind == b"finished":
                    await self._clean_up()
            return None

    async def release(self, task: Task, delay: float, retry: Task | None = None) -> None:
        """Finish a task; its domain may be contacted again after `delay` seconds."""
        await self._release(
            keys=[self._prefix],
            args=[task.host, task.token, int(delay * 1000), retry.encode() if retry else b""],
        )
        self._wake.set()

    async def reserve(self, text: str, url: str) -> str:
        """Ask to publish a page: 'ok', 'duplicate' (text already published) or 'full'."""
        digest = blake2b(text.encode(), digest_size=16).digest()
        reply = await self._reserve(keys=[self._prefix], args=[digest, url, self.max_pages])
        return reply.decode()

    async def seen(self) -> int:
        return await self.redis.scard(self._prefix + "seen")

    async def _clean_up(self) -> None:
        hosts = await self.redis.hkeys(self._prefix + "counts")
        names = ["seen", "counts", "ready", "due", "inflight", "content", "full", "token"]
        keys = [self._prefix + n for n in names]
        keys += [f"{self._prefix}q:{h.decode()}" for h in hosts]
        for i in range(0, len(keys), 1000):
            await self.redis.unlink(*keys[i : i + 1000])
        await self.redis.expire(self._prefix + "done", DONE_TTL)
