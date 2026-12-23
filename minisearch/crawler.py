"""Concurrent, polite web crawler that publishes pages to Kafka.

Several crawlers started with the same --crawl-id work on one crawl together.
"""

import argparse
import asyncio
import logging
import re
import socket
import time
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from urllib.parse import urljoin

import aiohttp
import orjson
from aiohttp.abc import AbstractResolver
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from protego import Protego
from redis.asyncio import Redis
from selectolax.lexbor import LexborHTMLParser
from yarl import URL

from .config import Settings
from .frontier import Frontier, Task
from .kafka import MAX_MESSAGE_BYTES, ensure_topic
from .shard import shard_for
from .urls import canonicalize, is_public_address

log = logging.getLogger("crawler")

USER_AGENT = "MiniSearchBot/0.1"
MAX_BODY = 2 * 1024 * 1024
MAX_ROBOTS = 512 * 1024
MAX_TEXT = 200_000
MAX_ATTEMPTS = 3
REDIRECTS = {301, 302, 303, 307, 308}
RETRY_STATUS = {429, 500, 502, 503, 504}
META_CHARSET = re.compile(rb"<meta[^>]+charset=[\"']?([\w-]+)", re.IGNORECASE)


@dataclass(frozen=True)
class CrawlConfig:
    seeds: list[str]
    concurrency: int = 64
    delay: float = 1.0  # seconds between requests to one domain, unless robots.txt asks for more
    max_pages: int = 1000
    max_depth: int = 5
    max_pages_per_host: int = 10_000
    follow_external: bool = False
    allow_private: bool = False
    timeout: float = 15.0

    @property
    def lease(self) -> float:
        """Longer than any page can take, including reading robots.txt with all its retries."""
        return 10 + (MAX_ATTEMPTS + 1) * (self.timeout + self.delay)


@dataclass
class Page:
    url: str
    title: str
    text: str
    links: list[str] = field(default_factory=list)
    index: bool = True


def parse_page(url: str, body: bytes, charset: str | None) -> Page:
    if not charset and (m := META_CHARSET.search(body[:2048])):
        charset = m[1].decode()
    try:
        markup = body.decode(charset or "utf-8", errors="replace")
    except LookupError:
        markup = body.decode("utf-8", errors="replace")
    tree = LexborHTMLParser(markup)

    directives = set()
    for meta in tree.css("meta[name][content]"):
        if (meta.attributes.get("name") or "").lower() in ("robots", "minisearchbot"):
            content = (meta.attributes.get("content") or "").lower()
            directives |= {d.strip() for d in content.split(",")}
    if "none" in directives:
        directives |= {"noindex", "nofollow"}

    links = []
    if "nofollow" not in directives:
        base_tag = tree.css_first("base[href]")
        base = urljoin(url, (base_tag.attributes.get("href") or "").strip()) if base_tag else url
        for a in tree.css("a[href]"):
            if "nofollow" in (a.attributes.get("rel") or "").lower().split():
                continue
            if link := canonicalize(a.attributes.get("href") or "", base):
                links.append(link)

    title_tag = tree.css_first("title")
    title = " ".join(title_tag.text().split())[:300] if title_tag else ""
    for node in tree.css("script, style, noscript, template, nav, footer, svg"):
        node.decompose()
    text = " ".join(tree.body.text(separator=" ").split())[:MAX_TEXT] if tree.body else ""
    return Page(url, title, text, list(dict.fromkeys(links)), "noindex" not in directives)


class PublicOnlyResolver(AbstractResolver):
    """Stops links on crawled pages from steering the crawler into the local network."""

    def __init__(self):
        self._inner = aiohttp.ThreadedResolver()

    async def resolve(self, host, port=0, family=socket.AF_INET):
        found = await self._inner.resolve(host, port, family)
        public = [r for r in found if is_public_address(r["host"])]
        if not public:
            raise OSError(f"{host} does not resolve to a public address")
        return public

    async def close(self):
        await self._inner.close()


def retry_after(value: str | None, default: float) -> float:
    """Parse a Retry-After header: seconds or an HTTP date. Capped at five minutes."""
    if not value:
        return default
    try:
        seconds = float(value)
    except ValueError:
        try:
            seconds = (parsedate_to_datetime(value) - datetime.now(UTC)).total_seconds()
        except (ValueError, TypeError):
            return default
    return min(max(seconds, default), 300.0)


class Crawler:
    def __init__(
        self, config: CrawlConfig, publish: Callable[[Page], Awaitable[None]], frontier: Frontier
    ):
        self.config = config
        self.publish = publish
        self.frontier = frontier
        self.stats: Counter[str] = Counter()
        self._robots: dict[str, Protego | None] = {}  # None: everything is disallowed
        self._hosts: set[str] = set()

    async def run(self) -> Counter[str]:
        cfg = self.config
        seeds = [u for s in cfg.seeds if (u := canonicalize(s))]
        if not seeds:
            raise ValueError("no valid seed URL")
        self._hosts = {URL(u).host for u in seeds}
        connector = aiohttp.TCPConnector(
            limit=cfg.concurrency,
            resolver=aiohttp.ThreadedResolver() if cfg.allow_private else PublicOnlyResolver(),
        )
        async with aiohttp.ClientSession(
            connector=connector,
            headers={"User-Agent": USER_AGENT, "Accept": "text/html,application/xhtml+xml"},
            timeout=aiohttp.ClientTimeout(total=cfg.timeout),
            cookie_jar=aiohttp.DummyCookieJar(),
        ) as session:
            self.session = session
            if not await self._enqueue(seeds, 0):
                log.warning("this crawl has already finished")
                return self.stats
            progress = asyncio.create_task(self._report())
            try:
                async with asyncio.TaskGroup() as group:
                    for _ in range(cfg.concurrency):
                        group.create_task(self._worker())
            finally:
                progress.cancel()
        return self.stats

    async def _report(self) -> None:
        while True:
            await asyncio.sleep(5)
            log.info("progress: %s, %d URLs known", dict(self.stats), await self.frontier.seen())

    def _in_scope(self, url: str) -> bool:
        host = URL(url).host
        return (self.config.follow_external or host in self._hosts) and (
            self.config.allow_private or is_public_address(host)
        )

    async def _enqueue(self, urls: list[str], depth: int) -> bool:
        if depth > self.config.max_depth:
            return True
        return await self.frontier.add((u, depth) for u in urls if self._in_scope(u))

    async def _worker(self) -> None:
        while task := await self.frontier.next():
            delay, retry = self.config.delay, None
            try:
                delay, retry = await self._process(task)
            except (
                aiohttp.ClientError,
                KafkaError,
                TimeoutError,
                OSError,
                ValueError,
            ) as error:
                log.debug("%s failed: %r", task.url, error)
                self.stats["errors"] += 1
                if task.attempt + 1 < MAX_ATTEMPTS:
                    delay = max(delay, 2.0**task.attempt)
                    retry = replace(task, attempt=task.attempt + 1)
            await self.frontier.release(task, delay, retry)

    async def _read(self, response: aiohttp.ClientResponse, limit: int) -> bytes:
        body = bytearray()
        async for chunk in response.content.iter_chunked(65536):
            body += chunk
            if len(body) >= limit:
                break
        return bytes(body[:limit])

    async def _load_robots(self, host: str) -> Protego | None:
        """RFC 9309: a 4xx means no restrictions, a server error means stay away."""
        url = host + "/robots.txt"
        failures = redirects = 0
        while failures < MAX_ATTEMPTS and redirects <= 5:
            try:
                async with self.session.get(url, allow_redirects=False) as response:
                    if response.status in REDIRECTS:
                        redirects += 1
                        url = urljoin(url, response.headers.get("Location", ""))
                        # aiohttp does not call the resolver for literal addresses.
                        if self.config.allow_private or is_public_address(URL(url).host or ""):
                            continue
                        break
                    if response.status == 200:
                        body = await self._read(response, MAX_ROBOTS)
                        return Protego.parse(body.decode("utf-8", errors="replace"))
                    if response.status < 500 and response.status != 429:
                        return Protego.parse("")
            except (aiohttp.ClientError, TimeoutError, OSError, ValueError) as error:
                log.debug("%s failed: %r", url, error)
            failures += 1
            await asyncio.sleep(max(self.config.delay, 0.5))
        log.warning("cannot read %s, skipping the whole site", url)
        return None

    async def _process(self, task: Task) -> tuple[float, Task | None]:
        """Fetch one URL. Returns the delay before the domain's next request, and any retry."""
        if task.host not in self._robots:
            self._robots[task.host] = await self._load_robots(task.host)
            await asyncio.sleep(self.config.delay)  # robots.txt was a request too
        robots = self._robots[task.host]
        if robots is None or not robots.can_fetch(task.url, USER_AGENT):
            self.stats["robots_disallowed"] += 1
            return 0.0, None
        delay = max(self.config.delay, robots.crawl_delay(USER_AGENT) or 0.0)

        # Redirects are queued like links, so each hop is deduplicated, checked against
        # robots.txt and rate-limited.
        url = URL(task.url, encoded=True)
        async with self.session.get(url, allow_redirects=False) as response:
            self.stats["fetched"] += 1
            if response.status in REDIRECTS:
                self.stats["redirects"] += 1
                if target := canonicalize(response.headers.get("Location", ""), task.url):
                    await self._enqueue([target], task.depth)
                return delay, None
            if response.status in RETRY_STATUS and task.attempt + 1 < MAX_ATTEMPTS:
                self.stats["retries"] += 1
                pause = retry_after(response.headers.get("Retry-After"), 2.0**task.attempt)
                return max(delay, pause), replace(task, attempt=task.attempt + 1)
            if response.status != 200 or response.content_type not in (
                "text/html",
                "application/xhtml+xml",
            ):
                self.stats["skipped"] += 1
                return delay, None
            page = parse_page(task.url, await self._read(response, MAX_BODY), response.charset)

        await self._handle(page, task.depth)
        return delay, None

    async def _handle(self, page: Page, depth: int) -> None:
        await self._enqueue(page.links, depth + 1)
        if not page.index or not page.text:
            self.stats["noindex"] += 1
            return
        answer = await self.frontier.reserve(page.text, page.url)
        if answer == "ok":
            await self.publish(page)
            self.stats["published"] += 1
        elif answer == "duplicate":
            self.stats["duplicate_content"] += 1


class KafkaPublisher:
    """Sends each page to the partition of the shard that will index it."""

    def __init__(self, settings: Settings):
        self.settings = settings

    async def __aenter__(self) -> "KafkaPublisher":
        s = self.settings
        await ensure_topic(s.kafka_bootstrap, s.kafka_topic, s.num_shards)
        self._producer = AIOKafkaProducer(
            bootstrap_servers=s.kafka_bootstrap,
            enable_idempotence=True,
            compression_type="gzip",
            linger_ms=5,
            max_request_size=MAX_MESSAGE_BYTES,
        )
        await self._producer.start()
        return self

    async def __aexit__(self, *exc) -> None:
        await self._producer.stop()

    async def __call__(self, page: Page) -> None:
        value = orjson.dumps(
            {
                "url": page.url,
                "title": page.title,
                "text": page.text,
                "fetched_at": datetime.now(UTC).isoformat(),
            }
        )
        # Wait for the broker's confirmation. The task counts as done only after that, so a crash
        # at any point cannot lose a page.
        await self._producer.send_and_wait(
            self.settings.kafka_topic,
            value,
            key=page.url.encode(),
            partition=shard_for(page.url, self.settings.num_shards),
        )


async def crawl(config: CrawlConfig, settings: Settings, crawl_id: str) -> None:
    started = time.monotonic()
    log.info("crawl id: %s (use it to add crawlers, or to resume after a crash)", crawl_id)
    async with Redis.from_url(settings.redis_url) as redis, KafkaPublisher(settings) as publisher:
        frontier = Frontier(
            redis, crawl_id, config.max_pages, config.max_pages_per_host, config.lease
        )
        stats = await Crawler(config, publisher, frontier).run()
    took = time.monotonic() - started
    log.info("done in %.1fs: %s (%.0f pages/s)", took, dict(stats), stats["published"] / took)


def main() -> None:
    defaults = CrawlConfig(seeds=[])
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("seeds", nargs="+", help="URLs to start from")
    parser.add_argument("--max-pages", type=int, default=defaults.max_pages)
    parser.add_argument("--max-depth", type=int, default=defaults.max_depth)
    parser.add_argument("--max-pages-per-host", type=int, default=defaults.max_pages_per_host)
    parser.add_argument("--concurrency", type=int, default=defaults.concurrency)
    parser.add_argument(
        "--delay", type=float, default=defaults.delay, help="seconds between requests to a domain"
    )
    parser.add_argument(
        "--follow-external", action="store_true", help="also crawl domains that are not seeds"
    )
    parser.add_argument(
        "--allow-private", action="store_true", help="allow private network addresses"
    )
    parser.add_argument("--crawl-id", help="join or resume the crawl with this name")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("aiokafka").setLevel(logging.WARNING)
    options = vars(parser.parse_args())
    crawl_id = options.pop("crawl_id") or uuid.uuid4().hex[:8]
    asyncio.run(crawl(CrawlConfig(**options), Settings(), crawl_id))


if __name__ == "__main__":
    main()
