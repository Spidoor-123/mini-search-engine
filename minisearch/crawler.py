"""Concurrent, polite web crawler that publishes pages to Kafka."""

import argparse
import asyncio
import logging
import re
import socket
import time
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from hashlib import blake2b
from urllib.parse import urljoin

import aiohttp
import orjson
from aiohttp.abc import AbstractResolver
from aiokafka import AIOKafkaProducer
from protego import Protego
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
    def __init__(self, config: CrawlConfig, publish: Callable[[Page], Awaitable[None]]):
        self.config = config
        self.publish = publish
        self.frontier = Frontier(config.max_pages_per_host)
        self.stats: Counter[str] = Counter()
        self._robots: dict[str, Protego | None] = {}  # None: everything is disallowed
        self._content: set[bytes] = set()
        self._hosts: set[str] = set()
        self._claimed = 0  # pages published or being published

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
            for url in seeds:
                await self._enqueue(url, 0)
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
            log.info("progress: %s, %d URLs known", dict(self.stats), self.frontier.seen)

    async def _enqueue(self, url: str, depth: int) -> None:
        host = URL(url).host
        if depth > self.config.max_depth:
            return
        if not self.config.follow_external and host not in self._hosts:
            return
        if not self.config.allow_private and not is_public_address(host):
            return
        await self.frontier.add(url, depth)

    async def _worker(self) -> None:
        while task := await self.frontier.next():
            delay, retry = self.config.delay, None
            try:
                delay, retry = await self._process(task)
            except (aiohttp.ClientError, TimeoutError, OSError, ValueError) as error:
                log.debug("%s failed: %r", task.url, error)
                self.stats["errors"] += 1
                if task.attempt + 1 < MAX_ATTEMPTS:
                    delay = max(delay, 2.0**task.attempt)
                    retry = replace(task, attempt=task.attempt + 1)
            await self.frontier.release(task, time.monotonic() + delay, retry)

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
                    await self._enqueue(target, task.depth)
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
        for link in page.links:
            await self._enqueue(link, depth + 1)
        digest = blake2b(page.text.encode(), digest_size=16).digest()
        if not page.index or not page.text:
            self.stats["noindex"] += 1
        elif digest in self._content:
            self.stats["duplicate_content"] += 1
        elif self._claimed < self.config.max_pages:
            self._content.add(digest)
            self._claimed += 1
            await self.publish(page)
            self.stats["published"] += 1
        if self._claimed >= self.config.max_pages:
            await self.frontier.close()


class KafkaPublisher:
    """Sends each page to the partition of the shard that will index it."""

    def __init__(self, settings: Settings):
        self.settings = settings
        self.failed = 0

    async def __aenter__(self) -> "KafkaPublisher":
        s = self.settings
        await ensure_topic(s.kafka_bootstrap, s.kafka_topic, s.num_shards)
        self._producer = AIOKafkaProducer(
            bootstrap_servers=s.kafka_bootstrap,
            enable_idempotence=True,
            compression_type="gzip",
            linger_ms=20,
            max_request_size=MAX_MESSAGE_BYTES,
        )
        await self._producer.start()
        return self

    async def __aexit__(self, *exc) -> None:
        await self._producer.stop()  # flushes what is still buffered

    def _delivered(self, future: asyncio.Future) -> None:
        if not future.cancelled() and (error := future.exception()):
            self.failed += 1
            log.error("page was not delivered to Kafka: %r", error)

    async def __call__(self, page: Page) -> None:
        value = orjson.dumps(
            {
                "url": page.url,
                "title": page.title,
                "text": page.text,
                "fetched_at": datetime.now(UTC).isoformat(),
            }
        )
        future = await self._producer.send(
            self.settings.kafka_topic,
            value,
            key=page.url.encode(),
            partition=shard_for(page.url, self.settings.num_shards),
        )
        future.add_done_callback(self._delivered)


async def crawl(config: CrawlConfig, settings: Settings) -> int:
    started = time.monotonic()
    async with KafkaPublisher(settings) as publisher:
        stats = await Crawler(config, publisher).run()
    took = time.monotonic() - started
    rate = stats["published"] / took
    log.info("done in %.1fs: %s (%.0f pages/s)", took, dict(stats), rate)
    if publisher.failed:
        log.error("%d pages could not be delivered", publisher.failed)
    return 1 if publisher.failed else 0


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
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("aiokafka").setLevel(logging.WARNING)
    raise SystemExit(asyncio.run(crawl(CrawlConfig(**vars(parser.parse_args())), Settings())))


if __name__ == "__main__":
    main()
