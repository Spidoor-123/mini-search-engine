import time
from collections import defaultdict

import pytest
from aiohttp import web
from fakeredis import FakeAsyncRedis

from minisearch.crawler import (
    CrawlConfig,
    Crawler,
    PublicOnlyResolver,
    parse_page,
    retry_after,
)
from minisearch.frontier import Frontier
from minisearch.urls import canonicalize, is_public_address


@pytest.mark.parametrize(
    "href, expected",
    [
        ("HTTP://Example.com:80", "http://example.com/"),
        ("http://a.com?q=1", "http://a.com/?q=1"),
        ("http://a.com/x/../y/#frag", "http://a.com/y/"),
        ("http://a.com/?b=2&a=1&utm_source=x&gclid=1", "http://a.com/?a=1&b=2"),
        ("../up?q=a%20b", "http://base.com/up?q=a+b"),
        ("//other.com/p", "http://other.com/p"),
        ("http://a.com/caf%C3%A9", "http://a.com/caf%C3%A9"),
        ("mailto:x@y.z", None),
        ("javascript:alert(1)", None),
        ("http://user:pw@a.com/", None),
        ("http://a.com/file.PDF", None),
        ("http://[bad", None),
    ],
)
def test_canonicalize(href, expected):
    assert canonicalize(href, "http://base.com/dir/page") == expected


def test_canonicalize_is_stable():
    for href in ("http://a.com/caf\u00e9?q=\u00e9 x&a=%2B", "http://a.com/a b"):
        once = canonicalize(href)
        assert canonicalize(once) == once


def test_parse_page():
    page = parse_page(
        "http://a.com/dir/",
        b"""<html><head><title> My
        title </title><meta charset=latin-1></head><body><nav>menu</nav><p>Caf\xe9 text</p>
        <script>var x</script><a href="b">in</a><a href="b#x">dup</a>
        <a rel="nofollow" href="c">no</a></body>""",
        None,
    )
    assert page.title == "My title"
    assert page.text == "Caf\u00e9 text in dup no"
    assert page.links == ["http://a.com/dir/b"]
    hidden = parse_page(
        "http://a/", b'<meta name=robots content="NOINDEX, nofollow"><a href=x>', None
    )
    assert not hidden.index and not hidden.links


def test_retry_after():
    assert retry_after("7", 1) == 7
    assert retry_after("99999", 1) == 300
    assert retry_after("Wed, 21 Oct 2015 07:28:00 GMT", 2) == 2
    assert retry_after("nonsense", 3) == 3


async def test_private_addresses_are_refused():
    assert not is_public_address("169.254.169.254")
    assert not is_public_address("127.0.0.1")
    with pytest.raises(OSError):
        await PublicOnlyResolver().resolve("localhost")


class Site:
    """Local test server recording when each path was requested."""

    def __init__(self, pages, robots="", robots_status=200):
        self.pages, self.robots, self.robots_status = pages, robots, robots_status
        self.requests = []
        self.failures = defaultdict(int)

    async def handle(self, request):
        self.requests.append((time.perf_counter(), request.host, request.path_qs))
        if request.path == "/robots.txt":
            return web.Response(text=self.robots, status=self.robots_status)
        if self.failures[request.path] > 0:
            self.failures[request.path] -= 1
            return web.Response(status=503)
        body = self.pages.get(request.path)
        if body is None:
            return web.Response(status=404)
        if body.startswith("->"):
            return web.Response(status=302, headers={"Location": body[2:]})
        return web.Response(text=body, content_type="text/html")

    async def __aenter__(self):
        app = web.Application()
        app.router.add_get("/{tail:.*}", self.handle)
        self.runner = web.AppRunner(app)
        await self.runner.setup()
        site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await site.start()
        self.port = site._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *exc):
        await self.runner.cleanup()

    def paths(self):
        return [p for _, _, p in self.requests]

    async def crawl(self, hosts=("127.0.0.1",), **options):
        published = []

        async def publish(page):
            published.append(page)

        options = {"delay": 0.0, "allow_private": True, "concurrency": 8} | options
        seeds = [f"http://{h}:{self.port}/" for h in hosts]
        config = CrawlConfig(seeds, **options)
        frontier = Frontier(FakeAsyncRedis(), "test", config.max_pages)
        crawler = Crawler(config, publish, frontier)
        stats = await crawler.run()
        return published, stats


async def test_crawl_dedups_and_obeys_robots():
    pages = {
        "/": '<p>home</p><a href="/a">1</a><a href="/a?utm_source=x#y">2</a>'
        '<a href="/secret/x">3</a><a href="/moved">4</a><a href="/copy">5</a>',
        "/a": '<p>page a</p><a href="/">back</a><a href="http://elsewhere.invalid/">out</a>',
        "/copy": '<p>page a</p><a href="/">back</a><a href="/">out</a>',
        "/moved": "->/secret/y",
        "/secret/x": "no",
        "/secret/y": "no",
    }
    async with Site(pages, "User-agent: *\nDisallow: /secret/") as site:
        published, stats = await site.crawl()
    assert sorted(site.paths()) == ["/", "/a", "/copy", "/moved", "/robots.txt"]
    assert len(published) == 2  # /a and /copy have the same text
    assert stats["duplicate_content"] == 1
    assert stats["robots_disallowed"] == 2


async def test_robots_server_error_blocks_the_site():
    async with Site({"/": "x"}, robots_status=500) as site:
        published, _ = await site.crawl()
    assert not published and "/" not in site.paths()


async def test_missing_robots_allows_the_site():
    async with Site({"/": "x"}, robots_status=404) as site:
        assert len((await site.crawl())[0]) == 1


async def test_rate_limit_is_per_domain():
    links = "".join(f'<a href="/{i}">{i}</a>' for i in range(4))
    pages = {"/": "home" + links} | {f"/{i}": f"page {i}" for i in range(4)}
    async with Site(pages) as site:
        started = time.perf_counter()
        published, _ = await site.crawl(hosts=("127.0.0.1", "localhost"), delay=0.15)
        took = time.perf_counter() - started
    assert len(published) == 5  # the second host has the same content
    by_host = defaultdict(list)
    for at, host, _ in site.requests:
        by_host[host].append(at)
    assert [len(t) for t in by_host.values()] == [6, 6]
    for times in by_host.values():
        gaps = [b - a for a, b in zip(times, times[1:], strict=False)]
        assert min(gaps) >= 0.14
    assert took < 12 * 0.15  # the two domains were crawled in parallel


async def test_crawl_delay_from_robots():
    async with Site(
        {"/": 'home<a href="/a">a</a>', "/a": "a"}, "User-agent: *\nCrawl-delay: 0.4"
    ) as s:
        await s.crawl()
    times = [t for t, _, p in s.requests if p != "/robots.txt"]
    assert times[1] - times[0] >= 0.39


async def test_retries_and_page_limit():
    links = "".join(f'<a href="/{i}">{i}</a>' for i in range(30))
    async with Site({"/": "home" + links} | {f"/{i}": f"page {i}" for i in range(30)}) as site:
        site.failures["/"] = 1
        published, stats = await site.crawl(max_pages=10)
    assert stats["retries"] == 1
    assert len(published) == 10


async def test_unreachable_site_ends_the_crawl():
    async def publish(page):
        raise AssertionError

    config = CrawlConfig(["http://127.0.0.1:1/"], delay=0, allow_private=True, timeout=1)
    frontier = Frontier(FakeAsyncRedis(), "test")
    assert (await Crawler(config, publish, frontier).run())["robots_disallowed"] == 1
