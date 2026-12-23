import asyncio
import time

import pytest
from fakeredis import FakeAsyncRedis

from minisearch.frontier import Frontier


@pytest.fixture
def redis():
    return FakeAsyncRedis()


async def test_two_crawlers_share_urls_and_rate_limits(redis):
    crawlers = [Frontier(redis, "x"), Frontier(redis, "x")]
    urls = [(f"http://{host}.com/{i}", 0) for host in "ab" for i in range(4)]
    await crawlers[0].add(urls)
    await crawlers[1].add(urls)  # known already
    log = []

    async def work(name, frontier):
        while task := await frontier.next():
            log.append((time.perf_counter(), task.host, task.url, name))
            await asyncio.sleep(0.01)
            await frontier.release(task, 0.1)

    async with asyncio.timeout(10):
        await asyncio.gather(*(work(i % 2, crawlers[i % 2]) for i in range(6)))
    assert sorted(u for _, _, u, _ in log) == sorted(u for u, _ in urls)
    assert {name for *_, name in log} == {0, 1}
    for host in ("http://a.com", "http://b.com"):
        times = [t for t, h, _, _ in log if h == host]
        assert all(b - a >= 0.095 for a, b in zip(times, times[1:], strict=False))


async def test_task_of_a_dead_crawler_is_handed_on(redis):
    dead, alive = Frontier(redis, "x", lease=0.2), Frontier(redis, "x", lease=0.2)
    await dead.add([("http://a.com/1", 3)])
    lost = await dead.next()
    async with asyncio.timeout(5):
        again = await alive.next()
    assert (again.url, again.depth) == (lost.url, 3)
    # The first crawler was only slow: its late release must not free the domain.
    await alive.add([("http://a.com/2", 0)])
    await dead.release(lost, 0)
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):
            await dead.next()
    await alive.release(again, 0)
    assert (await alive.next()).url == "http://a.com/2"


async def test_page_limit_and_duplicates(redis):
    f = Frontier(redis, "x", max_pages=2)
    await f.add([(f"http://{h}.com/", 0) for h in "abc"])
    first, second = await f.next(), await f.next()
    assert await f.reserve("text", first.url) == "ok"
    assert await f.reserve("text", second.url) == "duplicate"
    assert await f.reserve("text", first.url) == "ok"  # repeated after a crash
    assert await f.reserve("more", second.url) == "ok"
    assert await f.reserve("even more", "http://c.com/") == "full"
    await f.release(first, 0)
    await f.release(second, 0)
    assert await f.next() is None  # c.com is not started any more


async def test_finished_crawl_cleans_up_and_stays_finished(redis):
    f = Frontier(redis, "x")
    await f.add([("http://a.com/", 0)])
    await f.release(await f.next(), 0)
    assert await f.next() is None
    assert await redis.keys() == [b"crawl:x:done"]
    late = Frontier(redis, "x")
    assert not await late.add([("http://a.com/", 0)])
    assert await late.next() is None


async def test_limit_per_domain_and_retry_first(redis):
    f = Frontier(redis, "x", max_per_host=2)
    await f.add([(f"http://a.com/{i}", 0) for i in range(5)])
    task = await f.next()
    await f.release(task, 0, retry=task)
    assert [(await f.next()).url] == [task.url]
    assert await f.seen() == 2
