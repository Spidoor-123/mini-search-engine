import time

import pytest
from fakeredis import FakeAsyncRedis, FakeServer
from fastapi.testclient import TestClient

from minisearch.api import create_app
from minisearch.config import Settings
from minisearch.shard import ShardWriter, shard_dir


@pytest.fixture
def writer(tmp_path):
    w = ShardWriter(shard_dir(tmp_path, 0))
    w.add("http://a/", "Kafka guide", "log compaction in kafka <b>")
    w.add("http://b/", "Redis guide", "cache eviction")
    w.flush()
    return w


def client(tmp_path, server, **options):
    settings = Settings(index_dir=tmp_path, num_shards=1, refresh_seconds=0.05, **options)
    return TestClient(create_app(settings, FakeAsyncRedis(server=server)))


def wait_for(condition, seconds=8):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.05)
    return False


def test_search_cache_and_invalidation(tmp_path, writer):
    with client(tmp_path, FakeServer()) as c:
        responses = [c.get("/search", params={"q": q}) for q in ("kafka", "Kafka!", "KAFKA")]
        # First sight is not popular yet, the second is stored, the third is served from Redis.
        assert [r.headers["X-Cache"] for r in responses] == ["MISS", "MISS", "HIT"]
        assert responses[0].content == responses[2].content
        body = responses[0].json()
        assert body["total"] == 1 and body["hits"][0]["url"] == "http://a/"
        assert "<mark>kafka</mark> &lt;b&gt;" in body["hits"][0]["snippet"]

        writer.add("http://c/", "", "kafka again")
        writer.flush()
        assert wait_for(lambda: c.get("/search?q=kafka").json()["total"] == 2)


def test_suggestions_are_shared_and_hide_one_off_queries(tmp_path, writer):
    server = FakeServer()
    with client(tmp_path, server) as c:
        for q in ["kafka", "kafka", "kafka log", "kafka log", "kafka log", "kafka compaction"]:
            c.get("/search", params={"q": q})
        for _ in range(3):
            c.get("/search?q=kafkaesque")  # no results
        c.get("/search?q=kafka&page=2")
        expected = [{"query": "kafka log", "count": 3}, {"query": "kafka", "count": 2}]
        assert wait_for(lambda: c.get("/suggest?q=KAF").json()["suggestions"] == expected)
        assert c.get("/suggest", params={"q": "kafka "}).json()["suggestions"] == expected[:1]
    with client(tmp_path, server) as other:
        assert other.get("/suggest?q=kaf").json()["suggestions"] == expected


def test_spelling_suggestion(tmp_path, writer):
    with client(tmp_path, FakeServer()) as c:
        body = c.get("/search?q=kafak").json()
        assert body["total"] == 0 and body["did_you_mean"] == "kafka"
        assert c.get("/search?q=kafka").json()["did_you_mean"] is None


def test_works_without_redis(tmp_path, writer):
    server = FakeServer()
    server.connected = False
    with client(tmp_path, server) as c:
        for _ in range(3):
            r = c.get("/search?q=kafka")
            assert r.status_code == 200 and r.headers["X-Cache"] == "MISS"


def test_cache_can_be_disabled(tmp_path, writer):
    with client(tmp_path, FakeServer(), cache_enabled=False) as c:
        assert {c.get("/search?q=kafka").headers["X-Cache"] for _ in range(4)} == {"MISS"}


def test_validation_and_pages(tmp_path, writer):
    with client(tmp_path, FakeServer()) as c:
        for bad in (
            "",
            "q=",
            "q=%21%21",
            "q=a&page=0",
            "q=a&size=51",
            "q=a&page=101",
            "q=" + "a" * 300,
        ):
            assert c.get("/search?" + bad).status_code in (400, 422), bad
        assert c.get("/search?q=nothing").json()["total"] == 0
        assert c.get("/stats").json()["documents"] == 2
        assert "Mini Search Engine" in c.get("/").text
        assert c.get("/health").json() == {"status": "ok"}
