import math
import random
import shutil
import time
from collections import Counter

import numpy as np
import pytest

from minisearch import varbyte
from minisearch.search import K1, TITLE_BOOST, VARIANT_WEIGHT, B, IndexReader
from minisearch.segment import Segment, tokens_from_pages, write_segment
from minisearch.shard import ShardFenced, ShardWriter, read_manifest, shard_dir, shard_for
from minisearch.text import parse_query, snippet_html, tokenize

WORDS = [f"w{i}" for i in range(60)]


def random_pages(n, seed=0):
    rng = random.Random(seed)
    weights = [1 / (i + 1) for i in range(len(WORDS))]
    return [
        (
            f"http://x/{i}",
            " ".join(rng.choices(WORDS, weights, k=3)),
            " ".join(rng.choices(WORDS, weights, k=rng.randint(1, 80))),
        )
        for i in range(n)
    ]


def build(tmp_path, pages, shards=3, flush_docs=20):
    writers = [ShardWriter(shard_dir(tmp_path, s), flush_docs, 0) for s in range(shards)]
    for page in pages:
        w = writers[shard_for(page[0], shards)]
        w.add(*page)
        w.next_offset += 1
        if len(w._buffer) >= flush_docs:
            w.flush()
    for w in writers:
        w.flush()
    return writers, IndexReader(tmp_path, shards)


def search_all(reader, text, k=1000):
    return reader.snapshot.search(parse_query(text), k)


def reference_bm25(pages, terms, phrase=None):
    """Straightforward BM25 over the raw pages, as an independent check."""
    docs = {u: tokenize(t) + tokenize(x) for u, t, x in pages}
    avg = sum(map(len, docs.values())) / len(docs)
    tf = {u: Counter(d) for u, d in docs.items()}
    in_title = {u: Counter(tokenize(t)) for u, t, _ in pages}
    out = {}
    for u, t, x in pages:
        if phrase and not any(
            field[i : i + len(phrase)] == phrase
            for field in (tokenize(t), tokenize(x))
            for i in range(len(field))
        ):
            continue
        score = 0.0
        for term in dict.fromkeys(terms):
            df = sum(1 for c in tf.values() if term in c)
            f = tf[u][term] + TITLE_BOOST * in_title[u][term]
            if f:
                idf = math.log(1 + (len(docs) - df + 0.5) / (df + 0.5))
                norm = K1 * (1 - B + B * len(docs[u]) / avg)
                score += idf * f * (K1 + 1) / (f + norm)
        if score:
            out[u] = score
    return out


def test_varbyte_round_trip():
    rng = np.random.default_rng(1)
    edges = [0, 1, 127, 128, 16383, 16384, 2**21 - 1, 2**21, 2**28 - 1, 2**28, 2**32 - 1]
    for values in (np.array(edges), rng.integers(0, 2**32, 5000), rng.integers(0, 100, 5000)):
        data, sizes = varbyte.encode(values)
        assert sizes.sum() == data.size
        assert varbyte.decode(data).tolist() == values.tolist()
    assert varbyte.encode(np.array([127]))[1].tolist() == [1]
    assert varbyte.decode(varbyte.encode(np.empty(0, np.int64))[0]).size == 0
    with pytest.raises(ValueError):
        varbyte.encode(np.array([2**32]))


def test_segment_round_trip(tmp_path):
    pages = random_pages(50)
    write_segment(tmp_path / "s.idx", tokens_from_pages(pages))
    seg = Segment(tmp_path / "s.idx")
    assert seg.urls() == [p[0] for p in pages]
    assert [seg.stored(i) for i in range(50)] == pages
    for term in WORDS:
        expected = {}
        for i, (_, title, text) in enumerate(pages):
            head, body = tokenize(title), tokenize(text)
            pos = [j for j, t in enumerate(head) if t == term]
            pos += [len(head) + 100 + j for j, t in enumerate(body) if t == term]
            if pos:
                expected[i] = pos
        if not expected:
            assert seg.postings(term) is None
            continue
        docs, tfs = seg.postings(term)
        assert docs.tolist() == list(expected)
        assert tfs.tolist() == [len(p) for p in expected.values()]
        assert seg.positions(term)[1].tolist() == [x for p in expected.values() for x in p]
    seg.close()


@pytest.mark.parametrize("query", ["w0", "w3 w17", "w50 w1 w1", '"w0 w1"', '"w1 w0 w2" w9'])
def test_bm25_matches_reference(tmp_path, query):
    pages = random_pages(400)
    _, reader = build(tmp_path, pages)
    assert len(reader.snapshot.views) > 3  # spread over shards and segments
    parsed = parse_query(query)
    phrase = list(parsed.phrases[0]) if parsed.phrases else None
    expected = reference_bm25(pages, parsed.scoring_terms, phrase)
    result = search_all(reader, query)
    assert result.total == len(expected) > 0
    assert {h.url: h.score for h in result.hits} == pytest.approx(expected, abs=1e-4)
    scores = [h.score for h in result.hits]
    assert scores == sorted(scores, reverse=True)
    page2 = reader.snapshot.search(parsed, 5, 5)
    assert page2.hits == result.hits[5:10]


def test_phrase_does_not_cross_title_and_body(tmp_path):
    _, reader = build(tmp_path, [("http://a/", "distributed", "systems are fun")])
    assert search_all(reader, '"distributed systems"').total == 0
    assert search_all(reader, '"systems are fun"').total == 1
    assert search_all(reader, '"fun are systems"').total == 0
    assert search_all(reader, '"are missing"').total == 0


def test_merges_keep_results_and_drop_replaced_pages(tmp_path):
    old = [(u, "stale", "stale " + x) for u, _, x in random_pages(300, seed=5)]
    pages = random_pages(300)
    writers, reader = build(tmp_path, old + pages, flush_docs=5)
    assert all(w.num_segments < 24 for w in writers)
    assert sum(w.num_docs for w in writers) == reader.snapshot.num_docs == 300
    assert search_all(reader, "stale").total == 0
    expected = reference_bm25(pages, ["w3"])
    assert {h.url for h in search_all(reader, "w3").hits} == set(expected)


def test_reopen_resumes_at_offset_and_removes_leftovers(tmp_path):
    w = ShardWriter(tmp_path)
    w.add("http://a/", "a", "alpha")
    w.next_offset = 7
    w.flush()
    w.add("http://b/", "b", "beta")  # never flushed: a crash
    w.next_offset = 8
    w.close()
    (tmp_path / "seg-000001-000099.idx").write_bytes(b"half written")
    again = ShardWriter(tmp_path)
    assert (again.next_offset, again.num_docs) == (7, 1)
    assert len(list(tmp_path.glob("seg-*"))) == 1
    again.close()


def test_previous_owner_is_fenced(tmp_path):
    first = ShardWriter(tmp_path)
    second = ShardWriter(tmp_path)
    second.add("http://new/", "", "x")
    second.flush()
    before = read_manifest(tmp_path)
    first.add("http://old/", "", "x")
    with pytest.raises(ShardFenced):
        first.flush()
    assert read_manifest(tmp_path) == before


def test_rebuilt_index_is_noticed_by_a_running_reader(tmp_path):
    writers, reader = build(tmp_path, [("http://a/", "", "alpha")], shards=1)
    old = reader.snapshot.version
    writers[0].close()
    shutil.rmtree(shard_dir(tmp_path, 0), ignore_errors=True)
    (shard_dir(tmp_path, 0) / "manifest.json").unlink(missing_ok=True)
    time.sleep(1.1)
    build(tmp_path, [("http://b/", "", "beta")], shards=1)
    assert reader.refresh() and reader.snapshot.version != old
    assert search_all(reader, "beta").total == 1


def test_snapshot_is_isolated_from_later_writes(tmp_path):
    writers, reader = build(tmp_path, [("http://a/", "", "alpha")], shards=1)
    before = reader.snapshot
    assert not reader.refresh()
    writers[0].add("http://b/", "", "alpha")
    writers[0].flush()
    assert reader.refresh()
    assert before.search(parse_query("alpha")).total == 1
    assert reader.snapshot.search(parse_query("alpha")).total == 2
    assert before.version != reader.snapshot.version


def test_query_parsing():
    q = parse_query('The Kafka "Log Compaction" kafka')
    assert q.terms == ("kafka",)
    assert q.phrases == (("log", "compaction"),)
    assert q.canonical == 'the kafka "log compaction" kafka'
    assert parse_query("it is").terms == ("it", "is")
    assert parse_query('"unbalanced quote').terms == ("unbalanced", "quote")
    assert parse_query(' !? "" ').canonical == ""
    assert len(parse_query("a1 " * 500).canonical.split()) == 32


def test_decoded_cache_is_bounded_and_does_not_change_results(tmp_path):
    _, reader = build(tmp_path, random_pages(200))
    queries = [parse_query(q) for q in ("w0 w1", '"w0 w1" w2', "w5 w0")]
    first = [reader.snapshot.search(q) for q in queries]
    assert [reader.snapshot.search(q) for q in queries] == first
    cache = reader.snapshot._decoded
    cache.max_bytes = 2000
    reader.snapshot.search(parse_query("w9"))  # the next insertion evicts
    assert [reader.snapshot.search(q) for q in queries] == first
    assert cache._bytes == sum(a.nbytes for v in cache._items.values() for a in v) <= 2000


def test_word_variants_match_but_exact_form_ranks_first(tmp_path):
    pages = [
        ("http://variant/", "", "many crawlers exist here"),
        ("http://exact/", "", "one crawler exists here"),
        ("http://other/", "", "nothing of interest here"),
    ]
    _, reader = build(tmp_path, pages)
    assert 0 < VARIANT_WEIGHT < 1
    result = search_all(reader, "crawler")
    assert [h.url for h in result.hits] == ["http://exact/", "http://variant/"]
    assert "<mark>crawlers</mark>" in result.hits[1].snippet
    assert search_all(reader, "existing").total == 2  # not indexed itself
    assert [h.url for h in search_all(reader, '"crawler"').hits] == ["http://exact/"]


def test_title_matches_rank_higher(tmp_path):
    pages = [
        ("http://body/", "something else", "kafka text"),
        ("http://title/", "kafka something", "else text"),
    ]
    _, reader = build(tmp_path, pages)
    assert [h.url for h in search_all(reader, "kafka").hits] == ["http://title/", "http://body/"]


def test_did_you_mean(tmp_path):
    pages = [(f"http://{i}/", "", "kafka compaction system") for i in range(3)]
    pages.append(("http://x/", "", "kafkb"))
    _, reader = build(tmp_path, pages)

    def suggest(text):
        query = parse_query(text)
        unknown = reader.snapshot.search(query).unknown
        return reader.snapshot.did_you_mean(query, unknown)

    assert suggest("kafak") == "kafka"  # swapped letters; the more common word wins
    assert suggest('"kafka compacton" sytem') == '"kafka compaction" system'
    assert suggest("kafka systems") is None  # a variant is not a typo
    assert suggest("zzzzzzzz") is None
    assert suggest("kaf") is None


def test_index_in_an_old_format_is_rebuilt(tmp_path):
    writers, reader = build(tmp_path, [("http://a/", "", "alpha")], shards=1)
    writers[0].next_offset = 9
    path = shard_dir(tmp_path, 0) / "manifest.json"
    path.write_text(path.read_text().replace('"format": 2', '"format": 1'))
    assert IndexReader(tmp_path, 1).snapshot.num_docs == 0
    again = ShardWriter(shard_dir(tmp_path, 0))
    assert (again.next_offset, again.num_docs) == (0, 0)


def test_empty_index(tmp_path):
    assert search_all(IndexReader(tmp_path, 2), "anything").total == 0


def test_snippet_prefers_window_with_most_terms():
    text = "kafka " + "x " * 300 + "kafka kafka " + "x " * 300 + "kafka log end"
    out = snippet_html(text, ("kafka", "log"))
    assert "<mark>kafka</mark> <mark>log</mark> end" in out


def test_snippet_escapes_and_highlights():
    out = snippet_html("x " * 300 + "<script>alert(1)</script> Kafka & kafkaesque", ("kafka",))
    assert "<mark>Kafka</mark> &amp; kafkaesque" in out
    assert "<script>" not in out
