import random

from minisearch.trie import SuggestTrie


def test_matches_brute_force():
    rng = random.Random(3)
    trie, counts = SuggestTrie(k=5), {}
    for _ in range(5000):
        q = "".join(rng.choices("abc", k=rng.randint(1, 6)))
        counts[q] = counts.get(q, 0) + rng.randint(1, 5)
        trie.set(q, counts[q])
    for prefix in ["", "a", "ab", "abc", "cba", "ccccc", "zz"]:
        expected = sorted((-c, q) for q, c in counts.items() if q.startswith(prefix))[:5]
        assert trie.suggest(prefix) == [(q, -c) for c, q in expected]


def test_ignores_lower_counts_and_long_queries():
    trie = SuggestTrie(max_length=5)
    trie.set("kafka", 3)
    trie.set("kafka", 2)
    trie.set("too long", 9)
    assert trie.suggest("") == [("kafka", 3)]
