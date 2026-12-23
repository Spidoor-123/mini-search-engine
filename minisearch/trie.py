"""Prefix trie for query autocomplete, ranked by query frequency."""

from bisect import insort


class _Node:
    __slots__ = ("children", "top")

    def __init__(self):
        self.children: dict[str, _Node] = {}
        self.top: list[tuple[int, str]] = []  # (-count, query), best first


class SuggestTrie:
    """Every node keeps its best `k` completions, so a lookup only walks the prefix.

    Counts may only grow. That is what makes updating the lists in place correct: a query that
    has dropped out of a list can only come back through its own update.
    """

    def __init__(self, k: int = 10, max_length: int = 64):
        self.k = k
        self.max_length = max_length
        self._root = _Node()
        self._counts: dict[str, int] = {}

    def __len__(self) -> int:
        return len(self._counts)

    def count(self, query: str) -> int:
        return self._counts.get(query, 0)

    def set(self, query: str, count: int) -> None:
        old = self._counts.get(query, 0)
        if count <= old or not query or len(query) > self.max_length:
            return
        self._counts[query] = count
        node = self._root
        self._update(node, query, old, count)
        for char in query:
            node = node.children.setdefault(char, _Node())
            self._update(node, query, old, count)

    def _update(self, node: _Node, query: str, old: int, count: int) -> None:
        top = node.top
        entry = (-count, query)
        if old and (-old, query) in top:
            top.remove((-old, query))
        elif len(top) == self.k and entry > top[-1]:
            return
        insort(top, entry)
        del top[self.k :]

    def suggest(self, prefix: str, limit: int = 10) -> list[tuple[str, int]]:
        node = self._root
        for char in prefix:
            node = node.children.get(char)
            if node is None:
                return []
        return [(query, -negative) for negative, query in node.top[:limit]]
