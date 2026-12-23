"""Searching: snapshots over all shards, BM25 ranking and phrase matching."""

import heapq
import math
from collections import Counter, OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import numpy as np
from rapidfuzz import process
from rapidfuzz.distance import OSA

from .segment import TITLE, Segment
from .shard import read_manifest, shard_dir
from .text import TOKEN, Query, snippet_html, stem

K1 = 1.2
B = 0.75
TITLE_BOOST = 2.0  # a word in the title counts as this many extra occurrences
VARIANT_WEIGHT = 0.6  # "crawlers" counts this much when the query says "crawler"
MAX_VARIANTS = 8
# Decoded data kept in memory per API process, on top of the memory-mapped index files.
DECODED_CACHE_BYTES = 64 * 1024 * 1024


@dataclass(frozen=True)
class View:
    """A segment together with the documents deleted from it so far."""

    segment: Segment
    live: np.ndarray | None  # None when nothing is deleted


@dataclass(frozen=True)
class Match:
    """A query word: the indexed words it stands for with their weights, and its rarity."""

    words: tuple[tuple[str, float], ...]
    idf: float


@dataclass(frozen=True)
class Hit:
    score: float
    url: str
    title: str
    snippet: str


@dataclass(frozen=True)
class Results:
    total: int
    hits: list[Hit]
    unknown: tuple[str, ...] = ()  # query words that are not in the index


def _phrase_docs(segment: Segment, phrase: tuple[str, ...]) -> np.ndarray:
    """Doc ids containing the words of `phrase` at consecutive positions."""
    if len(phrase) == 1:
        found = segment.postings(phrase[0])
        return found[0] if found else np.empty(0, np.int64)
    dfs = [segment.df(t) for t in phrase]
    if not all(dfs):
        return np.empty(0, np.int64)
    # Encode "the phrase would start here" as one integer per occurrence, then intersect.
    # Rarest word first keeps the intermediate results small.
    starts = None
    for i in sorted(range(len(phrase)), key=dfs.__getitem__):
        docs, positions = segment.positions(phrase[i])
        valid = positions >= i
        keys = (docs[valid] << 32) | (positions[valid] - i)
        if starts is None:
            starts = keys
        else:
            starts = np.intersect1d(starts, keys, assume_unique=True)
        if not starts.size:
            break
    return np.unique(starts >> 32)


class ArrayCache:
    """Least-recently-used cache of numpy arrays, limited by their total size."""

    def __init__(self, max_bytes: int):
        self.max_bytes = max_bytes
        self._items: OrderedDict[tuple, tuple[np.ndarray, ...]] = OrderedDict()
        self._bytes = 0

    def get(self, key: tuple, compute: Callable[[], tuple[np.ndarray, ...]]):
        if key in self._items:
            self._items.move_to_end(key)
            return self._items[key]
        arrays = self._items[key] = compute()
        self._bytes += sum(a.nbytes for a in arrays)
        while self._bytes > self.max_bytes:
            _, evicted = self._items.popitem(last=False)
            self._bytes -= sum(a.nbytes for a in evicted)
        return arrays


class Snapshot:
    """An immutable, consistent set of segments. Queries running on it never see changes."""

    def __init__(self, views: list[View], version: str, num_shards: int):
        self.views = views
        self.version = version
        self.num_shards = num_shards
        # Like Lucene, statistics count deleted documents until a merge drops them.
        self.max_docs = sum(v.segment.num_docs for v in views)
        self.num_docs = sum(
            v.segment.num_docs if v.live is None else int(v.live.sum()) for v in views
        )
        tokens = sum(v.segment.num_tokens for v in views)
        self.avg_len = tokens / self.max_docs if self.max_docs else 1.0
        # Valid as long as the snapshot, because nothing in it can change.
        self._decoded = ArrayCache(DECODED_CACHE_BYTES)
        self._matches: dict[tuple[str, bool], Match | None] = {}
        self._vocabulary: Counter[str] | None = None  # built when first needed

    def _df(self, word: str) -> int:
        # Summed over all shards, so that scores are comparable between them.
        return sum(v.segment.df(word) for v in self.views)

    def _match(self, word: str, exact: bool) -> Match | None:
        """Find the indexed words that a query word stands for."""
        key = (word, exact)
        if key not in self._matches:
            if len(self._matches) >= 10_000:
                self._matches.clear()
            self._matches[key] = self._find_match(word, exact)
        return self._matches[key]

    def _find_match(self, word: str, exact: bool) -> Match | None:
        words = {word}
        if not exact:
            for view in self.views:
                words.update(view.segment.variants(stem(word)))
        dfs = {w: df for w in words if (df := self._df(w))}
        if not dfs:
            return None
        best = sorted(dfs, key=lambda w: (w != word, -dfs[w], w))[:MAX_VARIANTS]
        # The variants act as one word. Like Lucene, use the largest document frequency for it.
        df = max(dfs[w] for w in best)
        idf = math.log(1 + (self.max_docs - df + 0.5) / (df + 0.5))
        weights = tuple((w, 1.0 if w == word else VARIANT_WEIGHT) for w in best)
        return Match(weights, idf)

    def _word_scores(self, segment: Segment, match: Match) -> tuple[np.ndarray, ...]:
        """Documents containing the word, and what the word adds to their BM25 score."""
        frequency = np.zeros(segment.num_docs)
        for word, weight in match.words:
            for term, boost in ((word, 1.0), (TITLE + word, TITLE_BOOST)):
                if found := segment.postings(term):
                    frequency[found[0]] += weight * boost * found[1]
        docs = np.flatnonzero(frequency)
        tf = frequency[docs]
        norm = K1 * (1 - B + B * segment.doc_lens[docs] / self.avg_len)
        return docs, match.idf * tf * (K1 + 1) / (tf + norm)

    def _search_view(self, i: int, query: Query, matches: list[Match], k: int):
        """Return (match count, doc ids, scores) for the best k documents of one segment."""
        view = self.views[i]
        segment = view.segment
        required = None
        for phrase in query.phrases:
            (docs,) = self._decoded.get((i, phrase), lambda p=phrase: (_phrase_docs(segment, p),))
            required = docs if required is None else np.intersect1d(required, docs, True)
            if not required.size:
                return 0, required, required

        scores = np.zeros(segment.num_docs)
        for match in matches:
            docs, points = self._decoded.get(
                (i, match), lambda m=match: self._word_scores(segment, m)
            )
            scores[docs] += points

        docs = np.flatnonzero(scores) if required is None else required
        if view.live is not None:
            docs = docs[view.live[docs]]
        total = docs.size
        points = scores[docs]
        if total > k:
            best = np.argpartition(-points, k - 1)[:k]
            docs, points = docs[best], points[best]
        return total, docs, points

    def search(self, query: Query, k: int = 10, offset: int = 0) -> Results:
        # Bare words also find their variants; quoted words are taken literally.
        found = [self._match(t, exact=t not in query.terms) for t in query.scoring_terms]
        matches = [m for m in found if m]
        unknown = tuple(t for t, m in zip(query.scoring_terms, found, strict=True) if m is None)
        if not matches:
            return Results(0, [], unknown)
        highlight = tuple(word for m in matches for word, _ in m.words)
        total = 0
        candidates: list[tuple[float, int, int]] = []
        for i in range(len(self.views)):
            count, docs, scores = self._search_view(i, query, matches, offset + k)
            total += count
            candidates += [(-s, i, d) for s, d in zip(scores.tolist(), docs.tolist(), strict=True)]
        top = heapq.nsmallest(offset + k, candidates)[offset:]
        hits = []
        for negative, i, doc in top:
            url, title, text = self.views[i].segment.stored(doc)
            snippet = snippet_html(text, highlight)
            hits.append(Hit(round(-negative, 4), url, title or url, snippet))
        return Results(total, hits, unknown)

    def did_you_mean(self, query: Query, unknown: tuple[str, ...]) -> str | None:
        """The query with its unknown words replaced by similar known ones, if there are any.

        Looks at the whole vocabulary, which takes milliseconds: call it from a thread.
        """
        fixes = {t: fix for t in unknown if (fix := self._closest_word(t))}
        if not fixes:
            return None
        return TOKEN.sub(lambda m: fixes.get(m[0], m[0]), query.canonical)

    def _closest_word(self, word: str) -> str | None:
        if len(word) < 4:
            return None  # almost any short word is one typo away from another
        if self._vocabulary is None:
            counts: Counter[str] = Counter()
            for view in self.views:
                counts.update(dict(view.segment.vocabulary()))
            self._vocabulary = counts
        limit = 1 if len(word) < 7 else 2
        found = process.extract(
            word, self._vocabulary.keys(), scorer=OSA.distance, score_cutoff=limit, limit=None
        )
        best = min(found, key=lambda f: (f[1], -self._vocabulary[f[0]], f[0]), default=None)
        return best[0] if best else None


class IndexReader:
    """Follows the shard manifests on disk and exposes the latest snapshot."""

    def __init__(self, index_dir: Path, num_shards: int):
        self.index_dir = index_dir
        self.num_shards = num_shards
        self._versions: dict[int, str] = {}
        self._views: dict[int, list[View]] = {}
        self.snapshot = Snapshot([], "empty", num_shards)
        self.refresh()

    def refresh(self) -> bool:
        """Load changed shards; returns whether anything changed."""
        changed = [s for s in range(self.num_shards) if self._refresh_shard(s)]
        if changed:
            views = [v for s in sorted(self._views) for v in self._views[s]]
            version = "-".join(self._versions.get(s, "0") for s in range(self.num_shards))
            self.snapshot = Snapshot(views, version, self.num_shards)
        return bool(changed)

    def _refresh_shard(self, shard: int) -> bool:
        directory = shard_dir(self.index_dir, shard)
        for attempt in range(5):
            manifest = read_manifest(directory)
            if manifest is None:
                return False
            version = f"{manifest['epoch']}.{manifest['generation']}"
            if version == self._versions.get(shard):
                return False
            known = {v.segment.path.name: v.segment for v in self._views.get(shard, [])}
            views = []
            try:
                for entry in manifest["segments"]:
                    segment = known.get(entry["file"]) or Segment(directory / entry["file"])
                    live = None
                    if entry["deleted"]:
                        live = np.ones(segment.num_docs, dtype=bool)
                        live[entry["deleted"]] = False
                    views.append(View(segment, live))
            except FileNotFoundError:
                # A merge removed the file after we read the manifest; the new one is in place.
                if attempt == 4:
                    raise
                continue
            self._views[shard] = views
            self._versions[shard] = version
            return True
        return False
