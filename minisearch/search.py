"""Searching: snapshots over all shards, BM25 ranking and phrase matching."""

import heapq
import math
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from .segment import Segment
from .shard import read_manifest, shard_dir
from .text import Query, snippet_html

K1 = 1.2
B = 0.75
# Decoded data kept in memory per API process, on top of the memory-mapped index files.
DECODED_CACHE_BYTES = 64 * 1024 * 1024


@dataclass(frozen=True)
class View:
    """A segment together with the documents deleted from it so far."""

    segment: Segment
    live: np.ndarray | None  # None when nothing is deleted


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

    def _idf(self, term: str) -> float:
        # Document frequency is summed over all shards, so scores are comparable between them.
        df = sum(v.segment.df(term) for v in self.views)
        return math.log(1 + (self.max_docs - df + 0.5) / (df + 0.5)) if df else 0.0

    def _term_scores(self, segment: Segment, term: str, idf: float) -> tuple[np.ndarray, ...]:
        """Documents containing the term, and what the term adds to their BM25 score."""
        found = segment.postings(term)
        if found is None:
            return ()
        docs, tfs = found
        norm = K1 * (1 - B + B * segment.doc_lens[docs] / self.avg_len)
        return docs, idf * tfs * (K1 + 1) / (tfs + norm)

    def _search_view(self, i: int, query: Query, idf: dict[str, float], k: int):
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
        for term, weight in idf.items():
            found = self._decoded.get(
                (i, term), lambda t=term, w=weight: self._term_scores(segment, t, w)
            )
            if found:
                scores[found[0]] += found[1]

        matches = np.flatnonzero(scores) if required is None else required
        if view.live is not None:
            matches = matches[view.live[matches]]
        total = matches.size
        found_scores = scores[matches]
        if total > k:
            best = np.argpartition(-found_scores, k - 1)[:k]
            matches, found_scores = matches[best], found_scores[best]
        return total, matches, found_scores

    def search(self, query: Query, k: int = 10, offset: int = 0) -> Results:
        idf = {t: w for t in query.scoring_terms if (w := self._idf(t))}
        if not idf:
            return Results(0, [])
        total = 0
        candidates: list[tuple[float, int, int]] = []
        for i in range(len(self.views)):
            count, docs, scores = self._search_view(i, query, idf, offset + k)
            total += count
            candidates += [(-s, i, d) for s, d in zip(scores.tolist(), docs.tolist(), strict=True)]
        top = heapq.nsmallest(offset + k, candidates)[offset:]
        hits = []
        for negative, i, doc in top:
            url, title, text = self.views[i].segment.stored(doc)
            snippet = snippet_html(text, query.scoring_terms)
            hits.append(Hit(round(-negative, 4), url, title or url, snippet))
        return Results(total, hits)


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
