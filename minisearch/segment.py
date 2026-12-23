"""Immutable on-disk index segments.

A segment holds a sorted term dictionary and, per term, three varbyte streams: doc id gaps,
term frequencies and position gaps. Streams are separate so that a query without phrases never
touches positions. The file is memory-mapped, so API workers share its pages.

Layout: MAGIC | sections, 8-byte aligned | footer JSON | footer length (uint64) | MAGIC
"""

import json
import mmap
import os
import zlib
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from . import varbyte
from .text import stem_all, tokenize

MAGIC = b"MSEG0001"
# Keeps a phrase from matching across the end of the title and the start of the body.
FIELD_GAP = 100
# Title words are indexed a second time under this prefix, which no token can contain. That tells
# searches which matches are in the title.
TITLE = "\x01"


@dataclass
class Tokens:
    """Flat (term, doc, position) triples plus per-document data; the input for a segment."""

    terms: list[str]
    term_ids: np.ndarray
    doc_ids: np.ndarray
    positions: np.ndarray
    doc_lens: np.ndarray
    urls: list[str]
    stored: list[bytes]


def tokens_from_pages(pages: list[tuple[str, str, str]]) -> Tokens:
    """Tokenize (url, title, text) pages."""
    vocab: dict[str, int] = {}
    term_ids: list[int] = []
    positions: list[np.ndarray] = []
    entries, lens, urls, stored = [], [], [], []
    for url, title, text in pages:
        head, body = tokenize(title), tokenize(text)
        term_ids += [vocab.setdefault(t, len(vocab)) for t in head]
        term_ids += [vocab.setdefault(t, len(vocab)) for t in body]
        term_ids += [vocab.setdefault(TITLE + t, len(vocab)) for t in head]
        in_head, body_start = np.arange(len(head)), len(head) + FIELD_GAP
        positions += [in_head, np.arange(body_start, body_start + len(body)), in_head]
        entries.append(2 * len(head) + len(body))
        lens.append(len(head) + len(body))
        urls.append(url)
        stored.append(zlib.compress(json.dumps([url, title, text]).encode(), 6))
    return Tokens(
        terms=list(vocab),
        term_ids=np.array(term_ids, dtype=np.int64),
        doc_ids=np.repeat(np.arange(len(pages)), entries),
        positions=np.concatenate(positions) if positions else np.empty(0, np.int64),
        doc_lens=np.array(lens, dtype=np.int64),
        urls=urls,
        stored=stored,
    )


def _gaps(values: np.ndarray, starts: np.ndarray) -> np.ndarray:
    """Differences between neighbours, restarting at each index in `starts`."""
    out = values.copy()
    out[1:] -= values[:-1]
    out[starts] = values[starts]
    return out


def _ungap(gaps: np.ndarray, starts: np.ndarray, counts: np.ndarray) -> np.ndarray:
    total = np.cumsum(gaps)
    return total - np.repeat(total[starts] - gaps[starts], counts)


def _run_starts(*keys: np.ndarray) -> np.ndarray:
    """Indexes where any of the sorted key columns changes value."""
    if not keys[0].size:
        return np.empty(0, dtype=np.int64)
    change = np.zeros(keys[0].size, dtype=bool)
    change[0] = True
    for k in keys:
        change[1:] |= k[1:] != k[:-1]
    return np.flatnonzero(change)


def write_segment(path: Path, tokens: Tokens) -> None:
    """Sort, compress and write a segment. The file appears under `path` only once complete."""
    used = np.unique(tokens.term_ids)
    used = np.array(sorted(used.tolist(), key=tokens.terms.__getitem__), dtype=np.int64)
    terms = [tokens.terms[i] for i in used]
    rank = np.zeros(len(tokens.terms), dtype=np.int64)
    rank[used] = np.arange(used.size)

    t = rank[tokens.term_ids]
    order = np.lexsort((tokens.positions, tokens.doc_ids, t))
    t, d, p = t[order], tokens.doc_ids[order], tokens.positions[order]

    post_starts = _run_starts(t, d)  # first token of each (term, doc) posting
    tfs = np.diff(np.append(post_starts, t.size))
    post_docs = d[post_starts]
    term_starts = _run_starts(t[post_starts])  # first posting of each term

    def stream(values: np.ndarray, starts: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        data, sizes = varbyte.encode(values)
        ends = np.concatenate(([0], np.cumsum(sizes)))
        return data, np.append(ends[starts], data.size).astype(np.uint64)

    docs, docs_off = stream(_gaps(post_docs, term_starts), term_starts)
    freqs, freqs_off = stream(tfs, term_starts)
    pos, pos_off = stream(_gaps(p, post_starts), post_starts[term_starts])

    stored_off = np.cumsum([0] + [len(s) for s in tokens.stored], dtype=np.uint64)
    sections = {
        # Tokens never contain a newline, so it is a safe separator.
        "terms": zlib.compress("\n".join(terms).encode()),
        "df": np.diff(np.append(term_starts, post_starts.size)).astype(np.uint32),
        "docs": docs,
        "docs_off": docs_off,
        "freqs": freqs,
        "freqs_off": freqs_off,
        "pos": pos,
        "pos_off": pos_off,
        "doc_lens": tokens.doc_lens.astype(np.uint32),
        "urls": zlib.compress(json.dumps(tokens.urls).encode()),
        "stored": b"".join(tokens.stored),
        "stored_off": stored_off,
    }
    footer: dict = {
        "num_docs": len(tokens.urls),
        "num_postings": int(post_starts.size),
        "num_positions": int(t.size),
        "num_tokens": int(tokens.doc_lens.sum()),
        "sections": {},
    }
    tmp = path.with_suffix(".tmp")
    with open(tmp, "wb") as f:
        f.write(MAGIC)
        for name, data in sections.items():
            f.write(b"\0" * (-f.tell() % 8))
            raw = data if isinstance(data, bytes) else data.tobytes()
            footer["sections"][name] = [f.tell(), len(raw)]
            f.write(raw)
        encoded = json.dumps(footer).encode()
        f.write(encoded + len(encoded).to_bytes(8, "little") + MAGIC)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


class Segment:
    """Read access to one segment file."""

    def __init__(self, path: Path):
        self.path = path
        with open(path, "rb") as f:
            self._map = mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ)
        buf = self._map
        if buf[:8] != MAGIC or buf[-8:] != MAGIC:
            raise ValueError(f"{path} is not a complete segment file")
        footer_len = int.from_bytes(buf[-16:-8], "little")
        footer = json.loads(buf[-16 - footer_len : -16])
        self._sections: dict[str, list[int]] = footer["sections"]
        self.num_docs: int = footer["num_docs"]
        self.num_postings: int = footer["num_postings"]
        self.num_positions: int = footer["num_positions"]
        self.num_tokens: int = footer["num_tokens"]

        text = zlib.decompress(self._bytes("terms")).decode()
        self.terms: list[str] = text.split("\n") if text else []
        self._term_index = {t: i for i, t in enumerate(self.terms)}
        self._variants = self._group_by_stem()
        self._df = self._array("df", np.uint32)
        self._docs = self._array("docs", np.uint8)
        self._docs_off = self._array("docs_off", np.uint64)
        self._freqs = self._array("freqs", np.uint8)
        self._freqs_off = self._array("freqs_off", np.uint64)
        self._pos = self._array("pos", np.uint8)
        self._pos_off = self._array("pos_off", np.uint64)
        self._stored_off = self._array("stored_off", np.uint64)
        self.doc_lens = self._array("doc_lens", np.uint32)

    def _group_by_stem(self) -> dict[str, tuple[str, ...]]:
        words = [t for t in self.terms if not t.startswith(TITLE)]
        groups: dict[str, list[str]] = {}
        for word, stem in zip(words, stem_all(words), strict=True):
            groups.setdefault(stem, []).append(word)
        # Most words are their own stem and have no variants; variants() covers those.
        return {s: tuple(ws) for s, ws in groups.items() if ws != [s]}

    def variants(self, stem: str) -> tuple[str, ...]:
        """All words of this segment that share a stem."""
        return self._variants.get(stem) or ((stem,) if stem in self._term_index else ())

    def vocabulary(self) -> list[tuple[str, int]]:
        """(word, document frequency) of all words."""
        pairs = zip(self.terms, self._df.tolist(), strict=True)
        return [(t, n) for t, n in pairs if not t.startswith(TITLE)]

    def _bytes(self, name: str) -> bytes:
        offset, size = self._sections[name]
        return self._map[offset : offset + size]

    def _array(self, name: str, dtype) -> np.ndarray:
        offset, size = self._sections[name]
        return np.frombuffer(self._map, dtype, size // np.dtype(dtype).itemsize, offset)

    def section_size(self, *names: str) -> int:
        return sum(self._sections[n][1] for n in names)

    def df(self, term: str) -> int:
        i = self._term_index.get(term)
        return 0 if i is None else int(self._df[i])

    def postings(self, term: str) -> tuple[np.ndarray, np.ndarray] | None:
        """Sorted doc ids and their term frequencies."""
        i = self._term_index.get(term)
        if i is None:
            return None
        docs = varbyte.decode(self._docs[int(self._docs_off[i]) : int(self._docs_off[i + 1])])
        tfs = varbyte.decode(self._freqs[int(self._freqs_off[i]) : int(self._freqs_off[i + 1])])
        return np.cumsum(docs), tfs

    def positions(self, term: str) -> tuple[np.ndarray, np.ndarray] | None:
        """One (doc id, position) pair per occurrence, sorted by doc and then position."""
        found = self.postings(term)
        if found is None:
            return None
        docs, tfs = found
        i = self._term_index[term]
        gaps = varbyte.decode(self._pos[int(self._pos_off[i]) : int(self._pos_off[i + 1])])
        return np.repeat(docs, tfs), _ungap(gaps, np.cumsum(tfs) - tfs, tfs)

    def urls(self) -> list[str]:
        return json.loads(zlib.decompress(self._bytes("urls")))

    def _stored_raw(self, doc: int) -> bytes:
        base = self._sections["stored"][0]
        start, end = int(self._stored_off[doc]), int(self._stored_off[doc + 1])
        return self._map[base + start : base + end]

    def stored(self, doc: int) -> tuple[str, str, str]:
        """(url, title, text) of a document."""
        url, title, text = json.loads(zlib.decompress(self._stored_raw(doc)))
        return url, title, text

    def to_tokens(self, deleted: set[int]) -> Tokens:
        """Decode the whole segment without its deleted documents; used for merging."""
        df = self._df.astype(np.int64)
        docs = _ungap(varbyte.decode(self._docs), np.cumsum(df) - df, df)
        tfs = varbyte.decode(self._freqs)
        positions = _ungap(varbyte.decode(self._pos), np.cumsum(tfs) - tfs, tfs)
        term_ids = np.repeat(np.repeat(np.arange(df.size), df), tfs)
        doc_ids = np.repeat(docs, tfs)

        live = np.ones(self.num_docs, dtype=bool)
        live[list(deleted)] = False
        new_id = np.cumsum(live) - 1
        keep = live[doc_ids]
        kept_docs = np.flatnonzero(live).tolist()
        urls = self.urls()
        return Tokens(
            terms=self.terms,
            term_ids=term_ids[keep],
            doc_ids=new_id[doc_ids[keep]],
            positions=positions[keep],
            doc_lens=self.doc_lens[live].astype(np.int64),
            urls=[urls[i] for i in kept_docs],
            stored=[self._stored_raw(i) for i in kept_docs],
        )

    def close(self) -> None:
        """Release the mapping (needed on Windows before the file can be deleted)."""
        for name in [n for n, v in vars(self).items() if isinstance(v, np.ndarray)]:
            delattr(self, name)
        self._map.close()


def concat_tokens(parts: list[Tokens]) -> Tokens:
    vocab: dict[str, int] = {}
    term_ids, doc_ids, base = [], [], 0
    for part in parts:
        ids = np.array([vocab.setdefault(t, len(vocab)) for t in part.terms], dtype=np.int64)
        term_ids.append(ids[part.term_ids])
        doc_ids.append(part.doc_ids + base)
        base += len(part.urls)
    return Tokens(
        terms=list(vocab),
        term_ids=np.concatenate(term_ids),
        doc_ids=np.concatenate(doc_ids),
        positions=np.concatenate([p.positions for p in parts]),
        doc_lens=np.concatenate([p.doc_lens for p in parts]),
        urls=[u for p in parts for u in p.urls],
        stored=[s for p in parts for s in p.stored],
    )
