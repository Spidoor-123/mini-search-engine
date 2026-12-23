"""Writing one index shard: buffering, flushing, replacing documents and merging segments.

Each shard directory has a manifest.json that lists its live segments *and* the next Kafka
offset to read. Both change in one atomic rename, so a crash can neither lose a page nor index
it twice: the worker just resumes from the offset that matches the segments on disk.
"""

import json
import os
import time
import zlib
from pathlib import Path

from .segment import Segment, concat_tokens, tokens_from_pages, write_segment

MANIFEST = "manifest.json"
MERGE_FACTOR = 8
# Raise this when the content of segments changes. Indexers then rebuild from Kafka by themselves.
FORMAT = 2


class ShardFenced(RuntimeError):
    """Another worker has taken over this shard."""


def shard_for(url: str, num_shards: int) -> int:
    # Not hash(): that is randomized per process.
    return zlib.crc32(url.encode()) % num_shards


def shard_dir(index_dir: Path, shard: int) -> Path:
    return index_dir / f"shard-{shard:03d}"


def read_manifest(directory: Path) -> dict | None:
    """The shard's manifest, or None if there is no index in the current format."""
    try:
        manifest = json.loads((directory / MANIFEST).read_text())
    except FileNotFoundError:
        return None
    return manifest if manifest.get("format") == FORMAT else None


class ShardWriter:
    def __init__(self, directory: Path, flush_docs: int = 1000, flush_seconds: float = 2.0):
        self.dir = directory
        self.flush_docs = flush_docs
        self.flush_seconds = flush_seconds
        directory.mkdir(parents=True, exist_ok=True)

        manifest = read_manifest(directory) or {
            "epoch": 0,
            "generation": 0,
            "next_offset": 0,
            "segments": [],
        }
        self.next_offset: int = manifest["next_offset"]
        self._generation: int = manifest["generation"]
        # Taking a new epoch fences off a previous owner that is still running.
        # Starting from the clock keeps versions unique even if the index was deleted and rebuilt.
        self._epoch: int = max(manifest["epoch"] + 1, int(time.time()))
        self._counter = 0
        self._segments: dict[str, Segment] = {}
        self._deleted: dict[str, set[int]] = {}
        self._where: dict[str, tuple[str, int]] = {}  # url -> (segment file, doc id)
        for entry in manifest["segments"]:
            self._register(entry["file"], set(entry["deleted"]))
        self._write_manifest()
        for path in directory.glob("seg-*"):
            if path.name not in self._segments:
                self._remove(path)

        self._buffer: dict[str, tuple[str, str]] = {}  # url -> (title, text); last write wins
        self._buffered_since = 0.0

    def _register(self, file: str, deleted: set[int]) -> None:
        segment = Segment(self.dir / file)
        self._segments[file] = segment
        self._deleted[file] = deleted
        for doc, url in enumerate(segment.urls()):
            if doc not in deleted:
                self._where[url] = (file, doc)

    @staticmethod
    def _remove(path: Path) -> None:
        try:
            path.unlink()
        except OSError:
            pass  # still mapped by a reader on Windows; removed when the shard is next opened

    def _new_file(self) -> str:
        self._counter += 1
        return f"seg-{self._epoch}-{self._counter:06d}.idx"

    def _write_manifest(self) -> None:
        self._generation += 1
        manifest = {
            "format": FORMAT,
            "epoch": self._epoch,
            "generation": self._generation,
            "next_offset": self.next_offset,
            "segments": [{"file": f, "deleted": sorted(self._deleted[f])} for f in self._segments],
        }
        tmp = self.dir / f"{MANIFEST}.{self._epoch}.tmp"
        with open(tmp, "w") as f:
            json.dump(manifest, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.dir / MANIFEST)
        if os.name == "posix":  # make the rename itself durable
            fd = os.open(self.dir, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)

    def _check_owner(self) -> None:
        current = read_manifest(self.dir)
        if current is None or current["epoch"] != self._epoch:
            raise ShardFenced(f"{self.dir} now belongs to another worker")

    @property
    def num_segments(self) -> int:
        return len(self._segments)

    @property
    def num_docs(self) -> int:
        """Searchable documents, without the buffer."""
        return len(self._where)

    @property
    def dirty(self) -> bool:
        return bool(self._buffer)

    def add(self, url: str, title: str, text: str) -> None:
        if not self._buffer:
            self._buffered_since = time.monotonic()
        self._buffer[url] = (title, text)

    def should_flush(self) -> bool:
        return self.dirty and (
            len(self._buffer) >= self.flush_docs
            or time.monotonic() - self._buffered_since >= self.flush_seconds
        )

    def flush(self) -> None:
        """Make buffered pages searchable and record the Kafka offset they reach."""
        if not self._buffer:
            return
        file = self._new_file()
        pages = [(url, title, text) for url, (title, text) in self._buffer.items()]
        write_segment(self.dir / file, tokens_from_pages(pages))
        self._check_owner()
        for url in self._buffer:  # a page crawled again replaces its older version
            if old := self._where.get(url):
                self._deleted[old[0]].add(old[1])
        self._register(file, set())
        self._write_manifest()
        self._buffer.clear()
        while group := self._merge_candidates():
            self._merge(group)

    def _merge_candidates(self) -> list[str]:
        """Pick MERGE_FACTOR segments of similar size, so each page is rewritten O(log n) times."""
        tiers: dict[int, list[str]] = {}
        for file, segment in self._segments.items():
            live = segment.num_docs - len(self._deleted[file])
            tier, size = 0, self.flush_docs
            while live > size:
                tier, size = tier + 1, size * MERGE_FACTOR
            tiers.setdefault(tier, []).append(file)
        for tier in sorted(tiers):
            if len(tiers[tier]) >= MERGE_FACTOR:
                return tiers[tier][:MERGE_FACTOR]
        return []

    def _merge(self, files: list[str]) -> None:
        merged = concat_tokens([self._segments[f].to_tokens(self._deleted[f]) for f in files])
        file = self._new_file()
        write_segment(self.dir / file, merged)
        self._check_owner()
        old = [self._segments.pop(f) for f in files]
        for f in files:
            del self._deleted[f]
        self._register(file, set())
        self._write_manifest()
        for segment in old:
            segment.close()
            self._remove(segment.path)

    def close(self) -> None:
        for segment in self._segments.values():
            segment.close()
        self._segments.clear()
