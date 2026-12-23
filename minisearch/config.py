"""Settings shared by all processes, read from environment variables."""

import os
from dataclasses import dataclass, field
from pathlib import Path


def _env(name: str, default: str):
    return field(default_factory=lambda: os.environ.get(name, default))


def _env_int(name: str, default: int):
    return field(default_factory=lambda: int(os.environ.get(name, default)))


def _env_float(name: str, default: float):
    return field(default_factory=lambda: float(os.environ.get(name, default)))


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str = _env("KAFKA_BOOTSTRAP", "localhost:9092")
    kafka_topic: str = _env("KAFKA_TOPIC", "pages")
    kafka_group: str = _env("KAFKA_GROUP", "indexers")
    redis_url: str = _env("REDIS_URL", "redis://localhost:6379/0")
    index_dir: Path = field(default_factory=lambda: Path(os.environ.get("INDEX_DIR", "data/index")))

    # One Kafka partition per shard. Changing this means re-creating the topic and the index.
    num_shards: int = _env_int("NUM_SHARDS", 4)

    # Indexer: a buffer becomes a searchable segment after this many docs or seconds.
    flush_docs: int = _env_int("FLUSH_DOCS", 1000)
    flush_seconds: float = _env_float("FLUSH_SECONDS", 2.0)

    # API
    refresh_seconds: float = _env_float("REFRESH_SECONDS", 1.0)
    cache_enabled: bool = field(
        default_factory=lambda: os.environ.get("CACHE_ENABLED", "1") not in ("0", "false")
    )
    cache_ttl: int = _env_int("CACHE_TTL", 300)
    # A query must have been seen this often before its result is cached.
    cache_min_count: int = _env_int("CACHE_MIN_COUNT", 2)
    # A query must have been seen this often before it is suggested to other people.
    suggest_min_count: int = _env_int("SUGGEST_MIN_COUNT", 2)
