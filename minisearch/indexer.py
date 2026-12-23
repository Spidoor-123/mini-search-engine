"""Indexer worker: consumes pages from Kafka and maintains the shards assigned to it.

A partition is a shard, so Kafka's consumer group decides which worker owns which shard, and
moves shards to the remaining workers when one dies.
"""

import asyncio
import logging
import signal

import orjson
from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener, TopicPartition
from aiokafka.errors import KafkaError

from .config import Settings
from .kafka import MAX_MESSAGE_BYTES, ensure_topic
from .shard import ShardFenced, ShardWriter, shard_dir

log = logging.getLogger("indexer")


class Indexer(ConsumerRebalanceListener):
    def __init__(self, settings: Settings):
        self.settings = settings
        self.writers: dict[int, ShardWriter] = {}
        self._lock = asyncio.Lock()  # rebalances must not run in the middle of a batch
        self._stopping = asyncio.Event()
        self._failure: Exception | None = None

    def stop(self) -> None:
        self._stopping.set()

    async def run(self) -> None:
        s = self.settings
        await ensure_topic(s.kafka_bootstrap, s.kafka_topic, s.num_shards)
        self.consumer = AIOKafkaConsumer(
            bootstrap_servers=s.kafka_bootstrap,
            group_id=s.kafka_group,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            max_partition_fetch_bytes=MAX_MESSAGE_BYTES,
            session_timeout_ms=30_000,
        )
        self.consumer.subscribe([s.kafka_topic], listener=self)
        await self.consumer.start()
        log.info("started")
        try:
            while not self._stopping.is_set():
                batches = await self.consumer.getmany(timeout_ms=250, max_records=500)
                async with self._lock:
                    if self._failure:
                        raise self._failure
                    await self._index(batches)
        finally:
            async with self._lock:
                await self._release(list(self.writers))
            await self.consumer.stop()
            log.info("stopped")

    async def _index(self, batches: dict) -> None:
        for tp, messages in batches.items():
            writer = self.writers.get(tp.partition)
            if writer is None:
                continue  # fetched just before the shard moved to another worker
            for message in messages:
                if message.offset < writer.next_offset:
                    continue
                try:
                    page = orjson.loads(message.value)
                    writer.add(page["url"], page["title"], page["text"])
                except (orjson.JSONDecodeError, KeyError, TypeError) as error:
                    log.error("skipping bad message %s@%d: %r", tp, message.offset, error)
                writer.next_offset = message.offset + 1
        for shard, writer in list(self.writers.items()):
            if writer.should_flush():
                await self._flush(shard)

    async def _flush(self, shard: int) -> None:
        writer = self.writers[shard]
        try:
            # In a thread, so that heartbeats keep running during a long merge.
            await asyncio.to_thread(writer.flush)
        except ShardFenced as error:
            log.warning("%s; dropping it", error)
            del self.writers[shard]
            return
        log.info("shard %d: %d docs, %d segments", shard, writer.num_docs, writer.num_segments)
        # The manifest is the source of truth. This commit only makes consumer lag visible.
        try:
            tp = TopicPartition(self.settings.kafka_topic, shard)
            await self.consumer.commit({tp: writer.next_offset})
        except KafkaError as error:
            log.warning("offset commit failed: %r", error)

    async def _release(self, shards: list[int]) -> None:
        for shard in shards:
            if shard in self.writers and self.writers[shard].dirty:
                await self._flush(shard)
            if writer := self.writers.pop(shard, None):
                writer.close()

    async def on_partitions_revoked(self, revoked) -> None:
        async with self._lock:
            try:
                await self._release([tp.partition for tp in revoked])
            except Exception as error:  # aiokafka would only log it
                self._failure = error

    async def on_partitions_assigned(self, assigned) -> None:
        async with self._lock:
            try:
                await self._acquire(assigned)
            except Exception as error:
                self._failure = error

    async def _acquire(self, assigned) -> None:
        if not assigned:
            return
        s = self.settings
        ends = await self.consumer.end_offsets(assigned)
        for tp in assigned:
            writer = await asyncio.to_thread(
                ShardWriter, shard_dir(s.index_dir, tp.partition), s.flush_docs, s.flush_seconds
            )
            if writer.next_offset > ends[tp]:
                log.warning("shard %d is ahead of Kafka; the topic was re-created", tp.partition)
                writer.next_offset = 0
            self.consumer.seek(tp, writer.next_offset)
            self.writers[tp.partition] = writer
        log.info("now owning shards %s", sorted(self.writers))


async def _main() -> None:
    indexer = Indexer(Settings())
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, indexer.stop)
        except NotImplementedError:  # Windows
            pass
    await indexer.run()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("aiokafka").setLevel(logging.WARNING)
    asyncio.run(_main())
