"""Topic setup shared by the crawler and the indexers."""

import asyncio
import logging

from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import KafkaConnectionError, KafkaError, TopicAlreadyExistsError

log = logging.getLogger(__name__)

MAX_MESSAGE_BYTES = 2_000_000


async def ensure_topic(bootstrap: str, topic: str, partitions: int, wait: float = 60) -> None:
    """Create the topic with one partition per shard, waiting for the broker to come up."""
    deadline = asyncio.get_running_loop().time() + wait
    while True:
        admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
        try:
            await admin.start()
            break
        except KafkaConnectionError:
            await admin.close()
            if asyncio.get_running_loop().time() > deadline:
                raise
            log.info("waiting for Kafka at %s", bootstrap)
            await asyncio.sleep(1)
    try:
        if topic not in await admin.list_topics():
            config = {
                "max.message.bytes": str(MAX_MESSAGE_BYTES),
                # Keep the latest version of every page forever, so the topic can always be used
                # to rebuild the index from nothing.
                "cleanup.policy": "compact",
            }
            try:
                response = await admin.create_topics(
                    [NewTopic(topic, partitions, 1, topic_configs=config)]
                )
                for name, code, *_ in response.topic_errors:
                    if code not in (0, TopicAlreadyExistsError.errno):
                        raise KafkaError(f"cannot create topic {name}: error {code}")
            except TopicAlreadyExistsError:
                pass  # another process won the race
        for _ in range(20):  # metadata takes a moment to spread
            found = await admin.describe_topics([topic])
            actual = len(found[0]["partitions"])
            if actual:
                break
            await asyncio.sleep(0.5)
        if actual != partitions:
            raise RuntimeError(
                f"topic {topic!r} has {actual} partitions but NUM_SHARDS is {partitions}; "
                "they must match, because a partition is a shard"
            )
    finally:
        await admin.close()
