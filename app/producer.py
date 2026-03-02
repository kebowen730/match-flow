import logging
from typing import Optional

import orjson
from aiokafka import AIOKafkaProducer

from app.config import settings

logger = logging.getLogger(__name__)

producer: Optional[AIOKafkaProducer] = None


async def start_producer() -> AIOKafkaProducer:
    global producer
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        value_serializer=lambda v: orjson.dumps(v),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        compression_type="lz4",
        linger_ms=10,
        max_batch_size=32768,
    )
    await producer.start()
    return producer


async def stop_producer():
    global producer
    if producer:
        await producer.stop()
        producer = None


def is_connected() -> bool:
    return producer is not None and bool(producer.client.cluster.brokers())


async def send_event(topic: str, key: str, value: dict):
    if not producer:
        raise RuntimeError("Producer not started")
    await producer.send_and_wait(topic, value=value, key=key)
