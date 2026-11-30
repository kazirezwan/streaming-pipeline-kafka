"""Broker adapters with one small interface.

`InMemoryBroker` mimics the Kafka model (partitions, offsets, key-based
partitioning, explicit seek) so the processor is unit-tested without a cluster.
`KafkaClient` wraps confluent-kafka for Redpanda/Kafka. Offsets are *not*
committed to Kafka: they are stored with the results in the sink, in the same
transaction (see sink.py), which is what makes results exactly-once.
"""
from __future__ import annotations

import zlib
from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class Message:
    topic: str
    partition: int
    offset: int
    key: str
    value: bytes
    timestamp_ms: int  # broker/arrival time


class Consumer(Protocol):
    partitions: list[int]

    def seek(self, positions: dict[int, int]) -> None: ...
    def poll_batch(self, max_messages: int) -> list[Message]: ...
    def close(self) -> None: ...


def partition_for(key: str, n: int) -> int:
    return zlib.crc32(key.encode()) % n


class InMemoryBroker:
    def __init__(self, topic: str, partitions: int = 3):
        self.topic = topic
        self.logs: list[list[Message]] = [[] for _ in range(partitions)]

    def produce(self, key: str, value: bytes, timestamp_ms: int) -> None:
        p = partition_for(key, len(self.logs))
        self.logs[p].append(Message(self.topic, p, len(self.logs[p]), key, value, timestamp_ms))

    def consumer(self) -> InMemoryConsumer:
        return InMemoryConsumer(self)


class InMemoryConsumer:
    """Reads partitions in broker-timestamp order, like a consumer keeping up live."""

    def __init__(self, broker: InMemoryBroker):
        self.broker = broker
        self.partitions = list(range(len(broker.logs)))
        self.pos = dict.fromkeys(self.partitions, 0)

    def seek(self, positions: dict[int, int]) -> None:
        self.pos.update(positions)

    def poll_batch(self, max_messages: int = 500) -> list[Message]:
        out: list[Message] = []
        while len(out) < max_messages:
            heads = [(self.broker.logs[p][self.pos[p]].timestamp_ms, p) for p in self.partitions
                     if self.pos[p] < len(self.broker.logs[p])]
            if not heads:
                break
            _, p = min(heads)
            out.append(self.broker.logs[p][self.pos[p]])
            self.pos[p] += 1
        return out

    def close(self) -> None:
        pass


class KafkaClient:
    """Thin confluent-kafka wrapper (Redpanda in docker-compose and CI)."""

    def __init__(self, bootstrap: str, topic: str):
        self.bootstrap, self.topic = bootstrap, topic

    def create_topic(self, partitions: int = 3) -> None:
        from confluent_kafka.admin import AdminClient, NewTopic
        admin = AdminClient({"bootstrap.servers": self.bootstrap})
        fs = admin.create_topics([NewTopic(self.topic, partitions, 1)])
        for f in fs.values():
            try:
                f.result(30)
            except Exception as exc:  # topic may already exist
                if "TOPIC_ALREADY_EXISTS" not in str(exc):
                    raise

    def producer(self):
        from confluent_kafka import Producer
        # Idempotent producer: broker de-duplicates producer retries.
        return Producer({"bootstrap.servers": self.bootstrap, "enable.idempotence": True,
                         "linger.ms": 20, "compression.type": "lz4"})

    def consumer(self, group: str) -> KafkaConsumer:
        return KafkaConsumer(self.bootstrap, self.topic, group)


class KafkaConsumer:
    def __init__(self, bootstrap: str, topic: str, group: str):
        from confluent_kafka import Consumer as CK
        self.topic = topic
        self.c = CK({"bootstrap.servers": bootstrap, "group.id": group,
                     "enable.auto.commit": False, "auto.offset.reset": "earliest"})
        md = self.c.list_topics(topic, timeout=30)
        self.partitions = sorted(md.topics[topic].partitions)
        self.seek({})

    def seek(self, positions: dict[int, int]) -> None:
        from confluent_kafka import OFFSET_BEGINNING, TopicPartition
        self.c.assign([TopicPartition(self.topic, p, positions.get(p, OFFSET_BEGINNING))
                       for p in self.partitions])

    def poll_batch(self, max_messages: int = 500, timeout: float = 1.0) -> list[Message]:
        out = []
        for m in self.c.consume(max_messages, timeout):
            if m.error():
                continue
            out.append(Message(m.topic(), m.partition(), m.offset(),
                               (m.key() or b"").decode(), m.value(), m.timestamp()[1]))
        return out

    def close(self) -> None:
        self.c.close()
