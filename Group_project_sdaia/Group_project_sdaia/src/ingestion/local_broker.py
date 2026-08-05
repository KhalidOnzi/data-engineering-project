"""Local file-backed Kafka-compatible broker for environments without Docker Kafka."""

from __future__ import annotations

import json
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator


@dataclass
class BrokerMessage:
    topic: str
    value: bytes
    key: bytes | None
    offset: int
    timestamp: float
    headers: dict[str, str]


class LocalKafkaBroker:
    """Persist messages per topic under data/kafka_broker/<topic>.jsonl."""

    def __init__(self, root: Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self._locks: dict[str, threading.Lock] = {}
        self._global = threading.Lock()

    def _topic_path(self, topic: str) -> Path:
        return self.root / f"{topic}.jsonl"

    def _lock_for(self, topic: str) -> threading.Lock:
        with self._global:
            if topic not in self._locks:
                self._locks[topic] = threading.Lock()
            return self._locks[topic]

    def create_topic(self, topic: str) -> None:
        path = self._topic_path(topic)
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            path.touch()

    def produce(
        self,
        topic: str,
        value: bytes | str,
        key: bytes | str | None = None,
        headers: dict[str, str] | None = None,
    ) -> int:
        self.create_topic(topic)
        if isinstance(value, str):
            value = value.encode("utf-8")
        if isinstance(key, str):
            key = key.encode("utf-8")
        lock = self._lock_for(topic)
        with lock:
            path = self._topic_path(topic)
            offset = 0
            if path.exists() and path.stat().st_size > 0:
                with path.open("r", encoding="utf-8") as f:
                    for line in f:
                        if line.strip():
                            offset += 1
            record = {
                "offset": offset,
                "timestamp": time.time(),
                "key": key.decode("utf-8") if key else None,
                "value": value.decode("utf-8"),
                "headers": headers or {},
            }
            with path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(record, ensure_ascii=False) + "\n")
            return offset

    def consume(
        self,
        topic: str,
        from_offset: int = 0,
        max_messages: int | None = None,
        timeout_s: float = 0.0,
    ) -> list[BrokerMessage]:
        self.create_topic(topic)
        deadline = time.time() + timeout_s
        collected: list[BrokerMessage] = []
        while True:
            path = self._topic_path(topic)
            with self._lock_for(topic):
                lines: list[str] = []
                if path.exists():
                    with path.open("r", encoding="utf-8") as f:
                        lines = [ln for ln in f if ln.strip()]
            for line in lines[from_offset + len(collected) :]:
                obj = json.loads(line)
                collected.append(
                    BrokerMessage(
                        topic=topic,
                        value=obj["value"].encode("utf-8"),
                        key=obj["key"].encode("utf-8") if obj.get("key") else None,
                        offset=obj["offset"],
                        timestamp=obj["timestamp"],
                        headers=obj.get("headers") or {},
                    )
                )
                if max_messages is not None and len(collected) >= max_messages:
                    return collected
            if timeout_s <= 0 or time.time() >= deadline:
                return collected
            time.sleep(0.05)

    def iter_consume(
        self, topic: str, from_offset: int = 0, max_messages: int | None = None
    ) -> Iterator[BrokerMessage]:
        for msg in self.consume(topic, from_offset=from_offset, max_messages=max_messages):
            yield msg

    def reset_topic(self, topic: str) -> None:
        path = self._topic_path(topic)
        if path.exists():
            path.unlink()
        self.create_topic(topic)


class LocalProducer:
    def __init__(self, broker: LocalKafkaBroker):
        self.broker = broker

    def send(
        self,
        topic: str,
        value: bytes | str,
        key: bytes | str | None = None,
        headers: dict[str, str] | None = None,
    ) -> int:
        return self.broker.produce(topic, value=value, key=key, headers=headers)

    def flush(self) -> None:
        return None


class LocalConsumer:
    def __init__(self, broker: LocalKafkaBroker, topic: str, group_id: str = "default"):
        self.broker = broker
        self.topic = topic
        self.group_id = group_id
        self._offset_path = broker.root / f".offsets_{group_id}_{topic}.txt"
        self._offset = self._load_offset()

    def _load_offset(self) -> int:
        if self._offset_path.exists():
            return int(self._offset_path.read_text(encoding="utf-8").strip() or "0")
        return 0

    def _save_offset(self) -> None:
        self._offset_path.write_text(str(self._offset), encoding="utf-8")

    def poll(self, max_messages: int = 100, timeout_s: float = 0.5) -> list[BrokerMessage]:
        msgs = self.broker.consume(
            self.topic, from_offset=self._offset, max_messages=max_messages, timeout_s=timeout_s
        )
        if msgs:
            self._offset = msgs[-1].offset + 1
            self._save_offset()
        return msgs

    def reset(self) -> None:
        self._offset = 0
        self._save_offset()


def get_broker(data_root: Path | str) -> LocalKafkaBroker:
    root = Path(data_root) / "kafka_broker"
    return LocalKafkaBroker(root)


def new_run_id() -> str:
    return str(uuid.uuid4())
