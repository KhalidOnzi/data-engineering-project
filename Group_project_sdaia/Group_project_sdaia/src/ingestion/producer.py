"""Kafka / local-broker producer with schema validation at the boundary."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Iterable

from src.contracts.schemas import EventRecord, validate_event
from src.ingestion.local_broker import LocalProducer, get_broker
from src.lineage.openlineage_emitter import OpenLineageEmitter


def _try_real_kafka_producer(bootstrap: str):
    try:
        from kafka import KafkaProducer  # type: ignore

        return KafkaProducer(
            bootstrap_servers=bootstrap,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
        )
    except Exception:
        return None


class EventProducer:
    def __init__(self, cfg: dict[str, Any], lineage: OpenLineageEmitter | None = None):
        self.cfg = cfg
        self.lineage = lineage
        self.topic = cfg["kafka"]["topics"]["events"]
        self.dlq = cfg["kafka"]["topics"]["dlq"]
        self.use_local = bool(cfg["kafka"].get("use_local_broker", True))
        self._kafka = None
        self._local: LocalProducer | None = None

        if not self.use_local:
            self._kafka = _try_real_kafka_producer(cfg["kafka"]["bootstrap_servers"])
        if self._kafka is None:
            broker = get_broker(Path(cfg["paths"]["sample_events"]).parents[1])
            broker.create_topic(self.topic)
            broker.create_topic(self.dlq)
            self._local = LocalProducer(broker)
            self.use_local = True

    def _send(self, topic: str, payload: dict[str, Any], key: str | None = None) -> None:
        if self._local is not None:
            self._local.send(topic, value=json.dumps(payload, default=str), key=key)
        else:
            assert self._kafka is not None
            self._kafka.send(topic, value=payload, key=key)

    def publish_raw(self, raw: dict[str, Any]) -> tuple[bool, str | None]:
        """Validate then publish. Invalid records go to DLQ with rejection reason."""
        record, reason = validate_event(raw)
        if record is None:
            dlq_payload = {
                "raw": raw,
                "rejection_reason": reason,
                "target_topic": self.topic,
            }
            self._send(self.dlq, dlq_payload, key=str(raw.get("event_id", "unknown")))
            return False, reason
        payload = json.loads(record.model_dump_json())
        self._send(self.topic, payload, key=record.event_id)
        return True, None

    def publish_many(self, records: Iterable[dict[str, Any]]) -> dict[str, int]:
        ok = bad = 0
        run_id = None
        if self.lineage:
            run_id = self.lineage.start("ingestion_produce", inputs=["sample_events"], outputs=[self.topic])
        try:
            for raw in records:
                success, _ = self.publish_raw(raw)
                if success:
                    ok += 1
                else:
                    bad += 1
            if self.lineage and run_id:
                self.lineage.complete(run_id, "ingestion_produce", facets={"accepted": ok, "rejected": bad})
        except Exception as exc:
            if self.lineage and run_id:
                self.lineage.fail(run_id, "ingestion_produce", error=str(exc))
            raise
        if self._kafka is not None:
            self._kafka.flush()
        return {"accepted": ok, "rejected": bad, "mode": "local" if self.use_local else "kafka"}


def load_jsonl(path: Path | str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with Path(path).open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def produce_from_sample(cfg: dict[str, Any], lineage: OpenLineageEmitter | None = None) -> dict[str, int]:
    producer = EventProducer(cfg, lineage=lineage)
    records = load_jsonl(cfg["paths"]["sample_events"])
    return producer.publish_many(records)
