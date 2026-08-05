"""Kafka / local-broker consumer with schema validation and quarantine routing."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.contracts.schemas import validate_event
from src.ingestion.local_broker import LocalConsumer, get_broker
from src.lineage.openlineage_emitter import OpenLineageEmitter


def _write_quarantine(quarantine_dir: Path, raw: dict[str, Any], reason: str, source: str) -> Path:
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
    path = quarantine_dir / f"rejected_{ts}.json"
    payload = {
        "rejected_at": datetime.now(timezone.utc).isoformat(),
        "source": source,
        "rejection_reason": reason,
        "raw": raw,
    }
    path.write_text(json.dumps(payload, indent=2, default=str, ensure_ascii=False), encoding="utf-8")
    return path


class EventConsumer:
    def __init__(self, cfg: dict[str, Any], lineage: OpenLineageEmitter | None = None):
        self.cfg = cfg
        self.lineage = lineage
        self.topic = cfg["kafka"]["topics"]["events"]
        self.dlq = cfg["kafka"]["topics"]["dlq"]
        self.quarantine_dir = Path(cfg["paths"]["quarantine"])
        self.group_id = cfg["kafka"]["consumer_group"]
        self.use_local = bool(cfg["kafka"].get("use_local_broker", True))
        self._local: LocalConsumer | None = None
        self._kafka = None

        if not self.use_local:
            try:
                from kafka import KafkaConsumer  # type: ignore

                self._kafka = KafkaConsumer(
                    self.topic,
                    bootstrap_servers=cfg["kafka"]["bootstrap_servers"],
                    group_id=self.group_id,
                    auto_offset_reset="earliest",
                    enable_auto_commit=True,
                    value_deserializer=lambda b: json.loads(b.decode("utf-8")),
                    consumer_timeout_ms=2000,
                )
            except Exception:
                self._kafka = None

        if self._kafka is None:
            data_root = Path(cfg["paths"]["sample_events"]).parents[1]
            broker = get_broker(data_root)
            self._local = LocalConsumer(broker, self.topic, group_id=self.group_id)
            self.use_local = True

    def consume_batch(self, max_messages: int | None = None) -> dict[str, Any]:
        max_n = max_messages or int(self.cfg["ingestion"].get("batch_size", 50))
        run_id = None
        if self.lineage:
            run_id = self.lineage.start(
                "ingestion_consume",
                inputs=[self.topic],
                outputs=["bronze_candidates", "quarantine"],
            )
        accepted: list[dict[str, Any]] = []
        rejected = 0
        try:
            if self._local is not None:
                msgs = self._local.poll(max_messages=max_n, timeout_s=0.2)
                payloads = [json.loads(m.value.decode("utf-8")) for m in msgs]
            else:
                assert self._kafka is not None
                payloads = []
                for i, msg in enumerate(self._kafka):
                    payloads.append(msg.value)
                    if i + 1 >= max_n:
                        break

            for raw in payloads:
                record, reason = validate_event(raw)
                if record is None:
                    rejected += 1
                    _write_quarantine(self.quarantine_dir, raw, reason or "invalid", self.topic)
                    # Also mirror to DLQ topic via local broker when available
                    if self._local is not None:
                        self._local.broker.produce(
                            self.dlq,
                            value=json.dumps(
                                {"raw": raw, "rejection_reason": reason, "source": "consumer"},
                                default=str,
                            ),
                            key=str(raw.get("event_id", "unknown")),
                        )
                else:
                    accepted.append(json.loads(record.model_dump_json()))

            # Drain DLQ into quarantine zone (records rejected at produce time)
            if self._local is not None:
                dlq_consumer = LocalConsumer(
                    self._local.broker, self.dlq, group_id=f"{self.group_id}-dlq"
                )
                for msg in dlq_consumer.poll(max_messages=500, timeout_s=0.1):
                    obj = json.loads(msg.value.decode("utf-8"))
                    _write_quarantine(
                        self.quarantine_dir,
                        obj.get("raw", obj),
                        obj.get("rejection_reason", "dlq"),
                        self.dlq,
                    )
                    rejected += 1

            result = {
                "accepted": accepted,
                "accepted_count": len(accepted),
                "rejected_count": rejected,
                "mode": "local" if self.use_local else "kafka",
            }
            if self.lineage and run_id:
                self.lineage.complete(
                    run_id,
                    "ingestion_consume",
                    facets={"accepted": len(accepted), "rejected": rejected},
                )
            return result
        except Exception as exc:
            if self.lineage and run_id:
                self.lineage.fail(run_id, "ingestion_consume", error=str(exc))
            raise
