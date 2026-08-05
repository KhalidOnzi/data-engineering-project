#!/usr/bin/env python
"""
STEP 1 of 5 — Ingestion
Produces sample events to the broker, then consumes + validates them.
Invalid records are routed to the DLQ / quarantine folder.

Run:  python run/1_ingest.py
"""
from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src import ensure_dirs, load_config
from src.ingestion.consumer import EventConsumer
from src.ingestion.producer import produce_from_sample
from src.ingestion.local_broker import get_broker
from src.lineage.openlineage_emitter import OpenLineageEmitter


def reset_state(cfg: dict) -> None:
    """Fresh run: clear broker topics, offsets, and downstream layers."""
    data_root = Path(cfg["paths"]["sample_events"]).parents[1]
    broker = get_broker(data_root)
    for topic in cfg["kafka"]["topics"].values():
        broker.reset_topic(topic)
    for offset_file in (data_root / "kafka_broker").glob(".offsets_*"):
        offset_file.unlink(missing_ok=True)
    for key in ("delta_bronze", "delta_silver", "delta_gold", "quarantine", "rag_index", "quality_reports"):
        path = Path(cfg["paths"][key])
        shutil.rmtree(path, ignore_errors=True)
        path.mkdir(parents=True, exist_ok=True)
    lineage_path = Path(cfg["paths"]["lineage_events"])
    if lineage_path.exists():
        lineage_path.unlink()


def main() -> None:
    cfg = load_config()
    ensure_dirs(cfg)
    reset_state(cfg)
    lineage = OpenLineageEmitter(cfg["paths"]["lineage_events"])

    produce_stats = produce_from_sample(cfg, lineage=lineage)
    consumer = EventConsumer(cfg, lineage=lineage)
    consume_stats = consumer.consume_batch(max_messages=500)

    # Save accepted records to disk so step 2 can pick them up
    accepted_path = ROOT / "data" / "ingested_accepted.json"
    accepted_path.write_text(json.dumps(consume_stats["accepted"], default=str, indent=2), encoding="utf-8")

    print(json.dumps({
        "step": "1/5 ingest",
        "produced": produce_stats,
        "consumed_accepted": consume_stats["accepted_count"],
        "consumed_rejected": consume_stats["rejected_count"],
        "quarantine_dir": cfg["paths"]["quarantine"],
    }, indent=2, default=str))


if __name__ == "__main__":
    main()
