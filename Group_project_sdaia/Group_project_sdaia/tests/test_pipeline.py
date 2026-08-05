"""Basic unit/integration checks for deliverables."""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src import ensure_dirs, load_config
from src.contracts.schemas import validate_event
from src.ingestion.producer import EventProducer
from src.ingestion.consumer import EventConsumer
from src.lakehouse.pipeline import run_lakehouse, _read_table
from src.quality.expectations import run_quality_gate
from src.rag.hybrid_search import reciprocal_rank_fusion
from src.rag.pipeline import build_rag_index, ask
from src.lineage.openlineage_emitter import OpenLineageEmitter


def test_schema_validation():
    ok, reason = validate_event(
        {
            "event_id": "e1",
            "customer_id": "c1",
            "event_type": "purchase",
            "amount": 10,
            "currency": "sar",
            "channel": "web",
            "event_ts": "2026-08-01T00:00:00Z",
        }
    )
    assert ok is not None and reason is None
    bad, reason = validate_event({"event_id": "e2", "amount": -1})
    assert bad is None and reason


def test_rrf():
    fused = reciprocal_rank_fusion([[0, 1, 2], [2, 0, 3]])
    assert fused[0][0] in {0, 2}


def test_end_to_end_smoke(tmp_path=None):
    cfg = load_config()
    # isolate run under data (idempotent enough for demo)
    ensure_dirs(cfg)
    lineage = OpenLineageEmitter(cfg["paths"]["lineage_events"])

    producer = EventProducer(cfg, lineage=lineage)
    # reset broker topics + all consumer offsets for a clean test
    if producer._local is not None:
        producer._local.broker.reset_topic(cfg["kafka"]["topics"]["events"])
        producer._local.broker.reset_topic(cfg["kafka"]["topics"]["dlq"])
        for offset_file in producer._local.broker.root.glob(".offsets_*"):
            offset_file.unlink(missing_ok=True)

    from src.ingestion.producer import load_jsonl

    stats = producer.publish_many(load_jsonl(cfg["paths"]["sample_events"]))
    assert stats["accepted"] >= 10
    assert stats["rejected"] >= 2

    consumed = EventConsumer(cfg, lineage=lineage).consume_batch(max_messages=500)
    assert consumed["accepted_count"] >= 10
    assert consumed["rejected_count"] >= 1

    lake = run_lakehouse(consumed["accepted"], cfg, lineage=lineage)
    assert lake["bronze"]["rows"] >= 10
    assert lake["silver"]["rows"] == 10  # evt-002 upserted to one row
    # upsert: evt-002 appears once
    silver_df = _read_table(Path(cfg["paths"]["delta_silver"]))
    assert (silver_df["event_id"] == "evt-002").sum() == 1
    assert lake["gold"]["rows"] >= 1
    assert lake["gold"].get("aggregate") is True

    q = run_quality_gate(cfg["paths"]["delta_silver"], cfg, lineage=lineage)
    assert q["success"] is True

    idx = build_rag_index(cfg, lineage=lineage)
    assert idx["chunks"] >= 3
    ans = ask("What happens to malformed Kafka records?", cfg, lineage=lineage)
    assert ans["grounded"] is True
    assert len(ans["citations"]) >= 1

    # lineage has START/COMPLETE
    lines = Path(cfg["paths"]["lineage_events"]).read_text(encoding="utf-8").strip().splitlines()
    types = {json.loads(x)["eventType"] for x in lines}
    assert "START" in types and "COMPLETE" in types


if __name__ == "__main__":
    test_schema_validation()
    test_rrf()
    test_end_to_end_smoke()
    print("ALL TESTS PASSED")
