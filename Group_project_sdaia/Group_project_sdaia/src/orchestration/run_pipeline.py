"""Local orchestrator mirroring the Airflow DAG task graph and quality-gate halt behavior."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src import ensure_dirs, load_config
from src.ingestion.consumer import EventConsumer
from src.ingestion.producer import produce_from_sample
from src.lakehouse.pipeline import build_gold, merge_silver, write_bronze
from src.lineage.openlineage_emitter import OpenLineageEmitter
from src.quality.expectations import QualityGateFailed, run_quality_gate
from src.rag.pipeline import run_rag_demo


def _reset_local_state(cfg: dict[str, Any]) -> None:
    """Make demos idempotent when using the file-backed broker + layer folders."""
    from src.ingestion.local_broker import get_broker

    data_root = Path(cfg["paths"]["sample_events"]).parents[1]
    broker = get_broker(data_root)
    for topic in cfg["kafka"]["topics"].values():
        broker.reset_topic(topic)
    # reset consumer offsets
    for offset_file in (data_root / "kafka_broker").glob(".offsets_*"):
        offset_file.unlink(missing_ok=True)
    # clean layer outputs for a fresh run
    for key in ("delta_bronze", "delta_silver", "delta_gold", "quarantine", "rag_index", "quality_reports"):
        path = Path(cfg["paths"][key])
        if path.exists():
            import shutil

            shutil.rmtree(path, ignore_errors=True)
        path.mkdir(parents=True, exist_ok=True)
    lineage_path = Path(cfg["paths"]["lineage_events"])
    if lineage_path.exists():
        lineage_path.unlink()


def run_all(cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    cfg = cfg or load_config()
    ensure_dirs(cfg)
    if cfg["kafka"].get("use_local_broker", True):
        _reset_local_state(cfg)
    lineage = OpenLineageEmitter(cfg["paths"]["lineage_events"])

    # 1) Ingestion produce
    produce_stats = produce_from_sample(cfg, lineage=lineage)

    # 2) Ingestion consume + validate + quarantine
    consumer = EventConsumer(cfg, lineage=lineage)
    consume_stats = consumer.consume_batch(max_messages=500)
    records = consume_stats["accepted"]

    # 3) Bronze
    bronze = write_bronze(records, cfg["paths"]["delta_bronze"], lineage=lineage)

    # 4) Silver MERGE
    silver = merge_silver(
        cfg["paths"]["delta_bronze"],
        cfg["paths"]["delta_silver"],
        business_key=cfg["lakehouse"]["business_key"],
        lineage=lineage,
    )

    # 5) Quality gate — MUST halt before Gold / RAG if failed
    try:
        quality = run_quality_gate(cfg["paths"]["delta_silver"], cfg, lineage=lineage)
    except QualityGateFailed as exc:
        return {
            "status": "HALTED",
            "reason": str(exc),
            "produce": produce_stats,
            "consume": {
                "accepted_count": consume_stats["accepted_count"],
                "rejected_count": consume_stats["rejected_count"],
                "mode": consume_stats["mode"],
            },
            "bronze": bronze,
            "silver": silver,
        }

    # 6) Gold aggregate (only after quality gate passes)
    gold = build_gold(cfg["paths"]["delta_silver"], cfg["paths"]["delta_gold"], lineage=lineage)

    # 7) RAG pipeline
    rag = run_rag_demo(cfg, lineage=lineage)

    return {
        "status": "SUCCESS",
        "produce": produce_stats,
        "consume": {
            "accepted_count": consume_stats["accepted_count"],
            "rejected_count": consume_stats["rejected_count"],
            "mode": consume_stats["mode"],
        },
        "bronze": bronze,
        "silver": silver,
        "quality": {"success": quality["success"], "engine": quality["engine"], "report": quality.get("report_path")},
        "gold": gold,
        "rag": {
            "index": rag["index"],
            "question": rag["question"],
            "grounded": rag["response"]["grounded"],
            "citations": rag["response"]["citations"],
            "answer_preview": rag["response"]["answer"][:400],
        },
        "lineage_path": cfg["paths"]["lineage_events"],
    }


def main() -> None:
    result = run_all()
    print(json.dumps(result, indent=2, default=str))
    if result.get("status") != "SUCCESS":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
