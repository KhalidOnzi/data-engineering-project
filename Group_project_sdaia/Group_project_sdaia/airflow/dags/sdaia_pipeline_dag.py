"""
Airflow DAG wiring all pipeline stages.

Task graph:
  produce -> consume -> bronze -> silver_merge -> quality_gate -> [gold, rag_index]
                                                                rag_index -> rag_query

A failed quality_gate raises AirFailException / skips downstream via trigger rules
so Gold and RAG never run after a failed gate.
"""

from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowFailException

# Allow importing project modules when DAG folder is mounted / PYTHONPATH set
PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def _cfg():
    from src import ensure_dirs, load_config

    cfg = load_config(PROJECT_ROOT / "configs" / "pipeline.yaml")
    ensure_dirs(cfg)
    return cfg


def _lineage(cfg):
    from src.lineage.openlineage_emitter import OpenLineageEmitter

    return OpenLineageEmitter(cfg["paths"]["lineage_events"])


def task_produce(**_):
    from src.ingestion.producer import produce_from_sample

    cfg = _cfg()
    return produce_from_sample(cfg, lineage=_lineage(cfg))


def task_consume(**_):
    from src.ingestion.consumer import EventConsumer

    cfg = _cfg()
    result = EventConsumer(cfg, lineage=_lineage(cfg)).consume_batch(max_messages=500)
    # Persist accepted batch for bronze task via XCom-friendly size
    out = PROJECT_ROOT / "data" / "tmp" / "accepted_batch.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result["accepted"], default=str), encoding="utf-8")
    return {"accepted_count": result["accepted_count"], "rejected_count": result["rejected_count"], "path": str(out)}


def task_bronze(**_):
    from src.lakehouse.pipeline import write_bronze

    cfg = _cfg()
    batch_path = PROJECT_ROOT / "data" / "tmp" / "accepted_batch.json"
    records = json.loads(batch_path.read_text(encoding="utf-8")) if batch_path.exists() else []
    return write_bronze(records, cfg["paths"]["delta_bronze"], lineage=_lineage(cfg))


def task_silver(**_):
    from src.lakehouse.pipeline import merge_silver

    cfg = _cfg()
    return merge_silver(
        cfg["paths"]["delta_bronze"],
        cfg["paths"]["delta_silver"],
        business_key=cfg["lakehouse"]["business_key"],
        lineage=_lineage(cfg),
    )


def task_quality_gate(**_):
    from src.quality.expectations import QualityGateFailed, run_quality_gate

    cfg = _cfg()
    try:
        return run_quality_gate(cfg["paths"]["delta_silver"], cfg, lineage=_lineage(cfg))
    except QualityGateFailed as exc:
        # Hard fail — Airflow will not run downstream success-triggered tasks
        raise AirflowFailException(str(exc)) from exc


def task_gold(**_):
    from src.lakehouse.pipeline import build_gold

    cfg = _cfg()
    return build_gold(cfg["paths"]["delta_silver"], cfg["paths"]["delta_gold"], lineage=_lineage(cfg))


def task_rag_index(**_):
    from src.rag.pipeline import build_rag_index

    cfg = _cfg()
    return build_rag_index(cfg, lineage=_lineage(cfg))


def task_rag_query(**_):
    from src.rag.pipeline import ask

    cfg = _cfg()
    return ask(
        "How does the Bronze Silver Gold lakehouse handle upserts and data quality?",
        cfg,
        lineage=_lineage(cfg),
    )


with DAG(
    dag_id="sdaia_group_project_pipeline",
    description="Ingestion -> Delta Lakehouse -> Quality Gate -> Gold + RAG (OpenLineage events)",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["sdaia", "lakehouse", "rag"],
) as dag:
    produce = PythonOperator(task_id="produce_events", python_callable=task_produce)
    consume = PythonOperator(task_id="consume_validate", python_callable=task_consume)
    bronze = PythonOperator(task_id="bronze_ingest", python_callable=task_bronze)
    silver = PythonOperator(task_id="silver_merge", python_callable=task_silver)
    quality = PythonOperator(task_id="quality_gate", python_callable=task_quality_gate)
    gold = PythonOperator(task_id="gold_aggregate", python_callable=task_gold)
    rag_index = PythonOperator(task_id="rag_index", python_callable=task_rag_index)
    rag_query = PythonOperator(task_id="rag_query", python_callable=task_rag_query)

    # Correct dependencies: failed quality_gate halts gold and rag
    produce >> consume >> bronze >> silver >> quality
    quality >> [gold, rag_index]
    rag_index >> rag_query
