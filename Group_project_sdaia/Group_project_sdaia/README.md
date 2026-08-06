# Group_project_sdaia

The contributors in this project are :
  Khalid Alanazi 
  Sulaiman Allumaylim 
  Ibrahim Alarifi


End-to-end **data engineering + AI** project covering all rubric deliverables:

| # | Deliverable | Points | Implemented |
|---|-------------|--------|-------------|
| 1 | Ingestion (Kafka producer/consumer, Pydantic schema validation, DLQ/quarantine) | 20 | Yes |
| 2 | Delta Lakehouse (Bronze / Silver / Gold, MERGE upsert, schema enforcement, real Gold aggregates) | 25 | Yes |
| 3 | RAG (chunking, embeddings, vector store, hybrid dense+BM25 with RRF, cross-encoder rerank, citations) | 25 | Yes |
| 4 | Orchestration (Airflow DAG + local runner; quality gate halts downstream) | 15 | Yes |
| 5 | Quality Gate + Lineage (Great Expectations gate + OpenLineage START/COMPLETE/FAIL) | 15 | Yes |

## Architecture

```
Sample JSONL ──► Producer (Pydantic validate)
                      │
                      ├─ valid ──► Kafka topic `sdaia.events`
                      └─ invalid ► DLQ `sdaia.events.dlq` + quarantine files
                      │
                 Consumer (re-validate)
                      │
                      ▼
                 Bronze (Delta) ──► Silver MERGE (event_id) ──► Quality Gate (GE)
                                                                │ pass
                                                                ├─► Gold aggregates
                                                                └─► RAG index/query
OpenLineage JSONL events emitted for every stage.
```

## Quick start — 5 steps

```powershell
pip install -r requirements.txt

python run\1_ingest.py         # produce + consume + validate sample events
python run\2_lakehouse.py      # Bronze append, Silver MERGE upsert
python run\3_quality_gate.py   # quality checks; halts here if they fail
python run\4_gold_and_rag.py   # Gold aggregates + RAG answer with citations
python run\5_test.py           # unit/integration tests
```

Each step prints a small JSON summary and reads/writes to `data/`, so you can
inspect the output of any stage before moving to the next one. Run them in
order — step 1 resets the sample data so re-running from the top is safe.

Prefer one command instead? `python scripts\demo_end_to_end.py` runs the same
pipeline in a single call (see `src/orchestration/run_pipeline.py`).

### Optional: real Kafka via Docker

```powershell
docker compose up -d
# then set kafka.use_local_broker: false in configs/pipeline.yaml
```

If Docker/Kafka is unavailable (default on this machine), a **local file-backed broker** under `data/kafka_broker/` implements the same producer/consumer/DLQ behavior so the deliverable still runs offline.

### Optional: Airflow

Point `AIRFLOW__CORE__DAGS_FOLDER` (or mount) to `airflow/dags/`. The DAG id is `sdaia_group_project_pipeline`.

Without Airflow installed, use the local orchestrator (same task graph):

```powershell
python -m src.orchestration.run_pipeline
```

## Deliverable details

### 1. Ingestion
- Contract: `src/contracts/schemas.py` (`EventRecord` Pydantic model)
- Producer: `src/ingestion/producer.py` — validates before publish; rejects → DLQ with `rejection_reason`
- Consumer: `src/ingestion/consumer.py` — validates again; rejects → `data/quarantine/rejected_*.json`
- Sample includes intentional bad rows (`bad-1`, `bad-2`, missing `event_id`)

### 2. Delta Lakehouse
- `src/lakehouse/pipeline.py`
- **Bronze**: append raw accepted events
- **Silver**: keyed upsert on `event_id` (sample re-sends `evt-002` with a price correction; Silver keeps one row)
- **Schema enforcement**: Arrow schema cast to the Silver contract
- **Gold**: daily aggregates (`event_count`, `unique_customers`, `total_amount`, `avg_amount`) by `event_type` × `channel` — not a Silver copy
- Uses `deltalake` when installed; otherwise Parquet files in the same layer folders (behavior preserved)

### 3. RAG Pipeline
- Chunking: `src/rag/chunking.py`
- Embeddings + vector store: sentence-transformers when available; HashingVectorizer fallback otherwise
- Hybrid search: dense + BM25 fused with **Reciprocal Rank Fusion** (`src/rag/hybrid_search.py`)
- Rerank: cross-encoder when available; lexical overlap fallback otherwise
- Answers are extractive and **citation-backed** (`doc_id` / `chunk_id` / `source`)

### 4. Orchestration
- Airflow DAG: `airflow/dags/sdaia_pipeline_dag.py`
- Dependencies: `produce → consume → bronze → silver → quality_gate → {gold, rag_index} → rag_query`
- `quality_gate` raises `AirflowFailException` on failure so Gold/RAG do not run
- Local mirror: `src/orchestration/run_pipeline.py`

### 5. Quality + Lineage
- Great Expectations suite in `src/quality/expectations.py` (column existence, non-null, row count, amount ≥ 0, event_type set). Compatible fallback if GE APIs/version differ.
- Failed gate raises `QualityGateFailed` and stops the pipeline
- OpenLineage emitter: `src/lineage/openlineage_emitter.py` → `data/lineage/events.jsonl` with `START` / `COMPLETE` / `FAIL`

## Project layout

```
Group_project_sdaia/
├── run/                  # 5 numbered scripts — the simplest way to run this
│   ├── 1_ingest.py
│   ├── 2_lakehouse.py
│   ├── 3_quality_gate.py
│   ├── 4_gold_and_rag.py
│   └── 5_test.py
├── airflow/dags/sdaia_pipeline_dag.py
├── configs/pipeline.yaml
├── data/sample/          # events + docs
├── docker-compose.yml    # Kafka (optional)
├── scripts/demo_end_to_end.py   # same pipeline, single command
├── src/
│   ├── contracts/
│   ├── ingestion/
│   ├── lakehouse/
│   ├── lineage/
│   ├── orchestration/
│   ├── quality/
│   └── rag/
├── tests/test_pipeline.py
└── requirements.txt
```

## Verification results (this environment)

Ran successfully on Windows with Python 3.14 (no Docker):

```text
python scripts\demo_end_to_end.py   -> status: SUCCESS
python tests\test_pipeline.py       -> ALL TESTS PASSED
```

Observed outcomes:

| Check | Result |
|-------|--------|
| Producer accepted / rejected | 11 / 3 |
| Quarantine files with rejection reasons | present under `data/quarantine/` |
| Silver rows after `event_id` MERGE | **10** (duplicate `evt-002` upserted; amount **189.0**) |
| Gold | aggregate table (not a Silver copy) |
| Quality gate | passed (`compatible_fallback` when GE not installed) |
| OpenLineage | `START` + `COMPLETE` events in `data/lineage/events.jsonl` |
| RAG | grounded answer with citations |

To confirm the quality-gate halt behavior:

```powershell
python scripts\demo_quality_halt.py
```

## Notes

- Default Kafka mode is the local broker (`use_local_broker: true`) so the project works without Docker.
- Lakehouse writes **Delta tables** (`_delta_log` + Parquet). If the `deltalake` Python package is installed it is used for native MERGE; otherwise `src/lakehouse/delta_io.py` writes compatible Delta transaction logs.
- Heavy optional packages (`sentence-transformers`, Great Expectations, `deltalake`, Airflow) enhance the stack when installable; fallbacks keep the demo/tests green offline.
- Python 3.10–3.12 recommended for full optional dependency coverage; this machine verified the core path on 3.14.
