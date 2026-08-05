# SDAIA Data Platform Knowledge Base

## Lakehouse layers

The platform implements a medallion architecture with Bronze, Silver, and Gold layers on Delta Lake.

- Bronze stores raw accepted events exactly as ingested from Kafka after schema validation.
- Silver applies cleaning and a real MERGE upsert keyed on event_id (the business key). Schema enforcement rejects columns/types that violate the Silver contract.
- Gold is not a copy of Silver. It stores genuine aggregates such as daily event_count, unique_customers, total_amount, and avg_amount by event_type and channel.

## Quality and lineage

Great Expectations runs as a quality gate after Silver. If expectations fail, orchestration halts and Gold/RAG stages do not run.
OpenLineage emits START, COMPLETE, and FAIL run events for each stage so lineage can be audited.
