# Ingestion and Quarantine

Kafka producers and consumers sit at the ingestion boundary.
Every record is validated with a Pydantic data contract (EventRecord).
Malformed records are routed to a dead-letter topic (DLQ) and written to a quarantine zone with the rejection reason recorded.
Valid events continue into the Bronze Delta table.
