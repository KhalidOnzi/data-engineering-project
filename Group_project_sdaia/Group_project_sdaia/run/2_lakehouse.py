#!/usr/bin/env python
"""
STEP 2 of 5 — Lakehouse
Writes accepted events to Bronze, then MERGE-upserts into Silver on event_id.

Run:  python run/2_lakehouse.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src import load_config
from src.lakehouse.pipeline import merge_silver, write_bronze
from src.lineage.openlineage_emitter import OpenLineageEmitter


def main() -> None:
    cfg = load_config()
    lineage = OpenLineageEmitter(cfg["paths"]["lineage_events"])

    accepted_path = ROOT / "data" / "ingested_accepted.json"
    if not accepted_path.exists():
        raise SystemExit("No ingested records found — run 'python run/1_ingest.py' first.")
    records = json.loads(accepted_path.read_text(encoding="utf-8"))

    bronze = write_bronze(records, cfg["paths"]["delta_bronze"], lineage=lineage)
    silver = merge_silver(
        cfg["paths"]["delta_bronze"],
        cfg["paths"]["delta_silver"],
        business_key=cfg["lakehouse"]["business_key"],
        lineage=lineage,
    )

    print(json.dumps({"step": "2/5 lakehouse", "bronze": bronze, "silver": silver}, indent=2, default=str))


if __name__ == "__main__":
    main()
