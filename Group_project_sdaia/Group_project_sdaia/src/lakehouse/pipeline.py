"""Delta Lakehouse: Bronze -> Silver (MERGE upsert) -> Gold (aggregates)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa

from src.lakehouse.delta_io import is_delta_table, read_delta_table, write_delta_table
from src.lineage.openlineage_emitter import OpenLineageEmitter

# Canonical Silver schema (schema enforcement)
SILVER_SCHEMA = pa.schema(
    [
        ("event_id", pa.string()),
        ("customer_id", pa.string()),
        ("event_type", pa.string()),
        ("amount", pa.float64()),
        ("currency", pa.string()),
        ("channel", pa.string()),
        ("event_ts", pa.timestamp("us", tz="UTC")),
        ("payload_json", pa.string()),
        ("ingested_at", pa.timestamp("us", tz="UTC")),
    ]
)


def _has_deltalake() -> bool:
    try:
        import deltalake  # noqa: F401

        return True
    except Exception:
        return False


def _write_layer(path: Path, data: pd.DataFrame | pa.Table, mode: str) -> str:
    """Write with deltalake if installed, else minimal Delta (_delta_log) writer."""
    if _has_deltalake():
        from deltalake import write_deltalake

        kwargs: dict[str, Any] = {"mode": mode}
        if mode == "overwrite":
            kwargs["schema_mode"] = "overwrite"
        write_deltalake(str(path), data, **kwargs)
        return "deltalake"
    write_delta_table(path, data, mode=mode)
    return "delta_log"


def _to_arrow_table(df: pd.DataFrame) -> pa.Table:
    """Normalize + enforce the Silver schema (schema enforcement)."""
    df = df.copy()
    if "event_ts" in df.columns:
        df["event_ts"] = pd.to_datetime(df["event_ts"], utc=True)
    if "ingested_at" in df.columns:
        df["ingested_at"] = pd.to_datetime(df["ingested_at"], utc=True)
    else:
        df["ingested_at"] = datetime.now(timezone.utc)
    if "payload" in df.columns and "payload_json" not in df.columns:
        df["payload_json"] = df["payload"].apply(lambda x: json.dumps(x, default=str))
        df = df.drop(columns=["payload"])
    if "payload_json" not in df.columns:
        df["payload_json"] = "{}"

    cols = [f.name for f in SILVER_SCHEMA]
    for c in cols:
        if c not in df.columns:
            df[c] = None
    df = df[cols]
    arrays = []
    for field in SILVER_SCHEMA:
        series = df[field.name]
        if pa.types.is_timestamp(field.type):
            arrays.append(pa.Array.from_pandas(pd.to_datetime(series, utc=True), type=field.type))
        elif pa.types.is_floating(field.type):
            arrays.append(pa.array(series.astype("float64"), type=field.type))
        else:
            arrays.append(pa.array(series.astype("string"), type=field.type))
    return pa.Table.from_arrays(arrays, schema=SILVER_SCHEMA)


def write_bronze(
    records: list[dict[str, Any]], bronze_path: Path | str, lineage: OpenLineageEmitter | None = None
) -> dict[str, Any]:
    bronze_path = Path(bronze_path)
    bronze_path.mkdir(parents=True, exist_ok=True)
    run_id = lineage.start("lakehouse_bronze", inputs=["ingestion"], outputs=[str(bronze_path)]) if lineage else None
    try:
        if not records:
            result = {"rows": 0, "path": str(bronze_path)}
            if lineage and run_id:
                lineage.complete(run_id, "lakehouse_bronze", facets=result)
            return result

        df = pd.DataFrame(records)
        df["ingested_at"] = datetime.now(timezone.utc)
        if "payload" in df.columns:
            df["payload_json"] = df["payload"].apply(lambda x: json.dumps(x, default=str))
            df = df.drop(columns=["payload"])
        else:
            df["payload_json"] = "{}"

        backend = _write_layer(bronze_path, df, mode="append")
        result = {"rows": len(df), "path": str(bronze_path), "backend": backend, "delta_log": is_delta_table(bronze_path)}
        if lineage and run_id:
            lineage.complete(run_id, "lakehouse_bronze", facets=result)
        return result
    except Exception as exc:
        if lineage and run_id:
            lineage.fail(run_id, "lakehouse_bronze", error=str(exc))
        raise


def _read_table(path: Path) -> pd.DataFrame:
    path = Path(path)
    if _has_deltalake() and is_delta_table(path):
        from deltalake import DeltaTable

        return DeltaTable(str(path)).to_pandas()
    if is_delta_table(path):
        return read_delta_table(path)
    parts = list(path.glob("**/*.parquet"))
    if not parts:
        return pd.DataFrame()
    return pd.concat([pd.read_parquet(p) for p in parts], ignore_index=True)


def merge_silver(
    bronze_path: Path | str,
    silver_path: Path | str,
    business_key: str = "event_id",
    lineage: OpenLineageEmitter | None = None,
) -> dict[str, Any]:
    """Real MERGE (upsert) into Silver keyed on business_key, with schema enforcement."""
    bronze_path = Path(bronze_path)
    silver_path = Path(silver_path)
    silver_path.mkdir(parents=True, exist_ok=True)
    run_id = (
        lineage.start("lakehouse_silver_merge", inputs=[str(bronze_path)], outputs=[str(silver_path)])
        if lineage
        else None
    )
    try:
        incoming = _read_table(bronze_path)
        if incoming.empty:
            result = {"upserted": 0, "path": str(silver_path)}
            if lineage and run_id:
                lineage.complete(run_id, "lakehouse_silver_merge", facets=result)
            return result

        # Schema enforcement: only allowed columns / types
        table = _to_arrow_table(incoming)
        incoming = table.to_pandas()
        # Deduplicate within the batch (last write wins) before MERGE
        incoming = incoming.drop_duplicates(subset=[business_key], keep="last")

        existing = _read_table(silver_path)
        used_native_merge = False
        if existing.empty:
            merged = incoming
            inserted = len(merged)
            updated = 0
        else:
            existing = _to_arrow_table(existing).to_pandas()
            before_keys = set(existing[business_key].astype(str))
            combined = pd.concat([existing, incoming], ignore_index=True)
            combined = combined.drop_duplicates(subset=[business_key], keep="last")
            after_keys = set(combined[business_key].astype(str))
            inserted = len(after_keys - before_keys)
            updated = len(before_keys & set(incoming[business_key].astype(str)))
            merged = combined

        if _has_deltalake() and is_delta_table(silver_path):
            from deltalake import DeltaTable

            dt = DeltaTable(str(silver_path))
            source = _to_arrow_table(incoming)
            (
                dt.merge(
                    source=source,
                    predicate=f"target.{business_key} = source.{business_key}",
                    source_alias="source",
                    target_alias="target",
                )
                .when_matched_update_all()
                .when_not_matched_insert_all()
                .execute()
            )
            used_native_merge = True
            backend = "deltalake_merge"
            merged = _read_table(silver_path)
        else:
            backend = _write_layer(silver_path, _to_arrow_table(merged), mode="overwrite")

        result = {
            "upserted": inserted + updated,
            "inserted": inserted,
            "updated": updated,
            "rows": len(merged),
            "path": str(silver_path),
            "backend": backend,
            "business_key": business_key,
            "schema_enforced": True,
            "merge": True,
            "native_delta_merge": used_native_merge,
            "delta_log": is_delta_table(silver_path),
        }
        if lineage and run_id:
            lineage.complete(run_id, "lakehouse_silver_merge", facets=result)
        return result
    except Exception as exc:
        if lineage and run_id:
            lineage.fail(run_id, "lakehouse_silver_merge", error=str(exc))
        raise


def build_gold(
    silver_path: Path | str,
    gold_path: Path | str,
    lineage: OpenLineageEmitter | None = None,
) -> dict[str, Any]:
    """Gold = genuine aggregate (daily metrics by event_type / channel), not a Silver copy."""
    silver_path = Path(silver_path)
    gold_path = Path(gold_path)
    gold_path.mkdir(parents=True, exist_ok=True)
    run_id = (
        lineage.start("lakehouse_gold_aggregate", inputs=[str(silver_path)], outputs=[str(gold_path)])
        if lineage
        else None
    )
    try:
        silver = _read_table(silver_path)
        if silver.empty:
            result = {"rows": 0, "path": str(gold_path)}
            if lineage and run_id:
                lineage.complete(run_id, "lakehouse_gold_aggregate", facets=result)
            return result

        df = silver.copy()
        df["event_ts"] = pd.to_datetime(df["event_ts"], utc=True)
        df["event_date"] = df["event_ts"].dt.floor("D")
        gold = (
            df.groupby(["event_date", "event_type", "channel", "currency"], dropna=False)
            .agg(
                event_count=("event_id", "count"),
                unique_customers=("customer_id", "nunique"),
                total_amount=("amount", "sum"),
                avg_amount=("amount", "mean"),
            )
            .reset_index()
        )
        gold["built_at"] = datetime.now(timezone.utc)

        backend = _write_layer(gold_path, gold, mode="overwrite")
        result = {
            "rows": len(gold),
            "path": str(gold_path),
            "backend": backend,
            "aggregate": True,
            "delta_log": is_delta_table(gold_path),
        }
        if lineage and run_id:
            lineage.complete(run_id, "lakehouse_gold_aggregate", facets=result)
        return result
    except Exception as exc:
        if lineage and run_id:
            lineage.fail(run_id, "lakehouse_gold_aggregate", error=str(exc))
        raise


def run_lakehouse(
    records: list[dict[str, Any]],
    cfg: dict[str, Any],
    lineage: OpenLineageEmitter | None = None,
) -> dict[str, Any]:
    bronze = write_bronze(records, cfg["paths"]["delta_bronze"], lineage=lineage)
    silver = merge_silver(
        cfg["paths"]["delta_bronze"],
        cfg["paths"]["delta_silver"],
        business_key=cfg["lakehouse"]["business_key"],
        lineage=lineage,
    )
    gold = build_gold(cfg["paths"]["delta_silver"], cfg["paths"]["delta_gold"], lineage=lineage)
    return {"bronze": bronze, "silver": silver, "gold": gold}
