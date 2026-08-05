"""Minimal Delta Lake table writer (Parquet data files + _delta_log).

Used when the `deltalake` package is unavailable. Tables remain readable by
Delta Lake tools that understand the open protocol (protocol/metaData/add actions).
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


def _schema_string(table: pa.Table) -> str:
    fields = []
    for field in table.schema:
        fields.append(
            {
                "name": field.name,
                "type": _delta_type(field.type),
                "nullable": field.nullable,
                "metadata": {},
            }
        )
    return json.dumps({"type": "struct", "fields": fields})


def _delta_type(t: pa.DataType) -> Any:
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return "string"
    if pa.types.is_float64(t):
        return "double"
    if pa.types.is_float32(t):
        return "float"
    if pa.types.is_int64(t):
        return "long"
    if pa.types.is_int32(t):
        return "integer"
    if pa.types.is_boolean(t):
        return "boolean"
    if pa.types.is_timestamp(t):
        return "timestamp"
    return "string"


def _next_version(log_dir: Path) -> int:
    versions = []
    for p in log_dir.glob("*.json"):
        try:
            versions.append(int(p.stem))
        except ValueError:
            continue
    return (max(versions) + 1) if versions else 0


def write_delta_table(path: Path | str, data: pd.DataFrame | pa.Table, mode: str = "append") -> dict[str, Any]:
    path = Path(path)
    path.mkdir(parents=True, exist_ok=True)
    log_dir = path / "_delta_log"
    log_dir.mkdir(parents=True, exist_ok=True)

    if isinstance(data, pd.DataFrame):
        table = pa.Table.from_pandas(data, preserve_index=False)
    else:
        table = data

    if mode == "overwrite":
        # Remove prior data files (keep structure)
        for p in path.glob("*.parquet"):
            p.unlink()
        for p in log_dir.glob("*.json"):
            p.unlink()

    version = _next_version(log_dir)
    part_name = f"part-{version:05d}-{uuid.uuid4().hex[:8]}.parquet"
    part_path = path / part_name
    pq.write_table(table, part_path)

    commit_path = log_dir / f"{version:020d}.json"
    actions: list[dict[str, Any]] = []
    if version == 0 or mode == "overwrite":
        actions.append({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}})
        actions.append(
            {
                "metaData": {
                    "id": str(uuid.uuid4()),
                    "name": path.name,
                    "description": "SDAIA group project delta table",
                    "format": {"provider": "parquet", "options": {}},
                    "schemaString": _schema_string(table),
                    "partitionColumns": [],
                    "configuration": {},
                    "createdTime": int(datetime.now(timezone.utc).timestamp() * 1000),
                }
            }
        )
    actions.append(
        {
            "add": {
                "path": part_name,
                "partitionValues": {},
                "size": part_path.stat().st_size,
                "modificationTime": int(datetime.now(timezone.utc).timestamp() * 1000),
                "dataChange": True,
            }
        }
    )
    with commit_path.open("w", encoding="utf-8") as f:
        for action in actions:
            f.write(json.dumps(action) + "\n")

    return {"path": str(path), "version": version, "rows": table.num_rows, "file": part_name}


def read_delta_table(path: Path | str) -> pd.DataFrame:
    path = Path(path)
    parts = list(path.glob("*.parquet"))
    if not parts:
        return pd.DataFrame()
    return pd.concat([pd.read_parquet(p) for p in parts], ignore_index=True)


def is_delta_table(path: Path | str) -> bool:
    return (Path(path) / "_delta_log").exists()
