"""Minimal OpenLineage emitter writing START / COMPLETE / FAIL events to JSONL."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


class OpenLineageEmitter:
    def __init__(self, path: Path | str, namespace: str = "sdaia", job_name: str = "group_project_pipeline"):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.namespace = namespace
        self.job_name = job_name

    def _now(self) -> str:
        return datetime.now(timezone.utc).isoformat()

    def _write(self, event: dict[str, Any]) -> None:
        with self.path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(event, default=str) + "\n")

    def start(
        self,
        step: str,
        inputs: list[str] | None = None,
        outputs: list[str] | None = None,
        run_id: str | None = None,
    ) -> str:
        run_id = run_id or str(uuid.uuid4())
        event = {
            "eventType": "START",
            "eventTime": self._now(),
            "run": {"runId": run_id},
            "job": {"namespace": self.namespace, "name": f"{self.job_name}.{step}"},
            "inputs": [{"namespace": self.namespace, "name": n} for n in (inputs or [])],
            "outputs": [{"namespace": self.namespace, "name": n} for n in (outputs or [])],
            "producer": "https://github.com/OpenLineage/OpenLineage/tree/main/client/python",
            "schemaURL": "https://openlineage.io/spec/1-0-5/OpenLineage.json#/$defs/RunEvent",
        }
        self._write(event)
        return run_id

    def complete(self, run_id: str, step: str, facets: dict[str, Any] | None = None) -> None:
        event = {
            "eventType": "COMPLETE",
            "eventTime": self._now(),
            "run": {"runId": run_id, "facets": {"sdaia": facets or {}}},
            "job": {"namespace": self.namespace, "name": f"{self.job_name}.{step}"},
            "producer": "https://github.com/OpenLineage/OpenLineage/tree/main/client/python",
            "schemaURL": "https://openlineage.io/spec/1-0-5/OpenLineage.json#/$defs/RunEvent",
        }
        self._write(event)

    def fail(self, run_id: str, step: str, error: str) -> None:
        event = {
            "eventType": "FAIL",
            "eventTime": self._now(),
            "run": {
                "runId": run_id,
                "facets": {"errorMessage": {"message": error, "_producer": "sdaia", "_schemaURL": "local"}},
            },
            "job": {"namespace": self.namespace, "name": f"{self.job_name}.{step}"},
            "producer": "https://github.com/OpenLineage/OpenLineage/tree/main/client/python",
            "schemaURL": "https://openlineage.io/spec/1-0-5/OpenLineage.json#/$defs/RunEvent",
        }
        self._write(event)
