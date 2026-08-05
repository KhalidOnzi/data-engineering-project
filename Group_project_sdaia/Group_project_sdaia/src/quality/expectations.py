"""Data quality gate using Great Expectations when available, with a compatible fallback."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from src.lineage.openlineage_emitter import OpenLineageEmitter


class QualityGateFailed(Exception):
    """Raised when quality checks fail — orchestrator must halt downstream stages."""


def _ge_available() -> bool:
    try:
        import great_expectations  # noqa: F401

        return True
    except Exception:
        return False


def _run_with_great_expectations(df: pd.DataFrame, cfg: dict[str, Any]) -> dict[str, Any]:
    import great_expectations as gx

    context = gx.get_context(mode="ephemeral")
    asset_name = "silver_events"
    data_source = context.data_sources.add_pandas("pandas_source")
    data_asset = data_source.add_dataframe_asset(name=asset_name)
    batch_def = data_asset.add_batch_definition_whole_dataframe("whole_df")
    batch = batch_def.get_batch(batch_parameters={"dataframe": df})

    suite_name = "silver_quality_suite"
    suite = context.suites.add(gx.ExpectationSuite(name=suite_name))

    required = cfg["quality"]["required_columns"]
    for col in required:
        suite.add_expectation(
            gx.expectations.ExpectColumnToExist(column=col)
        )
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToNotBeNull(column=col)
        )

    suite.add_expectation(
        gx.expectations.ExpectTableRowCountToBeBetween(
            min_value=int(cfg["quality"]["min_row_count"])
        )
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="amount", min_value=0, mostly=1.0
        )
    )
    if "event_type" in df.columns:
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToBeInSet(
                column="event_type",
                value_set=["purchase", "refund", "signup", "login", "support"],
            )
        )

    # Persist suite updates
    context.suites.add_or_update(suite)
    validator_results = []
    # Validate via checkpoint-like run
    validation_results = []
    from great_expectations.core.expectation_validation_result import (  # type: ignore
        ExpectationSuiteValidationResult,
    )

    # Use batch.validate if available
    try:
        result = batch.validate(suite)
        success = bool(result.success)
        details = result.to_json_dict() if hasattr(result, "to_json_dict") else {"success": success}
    except Exception:
        # Fallback path for API drift
        success, details = _run_fallback(df, cfg)
        details["engine"] = "great_expectations_partial_fallback"
        return {"success": success, "engine": "great_expectations", "details": details}

    return {"success": success, "engine": "great_expectations", "details": details}


def _run_fallback(df: pd.DataFrame, cfg: dict[str, Any]) -> tuple[bool, dict[str, Any]]:
    checks: list[dict[str, Any]] = []
    required = cfg["quality"]["required_columns"]
    min_rows = int(cfg["quality"]["min_row_count"])
    max_null = float(cfg["quality"]["max_null_rate"])

    ok_rows = len(df) >= min_rows
    checks.append({"expectation": "row_count_min", "success": ok_rows, "observed": len(df)})

    for col in required:
        exists = col in df.columns
        checks.append({"expectation": f"column_exists:{col}", "success": exists})
        if exists:
            null_rate = float(df[col].isna().mean()) if len(df) else 1.0
            checks.append(
                {
                    "expectation": f"not_null:{col}",
                    "success": null_rate <= max_null,
                    "null_rate": null_rate,
                }
            )

    if "amount" in df.columns and len(df):
        nonneg = bool((df["amount"] >= 0).all())
        checks.append({"expectation": "amount_non_negative", "success": nonneg})

    if "event_type" in df.columns and len(df):
        allowed = {"purchase", "refund", "signup", "login", "support"}
        in_set = bool(set(df["event_type"].astype(str).unique()).issubset(allowed))
        checks.append({"expectation": "event_type_in_set", "success": in_set})

    success = all(c["success"] for c in checks)
    return success, {"checks": checks}


def run_quality_gate(
    silver_path: Path | str,
    cfg: dict[str, Any],
    lineage: OpenLineageEmitter | None = None,
) -> dict[str, Any]:
    """Run GE (or fallback) checks that gate the pipeline. Raises QualityGateFailed on failure."""
    silver_path = Path(silver_path)
    report_dir = Path(cfg["paths"]["quality_reports"])
    report_dir.mkdir(parents=True, exist_ok=True)
    run_id = (
        lineage.start("quality_gate", inputs=[str(silver_path)], outputs=[str(report_dir)])
        if lineage
        else None
    )
    try:
        from src.lakehouse.delta_io import is_delta_table, read_delta_table

        if _has_deltalake_pkg() and is_delta_table(silver_path):
            from deltalake import DeltaTable

            df = DeltaTable(str(silver_path)).to_pandas()
        elif is_delta_table(silver_path):
            df = read_delta_table(silver_path)
        else:
            parts = list(silver_path.glob("**/*.parquet"))
            df = (
                pd.concat([pd.read_parquet(p) for p in parts], ignore_index=True)
                if parts
                else pd.DataFrame()
            )

        if _ge_available():
            try:
                result = _run_with_great_expectations(df, cfg)
            except Exception as ge_exc:
                success, details = _run_fallback(df, cfg)
                result = {
                    "success": success,
                    "engine": "fallback_after_ge_error",
                    "details": details,
                    "ge_error": str(ge_exc),
                }
        else:
            success, details = _run_fallback(df, cfg)
            result = {"success": success, "engine": "compatible_fallback", "details": details}

        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        report_path = report_dir / f"quality_report_{stamp}.json"
        report_path.write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
        result["report_path"] = str(report_path)

        if lineage and run_id:
            if result["success"]:
                lineage.complete(run_id, "quality_gate", facets={"success": True, "engine": result["engine"]})
            else:
                lineage.fail(run_id, "quality_gate", error="quality expectations failed")

        if not result["success"]:
            raise QualityGateFailed(f"Quality gate failed. See {report_path}")
        return result
    except QualityGateFailed:
        raise
    except Exception as exc:
        if lineage and run_id:
            lineage.fail(run_id, "quality_gate", error=str(exc))
        raise


def _has_deltalake_pkg() -> bool:
    try:
        import deltalake  # noqa: F401

        return True
    except Exception:
        return False


def _has_delta(path: Path) -> bool:
    return (Path(path) / "_delta_log").exists()
