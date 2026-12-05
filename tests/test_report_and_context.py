"""Tests for RunContext, ETLReport, and RunSummary generation."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from src.report import ETLReport, write_run_summary
from src.run_context import RunContext


def test_run_context_avoids_run_id_collisions(tmp_path: Path) -> None:
    ctx1 = RunContext(etl_dir=tmp_path, run_id="20261201_100000")
    ctx2 = RunContext(etl_dir=tmp_path, run_id="20261201_100000")

    assert ctx1.run_id == "20261201_100000"
    assert ctx2.run_id == "20261201_100000_01"
    assert ctx1.logs_folder.is_dir()
    assert ctx2.reports_folder.is_dir()
    assert ctx2.archive_folder.is_dir()


def test_etl_report_and_run_summary_outputs(temp_run_context: RunContext) -> None:
    report = ETLReport(
        context=temp_run_context,
        file_name="jan.csv",
        records_read=10,
        duplicates_removed=1,
        missing_values={"Missing City": 2},
        invalid_dates=1,
        invalid_rows_dropped=1,
        records_after_cleaning=8,
        records_inserted=7,
        duplicates_skipped_db=1,
        status="Success",
        duration_seconds=0.123,
    )
    csv_path, json_path = report.generate_report()

    assert csv_path.exists()
    assert json_path.exists()

    csv_df = pd.read_csv(csv_path)
    assert list(csv_df.columns) == ["Metrics", "Values"]
    json_data = json.loads(json_path.read_text(encoding="utf-8"))
    assert json_data["records_inserted"] == 7
    assert json_data["missing_values"] == {"Missing City": 2}

    temp_run_context.finalize("Success")
    summary_path = write_run_summary(temp_run_context, [report])
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["status"] == "Success"
    assert summary["total_files"] == 1
    assert summary["total_records_inserted"] == 7
    assert summary["total_duplicates_skipped_db"] == 1

