"""End-to-end ETL pipeline tests using temporary folders and fake DB connection."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from src.main import run_etl
from tests.conftest import FakeConnection


def test_run_etl_mixed_success_and_failure_preserves_failed_file(
    tmp_path: Path,
    valid_sales_df: pd.DataFrame,
) -> None:
    input_dir = tmp_path / "input"
    etl_dir = tmp_path / "ETL_Runs"
    input_dir.mkdir()

    # Valid CSV + valid Excel + corrupt CSV (missing required columns)
    valid_csv = input_dir / "good.csv"
    valid_sales_df.to_csv(valid_csv, index=False)

    valid_xlsx = input_dir / "good.xlsx"
    xlsx_df = valid_sales_df.copy()
    xlsx_df["OrderID"] = [2001, 2002]
    xlsx_df.to_excel(valid_xlsx, index=False, engine="openpyxl")

    bad_csv = input_dir / "bad.csv"
    bad_csv.write_text("OrderID,Customer\n1,OnlyTwoColumns\n", encoding="utf-8")

    # Pre-seed OrderID 1001 in FakeConnection to verify DB conflict counting
    fake_conn = FakeConnection(existing_ids={1001})

    result = run_etl(
        input_dir=input_dir,
        etl_dir=etl_dir,
        on_conflict="ignore",
        run_id="e2e_run",
        db_conn=fake_conn,
    )

    assert result["status"] == "Partial Success"
    assert len(result["reports"]) == 3

    # Good files were archived; bad file remains in input_dir
    archive_dir = Path(result["run_folder"]) / "archive"
    assert (archive_dir / "good.csv").exists()
    assert (archive_dir / "good.xlsx").exists()
    assert not valid_csv.exists()
    assert not valid_xlsx.exists()
    assert bad_csv.exists()

    # Verify summary metrics
    summary = json.loads(Path(result["summary_path"]).read_text(encoding="utf-8"))
    assert summary["succeeded_files"] == 2
    assert summary["failed_files"] == 1
    assert summary["total_records_inserted"] == 3  # 1002, 2001, 2002
    assert summary["total_duplicates_skipped_db"] == 1  # 1001


def test_run_etl_empty_input_dir_completes_cleanly(tmp_path: Path) -> None:
    input_dir = tmp_path / "input"
    etl_dir = tmp_path / "ETL_Runs"
    input_dir.mkdir()

    result = run_etl(input_dir=input_dir, etl_dir=etl_dir, run_id="empty_run")
    assert result["status"] == "No Files"
    assert Path(result["summary_path"]).exists()

