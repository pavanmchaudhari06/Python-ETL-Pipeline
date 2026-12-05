"""Tests for dashboard service layer, legacy report parsing, DB insights, and Streamlit UI."""

from __future__ import annotations

import datetime
import json
from pathlib import Path
from typing import Any

import pytest

from src import dashboard_service
from src.config import BASE_DIR
from src.db import fetch_sales_insights


def test_parse_legacy_csv_report_with_np_int64_and_trailing_spaces(tmp_path: Path) -> None:
    report_file = tmp_path / "sales_dirty.csv._csv"
    report_file.write_text(
        "\n".join(
            [
                "Metrics,Values",
                "Records read,16",
                "Duplicate Removed ,1",
                "Missing Values ,\"{'No of Missing Cities': np.int64(1), 'No of Missing Customers': np.int64(0)}\"",
                "Invalid Dates ,1",
                "Records After Cleaning,15",
                "Records Inserted ,15",
                "Status of ETL ,Success",
                "Error,",
            ]
        ),
        encoding="utf-8",
    )

    parsed = dashboard_service.parse_legacy_or_modern_csv_report(
        report_file, run_id="20260724_195438"
    )
    assert parsed["file_name"] == "sales_dirty.csv"
    assert parsed["records_read"] == 16
    assert parsed["duplicates_removed"] == 1
    assert parsed["missing_values"] == {
        "No of Missing Cities": 1,
        "No of Missing Customers": 0,
    }
    assert parsed["invalid_dates"] == 1
    assert parsed["records_after_cleaning"] == 15
    assert parsed["records_inserted"] == 15
    assert parsed["status"] == "Success"


def test_load_all_runs_reads_existing_legacy_run_if_present() -> None:
    legacy_dir = BASE_DIR / "ETL_Runs" / "20260724_195438"
    if not legacy_dir.exists():
        pytest.skip("Legacy ETL_Runs/20260724_195438 not present")

    details = dashboard_service.load_run_details(legacy_dir)
    assert details["run_id"] == "20260724_195438"
    assert details["is_legacy"] is True
    assert details["total_files"] == 3
    assert details["succeeded_files"] == 3
    assert len(details["archived_files"]) == 3


def test_load_all_runs_and_overview_metrics(tmp_path: Path) -> None:
    run1 = tmp_path / "20261201_100000" / "reports"
    run1.mkdir(parents=True)
    (run1 / "run_summary.json").write_text(
        json.dumps(
            {
                "run_id": "20261201_100000",
                "status": "Partial Success",
                "start_time": "2026-12-01T10:00:00",
                "end_time": "2026-12-01T10:00:02",
                "duration_seconds": 2.0,
                "total_files": 2,
                "succeeded_files": 1,
                "failed_files": 1,
                "total_records_read": 20,
                "total_duplicates_removed": 2,
                "total_invalid_dates": 1,
                "total_invalid_rows_dropped": 3,
                "total_records_after_cleaning": 15,
                "total_records_inserted": 12,
                "total_duplicates_skipped_db": 3,
                "files": [],
            }
        ),
        encoding="utf-8",
    )

    runs = dashboard_service.load_all_runs(tmp_path)
    assert len(runs) == 1
    overview = dashboard_service.compute_overview_metrics(runs)
    assert overview["total_runs"] == 1
    assert overview["success_rate"] == 50.0
    assert overview["records_read"] == 20
    assert overview["records_cleaned"] == 15
    assert overview["records_inserted"] == 12
    assert overview["total_skipped"] == 8  # 2 + 3 + 3
    assert overview["failed_files"] == 1


def test_input_queue_and_upload_validation(tmp_path: Path) -> None:
    (tmp_path / "sales.csv").write_text("a,b\n1,2\n", encoding="utf-8")
    (tmp_path / "readme.txt").write_text("ignored", encoding="utf-8")

    queue = dashboard_service.list_input_queue(tmp_path)
    assert queue["exists"] is True
    assert [r["File Name"] for r in queue["supported"]] == ["sales.csv"]
    assert queue["unsupported"] == ["readme.txt"]

    saved = dashboard_service.save_uploaded_file(
        "../../nested/new_data.csv", b"OrderID\n1\n", input_dir=tmp_path
    )
    assert saved == tmp_path / "new_data.csv"
    assert saved.exists()

    with pytest.raises(ValueError, match="Unsupported upload format"):
        dashboard_service.save_uploaded_file("bad.exe", b"mz", input_dir=tmp_path)


def test_parse_and_filter_log_entries(tmp_path: Path) -> None:
    log_file = tmp_path / "etl.log"
    log_file.write_text(
        "\n".join(
            [
                "2026-12-01 10:00:00,100 | INFO | Starting ETL run 1",
                "2026-12-01 10:00:01,200 | WARNING | sales.csv: Dropped 1 invalid row",
                "2026-12-01 10:00:02,300 | ERROR | Failed to process bad.csv",
                "Traceback (most recent call last):",
                "ValueError: missing column",
            ]
        ),
        encoding="utf-8",
    )

    entries = dashboard_service.parse_log_entries(log_file)
    assert len(entries) == 3
    assert "ValueError: missing column" in entries[2]["message"]

    errors = dashboard_service.filter_log_entries(entries, level="ERROR")
    assert len(errors) == 1
    searched = dashboard_service.filter_log_entries(entries, search_query="dropped")
    assert len(searched) == 1
    assert searched[0]["level"] == "WARNING"


def test_fetch_sales_insights_read_only_with_mock_connection() -> None:
    class FakeInsightCursor:
        def __init__(self) -> None:
            self.step = 0

        def __enter__(self) -> "FakeInsightCursor":
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def execute(self, sql: str, params: Any = None) -> None:
            assert "SELECT" in sql.upper()
            self.step += 1

        def fetchone(self) -> tuple[Any, ...]:
            return (
                10,
                25,
                50000.0,
                8200.5,
                datetime.date(2026, 2, 1),
                datetime.date(2026, 2, 28),
                1,
                2,
            )

        def fetchall(self) -> list[tuple[Any, ...]]:
            if self.step == 2:
                return [("Electronics", 6, 40000.0, 6000.0)]
            if self.step == 3:
                return [("Pune", 4, 25000.0, 4100.0)]
            return [
                (
                    1001,
                    "Sneha Patil",
                    "Pune",
                    "Laptop",
                    "Electronics",
                    1,
                    55000.0,
                    55000.0,
                    9000.0,
                    datetime.date(2026, 2, 10),
                )
            ]

    class FakeInsightConn:
        def cursor(self) -> FakeInsightCursor:
            return FakeInsightCursor()

    result = fetch_sales_insights(limit_recent=10, conn=FakeInsightConn())
    assert result["connected"] is True
    assert result["kpis"]["total_orders"] == 10
    assert result["kpis"]["null_order_dates"] == 1
    assert result["by_category"][0]["Category"] == "Electronics"
    assert result["by_city"][0]["City"] == "Pune"
    assert result["recent_orders"][0]["OrderID"] == 1001


def test_streamlit_dashboard_renders_without_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import streamlit as st
    from streamlit.testing.v1 import AppTest

    st.cache_data.clear()
    monkeypatch.setattr(
        dashboard_service,
        "get_db_health",
        lambda connect_timeout=2: (True, "Connected to mocked_db on localhost:5432"),
    )
    monkeypatch.setattr(
        dashboard_service,
        "get_db_insights",
        lambda limit_recent=50, connect_timeout=2: {
            "connected": True,
            "error": "",
            "kpis": {
                "total_orders": 2,
                "total_units": 3,
                "total_sales": 14000.0,
                "total_profit": 1750.5,
                "min_order_date": datetime.date(2026, 2, 5),
                "max_order_date": datetime.date(2026, 2, 10),
                "null_order_dates": 0,
                "null_profits": 0,
            },
            "by_category": [
                {"Category": "Electronics", "Orders": 2, "Sales": 14000.0, "Profit": 1750.5}
            ],
            "by_city": [
                {"City": "Mumbai", "Orders": 1, "Sales": 1500.0, "Profit": 250.5},
                {"City": "Pune", "Orders": 1, "Sales": 12500.0, "Profit": 1500.0},
            ],
            "recent_orders": [],
        },
    )

    at = AppTest.from_file(str(BASE_DIR / "dashboard.py"))
    at.run(timeout=15)
    assert not at.exception
    assert len(at.metric) >= 6
    assert len(at.tabs) == 5


def test_streamlit_dashboard_renders_when_db_offline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import streamlit as st
    from streamlit.testing.v1 import AppTest

    st.cache_data.clear()
    monkeypatch.setattr(
        dashboard_service,
        "get_db_health",
        lambda connect_timeout=2: (False, "Database connection failed: timeout"),
    )
    # Ensure get_db_insights is not even called when DB is offline.
    monkeypatch.setattr(
        dashboard_service,
        "get_db_insights",
        lambda **kwargs: (_ for _ in ()).throw(AssertionError("Should not query offline DB")),
    )

    at = AppTest.from_file(str(BASE_DIR / "dashboard.py"))
    at.run(timeout=15)
    assert not at.exception
    assert len(at.metric) == 6
    assert len(at.tabs) == 5
    assert any("disconnected" in w.value.lower() for w in at.warning)


def test_streamlit_dashboard_renders_with_empty_etl_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import streamlit as st
    from streamlit.testing.v1 import AppTest

    st.cache_data.clear()
    monkeypatch.setattr(dashboard_service, "load_all_runs", lambda etl_dir=None: [])
    monkeypatch.setattr(
        dashboard_service,
        "get_db_health",
        lambda connect_timeout=2: (False, "Database connection failed: offline"),
    )

    at = AppTest.from_file(str(BASE_DIR / "dashboard.py"))
    at.run(timeout=15)
    assert not at.exception
    assert len(at.metric) == 6
    assert len(at.tabs) == 5
    assert any("no etl run history" in info.value.lower() for info in at.info)
