"""Tests for PostgreSQL loading, conflict counting, and rollback behavior."""

from __future__ import annotations

import datetime
import logging

import pandas as pd
import pytest

from src import load as load_mod
from src.load import load_to_db, prepare_db_rows
from src.report import ETLReport
from src.run_context import RunContext
from tests.conftest import FakeConnection


def test_prepare_db_rows_converts_nan_and_nat_to_none() -> None:
    df = pd.DataFrame(
        [
            {
                "OrderID": 10,
                "Customer": "Alice",
                "City": "Pune",
                "Product": "Mouse",
                "Category": "Electronics",
                "Quantity": 2,
                "Price": 500.0,
                "Sales": 1000.0,
                "Profit": float("nan"),
                "OrderDate": pd.NaT,
            }
        ]
    )
    rows = prepare_db_rows(df)
    assert len(rows) == 1
    assert rows[0][0] == 10 and type(rows[0][0]) is int
    assert rows[0][8] is None
    assert rows[0][9] is None


def test_load_to_db_counts_all_inserted_and_skipped_rows(
    temp_run_context: RunContext,
) -> None:
    df = pd.DataFrame(
        [
            {
                "OrderID": 1001,
                "Customer": "A",
                "City": "Pune",
                "Product": "Mouse",
                "Category": "Electronics",
                "Quantity": 1,
                "Price": 100.0,
                "Sales": 100.0,
                "Profit": 10.0,
                "OrderDate": datetime.date(2026, 2, 1),
            },
            {
                "OrderID": 1002,
                "Customer": "B",
                "City": "Mumbai",
                "Product": "Desk",
                "Category": "Furniture",
                "Quantity": 1,
                "Price": 200.0,
                "Sales": 200.0,
                "Profit": None,
                "OrderDate": None,
            },
            {
                "OrderID": 1003,
                "Customer": "C",
                "City": "Delhi",
                "Product": "Pen",
                "Category": "Stationery",
                "Quantity": 2,
                "Price": 50.0,
                "Sales": 100.0,
                "Profit": 15.0,
                "OrderDate": datetime.date(2026, 2, 3),
            },
        ]
    )
    conn = FakeConnection(existing_ids={1002})  # 1002 already exists, 1001 & 1003 new
    report = ETLReport(context=temp_run_context, file_name="sales.csv")
    logger = logging.getLogger("test_load")

    ok = load_to_db(df, report, logger, on_conflict="ignore", conn=conn)

    assert ok is True
    assert conn.committed is True
    assert report.records_inserted == 2
    assert report.duplicates_skipped_db == 1


def test_load_to_db_handles_connection_error_without_unbound_local(
    temp_run_context: RunContext,
    valid_sales_df: pd.DataFrame,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        load_mod,
        "get_connection",
        lambda: (_ for _ in ()).throw(RuntimeError("DB unreachable")),
    )
    report = ETLReport(context=temp_run_context, file_name="sales.csv")
    logger = logging.getLogger("test_load_err")

    ok = load_to_db(valid_sales_df, report, logger)
    assert ok is False
    assert report.status == "Failed"
    assert "DB unreachable" in report.error_message


def test_load_to_db_rolls_back_on_sql_error(
    temp_run_context: RunContext,
    valid_sales_df: pd.DataFrame,
) -> None:
    conn = FakeConnection(fail_on_execute=True)
    report = ETLReport(context=temp_run_context, file_name="sales.csv")
    logger = logging.getLogger("test_load_sql_err")

    ok = load_to_db(valid_sales_df, report, logger, conn=conn)
    assert ok is False
    assert conn.rolled_back is True
    assert report.status == "Failed"


def test_load_to_db_rejects_empty_dataframe(temp_run_context: RunContext) -> None:
    empty_df = pd.DataFrame(
        columns=[
            "OrderID",
            "Customer",
            "City",
            "Product",
            "Category",
            "Quantity",
            "Price",
            "Sales",
            "Profit",
            "OrderDate",
        ]
    )
    report = ETLReport(context=temp_run_context, file_name="empty.csv")
    logger = logging.getLogger("test_load_empty")

    ok = load_to_db(empty_df, report, logger, conn=FakeConnection())
    assert ok is False
    assert report.status == "Failed"

