"""Tests for data cleaning, standardization, and validation rules."""

from __future__ import annotations

import datetime

import pandas as pd
import pytest

from src.report import ETLReport
from src.run_context import RunContext
from src.transform import clean_data


def test_clean_data_handles_dirty_rows_nulls_and_duplicates(
    temp_run_context: RunContext,
) -> None:
    raw = pd.DataFrame(
        [
            # Exact duplicate pair -> 1 duplicate removed
            {
                "OrderID": 4001,
                "Customer": "  Amit Verma ",
                "City": "  pune ",
                "Product": "Mouse",
                "Category": "Electronics",
                "Quantity": 2,
                "Price": 750.0,
                "Sales": 1500.0,
                "Profit": 275.91,
                "OrderDate": "2026-02-10",
            },
            {
                "OrderID": 4001,
                "Customer": "  Amit Verma ",
                "City": "  pune ",
                "Product": "Mouse",
                "Category": "Electronics",
                "Quantity": 2,
                "Price": 750.0,
                "Sales": 1500.0,
                "Profit": 275.91,
                "OrderDate": "2026-02-10",
            },
            # Missing Profit -> valid row, Profit stored as None
            {
                "OrderID": 4003,
                "Customer": "Rahul Sharma",
                "City": "Bangalore",
                "Product": "Notebook",
                "Category": "Stationery",
                "Quantity": 5,
                "Price": 120.0,
                "Sales": 600.0,
                "Profit": None,
                "OrderDate": "2026-02-21",
            },
            # Missing City (whitespace) and Missing Customer -> imputed to "Unknown"
            {
                "OrderID": 4005,
                "Customer": "   ",
                "City": None,
                "Product": "Printer",
                "Category": "Electronics",
                "Quantity": 3,
                "Price": 14500.0,
                "Sales": 43500.0,
                "Profit": 7994.1,
                "OrderDate": "2026-02-18",
            },
            # Invalid OrderDate -> valid row, OrderDate stored as None
            {
                "OrderID": 4007,
                "Customer": "Rahul Sharma",
                "City": "Pune",
                "Product": "Desk",
                "Category": "Furniture",
                "Quantity": 3,
                "Price": 8500.0,
                "Sales": 25500.0,
                "Profit": 3574.34,
                "OrderDate": "invalid-date",
            },
            # Invalid Quantity (<= 0) -> dropped
            {
                "OrderID": 4008,
                "Customer": "Sneha Patil",
                "City": "Mumbai",
                "Product": "Laptop",
                "Category": "Electronics",
                "Quantity": 0,
                "Price": 55000.0,
                "Sales": 0.0,
                "Profit": 0.0,
                "OrderDate": "2026-02-12",
            },
            # Invalid OrderID (non-numeric) -> dropped
            {
                "OrderID": "BAD_ID",
                "Customer": "Divya Rao",
                "City": "Delhi",
                "Product": "Keyboard",
                "Category": "Electronics",
                "Quantity": 2,
                "Price": 1800.0,
                "Sales": 3600.0,
                "Profit": 500.0,
                "OrderDate": "2026-02-15",
            },
            # Duplicate OrderID with slightly different whitespace -> dropped as duplicate
            {
                "OrderID": 4003,
                "Customer": "Rahul Sharma",
                "City": "bangalore",
                "Product": "Notebook",
                "Category": "Stationery",
                "Quantity": 5,
                "Price": 120.0,
                "Sales": 600.0,
                "Profit": None,
                "OrderDate": "2026-02-21",
            },
        ]
    )

    report = ETLReport(context=temp_run_context, file_name="sales_dirty.csv")
    report.records_read = len(raw)

    cleaned = clean_data(raw, report)

    assert report.records_read == 8
    assert report.duplicates_removed == 2
    assert report.invalid_rows_dropped == 2
    assert report.records_after_cleaning == 4
    assert (
        report.records_after_cleaning
        + report.duplicates_removed
        + report.invalid_rows_dropped
        == report.records_read
    )
    assert report.invalid_dates == 1
    assert report.missing_values["Missing City"] == 1
    assert report.missing_values["Missing Customer"] == 1
    assert report.missing_values["Missing Profit"] == 2  # 4003 + duplicate 4003

    # Verify imputation never produces "Nan"
    row_4005 = cleaned.loc[cleaned["OrderID"] == 4005].iloc[0]
    assert row_4005["Customer"] == "Unknown"
    assert row_4005["City"] == "Unknown"

    # Verify SQL NULL conversion (Python None) for missing Profit and invalid OrderDate
    row_4003 = cleaned.loc[cleaned["OrderID"] == 4003].iloc[0]
    assert row_4003["Profit"] is None
    assert row_4003["OrderDate"] == datetime.date(2026, 2, 21)

    row_4007 = cleaned.loc[cleaned["OrderID"] == 4007].iloc[0]
    assert row_4007["OrderDate"] is None


def test_clean_data_raises_on_missing_required_columns(
    temp_run_context: RunContext,
) -> None:
    df = pd.DataFrame([{"OrderID": 1, "Customer": "Alice"}])
    report = ETLReport(context=temp_run_context, file_name="bad.csv")

    with pytest.raises(ValueError, match="Missing required column"):
        clean_data(df, report)


def test_clean_data_truncates_long_strings_with_warning(
    temp_run_context: RunContext,
    valid_sales_df: pd.DataFrame,
) -> None:
    df = valid_sales_df.copy()
    df.loc[0, "City"] = "A" * 65  # exceeds VARCHAR(50)
    report = ETLReport(context=temp_run_context, file_name="long.csv")
    report.records_read = len(df)

    cleaned = clean_data(df, report)
    assert len(cleaned.loc[0, "City"]) == 50
    assert any("City: truncated 1 value" in w for w in report.warnings)

