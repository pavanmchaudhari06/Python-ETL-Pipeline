"""Tests for CSV and Excel data extraction."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from src.extract import extract_data


def test_extract_csv_strips_headers_and_blank_rows(tmp_path: Path) -> None:
    csv_file = tmp_path / "sales.csv"
    csv_file.write_text(
        " OrderID , Customer , City \n1001,Alice,Pune\n,,\n",
        encoding="utf-8",
    )

    df = extract_data(csv_file)
    assert list(df.columns) == ["OrderID", "Customer", "City"]
    assert len(df) == 1
    assert df.loc[0, "Customer"] == "Alice"


def test_extract_csv_latin1_fallback(tmp_path: Path) -> None:
    csv_file = tmp_path / "latin1.csv"
    csv_file.write_bytes("OrderID,Customer\n1001,José\n".encode("cp1252"))

    df = extract_data(csv_file)
    assert df.loc[0, "Customer"] == "José"


def test_extract_xlsx(tmp_path: Path, valid_sales_df: pd.DataFrame) -> None:
    xlsx_file = tmp_path / "sales.xlsx"
    valid_sales_df.to_excel(xlsx_file, index=False, engine="openpyxl")

    df = extract_data(xlsx_file)
    assert len(df) == 2
    assert list(df.columns) == list(valid_sales_df.columns)


def test_extract_errors_on_missing_empty_or_unsupported(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        extract_data(tmp_path / "missing.csv")

    empty_file = tmp_path / "empty.csv"
    empty_file.write_text("", encoding="utf-8")
    with pytest.raises(ValueError, match="empty"):
        extract_data(empty_file)

    txt_file = tmp_path / "notes.txt"
    txt_file.write_text("hello", encoding="utf-8")
    with pytest.raises(ValueError, match="Unsupported file type"):
        extract_data(txt_file)

