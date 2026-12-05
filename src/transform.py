"""Data cleaning, standardization, and schema validation for sales records."""

from __future__ import annotations

import logging
import math
from typing import Any

import pandas as pd

from .config import IMPUTABLE_TEXT_COLUMNS, REQUIRED_COLUMNS, STRING_MAX_LENGTHS


def _clean_text_series(series: pd.Series) -> pd.Series:
    """Trim whitespace and convert empty/null entries to pd.NA without 'Nan' strings."""

    def _normalize(val: Any) -> Any:
        if pd.isna(val):
            return pd.NA
        text = " ".join(str(val).strip().split())
        return text if text else pd.NA

    return series.map(_normalize).astype("object")


def _truncate_column(
    series: pd.Series,
    max_length: int,
    column_name: str,
    report: Any,
) -> pd.Series:
    truncated_count = 0

    def _clip(val: Any) -> Any:
        nonlocal truncated_count
        if pd.isna(val):
            return val
        text = str(val)
        if len(text) > max_length:
            truncated_count += 1
            return text[:max_length]
        return text

    result = series.map(_clip).astype("object")
    if truncated_count > 0:
        msg = (
            f"{column_name}: truncated {truncated_count} value(s) "
            f"exceeding max length {max_length}"
        )
        if hasattr(report, "warnings"):
            report.warnings.append(msg)
    return result


def validate_required_columns(df: pd.DataFrame) -> None:
    """Ensure all expected schema columns exist in the extracted DataFrame."""
    missing = [col for col in REQUIRED_COLUMNS if col not in df.columns]
    if missing:
        raise ValueError(f"Missing required column(s): {', '.join(missing)}")


def remove_duplicates(df: pd.DataFrame, report: Any) -> pd.DataFrame:
    """Remove exact duplicate rows and track count on ``report``."""
    rows_before = len(df)
    deduped = df.drop_duplicates().copy()
    report.duplicates_removed += int(rows_before - len(deduped))
    return deduped


def handle_missing_values(df: pd.DataFrame, report: Any) -> pd.DataFrame:
    """Count missing values and impute configured text columns with defaults."""
    df = df.copy()
    for column in ("Customer", "City", "Product", "Category"):
        df[column] = _clean_text_series(df[column])

    for column, fill_value in IMPUTABLE_TEXT_COLUMNS.items():
        missing_count = int(df[column].isna().sum())
        report.missing_values[f"Missing {column}"] = missing_count
        df[column] = df[column].fillna(fill_value)

    return df


def standardize_data(df: pd.DataFrame, report: Any = None) -> pd.DataFrame:
    """Standardize text casing, whitespace, and schema string length bounds."""
    df = df.copy()
    for column in ("Customer", "City", "Product", "Category"):
        df[column] = _clean_text_series(df[column])

    df["City"] = df["City"].map(
        lambda val: val.title() if isinstance(val, str) else val
    ).astype("object")

    for column, max_len in STRING_MAX_LENGTHS.items():
        df[column] = _truncate_column(df[column], max_len, column, report)

    return df


def convert_dates(df: pd.DataFrame, report: Any) -> pd.DataFrame:
    """Parse OrderDate values; track invalid dates and convert invalid/missing to None."""
    df = df.copy()
    raw_dates = _clean_text_series(df["OrderDate"])
    raw_non_null = raw_dates.notna()
    parsed = pd.to_datetime(raw_dates, errors="coerce")

    invalid_mask = raw_non_null & parsed.isna()
    report.invalid_dates = int(invalid_mask.sum())

    df["OrderDate"] = pd.Series(
        [None if pd.isna(val) else val.date() for val in parsed],
        index=df.index,
        dtype="object",
    )
    return df


def _is_valid_whole_positive(series: pd.Series) -> tuple[pd.Series, pd.Series]:
    numeric = pd.to_numeric(series, errors="coerce")
    finite = numeric.notna() & numeric.map(
        lambda x: isinstance(x, (int, float)) and math.isfinite(float(x))
    )
    valid = finite & (numeric > 0) & ((numeric % 1) == 0)
    return numeric, valid


def _is_valid_non_negative(series: pd.Series) -> tuple[pd.Series, pd.Series]:
    numeric = pd.to_numeric(series, errors="coerce")
    finite = numeric.notna() & numeric.map(
        lambda x: isinstance(x, (int, float)) and math.isfinite(float(x))
    )
    valid = finite & (numeric >= 0)
    return numeric, valid


def clean_data(
    df: pd.DataFrame,
    report: Any,
    logger: logging.Logger | None = None,
) -> pd.DataFrame:
    """Clean, standardize, and validate sales records; drop invalid rows."""
    validate_required_columns(df)

    df = df.copy()
    report.duplicates_removed = 0
    report.invalid_rows_dropped = 0

    # 1. Remove exact duplicate rows first.
    df = remove_duplicates(df, report)

    # 2. Clean text columns, count/impute missing Customer & City, standardize casing/lengths.
    df = handle_missing_values(df, report)
    df = standardize_data(df, report)

    # 3. Validate and parse dates (invalid/missing become Python None -> SQL NULL).
    df = convert_dates(df, report)

    # 4. Validate numeric columns and required NOT NULL fields.
    order_id_num, valid_order_id = _is_valid_whole_positive(df["OrderID"])
    qty_num, valid_qty = _is_valid_whole_positive(df["Quantity"])
    price_num, valid_price = _is_valid_non_negative(df["Price"])
    sales_num, valid_sales = _is_valid_non_negative(df["Sales"])

    profit_raw_non_null = _clean_text_series(df["Profit"]).notna()
    profit_num = pd.to_numeric(df["Profit"], errors="coerce")
    profit_finite = profit_num.notna() & profit_num.map(
        lambda x: isinstance(x, (int, float)) and math.isfinite(float(x))
    )
    invalid_profit_count = int((profit_raw_non_null & ~profit_finite).sum())
    missing_profit_count = int((~profit_finite).sum())
    report.missing_values["Missing Profit"] = missing_profit_count
    if invalid_profit_count > 0 and hasattr(report, "warnings"):
        report.warnings.append(
            f"Profit: converted {invalid_profit_count} invalid value(s) to NULL"
        )

    valid_text = df["Product"].notna() & df["Category"].notna()
    valid_mask = (
        valid_order_id
        & valid_qty
        & valid_price
        & valid_sales
        & valid_text
    )

    invalid_count = int((~valid_mask).sum())
    report.invalid_rows_dropped = invalid_count

    if invalid_count > 0:
        msg = f"Dropped {invalid_count} invalid row(s) failing schema/numeric validation."
        if hasattr(report, "warnings"):
            report.warnings.append(msg)
        if logger is not None:
            logger.warning("%s: %s", report.file_name, msg)

    df = df.loc[valid_mask].copy()
    if not df.empty:
        df["OrderID"] = order_id_num.loc[valid_mask].astype("int64")
        df["Quantity"] = qty_num.loc[valid_mask].astype("int64")
        df["Price"] = price_num.loc[valid_mask].round(2).astype("float64")
        df["Sales"] = sales_num.loc[valid_mask].round(2).astype("float64")
        df["Profit"] = pd.Series(
            [
                None
                if (pd.isna(val) or not math.isfinite(float(val)))
                else round(float(val), 2)
                for val in profit_num.loc[valid_mask]
            ],
            index=df.index,
            dtype="object",
        )

        # 5. Deduplicate by primary key OrderID after normalization/validation.
        before_id_dedup = len(df)
        df = df.drop_duplicates(subset=["OrderID"], keep="first").copy()
        id_dupes = int(before_id_dedup - len(df))
        if id_dupes > 0:
            report.duplicates_removed += id_dupes
            if hasattr(report, "warnings"):
                report.warnings.append(
                    f"Removed {id_dupes} duplicate OrderID row(s) within file"
                )

    df = df.reset_index(drop=True)
    report.records_after_cleaning = int(len(df))
    return df
