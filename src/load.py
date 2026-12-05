"""PostgreSQL loader with duplicate conflict handling and accurate row counts."""

from __future__ import annotations

import logging
import math
from typing import Any

import pandas as pd

from .db import get_connection

INSERT_IGNORE_QUERY = """
    INSERT INTO sales_data
    (OrderID, Customer, City, Product, Category,
     Quantity, Price, Sales, Profit, OrderDate)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (OrderID) DO NOTHING
"""

INSERT_UPSERT_QUERY = """
    INSERT INTO sales_data
    (OrderID, Customer, City, Product, Category,
     Quantity, Price, Sales, Profit, OrderDate)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (OrderID) DO UPDATE SET
        Customer = EXCLUDED.Customer,
        City = EXCLUDED.City,
        Product = EXCLUDED.Product,
        Category = EXCLUDED.Category,
        Quantity = EXCLUDED.Quantity,
        Price = EXCLUDED.Price,
        Sales = EXCLUDED.Sales,
        Profit = EXCLUDED.Profit,
        OrderDate = EXCLUDED.OrderDate
"""


def _to_native_optional_float(val: Any) -> float | None:
    if val is None or pd.isna(val):
        return None
    num = float(val)
    return None if not math.isfinite(num) else num


def _to_native_date(val: Any) -> Any:
    if val is None or pd.isna(val):
        return None
    if hasattr(val, "date") and callable(val.date):
        return val.date()
    return val


def prepare_db_rows(df: pd.DataFrame) -> list[tuple[Any, ...]]:
    """Convert cleaned DataFrame rows into native Python tuples safe for psycopg."""
    rows: list[tuple[Any, ...]] = []
    for row in df.itertuples(index=False):
        rows.append(
            (
                int(row.OrderID),
                str(row.Customer),
                str(row.City),
                str(row.Product),
                str(row.Category),
                int(row.Quantity),
                float(row.Price),
                float(row.Sales),
                _to_native_optional_float(row.Profit),
                _to_native_date(row.OrderDate),
            )
        )
    return rows


def load_to_db(
    df: pd.DataFrame,
    report: Any,
    logger: logging.Logger,
    on_conflict: str = "ignore",
    conn: Any = None,
) -> bool:
    """Load cleaned sales rows into PostgreSQL, tracking inserted and skipped counts."""
    if on_conflict not in ("ignore", "upsert"):
        raise ValueError(
            f"Unsupported on_conflict strategy {on_conflict!r}. Use 'ignore' or 'upsert'."
        )

    rows = prepare_db_rows(df)
    if not rows:
        report.records_inserted = 0
        report.duplicates_skipped_db = 0
        report.status = "Failed"
        report.error_message = "No valid records remaining after cleaning."
        logger.warning("%s: no valid records to load.", report.file_name)
        return False

    query = INSERT_IGNORE_QUERY if on_conflict == "ignore" else INSERT_UPSERT_QUERY
    owns_connection = conn is None
    active_conn = conn

    try:
        if active_conn is None:
            active_conn = get_connection()

        inserted_count = 0
        with active_conn.cursor() as cursor:
            for params in rows:
                cursor.execute(query, params)
                if cursor.rowcount and cursor.rowcount > 0:
                    inserted_count += int(cursor.rowcount)

        active_conn.commit()
        report.records_inserted = inserted_count
        report.duplicates_skipped_db = max(0, len(rows) - inserted_count)
        logger.info(
            "Loaded %s: %d inserted, %d skipped due to OrderID conflict",
            report.file_name,
            report.records_inserted,
            report.duplicates_skipped_db,
        )
        return True

    except Exception as exc:
        if active_conn is not None:
            try:
                active_conn.rollback()
            except Exception:
                pass
        report.records_inserted = 0
        report.duplicates_skipped_db = 0
        report.error_message = str(exc)
        report.status = "Failed"
        logger.exception("Database loading failed for %s", report.file_name)
        return False

    finally:
        if owns_connection and active_conn is not None:
            try:
                active_conn.close()
            except Exception:
                pass
