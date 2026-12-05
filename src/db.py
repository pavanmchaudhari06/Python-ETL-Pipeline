"""Database connection management, health checks, and read-only insights."""

from __future__ import annotations

from dataclasses import replace
from typing import Any

import psycopg

from .config import DatabaseConfig, get_db_config


def get_connection(config: DatabaseConfig | None = None) -> psycopg.Connection:
    """Create and return a PostgreSQL connection using validated configuration."""
    cfg = config if config is not None else get_db_config()
    return psycopg.connect(
        host=cfg.host,
        port=cfg.port,
        dbname=cfg.database,
        user=cfg.user,
        password=cfg.password,
        connect_timeout=cfg.connect_timeout,
    )


def test_connection(
    config: DatabaseConfig | None = None,
    connect_timeout: int | None = None,
) -> tuple[bool, str]:
    """Verify PostgreSQL connectivity without exposing credentials."""
    try:
        cfg = config if config is not None else get_db_config()
        if connect_timeout is not None and connect_timeout > 0:
            cfg = replace(cfg, connect_timeout=connect_timeout)
    except ValueError as exc:
        return False, f"Configuration error: {exc}"

    try:
        with get_connection(cfg) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                cur.fetchone()
        return True, f"Connected to {cfg.database} on {cfg.host}:{cfg.port}"
    except psycopg.Error as exc:
        # Use psycopg error type/first line without dumping connection parameters.
        detail = str(exc).splitlines()[0] if str(exc) else exc.__class__.__name__
        return False, f"Database connection failed: {detail}"


def fetch_sales_insights(
    config: DatabaseConfig | None = None,
    limit_recent: int = 50,
    conn: Any = None,
    connect_timeout: int | None = None,
) -> dict[str, Any]:
    """Run read-only SELECT queries against sales_data for dashboard insights."""
    owns_conn = conn is None
    active_conn = conn

    try:
        if active_conn is None:
            cfg = config if config is not None else get_db_config()
            if connect_timeout is not None and connect_timeout > 0:
                cfg = replace(cfg, connect_timeout=connect_timeout)
            active_conn = get_connection(cfg)
            if hasattr(active_conn, "read_only"):
                active_conn.read_only = True

        with active_conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    COUNT(*) AS total_orders,
                    COALESCE(SUM(Quantity), 0) AS total_units,
                    COALESCE(SUM(Sales), 0) AS total_sales,
                    COALESCE(SUM(Profit), 0) AS total_profit,
                    MIN(OrderDate) AS min_order_date,
                    MAX(OrderDate) AS max_order_date,
                    COUNT(*) FILTER (WHERE OrderDate IS NULL) AS null_order_dates,
                    COUNT(*) FILTER (WHERE Profit IS NULL) AS null_profits
                FROM sales_data
                """
            )
            kpi_row = cur.fetchone() or (0, 0, 0, 0, None, None, 0, 0)

            cur.execute(
                """
                SELECT
                    Category,
                    COUNT(*) AS orders,
                    COALESCE(SUM(Sales), 0) AS total_sales,
                    COALESCE(SUM(Profit), 0) AS total_profit
                FROM sales_data
                GROUP BY Category
                ORDER BY total_sales DESC
                """
            )
            by_category = [
                {
                    "Category": row[0],
                    "Orders": int(row[1]),
                    "Sales": float(row[2]),
                    "Profit": float(row[3]),
                }
                for row in cur.fetchall()
            ]

            cur.execute(
                """
                SELECT
                    City,
                    COUNT(*) AS orders,
                    COALESCE(SUM(Sales), 0) AS total_sales,
                    COALESCE(SUM(Profit), 0) AS total_profit
                FROM sales_data
                GROUP BY City
                ORDER BY total_sales DESC
                LIMIT 15
                """
            )
            by_city = [
                {
                    "City": row[0],
                    "Orders": int(row[1]),
                    "Sales": float(row[2]),
                    "Profit": float(row[3]),
                }
                for row in cur.fetchall()
            ]

            cur.execute(
                """
                SELECT
                    OrderID, Customer, City, Product, Category,
                    Quantity, Price, Sales, Profit, OrderDate
                FROM sales_data
                ORDER BY OrderDate DESC NULLS LAST, OrderID DESC
                LIMIT %s
                """,
                (int(limit_recent),),
            )
            recent_orders = [
                {
                    "OrderID": row[0],
                    "Customer": row[1],
                    "City": row[2],
                    "Product": row[3],
                    "Category": row[4],
                    "Quantity": row[5],
                    "Price": float(row[6]) if row[6] is not None else None,
                    "Sales": float(row[7]) if row[7] is not None else None,
                    "Profit": float(row[8]) if row[8] is not None else None,
                    "OrderDate": row[9],
                }
                for row in cur.fetchall()
            ]

        return {
            "connected": True,
            "error": "",
            "kpis": {
                "total_orders": int(kpi_row[0] or 0),
                "total_units": int(kpi_row[1] or 0),
                "total_sales": float(kpi_row[2] or 0.0),
                "total_profit": float(kpi_row[3] or 0.0),
                "min_order_date": kpi_row[4],
                "max_order_date": kpi_row[5],
                "null_order_dates": int(kpi_row[6] or 0),
                "null_profits": int(kpi_row[7] or 0),
            },
            "by_category": by_category,
            "by_city": by_city,
            "recent_orders": recent_orders,
        }
    except Exception as exc:
        detail = str(exc).splitlines()[0] if str(exc) else exc.__class__.__name__
        return {
            "connected": False,
            "error": detail,
            "kpis": {},
            "by_category": [],
            "by_city": [],
            "recent_orders": [],
        }
    finally:
        if owns_conn and active_conn is not None:
            try:
                active_conn.close()
            except Exception:
                pass
