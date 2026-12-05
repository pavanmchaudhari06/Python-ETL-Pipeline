"""Shared pytest fixtures for ETL core tests."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from src.run_context import RunContext


@pytest.fixture
def temp_run_context(tmp_path: Path) -> RunContext:
    """Create an isolated RunContext inside pytest's tmp_path."""
    return RunContext(etl_dir=tmp_path / "ETL_Runs", run_id="test_run")


@pytest.fixture
def valid_sales_df() -> pd.DataFrame:
    """Return a clean sample sales DataFrame matching schema.sql."""
    return pd.DataFrame(
        [
            {
                "OrderID": 1001,
                "Customer": "Sneha Patil",
                "City": "Mumbai",
                "Product": "Mouse",
                "Category": "Electronics",
                "Quantity": 2,
                "Price": 750.0,
                "Sales": 1500.0,
                "Profit": 250.5,
                "OrderDate": "2026-02-05",
            },
            {
                "OrderID": 1002,
                "Customer": "Rahul Sharma",
                "City": "Pune",
                "Product": "Monitor",
                "Category": "Electronics",
                "Quantity": 1,
                "Price": 12500.0,
                "Sales": 12500.0,
                "Profit": 1500.0,
                "OrderDate": "2026-02-10",
            },
        ]
    )


class FakeCursor:
    """Minimal DB cursor double simulating PostgreSQL rowcount on conflict."""

    def __init__(self, existing_ids: set[int] | None = None, fail_on_execute: bool = False):
        self.existing_ids = existing_ids if existing_ids is not None else set()
        self.fail_on_execute = fail_on_execute
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.rowcount: int = 0

    def __enter__(self) -> "FakeCursor":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        return None

    def execute(self, query: str, params: tuple[Any, ...]) -> None:
        if self.fail_on_execute:
            raise RuntimeError("Simulated DB execute failure")
        self.executed.append((query, params))
        order_id = params[0]
        if "DO NOTHING" in query and order_id in self.existing_ids:
            self.rowcount = 0
        else:
            self.existing_ids.add(order_id)
            self.rowcount = 1


class FakeConnection:
    """Minimal DB connection double tracking commits, rollbacks, and closes."""

    def __init__(self, existing_ids: set[int] | None = None, fail_on_execute: bool = False):
        self.cursor_obj = FakeCursor(existing_ids=existing_ids, fail_on_execute=fail_on_execute)
        self.committed = False
        self.rolled_back = False
        self.closed = False

    def cursor(self) -> FakeCursor:
        return self.cursor_obj

    def commit(self) -> None:
        self.committed = True

    def rollback(self) -> None:
        self.rolled_back = True

    def close(self) -> None:
        self.closed = True

