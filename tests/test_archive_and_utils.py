"""Tests for input file discovery and archiving."""

from __future__ import annotations

import logging
from pathlib import Path

import pytest

from src.archive import archive_file
from src.run_context import RunContext
from src.utils import get_supported_files


def test_get_supported_files_filters_sorts_and_ignores_temp(tmp_path: Path) -> None:
    (tmp_path / "b_sales.xlsx").write_text("x", encoding="utf-8")
    (tmp_path / "a_sales.csv").write_text("x", encoding="utf-8")
    (tmp_path / "~$b_sales.xlsx").write_text("lock", encoding="utf-8")
    (tmp_path / ".hidden.csv").write_text("hidden", encoding="utf-8")
    (tmp_path / "notes.txt").write_text("txt", encoding="utf-8")
    (tmp_path / "subdir").mkdir()

    logger = logging.getLogger("test_utils")
    files = get_supported_files(tmp_path, logger)

    assert [f.name for f in files] == ["a_sales.csv", "b_sales.xlsx"]


def test_get_supported_files_missing_dir_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        get_supported_files(tmp_path / "nonexistent")


def test_archive_file_handles_collision(
    tmp_path: Path,
    temp_run_context: RunContext,
) -> None:
    src1 = tmp_path / "sales.csv"
    src1.write_text("first", encoding="utf-8")
    dest1 = archive_file(src1, temp_run_context)
    assert dest1.name == "sales.csv"
    assert dest1.exists()
    assert not src1.exists()

    src2 = tmp_path / "sales.csv"
    src2.write_text("second", encoding="utf-8")
    dest2 = archive_file(src2, temp_run_context)
    assert dest2.name == "sales_1.csv"
    assert dest2.read_text(encoding="utf-8") == "second"
    assert dest1.read_text(encoding="utf-8") == "first"

