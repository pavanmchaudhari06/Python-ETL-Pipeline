"""Execution context managing per-run folders, timestamps, and status."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

from .config import ETL_DIR


class RunContext:
    """Creates and tracks an isolated directory tree for a single ETL run."""

    def __init__(
        self,
        etl_dir: str | Path | None = None,
        run_id: str | None = None,
    ) -> None:
        self.root = Path(etl_dir) if etl_dir is not None else Path(ETL_DIR)
        self.start_time = datetime.now()
        self.end_time: datetime | None = None
        self.status: str = "Running"
        self.run_id = self._resolve_run_id(run_id)
        self._create_run_structure()

    def _resolve_run_id(self, requested_run_id: str | None) -> str:
        base_id = requested_run_id or self.start_time.strftime("%Y%m%d_%H%M%S")
        candidate = base_id
        counter = 1
        while (self.root / candidate).exists():
            candidate = f"{base_id}_{counter:02d}"
            counter += 1
        return candidate

    def _create_run_structure(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)

        self.run_folder = self.root / self.run_id
        self.run_folder.mkdir(parents=True, exist_ok=True)

        self.logs_folder = self.run_folder / "logs"
        self.logs_folder.mkdir(parents=True, exist_ok=True)

        self.reports_folder = self.run_folder / "reports"
        self.reports_folder.mkdir(parents=True, exist_ok=True)

        self.archive_folder = self.run_folder / "archive"
        self.archive_folder.mkdir(parents=True, exist_ok=True)

    @property
    def duration_seconds(self) -> float:
        end = self.end_time or datetime.now()
        return round(max(0.0, (end - self.start_time).total_seconds()), 4)

    def finalize(self, status: str) -> None:
        """Record completion timestamp and final run status."""
        self.end_time = datetime.now()
        self.status = status
