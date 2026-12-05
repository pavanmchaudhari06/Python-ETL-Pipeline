"""Structured per-file and per-run ETL reporting."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path

import pandas as pd

from .run_context import RunContext


@dataclass
class ETLReport:
    """Metrics and execution status for a single processed input file."""

    context: RunContext
    file_name: str
    records_read: int = 0
    duplicates_removed: int = 0
    missing_values: dict[str, int] = field(default_factory=dict)
    invalid_dates: int = 0
    invalid_rows_dropped: int = 0
    records_after_cleaning: int = 0
    records_inserted: int = 0
    duplicates_skipped_db: int = 0
    status: str = "Not Started"
    error_message: str = ""
    duration_seconds: float = 0.0
    archived_path: str = ""
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        """Return JSON-serializable dictionary representation of this file report."""
        clean_missing = {str(k): int(v) for k, v in self.missing_values.items()}
        return {
            "run_id": self.context.run_id,
            "file_name": self.file_name,
            "records_read": int(self.records_read),
            "duplicates_removed": int(self.duplicates_removed),
            "missing_values": clean_missing,
            "invalid_dates": int(self.invalid_dates),
            "invalid_rows_dropped": int(self.invalid_rows_dropped),
            "records_after_cleaning": int(self.records_after_cleaning),
            "records_inserted": int(self.records_inserted),
            "duplicates_skipped_db": int(self.duplicates_skipped_db),
            "status": self.status,
            "error_message": self.error_message,
            "duration_seconds": round(float(self.duration_seconds), 4),
            "archived_path": self.archived_path,
            "warnings": list(self.warnings),
            "generated_at": datetime.now().isoformat(timespec="seconds"),
        }

    def generate_report(self) -> tuple[Path, Path]:
        """Write CSV (Metrics/Values) and JSON reports inside ``context.reports_folder``."""
        payload = self.to_dict()
        report_dict = {
            "Metrics": [
                "Run ID",
                "File Name",
                "Records Read",
                "Duplicates Removed",
                "Missing Values",
                "Invalid Dates",
                "Invalid Rows Dropped",
                "Records After Cleaning",
                "Records Inserted",
                "DB Duplicates Skipped",
                "Duration (s)",
                "Archived Path",
                "ETL Status",
                "Warnings",
                "Error",
            ],
            "Values": [
                payload["run_id"],
                payload["file_name"],
                payload["records_read"],
                payload["duplicates_removed"],
                json.dumps(payload["missing_values"]),
                payload["invalid_dates"],
                payload["invalid_rows_dropped"],
                payload["records_after_cleaning"],
                payload["records_inserted"],
                payload["duplicates_skipped_db"],
                payload["duration_seconds"],
                payload["archived_path"],
                payload["status"],
                json.dumps(payload["warnings"]),
                payload["error_message"],
            ],
        }

        csv_path = self.context.reports_folder / f"{self.file_name}_report.csv"
        json_path = self.context.reports_folder / f"{self.file_name}_report.json"

        pd.DataFrame(report_dict).to_csv(csv_path, index=False, encoding="utf-8")
        json_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        return csv_path, json_path


@dataclass
class RunSummary:
    """Aggregated summary across all files processed during one ETL run."""

    run_id: str
    status: str
    start_time: str
    end_time: str
    duration_seconds: float
    total_files: int
    succeeded_files: int
    failed_files: int
    total_records_read: int
    total_duplicates_removed: int
    total_invalid_dates: int
    total_invalid_rows_dropped: int
    total_records_after_cleaning: int
    total_records_inserted: int
    total_duplicates_skipped_db: int
    files: list[dict] = field(default_factory=list)


def write_run_summary(context: RunContext, reports: list[ETLReport]) -> Path:
    """Aggregate per-file reports and persist ``run_summary.json``."""
    file_dicts = [r.to_dict() for r in reports]
    succeeded = sum(1 for r in reports if r.status == "Success")
    failed = sum(1 for r in reports if r.status != "Success")

    summary = RunSummary(
        run_id=context.run_id,
        status=context.status,
        start_time=context.start_time.isoformat(timespec="seconds"),
        end_time=(context.end_time or datetime.now()).isoformat(timespec="seconds"),
        duration_seconds=context.duration_seconds,
        total_files=len(reports),
        succeeded_files=succeeded,
        failed_files=failed,
        total_records_read=sum(r.records_read for r in reports),
        total_duplicates_removed=sum(r.duplicates_removed for r in reports),
        total_invalid_dates=sum(r.invalid_dates for r in reports),
        total_invalid_rows_dropped=sum(r.invalid_rows_dropped for r in reports),
        total_records_after_cleaning=sum(r.records_after_cleaning for r in reports),
        total_records_inserted=sum(r.records_inserted for r in reports),
        total_duplicates_skipped_db=sum(r.duplicates_skipped_db for r in reports),
        files=file_dicts,
    )

    summary_path = context.reports_folder / "run_summary.json"
    summary_path.write_text(
        json.dumps(asdict(summary), indent=2), encoding="utf-8"
    )
    return summary_path
