"""Service layer powering the Streamlit ETL Monitoring Dashboard."""

from __future__ import annotations

import ast
import json
import re
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd

from .config import ETL_DIR, INPUT_DIR, SUPPORTED_TYPES
from .db import fetch_sales_insights, test_connection
from .main import run_etl
from .utils import get_supported_files

_NP_INT_RE = re.compile(r"np\.int\d+\((-?\d+)\)")
_LOG_LINE_RE = re.compile(
    r"^(?P<timestamp>\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2}(?:,\d+)?)\s*\|\s*"
    r"(?P<level>[A-Z]+)\s*\|\s*(?P<message>.*)$"
)


def _safe_int(value: Any, default: int = 0) -> int:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return default
    try:
        return int(float(str(value).strip()))
    except (TypeError, ValueError):
        return default


def _safe_float(value: Any, default: float = 0.0) -> float:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return default
    try:
        return float(str(value).strip())
    except (TypeError, ValueError):
        return default


def _parse_dict_field(raw: Any) -> dict[str, int]:
    if isinstance(raw, dict):
        return {str(k): _safe_int(v) for k, v in raw.items()}
    if raw is None or (isinstance(raw, float) and pd.isna(raw)):
        return {}
    text = str(raw).strip()
    if not text:
        return {}
    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict):
            return {str(k): _safe_int(v) for k, v in parsed.items()}
    except json.JSONDecodeError:
        pass

    sanitized = _NP_INT_RE.sub(r"\1", text)
    try:
        parsed = ast.literal_eval(sanitized)
        if isinstance(parsed, dict):
            return {str(k): _safe_int(v) for k, v in parsed.items()}
    except (SyntaxError, ValueError):
        pass
    return {}


def _parse_list_field(raw: Any) -> list[str]:
    if isinstance(raw, list):
        return [str(item) for item in raw]
    if raw is None or (isinstance(raw, float) and pd.isna(raw)):
        return []
    text = str(raw).strip()
    if not text:
        return []
    try:
        parsed = json.loads(text)
        if isinstance(parsed, list):
            return [str(item) for item in parsed]
    except json.JSONDecodeError:
        pass
    return [text]


def _infer_file_name(report_path: Path) -> str:
    name = report_path.name
    for suffix in ("_report.json", "_report.csv", "._csv"):
        if name.endswith(suffix):
            return name[: -len(suffix)]
    if name.endswith(".csv"):
        return name[: -len(".csv")]
    return report_path.stem


def _normalize_status(status: Any) -> str:
    text = str(status or "").strip()
    lower = text.lower()
    if lower == "success":
        return "Success"
    if lower == "failed":
        return "Failed"
    if lower == "partial success":
        return "Partial Success"
    if lower == "no files":
        return "No Files"
    return text or "Unknown"


def parse_legacy_or_modern_csv_report(
    report_path: Path,
    run_id: str,
) -> dict[str, Any]:
    """Parse both legacy (*._csv) and current (*_report.csv) Metrics/Values reports."""
    df = pd.read_csv(report_path)
    metrics: dict[str, Any] = {}
    if "Metrics" in df.columns and "Values" in df.columns:
        for _, row in df.iterrows():
            key = str(row["Metrics"]).strip().lower()
            metrics[key] = row["Values"]

    file_name = str(metrics.get("file name") or "").strip()
    if not file_name or file_name.lower() == "nan":
        file_name = _infer_file_name(report_path)

    error_raw = metrics.get("error", "")
    error_message = (
        ""
        if (error_raw is None or (isinstance(error_raw, float) and pd.isna(error_raw)))
        else str(error_raw).strip()
    )

    status = _normalize_status(
        metrics.get("etl status") or metrics.get("status of etl")
    )

    return {
        "run_id": str(metrics.get("run id") or run_id),
        "file_name": file_name,
        "records_read": _safe_int(metrics.get("records read")),
        "duplicates_removed": _safe_int(
            metrics.get("duplicates removed")
            if "duplicates removed" in metrics
            else metrics.get("duplicate removed")
        ),
        "missing_values": _parse_dict_field(metrics.get("missing values")),
        "invalid_dates": _safe_int(metrics.get("invalid dates")),
        "invalid_rows_dropped": _safe_int(metrics.get("invalid rows dropped")),
        "records_after_cleaning": _safe_int(metrics.get("records after cleaning")),
        "records_inserted": _safe_int(metrics.get("records inserted")),
        "duplicates_skipped_db": _safe_int(metrics.get("db duplicates skipped")),
        "status": status,
        "error_message": error_message,
        "duration_seconds": _safe_float(metrics.get("duration (s)")),
        "archived_path": str(metrics.get("archived path") or "").strip(),
        "warnings": _parse_list_field(metrics.get("warnings")),
        "report_path": str(report_path),
    }


def _infer_run_timestamp(run_id: str, run_folder: Path) -> str:
    prefix = run_id[:15]
    try:
        dt = datetime.strptime(prefix, "%Y%m%d_%H%M%S")
        return dt.isoformat(timespec="seconds")
    except ValueError:
        return datetime.fromtimestamp(run_folder.stat().st_mtime).isoformat(
            timespec="seconds"
        )


def load_run_details(run_folder: Path) -> dict[str, Any]:
    """Load run summary, per-file reports, archive inventory, and log path for a run."""
    run_id = run_folder.name
    reports_folder = run_folder / "reports"
    logs_file = run_folder / "logs" / "etl.log"
    archive_folder = run_folder / "archive"

    summary_file = reports_folder / "run_summary.json"
    summary: dict[str, Any] | None = None

    if summary_file.exists():
        try:
            summary = json.loads(summary_file.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            summary = None

    if summary is None:
        files_data: list[dict[str, Any]] = []
        if reports_folder.is_dir():
            json_reports = sorted(reports_folder.glob("*_report.json"))
            if json_reports:
                for path in json_reports:
                    try:
                        files_data.append(
                            json.loads(path.read_text(encoding="utf-8"))
                        )
                    except (OSError, json.JSONDecodeError):
                        continue
            else:
                csv_candidates = sorted(
                    list(reports_folder.glob("*.csv"))
                    + list(reports_folder.glob("*._csv"))
                )
                for path in csv_candidates:
                    try:
                        files_data.append(
                            parse_legacy_or_modern_csv_report(path, run_id)
                        )
                    except Exception:
                        continue

        succeeded = sum(1 for f in files_data if f.get("status") == "Success")
        failed = sum(1 for f in files_data if f.get("status") != "Success")
        if not files_data:
            overall_status = "No Files"
        elif succeeded == len(files_data):
            overall_status = "Success"
        elif succeeded > 0:
            overall_status = "Partial Success"
        else:
            overall_status = "Failed"

        inferred_time = _infer_run_timestamp(run_id, run_folder)
        summary = {
            "run_id": run_id,
            "status": overall_status,
            "start_time": inferred_time,
            "end_time": inferred_time,
            "duration_seconds": round(
                sum(_safe_float(f.get("duration_seconds")) for f in files_data), 4
            ),
            "total_files": len(files_data),
            "succeeded_files": succeeded,
            "failed_files": failed,
            "total_records_read": sum(
                _safe_int(f.get("records_read")) for f in files_data
            ),
            "total_duplicates_removed": sum(
                _safe_int(f.get("duplicates_removed")) for f in files_data
            ),
            "total_invalid_dates": sum(
                _safe_int(f.get("invalid_dates")) for f in files_data
            ),
            "total_invalid_rows_dropped": sum(
                _safe_int(f.get("invalid_rows_dropped")) for f in files_data
            ),
            "total_records_after_cleaning": sum(
                _safe_int(f.get("records_after_cleaning")) for f in files_data
            ),
            "total_records_inserted": sum(
                _safe_int(f.get("records_inserted")) for f in files_data
            ),
            "total_duplicates_skipped_db": sum(
                _safe_int(f.get("duplicates_skipped_db")) for f in files_data
            ),
            "files": files_data,
        }

    archived_files = (
        sorted(p.name for p in archive_folder.iterdir() if p.is_file())
        if archive_folder.is_dir()
        else []
    )
    summary["run_folder"] = str(run_folder)
    summary["log_file"] = str(logs_file) if logs_file.exists() else ""
    summary["archived_files"] = archived_files
    summary["is_legacy"] = not summary_file.exists()
    return summary


def load_all_runs(etl_dir: str | Path | None = None) -> list[dict[str, Any]]:
    """Discover and load all ETL runs sorted newest first."""
    root = Path(etl_dir) if etl_dir is not None else Path(ETL_DIR)
    if not root.is_dir():
        return []

    run_folders = sorted(
        (p for p in root.iterdir() if p.is_dir()),
        key=lambda p: p.name,
        reverse=True,
    )
    runs: list[dict[str, Any]] = []
    for folder in run_folders:
        try:
            runs.append(load_run_details(folder))
        except Exception:
            continue
    return runs


def compute_overview_metrics(runs: list[dict[str, Any]]) -> dict[str, Any]:
    """Compute cross-run KPIs for the ETL overview cards."""
    total_runs = len(runs)
    total_files = sum(_safe_int(r.get("total_files")) for r in runs)
    succeeded_files = sum(_safe_int(r.get("succeeded_files")) for r in runs)
    failed_files = sum(_safe_int(r.get("failed_files")) for r in runs)
    records_read = sum(_safe_int(r.get("total_records_read")) for r in runs)
    records_cleaned = sum(
        _safe_int(r.get("total_records_after_cleaning")) for r in runs
    )
    records_inserted = sum(_safe_int(r.get("total_records_inserted")) for r in runs)
    duplicates_removed = sum(
        _safe_int(r.get("total_duplicates_removed")) for r in runs
    )
    db_skipped = sum(_safe_int(r.get("total_duplicates_skipped_db")) for r in runs)
    invalid_rows_dropped = sum(
        _safe_int(r.get("total_invalid_rows_dropped")) for r in runs
    )
    invalid_dates = sum(_safe_int(r.get("total_invalid_dates")) for r in runs)
    total_skipped = duplicates_removed + db_skipped + invalid_rows_dropped

    success_rate = (
        round((succeeded_files / total_files) * 100.0, 1) if total_files > 0 else 0.0
    )

    return {
        "total_runs": total_runs,
        "total_files": total_files,
        "succeeded_files": succeeded_files,
        "failed_files": failed_files,
        "success_rate": success_rate,
        "records_read": records_read,
        "records_cleaned": records_cleaned,
        "records_inserted": records_inserted,
        "duplicates_removed": duplicates_removed,
        "db_skipped": db_skipped,
        "invalid_rows_dropped": invalid_rows_dropped,
        "invalid_dates": invalid_dates,
        "total_skipped": total_skipped,
    }


def list_input_queue(input_dir: str | Path | None = None) -> dict[str, Any]:
    """Inspect files currently queued in ``input_dir`` using Stage 1 discovery."""
    target_dir = Path(input_dir) if input_dir is not None else Path(INPUT_DIR)
    if not target_dir.exists() or not target_dir.is_dir():
        return {"exists": False, "supported": [], "unsupported": []}

    try:
        supported_paths = get_supported_files(target_dir, logger=None)
    except OSError:
        return {"exists": False, "supported": [], "unsupported": []}
    supported_set = {p.resolve() for p in supported_paths}

    supported_rows = []
    for path in supported_paths:
        stat = path.stat()
        supported_rows.append(
            {
                "File Name": path.name,
                "Format": path.suffix.lower().lstrip(".").upper(),
                "Size (KB)": round(stat.st_size / 1024.0, 2),
                "Modified": datetime.fromtimestamp(stat.st_mtime).strftime(
                    "%Y-%m-%d %H:%M:%S"
                ),
                "Path": str(path),
            }
        )

    unsupported_names = []
    for entry in sorted(target_dir.iterdir(), key=lambda p: p.name.lower()):
        if not entry.is_file():
            continue
        if entry.name.startswith("~$") or entry.name.startswith("."):
            continue
        if entry.resolve() not in supported_set:
            unsupported_names.append(entry.name)

    return {
        "exists": True,
        "supported": supported_rows,
        "unsupported": unsupported_names,
    }


def save_uploaded_file(
    file_name: str,
    content: bytes,
    input_dir: str | Path | None = None,
) -> Path:
    """Persist an uploaded CSV/XLSX file into ``input_dir`` safely."""
    clean_name = Path(file_name).name
    suffix = Path(clean_name).suffix.lower()
    if suffix not in {ext.lower() for ext in SUPPORTED_TYPES}:
        raise ValueError(
            f"Unsupported upload format {suffix!r}. Allowed: {', '.join(SUPPORTED_TYPES)}"
        )

    target_dir = Path(input_dir) if input_dir is not None else Path(INPUT_DIR)
    target_dir.mkdir(parents=True, exist_ok=True)
    destination = target_dir / clean_name
    destination.write_bytes(content)
    return destination


def parse_log_entries(log_path: str | Path) -> list[dict[str, str]]:
    """Parse ``etl.log`` lines into structured records for filtering and search."""
    path = Path(log_path)
    if not path.is_file():
        return []

    entries: list[dict[str, str]] = []
    for raw_line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        match = _LOG_LINE_RE.match(raw_line)
        if match:
            entries.append(
                {
                    "timestamp": match.group("timestamp"),
                    "level": match.group("level").upper(),
                    "message": match.group("message"),
                    "raw": raw_line,
                }
            )
        elif entries:
            # Append traceback continuation lines to the previous log record.
            entries[-1]["message"] += "\n" + raw_line
            entries[-1]["raw"] += "\n" + raw_line
        else:
            entries.append(
                {
                    "timestamp": "",
                    "level": "INFO",
                    "message": raw_line,
                    "raw": raw_line,
                }
            )
    return entries


def filter_log_entries(
    entries: list[dict[str, str]],
    level: str = "ALL",
    search_query: str = "",
) -> list[dict[str, str]]:
    """Filter parsed log entries by severity level and case-insensitive substring."""
    level_upper = level.upper()
    query = search_query.strip().lower()
    filtered = []
    for entry in entries:
        if level_upper != "ALL" and entry.get("level", "").upper() != level_upper:
            continue
        if query and query not in entry.get("raw", "").lower():
            continue
        filtered.append(entry)
    return filtered


def trigger_pipeline_run(
    input_dir: str | Path | None = None,
    etl_dir: str | Path | None = None,
    on_conflict: str = "ignore",
) -> dict[str, Any]:
    """Execute the Stage 1 ETL pipeline from the dashboard."""
    return run_etl(
        input_dir=input_dir,
        etl_dir=etl_dir,
        on_conflict=on_conflict,
    )


def get_db_health(connect_timeout: int = 2) -> tuple[bool, str]:
    """Check PostgreSQL connectivity using Stage 1 health helper with a fast UI timeout."""
    return test_connection(connect_timeout=connect_timeout)


def get_db_insights(
    limit_recent: int = 50,
    connect_timeout: int = 2,
) -> dict[str, Any]:
    """Fetch read-only PostgreSQL sales analytics with a fast UI timeout."""
    return fetch_sales_insights(
        limit_recent=limit_recent,
        connect_timeout=connect_timeout,
    )
