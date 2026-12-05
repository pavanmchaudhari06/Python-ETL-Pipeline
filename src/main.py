"""CLI and programmatic entrypoint for the Python ETL Pipeline."""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path
from typing import Any

# Allow running directly as `python src/main.py` as well as `python -m src.main`.
if __package__ in (None, ""):
    _project_root = str(Path(__file__).resolve().parent.parent)
    if _project_root not in sys.path:
        sys.path.insert(0, _project_root)

from src.archive import archive_file
from src.config import INPUT_DIR
from src.extract import extract_data
from src.load import load_to_db
from src.logger import close_logger, setup_logger
from src.report import ETLReport, write_run_summary
from src.run_context import RunContext
from src.transform import clean_data
from src.utils import get_supported_files


def run_etl(
    input_dir: str | Path | None = None,
    etl_dir: str | Path | None = None,
    on_conflict: str = "ignore",
    run_id: str | None = None,
    db_conn: Any = None,
) -> dict[str, Any]:
    """Execute one full ETL run over all supported files in ``input_dir``."""
    target_input_dir = Path(input_dir) if input_dir is not None else Path(INPUT_DIR)
    context = RunContext(etl_dir=etl_dir, run_id=run_id)
    logger = setup_logger(context)
    reports: list[ETLReport] = []

    try:
        logger.info("Starting ETL run %s", context.run_id)
        try:
            files = get_supported_files(target_input_dir, logger)
        except Exception as exc:
            context.finalize("Failed")
            write_run_summary(context, reports)
            logger.exception("Failed to discover input files: %s", exc)
            return {
                "run_id": context.run_id,
                "status": context.status,
                "error": str(exc),
                "run_folder": str(context.run_folder),
                "reports": [],
            }

        if not files:
            logger.warning("No supported files found in %s", target_input_dir)
            context.finalize("No Files")
            summary_path = write_run_summary(context, reports)
            return {
                "run_id": context.run_id,
                "status": context.status,
                "run_folder": str(context.run_folder),
                "summary_path": str(summary_path),
                "reports": [],
            }

        for file_path in files:
            report = ETLReport(file_name=file_path.name, context=context)
            file_start = time.perf_counter()

            try:
                logger.info("Processing file: %s", file_path.name)
                df = extract_data(file_path)
                report.records_read = int(len(df))

                if df.empty:
                    raise ValueError(f"No records found in file: {file_path.name}")

                df = clean_data(df, report, logger=logger)
                loaded = load_to_db(
                    df,
                    report,
                    logger,
                    on_conflict=on_conflict,
                    conn=db_conn,
                )

                if loaded:
                    report.status = "Success"
                    archived = archive_file(file_path, context, logger=logger)
                    report.archived_path = str(archived)
                    logger.info("%s processed successfully", file_path.name)
                else:
                    report.status = "Failed"
                    logger.error(
                        "%s was not archived because loading failed", file_path.name
                    )

            except Exception as exc:
                report.status = "Failed"
                report.error_message = str(exc)
                logger.exception("Failed to process file: %s", file_path.name)

            finally:
                report.duration_seconds = round(time.perf_counter() - file_start, 4)
                report.generate_report()
                reports.append(report)

        succeeded = sum(1 for r in reports if r.status == "Success")
        if succeeded == len(reports):
            overall_status = "Success"
        elif succeeded > 0:
            overall_status = "Partial Success"
        else:
            overall_status = "Failed"

        context.finalize(overall_status)
        summary_path = write_run_summary(context, reports)
        logger.info("ETL COMPLETED (%s)", overall_status)

        return {
            "run_id": context.run_id,
            "status": overall_status,
            "run_folder": str(context.run_folder),
            "summary_path": str(summary_path),
            "reports": [r.to_dict() for r in reports],
        }
    finally:
        close_logger(logger)


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run the Python ETL Pipeline.")
    parser.add_argument(
        "--input-dir",
        type=str,
        default=None,
        help="Override input directory containing CSV/XLSX files.",
    )
    parser.add_argument(
        "--etl-dir",
        type=str,
        default=None,
        help="Override ETL_Runs output directory.",
    )
    parser.add_argument(
        "--on-conflict",
        choices=("ignore", "upsert"),
        default="ignore",
        help="PostgreSQL OrderID duplicate handling (default: ignore).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint returning 0 on Success/No Files, 1 on Partial/Failed."""
    args = _build_arg_parser().parse_args(argv)
    result = run_etl(
        input_dir=args.input_dir,
        etl_dir=args.etl_dir,
        on_conflict=args.on_conflict,
    )
    return 0 if result["status"] in ("Success", "No Files") else 1


if __name__ == "__main__":
    raise SystemExit(main())
