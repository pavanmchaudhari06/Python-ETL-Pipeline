"""Run-scoped logging setup and cleanup helpers."""

from __future__ import annotations

import logging

from .config import LOG_LEVEL
from .run_context import RunContext


def close_logger(logger: logging.Logger | None) -> None:
    """Flush and close all handlers attached to ``logger``."""
    if logger is None:
        return
    for handler in list(logger.handlers):
        try:
            handler.flush()
            handler.close()
        finally:
            logger.removeHandler(handler)


def setup_logger(context: RunContext, level: str | None = None) -> logging.Logger:
    """Configure a UTF-8 file and console logger bound to ``context.logs_folder``."""
    logger = logging.getLogger(f"ETL.{context.run_id}")
    close_logger(logger)

    resolved_level = (level or LOG_LEVEL).upper()
    numeric_level = getattr(logging, resolved_level, logging.INFO)
    logger.setLevel(numeric_level)
    logger.propagate = False

    log_file = context.logs_folder / "etl.log"
    formatter = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")

    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    stream_handler = logging.StreamHandler()

    file_handler.setFormatter(formatter)
    stream_handler.setFormatter(formatter)

    logger.addHandler(file_handler)
    logger.addHandler(stream_handler)

    return logger
