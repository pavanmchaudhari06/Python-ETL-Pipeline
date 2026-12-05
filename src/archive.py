"""Archiving helpers for successfully processed input files."""

from __future__ import annotations

import logging
import shutil
from pathlib import Path

from .run_context import RunContext


def _resolve_unique_destination(archive_folder: Path, file_name: str) -> Path:
    candidate = archive_folder / file_name
    if not candidate.exists():
        return candidate

    source_path = Path(file_name)
    stem = source_path.stem
    suffix = source_path.suffix
    counter = 1
    while candidate.exists():
        candidate = archive_folder / f"{stem}_{counter}{suffix}"
        counter += 1
    return candidate


def archive_file(
    file_path: str | Path,
    context: RunContext,
    logger: logging.Logger | None = None,
) -> Path:
    """Move a successfully processed file into ``context.archive_folder``."""
    src = Path(file_path)
    if not src.exists():
        raise FileNotFoundError(f"Cannot archive missing file: {src}")
    if not src.is_file():
        raise ValueError(f"Cannot archive non-file path: {src}")

    context.archive_folder.mkdir(parents=True, exist_ok=True)
    destination = _resolve_unique_destination(context.archive_folder, src.name)
    shutil.move(str(src), str(destination))

    if logger is not None:
        logger.info("Archived %s -> %s", src.name, destination)
    return destination
