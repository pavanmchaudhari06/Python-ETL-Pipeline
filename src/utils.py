"""Filesystem discovery utilities for supported input files."""

from __future__ import annotations

import logging
from pathlib import Path

from .config import SUPPORTED_TYPES


def get_supported_files(
    input_folder: str | Path,
    logger: logging.Logger | None = None,
) -> list[Path]:
    """Return sorted supported files in ``input_folder``, ignoring temp/hidden files."""
    folder = Path(input_folder)
    if not folder.exists():
        raise FileNotFoundError(f"Input directory does not exist: {folder}")
    if not folder.is_dir():
        raise NotADirectoryError(f"Input path is not a directory: {folder}")

    supported_extensions = {ext.lower() for ext in SUPPORTED_TYPES}
    supported_files: list[Path] = []

    for entry in sorted(folder.iterdir(), key=lambda p: p.name.lower()):
        if not entry.is_file():
            continue
        # Ignore Excel temporary lock files and hidden dotfiles.
        if entry.name.startswith("~$") or entry.name.startswith("."):
            continue
        if entry.suffix.lower() in supported_extensions:
            supported_files.append(entry)
        elif logger is not None:
            logger.warning("File not supported: %s", entry.name)

    return supported_files
