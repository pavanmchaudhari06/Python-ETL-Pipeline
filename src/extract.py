"""Data extraction for CSV and Excel sales files."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from .config import SUPPORTED_TYPES

CSV_ENCODINGS: tuple[str, ...] = ("utf-8-sig", "utf-8", "cp1252", "latin-1")


def _read_csv_with_fallback(file_path: Path) -> pd.DataFrame:
    last_unicode_error: UnicodeDecodeError | None = None
    for encoding in CSV_ENCODINGS:
        try:
            return pd.read_csv(file_path, encoding=encoding)
        except UnicodeDecodeError as exc:
            last_unicode_error = exc
        except pd.errors.EmptyDataError as exc:
            raise ValueError(f"CSV file is empty: {file_path.name}") from exc
        except pd.errors.ParserError as exc:
            raise ValueError(
                f"Failed to parse CSV file {file_path.name}: {exc}"
            ) from exc

    raise ValueError(
        f"Unable to decode CSV file {file_path.name} with supported encodings"
    ) from last_unicode_error


def _read_excel_file(file_path: Path, sheet_name: str | int = 0) -> pd.DataFrame:
    try:
        return pd.read_excel(file_path, engine="openpyxl", sheet_name=sheet_name)
    except ValueError as exc:
        raise ValueError(
            f"Failed to read Excel file {file_path.name}: {exc}"
        ) from exc
    except Exception as exc:
        raise ValueError(
            f"Unable to parse Excel file {file_path.name}: {exc}"
        ) from exc


def extract_data(file: str | Path, sheet_name: str | int = 0) -> pd.DataFrame:
    """Extract tabular sales records from a CSV or Excel (.xlsx) file."""
    file_path = Path(file)
    if not file_path.exists():
        raise FileNotFoundError(f"Input file does not exist: {file_path}")
    if not file_path.is_file():
        raise ValueError(f"Input path is not a file: {file_path}")
    if file_path.stat().st_size == 0:
        raise ValueError(f"Input file is empty: {file_path.name}")

    suffix = file_path.suffix.lower()
    if suffix not in {ext.lower() for ext in SUPPORTED_TYPES}:
        raise ValueError(f"Unsupported file type: {suffix}")

    if suffix == ".csv":
        df = _read_csv_with_fallback(file_path)
    else:
        df = _read_excel_file(file_path, sheet_name=sheet_name)

    # Normalize column headers and remove completely blank rows.
    df.columns = [str(col).strip() for col in df.columns]
    df = df.dropna(how="all").reset_index(drop=True)
    return df
