"""Centralized configuration and schema constants for the Python ETL Pipeline."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
ENV_FILE = BASE_DIR / ".env"

SUPPORTED_TYPES: tuple[str, ...] = (".csv", ".xlsx")

REQUIRED_COLUMNS: tuple[str, ...] = (
    "OrderID",
    "Customer",
    "City",
    "Product",
    "Category",
    "Quantity",
    "Price",
    "Sales",
    "Profit",
    "OrderDate",
)

NOT_NULL_COLUMNS: tuple[str, ...] = (
    "OrderID",
    "Customer",
    "City",
    "Product",
    "Category",
    "Quantity",
    "Price",
    "Sales",
)

IMPUTABLE_TEXT_COLUMNS: dict[str, str] = {
    "Customer": "Unknown",
    "City": "Unknown",
}

STRING_MAX_LENGTHS: dict[str, int] = {
    "Customer": 70,
    "City": 50,
    "Product": 50,
    "Category": 50,
}

# Load .env early so optional path/logging overrides are available.
load_dotenv(dotenv_path=ENV_FILE)


def resolve_project_path(raw_path: str | Path, base_dir: Path = BASE_DIR) -> Path:
    """Resolve relative paths against the project root instead of current working dir."""
    path = Path(raw_path)
    return path if path.is_absolute() else (base_dir / path).resolve()


def _parse_positive_int(raw_value: str | None, default: int, name: str) -> int:
    if raw_value is None or not str(raw_value).strip():
        return default
    try:
        parsed = int(str(raw_value).strip())
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {raw_value!r}.") from exc
    if parsed <= 0:
        raise ValueError(f"{name} must be a positive integer, got {parsed}.")
    return parsed


ETL_DIR: Path = resolve_project_path(os.getenv("ETL_DIR", "ETL_Runs"))
INPUT_DIR: Path = resolve_project_path(os.getenv("INPUT_DIR", "input"))
LOG_LEVEL: str = os.getenv("LOG_LEVEL", "INFO").strip().upper() or "INFO"
DB_CONNECT_TIMEOUT: int = _parse_positive_int(
    os.getenv("DB_CONNECT_TIMEOUT"), default=10, name="DB_CONNECT_TIMEOUT"
)


@dataclass(frozen=True)
class DatabaseConfig:
    """PostgreSQL connection settings with masked secret representation."""

    host: str
    port: int
    database: str
    user: str
    password: str
    connect_timeout: int = 10

    def __repr__(self) -> str:
        return (
            "DatabaseConfig("
            f"host={self.host!r}, port={self.port!r}, "
            f"database={self.database!r}, user={self.user!r}, "
            "password='***', "
            f"connect_timeout={self.connect_timeout!r})"
        )


def get_db_config(env_path: Path | None = None) -> DatabaseConfig:
    """Load and validate PostgreSQL connection settings from environment/.env."""
    target_env = env_path if env_path is not None else ENV_FILE
    if target_env.exists():
        load_dotenv(dotenv_path=target_env)

    host = (os.getenv("DB_HOST") or "").strip()
    port_raw = (os.getenv("DB_PORT") or "").strip()
    database = (os.getenv("DB_DATABASE") or os.getenv("DB_NAME") or "").strip()
    user = (os.getenv("DB_USER") or "").strip()
    password = os.getenv("DB_PASSWORD") or ""
    timeout = _parse_positive_int(
        os.getenv("DB_CONNECT_TIMEOUT"),
        default=DB_CONNECT_TIMEOUT,
        name="DB_CONNECT_TIMEOUT",
    )

    missing = []
    if not host:
        missing.append("DB_HOST")
    if not port_raw:
        missing.append("DB_PORT")
    if not database:
        missing.append("DB_DATABASE")
    if not user:
        missing.append("DB_USER")
    if not password:
        missing.append("DB_PASSWORD")

    if missing:
        raise ValueError(
            "Missing required database environment variables: " + ", ".join(missing)
        )

    try:
        port = int(port_raw)
    except ValueError as exc:
        raise ValueError(f"DB_PORT must be an integer, got {port_raw!r}.") from exc

    if not (1 <= port <= 65535):
        raise ValueError(f"DB_PORT must be between 1 and 65535, got {port}.")

    return DatabaseConfig(
        host=host,
        port=port,
        database=database,
        user=user,
        password=password,
        connect_timeout=timeout,
    )
