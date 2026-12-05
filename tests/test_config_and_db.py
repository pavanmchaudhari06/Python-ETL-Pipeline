"""Tests for configuration loading, path resolution, and DB health checks."""

from __future__ import annotations

from pathlib import Path

import psycopg
import pytest

from src import db
from src.config import BASE_DIR, DatabaseConfig, get_db_config, resolve_project_path


def test_resolve_project_path_relative_and_absolute(tmp_path: Path) -> None:
    rel = resolve_project_path("input", base_dir=tmp_path)
    assert rel == (tmp_path / "input").resolve()

    abs_target = tmp_path / "custom"
    assert resolve_project_path(abs_target, base_dir=BASE_DIR) == abs_target


def test_database_config_repr_masks_password() -> None:
    cfg = DatabaseConfig(
        host="localhost",
        port=5432,
        database="sales_db",
        user="postgres",
        password="super-secret-value",
    )
    rendered = repr(cfg)
    assert "super-secret-value" not in rendered
    assert "password='***'" in rendered


def test_get_db_config_valid_and_db_name_fallback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("DB_HOST", "DB_PORT", "DB_DATABASE", "DB_NAME", "DB_USER", "DB_PASSWORD"):
        monkeypatch.delenv(key, raising=False)

    env_file = tmp_path / ".env.test"
    env_file.write_text(
        "DB_HOST=127.0.0.1\nDB_PORT=5433\nDB_NAME=fallback_db\nDB_USER=etl\nDB_PASSWORD=pw\n",
        encoding="utf-8",
    )
    cfg = get_db_config(env_path=env_file)
    assert cfg.host == "127.0.0.1"
    assert cfg.port == 5433
    assert cfg.database == "fallback_db"
    assert cfg.user == "etl"


def test_get_db_config_missing_and_invalid_port(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("DB_HOST", "DB_PORT", "DB_DATABASE", "DB_NAME", "DB_USER", "DB_PASSWORD"):
        monkeypatch.delenv(key, raising=False)

    empty_env = tmp_path / ".env.empty"
    empty_env.write_text("", encoding="utf-8")

    with pytest.raises(ValueError, match="DB_HOST"):
        get_db_config(env_path=empty_env)

    monkeypatch.setenv("DB_HOST", "localhost")
    monkeypatch.setenv("DB_PORT", "not_a_port")
    monkeypatch.setenv("DB_DATABASE", "sales")
    monkeypatch.setenv("DB_USER", "postgres")
    monkeypatch.setenv("DB_PASSWORD", "secret")

    with pytest.raises(ValueError, match="DB_PORT must be an integer"):
        get_db_config(env_path=empty_env)


def test_test_connection_success_and_error(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = DatabaseConfig("localhost", 5432, "sales", "postgres", "secret")

    class DummyConn:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def cursor(self):
            class DummyCur:
                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    return None

                def execute(self, _sql):
                    return None

                def fetchone(self):
                    return (1,)

            return DummyCur()

    monkeypatch.setattr(db, "get_connection", lambda config=None: DummyConn())
    ok, msg = db.test_connection(cfg)
    assert ok is True
    assert "sales" in msg

    def _raise_op_err(config=None):
        raise psycopg.OperationalError("connection refused")

    monkeypatch.setattr(db, "get_connection", _raise_op_err)
    ok, msg = db.test_connection(cfg)
    assert ok is False
    assert "secret" not in msg

