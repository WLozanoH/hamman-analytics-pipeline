"""Transactional SQL Server ingestion for the cleaned Hamman sales CSV."""

import hashlib
import os
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from .connection import PROJECT_ROOT, SqlSettings, build_connection_string, load_sql_settings
from .csv_source import read_sales_csv
from .sql_files import split_batches

PIPELINE_VERSION = "1.0.0"
BATCH_SIZE = 500
SQL_ASSETS = (
    "03_create_raw_tables.sql",
    "04_create_staging_tables.sql",
    "05_create_dw_tables.sql",
    "06_create_bi_views.sql",
    "07_load_raw.sql",
    "08_load_staging.sql",
    "09_load_dimensions.sql",
    "10_load_fact_sales.sql",
)
INSERT_RAW_SQL = """
INSERT INTO raw.sales_csv
    (fecha, nombre, dni, genero, servicios, descripcion, metodo_de_pago, total)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)
"""


def sha256_file(path: str | Path) -> str:
    """Return the SHA-256 digest of a file, reading it in bounded chunks."""
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def resolve_csv_path(path: str | Path | None = None) -> Path:
    """Resolve an explicit CSV path or the configured OUTPUT_PATH."""
    if path is not None:
        candidate = Path(path).expanduser()
        return candidate.resolve() if candidate.is_absolute() else (PROJECT_ROOT / candidate).resolve()

    load_dotenv(PROJECT_ROOT / ".env")
    configured = os.getenv("OUTPUT_PATH", "data/processed/sauna_clean.csv")
    candidate = Path(configured).expanduser()
    return candidate.resolve() if candidate.is_absolute() else (PROJECT_ROOT / candidate).resolve()


def _connect(pyodbc: Any, settings: SqlSettings, database: str | None = None, *, autocommit: bool):
    return pyodbc.connect(
        build_connection_string(settings, database),
        timeout=15,
        autocommit=autocommit,
    )


def _ensure_database(pyodbc: Any, settings: SqlSettings) -> None:
    """Create the configured database only when it is absent; never drop it."""
    with _connect(pyodbc, settings, "master", autocommit=True) as connection:
        connection.cursor().execute(
            """
            DECLARE @DatabaseName SYSNAME = ?;
            IF DB_ID(@DatabaseName) IS NULL
            BEGIN
                DECLARE @CreateSql NVARCHAR(400) =
                    N'CREATE DATABASE ' + QUOTENAME(@DatabaseName);
                EXEC (@CreateSql);
            END;
            """,
            settings.database,
        )


def _ensure_schemas(pyodbc: Any, settings: SqlSettings) -> None:
    with _connect(pyodbc, settings, autocommit=True) as connection:
        cursor = connection.cursor()
        for schema in ("raw", "staging", "dw", "bi"):
            cursor.execute("SELECT SCHEMA_ID(?)", schema)
            if cursor.fetchone()[0] is None:
                cursor.execute(f"CREATE SCHEMA [{schema}]")


def _install_sql_assets(pyodbc: Any, settings: SqlSettings) -> None:
    sql_dir = PROJECT_ROOT / "sql"
    with _connect(pyodbc, settings, autocommit=True) as connection:
        cursor = connection.cursor()
        for asset in SQL_ASSETS:
            path = sql_dir / asset
            if not path.is_file():
                raise FileNotFoundError(f"Required SQL asset is missing: {asset}")
            for batch in split_batches(path.read_text(encoding="utf-8-sig")):
                cursor.execute(batch)


def _fetch_counts(cursor: Any) -> dict[str, int]:
    cursor.execute(
        """
        SELECT
            (SELECT COUNT_BIG(*) FROM raw.sales_csv),
            (SELECT COUNT_BIG(*) FROM staging.sales_clean),
            (SELECT COUNT_BIG(*) FROM staging.sales_reject),
            (SELECT COUNT_BIG(*) FROM dw.Dim_Client),
            (SELECT COUNT_BIG(*) FROM dw.Dim_Service),
            (SELECT COUNT_BIG(*) FROM dw.Dim_Payment),
            (SELECT COUNT_BIG(*) FROM dw.Dim_Date),
            (SELECT COUNT_BIG(*) FROM dw.Fact_Sales)
        """
    )
    row = cursor.fetchone()
    keys = (
        "raw_rows",
        "valid_rows",
        "rejected_rows",
        "clients",
        "services",
        "payment_methods",
        "dates",
        "fact_rows",
    )
    return {key: int(value) for key, value in zip(keys, row)}


def _insert_raw_rows(cursor: Any, rows: list[tuple[str, ...]]) -> None:
    cursor.fast_executemany = True
    for start in range(0, len(rows), BATCH_SIZE):
        cursor.executemany(INSERT_RAW_SQL, rows[start : start + BATCH_SIZE])


def run_sql_pipeline(
    csv_path: str | Path | None = None,
    *,
    force: bool = False,
) -> dict[str, int | str]:
    """Deploy idempotent SQL objects and refresh only when the source changed.

    Each changed snapshot is loaded in one database transaction. A retry with the
    same content, row count and model version is skipped by raw.usp_begin_sales_load.
    """
    source_path = resolve_csv_path(csv_path)
    if not source_path.is_file():
        raise FileNotFoundError(f"Clean sales CSV not found: {source_path.name}")

    before = source_path.stat()
    rows = list(read_sales_csv(source_path))
    if not rows:
        raise ValueError("Clean sales CSV contains no data rows; refusing to clear the warehouse.")
    source_hash = sha256_file(source_path)
    after = source_path.stat()
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        raise RuntimeError("Clean sales CSV changed while it was being prepared; retry the load.")

    # pyodbc is a declared project dependency; import lazily so CSV utilities stay testable offline.
    import pyodbc

    settings = load_sql_settings()
    _ensure_database(pyodbc, settings)
    _ensure_schemas(pyodbc, settings)
    _install_sql_assets(pyodbc, settings)

    connection = _connect(pyodbc, settings, autocommit=False)
    try:
        cursor = connection.cursor()
        cursor.execute(
            "EXEC raw.usp_begin_sales_load ?, ?, ?, ?",
            source_hash,
            PIPELINE_VERSION,
            len(rows),
            int(force),
        )
        decision = cursor.fetchone()
        if decision is None:
            raise RuntimeError("SQL idempotency procedure returned no load decision.")

        should_load = bool(decision[0])
        if should_load:
            _insert_raw_rows(cursor, rows)
            cursor.execute("EXEC staging.usp_load_sales_clean")
            cursor.execute("EXEC dw.usp_load_dimensions")
            cursor.execute("EXEC dw.usp_load_fact_sales")
            cursor.execute(
                "EXEC raw.usp_complete_sales_load ?, ?, ?",
                source_hash,
                PIPELINE_VERSION,
                source_path.name,
            )

        counts = _fetch_counts(cursor)
        connection.commit()
        return {
            "status": "loaded" if should_load else "skipped",
            "source_rows": len(rows),
            **counts,
        }
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()
