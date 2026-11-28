"""SQL Server configuration and ODBC connection helpers."""

from dataclasses import dataclass
import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class SqlSettings:
    server: str
    database: str
    driver: str
    trust_certificate: bool
    use_windows_auth: bool
    username: str | None = None
    password: str | None = None


def _as_bool(value: str | None, default: bool) -> bool:
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "y", "on"}


def load_sql_settings() -> SqlSettings:
    """Load SQL config from project .env without logging credential values."""
    load_dotenv(PROJECT_ROOT / ".env")
    server = os.getenv("SQL_SERVER", "").strip()
    database = os.getenv("SQL_DATABASE", "HammanDW").strip()
    driver = os.getenv("SQL_DRIVER", "ODBC Driver 17 for SQL Server").strip()
    if not server or not database or not driver:
        raise ValueError("SQL_SERVER, SQL_DATABASE and SQL_DRIVER must be configured")

    use_windows_auth = _as_bool(os.getenv("SQL_USE_WINDOWS_AUTH"), True)
    username = os.getenv("SQL_USERNAME")
    password = os.getenv("SQL_PASSWORD")
    if not use_windows_auth and (not username or password is None):
        raise ValueError("SQL_USERNAME and SQL_PASSWORD are required for SQL authentication")

    return SqlSettings(
        server=server,
        database=database,
        driver=driver,
        trust_certificate=_as_bool(os.getenv("SQL_TRUST_CERT"), True),
        use_windows_auth=use_windows_auth,
        username=username,
        password=password,
    )


def _odbc_value(value: str) -> str:
    """Brace-quote an ODBC value, escaping any closing brace."""
    return "{" + value.replace("}", "}}") + "}"


def build_connection_string(settings: SqlSettings, database: str | None = None) -> str:
    parts = [
        f"DRIVER={_odbc_value(settings.driver)}",
        f"SERVER={_odbc_value(settings.server)}",
        f"DATABASE={_odbc_value(database or settings.database)}",
        f"TrustServerCertificate={'yes' if settings.trust_certificate else 'no'}",
    ]
    if settings.use_windows_auth:
        parts.append("Trusted_Connection=yes")
    else:
        parts.extend(
            [
                f"UID={_odbc_value(settings.username or '')}",
                f"PWD={_odbc_value(settings.password or '')}",
            ]
        )
    return ";".join(parts)
