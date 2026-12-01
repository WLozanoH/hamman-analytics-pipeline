
"""Configuración de SQL Server y utilidades para conexiones ODBC."""

from dataclasses import dataclass
import os
from pathlib import Path

from dotenv import load_dotenv


# ============================================================
# CONFIGURACIÓN GENERAL
# ============================================================

# Obtener la raíz del proyecto a partir de la ubicación de este módulo.
PROJECT_ROOT = Path(__file__).resolve().parents[2]


# ============================================================
# ESTRUCTURA DE CONFIGURACIÓN
# ============================================================

@dataclass(frozen=True)
class SqlSettings:
    """
    Almacenar la configuración necesaria para conectarse a SQL Server.

    frozen=True impide modificar los atributos después de crear
    una instancia de esta clase.
    """

    server: str
    database: str
    driver: str
    trust_certificate: bool
    use_windows_auth: bool
    username: str | None = None
    password: str | None = None


# ============================================================
# CONVERSIÓN DE VARIABLES DE ENTORNO
# ============================================================

def _as_bool(value: str | None, default: bool) -> bool:
    """
    Convertir una variable de entorno en un valor booleano.

    Reconoce como True los valores:
    1, true, yes, y y on.

    Si la variable no está definida, devuelve el valor
    predeterminado recibido como argumento.
    """

    if value is None:
        return default

    return value.strip().lower() in {"1", "true", "yes", "y", "on"}


# ============================================================
# CARGA Y VALIDACIÓN DE CONFIGURACIÓN
# ============================================================

def load_sql_settings() -> SqlSettings:
    """
    Cargar y validar la configuración de SQL Server desde .env.

    No registra ni expone los valores de las credenciales.
    """

    # Cargar las variables de entorno del archivo .env del proyecto.
    load_dotenv(PROJECT_ROOT / ".env")

    # Obtener los parámetros principales de conexión.
    server = os.getenv("SQL_SERVER", "").strip()
    database = os.getenv("SQL_DATABASE", "HammanDW").strip()
    driver = os.getenv(
        "SQL_DRIVER",
        "ODBC Driver 17 for SQL Server",
    ).strip()

    # Comprobar que los parámetros principales estén configurados.
    if not server or not database or not driver:
        raise ValueError(
            "SQL_SERVER, SQL_DATABASE and SQL_DRIVER must be configured"
        )

    # Determinar si se utilizará autenticación de Windows.
    use_windows_auth = _as_bool(
        os.getenv("SQL_USE_WINDOWS_AUTH"),
        True,
    )

    # Obtener las credenciales para autenticación SQL, si corresponde.
    username = os.getenv("SQL_USERNAME")
    password = os.getenv("SQL_PASSWORD")

    # Validar las credenciales cuando no se utiliza autenticación Windows.
    if not use_windows_auth and (not username or password is None):
        raise ValueError(
            "SQL_USERNAME and SQL_PASSWORD are required for SQL authentication"
        )

    # Construir y devolver el objeto con la configuración validada.
    return SqlSettings(
        server=server,
        database=database,
        driver=driver,
        trust_certificate=_as_bool(
            os.getenv("SQL_TRUST_CERT"),
            True,
        ),
        use_windows_auth=use_windows_auth,
        username=username,
        password=password,
    )


# ============================================================
# CONSTRUCCIÓN DE VALORES ODBC
# ============================================================

def _odbc_value(value: str) -> str:
    """
    Encerrar un valor ODBC entre llaves.

    Duplica las llaves de cierre existentes para evitar que
    interfieran con el formato de la cadena de conexión.
    """

    return "{" + value.replace("}", "}}") + "}"


# ============================================================
# CONSTRUCCIÓN DE LA CADENA DE CONEXIÓN
# ============================================================

def build_connection_string(
    settings: SqlSettings,
    database: str | None = None,
) -> str:
    """
    Construir la cadena de conexión para SQL Server mediante ODBC.

    Permite utilizar una base de datos alternativa a la configurada
    y admite autenticación de Windows o autenticación SQL.
    """

    # Definir los parámetros comunes de conexión.
    parts = [
        f"DRIVER={_odbc_value(settings.driver)}",
        f"SERVER={_odbc_value(settings.server)}",
        f"DATABASE={_odbc_value(database or settings.database)}",
        (
            "TrustServerCertificate="
            f"{'yes' if settings.trust_certificate else 'no'}"
        ),
    ]

    # Agregar el método de autenticación correspondiente.
    if settings.use_windows_auth:

        # Utilizar las credenciales de la sesión de Windows.
        parts.append("Trusted_Connection=yes")

    else:

        # Utilizar usuario y contraseña de SQL Server.
        parts.extend(
            [
                f"UID={_odbc_value(settings.username or '')}",
                f"PWD={_odbc_value(settings.password or '')}",
            ]
        )

    # Unir los parámetros utilizando punto y coma.
    return ";".join(parts)
