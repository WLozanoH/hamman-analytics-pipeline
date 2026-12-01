
"""Carga transaccional de las ventas limpias desde CSV hacia SQL Server."""

import hashlib
import os
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from .connection import (
    PROJECT_ROOT,
    SqlSettings,
    build_connection_string,
    load_sql_settings,
)
from .csv_source import read_sales_csv
from .sql_files import split_batches


# ============================================================
# CONFIGURACIÓN DEL PIPELINE
# ============================================================

# Versión del proceso ETL, utilizada para controlar la idempotencia.
PIPELINE_VERSION = "1.0.0"

# Cantidad máxima de registros enviados en cada lote a SQL Server.
BATCH_SIZE = 500

# Scripts SQL que deben ejecutarse y en el orden correspondiente.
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

# Esquemas que deben existir en la base de datos.
SCHEMAS = ("raw", "staging", "dw", "bi")

# Sentencia SQL para insertar los registros del CSV en la tabla RAW.
INSERT_RAW_SQL = """
    INSERT INTO raw.sales_csv
    (
        fecha,
        nombre,
        dni,
        genero,
        servicios,
        descripcion,
        metodo_de_pago,
        total
    )
    VALUES (?, ?, ?, ?, ?, ?, ?, ?);
"""


# ============================================================
# GESTIÓN DE ARCHIVOS
# ============================================================

def sha256_file(path: str | Path) -> str:
    """
    Calcular el hash SHA-256 de un archivo.

    Lee el archivo por bloques para evitar cargarlo completamente
    en memoria.
    """

    digest = hashlib.sha256()

    with Path(path).open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def _resolve_project_path(path: str | Path) -> Path:
    """
    Resolver una ruta considerando la raíz del proyecto.

    Si la ruta es absoluta, se utiliza directamente.
    Si es relativa, se interpreta desde PROJECT_ROOT.
    """

    candidate = Path(path).expanduser()

    if candidate.is_absolute():
        return candidate.resolve()

    return (PROJECT_ROOT / candidate).resolve()


def resolve_csv_path(path: str | Path | None = None) -> Path:
    """
    Resolver la ubicación del CSV de entrada.

    Prioriza la ruta proporcionada como argumento.
    Si no se proporciona, utiliza OUTPUT_PATH del archivo .env.
    """

    if path is not None:
        return _resolve_project_path(path)

    # Cargar las variables de entorno del proyecto.
    load_dotenv(PROJECT_ROOT / ".env")

    # Utilizar la ruta predeterminada si OUTPUT_PATH no está definida.
    configured_path = os.getenv(
        "OUTPUT_PATH",
        "data/processed/sauna_clean.csv",
    )

    return _resolve_project_path(configured_path)


def _validate_sql_assets() -> list[Path]:
    """
    Validar la existencia de todos los scripts SQL requeridos.

    Devuelve las rutas de los archivos si todos existen.
    Si falta alguno, genera un error indicando cuáles son.
    """

    sql_directory = PROJECT_ROOT / "sql"

    # Construir las rutas de los scripts SQL.
    asset_paths = [
        sql_directory / asset
        for asset in SQL_ASSETS
    ]

    # Identificar los archivos que no existen.
    missing_assets = [
        path.name
        for path in asset_paths
        if not path.is_file()
    ]

    # Impedir la instalación si falta algún script requerido.
    if missing_assets:
        missing = ", ".join(missing_assets)

        raise FileNotFoundError(
            f"Required SQL assets are missing: {missing}"
        )

    return asset_paths


# ============================================================
# CONEXIÓN A SQL SERVER
# ============================================================

def _connect(
    pyodbc: Any,
    settings: SqlSettings,
    database: str | None = None,
    *,
    autocommit: bool,
) -> Any:
    """
    Crear una conexión a SQL Server.

    Permite especificar una base de datos y controlar
    si las operaciones se confirman automáticamente.
    """

    return pyodbc.connect(
        build_connection_string(settings, database),
        timeout=15,
        autocommit=autocommit,
    )


# ============================================================
# INICIALIZACIÓN DE LA BASE DE DATOS
# ============================================================

def _ensure_database(
    pyodbc: Any,
    settings: SqlSettings,
) -> None:
    """
    Crear la base de datos configurada si todavía no existe.

    No elimina ni reemplaza una base de datos existente.
    La creación se realiza conectándose inicialmente a master.
    """

    create_database_sql = """
        DECLARE @DatabaseName SYSNAME = ?;

        IF DB_ID(@DatabaseName) IS NULL
        BEGIN
            DECLARE @CreateSql NVARCHAR(400) =
                N'CREATE DATABASE ' + QUOTENAME(@DatabaseName);

            EXEC (@CreateSql);
        END;
    """

    # Conectarse a master para comprobar y crear la base de datos.
    with _connect(
        pyodbc,
        settings,
        "master",
        autocommit=True,
    ) as connection:

        connection.cursor().execute(
            create_database_sql,
            settings.database,
        )


def _ensure_schemas(
    pyodbc: Any,
    settings: SqlSettings,
) -> None:
    """
    Comprobar y crear los esquemas necesarios en SQL Server.

    Los esquemas contemplados son raw, staging, dw y bi.
    """

    with _connect(
        pyodbc,
        settings,
        autocommit=True,
    ) as connection:

        cursor = connection.cursor()

        # Comprobar individualmente la existencia de cada esquema.
        for schema in SCHEMAS:
            cursor.execute(
                "SELECT SCHEMA_ID(?)",
                schema,
            )

            # Crear el esquema únicamente cuando no existe.
            if cursor.fetchone()[0] is None:
                cursor.execute(
                    f"CREATE SCHEMA [{schema}]"
                )


def _install_sql_assets(
    pyodbc: Any,
    settings: SqlSettings,
) -> None:
    """
    Ejecutar los scripts SQL necesarios para desplegar el proyecto.

    Respeta el orden definido en SQL_ASSETS y separa los lotes
    mediante split_batches antes de ejecutarlos.
    """

    # Validar previamente que todos los scripts estén disponibles.
    asset_paths = _validate_sql_assets()

    with _connect(
        pyodbc,
        settings,
        autocommit=True,
    ) as connection:

        cursor = connection.cursor()

        # Ejecutar cada archivo SQL en el orden establecido.
        for path in asset_paths:
            sql_content = path.read_text(
                encoding="utf-8-sig"
            )

            # Ejecutar individualmente cada lote del archivo.
            for batch in split_batches(sql_content):
                cursor.execute(batch)


# ============================================================
# CARGA DE DATOS
# ============================================================

def _insert_raw_rows(
    cursor: Any,
    rows: list[tuple[str, ...]],
) -> None:
    """
    Insertar los registros del CSV en la tabla RAW.

    Utiliza fast_executemany para optimizar la inserción
    y divide los registros en lotes de BATCH_SIZE.
    """

    # Habilitar la inserción optimizada de múltiples registros.
    cursor.fast_executemany = True

    # Recorrer los registros por lotes.
    for start in range(0, len(rows), BATCH_SIZE):
        batch = rows[start:start + BATCH_SIZE]

        cursor.executemany(
            INSERT_RAW_SQL,
            batch,
        )


def _fetch_counts(cursor: Any) -> dict[str, int]:
    """
    Obtener los conteos de registros de las distintas capas.

    Consulta RAW, STAGING y el Data Warehouse para devolver
    las métricas de ejecución del pipeline.
    """

    count_query = """
        SELECT
            (SELECT COUNT_BIG(*) FROM raw.sales_csv),
            (SELECT COUNT_BIG(*) FROM staging.sales_clean),
            (SELECT COUNT_BIG(*) FROM staging.sales_reject),
            (SELECT COUNT_BIG(*) FROM dw.Dim_Client),
            (SELECT COUNT_BIG(*) FROM dw.Dim_Service),
            (SELECT COUNT_BIG(*) FROM dw.Dim_Payment),
            (SELECT COUNT_BIG(*) FROM dw.Dim_Date),
            (SELECT COUNT_BIG(*) FROM dw.Fact_Sales);
    """

    # Nombres asociados a cada conteo obtenido de SQL Server.
    count_keys = (
        "raw_rows",
        "valid_rows",
        "rejected_rows",
        "clients",
        "services",
        "payment_methods",
        "dates",
        "fact_rows",
    )

    cursor.execute(count_query)

    row = cursor.fetchone()

    # Comprobar que la consulta haya devuelto resultados.
    if row is None:
        raise RuntimeError(
            "Unable to retrieve SQL pipeline record counts."
        )

    # Asociar cada conteo con su nombre y convertirlo a entero.
    return {
        key: int(value)
        for key, value in zip(count_keys, row)
    }


# ============================================================
# ORQUESTACIÓN DEL PIPELINE
# ============================================================

def run_sql_pipeline(
    csv_path: str | Path | None = None,
    *,
    force: bool = False,
) -> dict[str, int | str]:
    """
    Ejecutar el despliegue SQL y la carga de datos del proyecto.

    Comprueba si el CSV ya fue procesado mediante su hash,
    cantidad de registros y versión del pipeline.

    Si el contenido ya fue procesado, omite la carga,
    salvo que se indique force=True.

    Cada nueva carga se ejecuta dentro de una transacción SQL.
    """

    # --------------------------------------------------------
    # 1. VALIDACIÓN DEL ARCHIVO DE ORIGEN
    # --------------------------------------------------------

    # Resolver la ubicación del CSV.
    source_path = resolve_csv_path(csv_path)

    # Comprobar que el archivo exista.
    if not source_path.is_file():
        raise FileNotFoundError(
            f"Clean sales CSV not found: {source_path.name}"
        )

    # Registrar el estado inicial del archivo.
    before = source_path.stat()

    # Leer los registros respetando el contrato del CSV.
    rows = list(read_sales_csv(source_path))

    # Evitar una carga vacía que pueda afectar al Data Warehouse.
    if not rows:
        raise ValueError(
            "Clean sales CSV contains no data rows; "
            "refusing to clear the warehouse."
        )

    # Calcular la huella digital del archivo.
    source_hash = sha256_file(source_path)

    # Obtener nuevamente los metadatos del archivo.
    after = source_path.stat()

    # Comprobar que el archivo no haya cambiado durante su lectura.
    if (
        before.st_size,
        before.st_mtime_ns,
    ) != (
        after.st_size,
        after.st_mtime_ns,
    ):
        raise RuntimeError(
            "Clean sales CSV changed while it was being prepared; "
            "retry the load."
        )

    # --------------------------------------------------------
    # 2. INICIALIZACIÓN DE SQL SERVER
    # --------------------------------------------------------

    # Importación diferida para permitir utilizar las funciones
    # de lectura del CSV sin necesitar pyodbc.
    import pyodbc

    # Cargar la configuración de conexión a SQL Server.
    settings = load_sql_settings()

    # Garantizar que la base de datos y sus esquemas existan.
    _ensure_database(pyodbc, settings)
    _ensure_schemas(pyodbc, settings)

    # Desplegar los objetos SQL necesarios para el pipeline.
    _install_sql_assets(pyodbc, settings)

    # --------------------------------------------------------
    # 3. EJECUCIÓN DE LA CARGA TRANSACCIONAL
    # --------------------------------------------------------

    # Crear una conexión con confirmación manual de transacciones.
    connection = _connect(
        pyodbc,
        settings,
        autocommit=False,
    )

    try:
        cursor = connection.cursor()

        # Consultar el procedimiento de idempotencia para determinar
        # si el contenido del CSV necesita procesarse nuevamente.
        cursor.execute(
            "EXEC raw.usp_begin_sales_load ?, ?, ?, ?",
            source_hash,
            PIPELINE_VERSION,
            len(rows),
            int(force),
        )

        decision = cursor.fetchone()

        # Comprobar que el procedimiento haya devuelto una decisión.
        if decision is None:
            raise RuntimeError(
                "SQL idempotency procedure returned no load decision."
            )

        # Determinar si corresponde ejecutar una nueva carga.
        should_load = bool(decision[0])

        # ----------------------------------------------------
        # 4. PROCESAMIENTO Y CARGA DE LOS DATOS
        # ----------------------------------------------------

        if should_load:

            # Insertar los registros originales en RAW.
            _insert_raw_rows(cursor, rows)

            # Procesar los datos y distribuirlos en STAGING.
            cursor.execute(
                "EXEC staging.usp_load_sales_clean"
            )

            # Cargar las dimensiones del Data Warehouse.
            cursor.execute(
                "EXEC dw.usp_load_dimensions"
            )

            # Cargar la tabla de hechos de ventas.
            cursor.execute(
                "EXEC dw.usp_load_fact_sales"
            )

            # Registrar la finalización exitosa de la carga.
            cursor.execute(
                "EXEC raw.usp_complete_sales_load ?, ?, ?",
                source_hash,
                PIPELINE_VERSION,
                source_path.name,
            )

        # ----------------------------------------------------
        # 5. OBTENCIÓN DE MÉTRICAS Y CONFIRMACIÓN
        # ----------------------------------------------------

        # Recuperar los conteos finales de las distintas capas.
        counts = _fetch_counts(cursor)

        # Confirmar todas las operaciones de la transacción.
        connection.commit()

        # Devolver el estado de ejecución y las métricas obtenidas.
        return {
            "status": "loaded" if should_load else "skipped",
            "source_rows": len(rows),
            **counts,
        }

    except Exception:
        # Revertir las operaciones si ocurre algún error.
        connection.rollback()

        # Propagar la excepción original para que pueda gestionarse
        # desde el nivel superior del pipeline.
        raise

    finally:
        # Cerrar siempre la conexión, independientemente del resultado.
        connection.close()
