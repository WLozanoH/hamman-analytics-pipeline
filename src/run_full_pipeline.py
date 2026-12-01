
"""Ejecuta el ETL de Python y posteriormente carga los datos en SQL Server."""

import argparse

from etl import run_etl
from run_sql_pipeline import main as run_sql_main


def main(argv: list[str] | None = None) -> int:
    """Coordina la ejecución del ETL de Python y del pipeline SQL."""

    # Configurar los argumentos de línea de comandos.
    parser = argparse.ArgumentParser(
        description="Ejecuta el ETL de Python y la carga en SQL Server."
    )

    parser.add_argument(
        "--force",
        action="store_true",
        help="Fuerza la actualización en SQL aunque el CSV no haya cambiado.",
    )

    args = parser.parse_args(argv)

    # Primera etapa: ejecutar el ETL de Python (Excel → CSV).
    print("Iniciando el ETL de Python (Excel → CSV)...")
    run_etl()

    # Segunda etapa: ejecutar la carga del CSV en SQL Server.
    # Se transmite --force únicamente si fue solicitado.
    sql_args = ["--force"] if args.force else []

    return run_sql_main(sql_args)


if __name__ == "__main__":
    # Ejecutar el proceso y propagar su código de salida al sistema operativo.
    raise SystemExit(main())
