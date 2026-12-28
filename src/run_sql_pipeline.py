
"""Punto de entrada para cargar el CSV limpio en SQL Server."""

import argparse
import sys

from sql_pipeline.orchestrator import run_sql_pipeline


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    """Define y procesa los argumentos recibidos desde la terminal."""

    parser = argparse.ArgumentParser(
        description="Carga el CSV limpio de Hamman en SQL Server."
    )

    parser.add_argument(
        "--csv",
        help="Permite especificar una ruta CSV diferente a OUTPUT_PATH.",
    )

    parser.add_argument(
        "--force",
        action="store_true",
        help="Reconstruye la instantánea SQL aunque el hash del archivo no haya cambiado.",
    )

    return parser.parse_args(argv)


def display_results(result: dict) -> None:
    """Muestra el resumen de registros y dimensiones procesados."""

    # Informar si la carga se omitió o se completó correctamente.
    if result["status"] == "skipped":
        print(
            "El archivo de origen no ha cambiado. "
            "Se omitió la carga SQL para evitar insertar filas duplicadas."
        )
    else:
        print("La instantánea de SQL Server se cargó correctamente.")

    # Mostrar el resumen de registros por capa del Data Warehouse.
    print(
        "Registros procesados: "
        f"Bronze={result['raw_rows']}, "
        f"Silver={result['valid_rows']}, "
        f"rechazados={result['rejected_rows']}, "
        f"Gold fact={result['fact_rows']}"
    )

    # Mostrar la cantidad de registros de las dimensiones.
    print(
        "Dimensiones: "
        f"clientes={result['clients']}, "
        f"servicios={result['services']}, "
        f"métodos de pago={result['payment_methods']}, "
        f"fechas={result['dates']}"
    )


def main(argv: list[str] | None = None) -> int:
    """Coordina la ejecución del pipeline SQL Server."""

    # Obtener los argumentos de ejecución.
    args = parse_arguments(argv)

    try:
        # Ejecutar la carga del CSV y obtener los resultados.
        result = run_sql_pipeline(
            args.csv,
            force=args.force,
        )

    except Exception as exc:  # noqa: BLE001
        # Informar el error por stderr y devolver un código de fallo.
        print(
            f"Error al cargar los datos en SQL Server "
            f"({type(exc).__name__}): {exc}",
            file=sys.stderr,
        )
        return 1

    # Presentar el resumen de la ejecución.
    display_results(result)

    return 0


if __name__ == "__main__":
    # Ejecutar el programa y devolver su código de salida al sistema operativo.
    raise SystemExit(main())
