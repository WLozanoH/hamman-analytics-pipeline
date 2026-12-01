
"""Lectura del CSV limpio respetando los valores originales del archivo."""

import csv
from collections.abc import Iterator
from pathlib import Path


# ============================================================
# CONFIGURACIÓN DEL CSV
# ============================================================

# Columnas obligatorias y orden esperado del archivo CSV.
CSV_COLUMNS = (
    "fecha",
    "nombre",
    "dni",
    "genero",
    "servicios",
    "descripcion",
    "metodo_de_pago",
    "total",
)


# ============================================================
# LECTURA Y VALIDACIÓN DEL CSV
# ============================================================

def read_sales_csv(path: str | Path) -> Iterator[tuple[str, ...]]:
    """
    Leer y validar el CSV de ventas sin modificar sus valores.

    Comprueba que el encabezado coincida con las columnas esperadas
    y que cada registro tenga la cantidad correcta de campos.

    Omite las filas completamente vacías y devuelve cada registro
    como una tupla de cadenas de texto.
    """

    # Convertir la ruta recibida en un objeto Path.
    csv_path = Path(path)

    # Abrir el archivo considerando el posible BOM de UTF-8.
    with csv_path.open(
        mode="r",
        encoding="utf-8-sig",
        newline="",
    ) as file:

        # Crear el lector de registros CSV.
        reader = csv.reader(file)

        # ----------------------------------------------------
        # 1. VALIDAR EL ENCABEZADO
        # ----------------------------------------------------

        try:
            header = next(reader)

        except StopIteration as exc:
            raise ValueError(
                f"CSV file is empty: {csv_path.name}"
            ) from exc

        # Verificar que las columnas coincidan en nombre y orden.
        if tuple(header) != CSV_COLUMNS:
            raise ValueError(
                "unexpected CSV columns; expected "
                f"{CSV_COLUMNS}, got {tuple(header)}"
            )

        # ----------------------------------------------------
        # 2. LEER Y VALIDAR LOS REGISTROS
        # ----------------------------------------------------

        for row in reader:

            # Ignorar registros vacíos o que solo contienen
            # campos vacíos.
            if not row or all(value == "" for value in row):
                continue

            # Validar que cada registro tenga ocho columnas.
            if len(row) != len(CSV_COLUMNS):
                raise ValueError(
                    f"CSV row {reader.line_num} has "
                    f"{len(row)} columns; "
                    f"expected {len(CSV_COLUMNS)}"
                )

            # Devolver el registro como una tupla de cadenas,
            # conservando los valores originales.
            yield tuple(row)
