"""Read the existing clean CSV contract without altering source values."""

import csv
from pathlib import Path
from typing import Iterator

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


def read_sales_csv(path: str | Path) -> Iterator[tuple[str, ...]]:
    """Yield clean-sales rows as text, validating the expected header and shape."""
    csv_path = Path(path)
    with csv_path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle)
        try:
            header = next(reader)
        except StopIteration as exc:
            raise ValueError(f"CSV file is empty: {csv_path.name}") from exc

        if tuple(header) != CSV_COLUMNS:
            raise ValueError(
                "unexpected CSV columns; expected "
                f"{CSV_COLUMNS}, got {tuple(header)}"
            )

        for row in reader:
            if not row or all(value == "" for value in row):
                continue
            if len(row) != len(CSV_COLUMNS):
                raise ValueError(
                    f"CSV row {reader.line_num} has {len(row)} columns; "
                    f"expected {len(CSV_COLUMNS)}"
                )
            yield tuple(row)
