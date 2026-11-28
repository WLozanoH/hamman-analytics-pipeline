import tempfile
import unittest
from pathlib import Path

from src.sql_pipeline.csv_source import CSV_COLUMNS, read_sales_csv
from src.sql_pipeline.sql_files import split_batches


class ReadSalesCsvTests(unittest.TestCase):
    def test_reads_utf8_bom_and_quoted_fields_as_raw_text(self):
        csv_text = (
            "\ufefffecha,nombre,dni,genero,servicios,descripcion,metodo_de_pago,total\n"
            '2026-01-02,"Pérez, Ana",123,MUJER,SPA,"Masaje, 60 min",TARJETA,25.50\n'
        )
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sales.csv"
            path.write_text(csv_text, encoding="utf-8")

            rows = list(read_sales_csv(path))

        self.assertEqual(
            rows,
            [("2026-01-02", "Pérez, Ana", "123", "MUJER", "SPA", "Masaje, 60 min", "TARJETA", "25.50")],
        )
        self.assertEqual(len(CSV_COLUMNS), 8)

    def test_rejects_unexpected_column_order(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sales.csv"
            path.write_text("nombre,fecha\n", encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "unexpected CSV columns"):
                list(read_sales_csv(path))

    def test_rejects_rows_with_a_different_column_count(self):
        csv_text = "fecha,nombre,dni,genero,servicios,descripcion,metodo_de_pago,total\n2026-01-02,Ana,123\n"
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sales.csv"
            path.write_text(csv_text, encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "row 2"):
                list(read_sales_csv(path))


class SplitSqlBatchesTests(unittest.TestCase):
    def test_splits_standalone_go_delimiters_and_ignores_empty_batches(self):
        sql = "\r\nSELECT 1;\r\nGO\r\n\r\nSELECT 2;\r\nGO -- next batch\r\n"

        self.assertEqual(split_batches(sql), ["SELECT 1;", "SELECT 2;"])


if __name__ == "__main__":
    unittest.main()
