from pathlib import Path
import re
import unittest


REPO_ROOT = Path(__file__).resolve().parents[1]
SQL_DIR = REPO_ROOT / "sql"


class SqlAssetTests(unittest.TestCase):
    def test_warehouse_procedures_are_defined_and_idempotent(self):
        scripts = "\n".join(path.read_text(encoding="utf-8-sig") for path in sorted(SQL_DIR.glob("*.sql")))
        required_procedures = (
            "raw.usp_begin_sales_load",
            "raw.usp_complete_sales_load",
            "staging.usp_load_sales_clean",
            "dw.usp_load_dimensions",
            "dw.usp_load_fact_sales",
        )

        for procedure in required_procedures:
            with self.subTest(procedure=procedure):
                self.assertRegex(
                    scripts,
                    rf"(?i)CREATE\s+OR\s+ALTER\s+PROCEDURE\s+{re.escape(procedure)}",
                )

        self.assertIn("@SourceHash", scripts)
        self.assertIn("@PipelineVersion", scripts)
        self.assertIn("@Force", scripts)

    def test_gold_layer_exposes_dashboard_contract_views(self):
        scripts = "\n".join(path.read_text(encoding="utf-8-sig") for path in sorted(SQL_DIR.glob("*.sql")))
        required_views = (
            "bi.Dim_Client",
            "bi.Dim_Service",
            "bi.Dim_Payment",
            "bi.Dim_Date",
            "bi.Fact_Sales",
            "bi.sgt_sales",
        )

        for view in required_views:
            with self.subTest(view=view):
                self.assertRegex(
                    scripts,
                    rf"(?i)CREATE\s+OR\s+ALTER\s+VIEW\s+{re.escape(view)}",
                )

    def test_fact_table_declares_expected_star_keys(self):
        script = (SQL_DIR / "05_create_dw_tables.sql").read_text(encoding="utf-8-sig")

        for column in ("sales_id", "fecha", "dni", "client_id", "service_id", "payment_id", "total"):
            with self.subTest(column=column):
                self.assertRegex(script, rf"(?i)\b{column}\b")


if __name__ == "__main__":
    unittest.main()
