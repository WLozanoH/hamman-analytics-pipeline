import unittest

from src.sql_pipeline.connection import SqlSettings, build_connection_string


class BuildConnectionStringTests(unittest.TestCase):
    def test_uses_integrated_auth_without_credentials(self):
        settings = SqlSettings(
            server=r"localhost\SQLEXPRESS",
            database="HammanDW",
            driver="ODBC Driver 18 for SQL Server",
            trust_certificate=True,
            use_windows_auth=True,
        )

        connection_string = build_connection_string(settings)

        self.assertIn("Trusted_Connection=yes", connection_string)
        self.assertNotIn("UID=", connection_string)
        self.assertNotIn("PWD=", connection_string)
        self.assertIn("SERVER={localhost\\SQLEXPRESS}", connection_string)

    def test_brace_quotes_sql_auth_values(self):
        settings = SqlSettings(
            server="localhost",
            database="HammanDW",
            driver="ODBC Driver 18 for SQL Server",
            trust_certificate=False,
            use_windows_auth=False,
            username="demo-user",
            password="pass}word",
        )

        connection_string = build_connection_string(settings)

        self.assertIn("UID={demo-user}", connection_string)
        self.assertIn("PWD={pass}}word}", connection_string)
        self.assertIn("TrustServerCertificate=no", connection_string)


if __name__ == "__main__":
    unittest.main()
