"""Run the original Python ETL, then load its CSV into the medallion warehouse."""

import argparse

from etl import run_etl
from run_sql_pipeline import main as run_sql_main


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run Python ETL followed by SQL Server load.")
    parser.add_argument(
        "--force",
        action="store_true",
        help="Force a SQL refresh even if the clean CSV is unchanged.",
    )
    args = parser.parse_args(argv)

    print("Starting the existing Excel-to-CSV ETL.")
    run_etl()
    return run_sql_main(["--force"] if args.force else [])


if __name__ == "__main__":
    raise SystemExit(main())
