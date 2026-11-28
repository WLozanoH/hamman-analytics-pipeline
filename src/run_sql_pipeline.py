"""Command-line entry point for loading the clean CSV into SQL Server."""

import argparse
import sys

from sql_pipeline.orchestrator import run_sql_pipeline


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Load the clean Hamman CSV into SQL Server.")
    parser.add_argument("--csv", help="Override the configured OUTPUT_PATH CSV.")
    parser.add_argument(
        "--force",
        action="store_true",
        help="Rebuild the current SQL snapshot even when its hash is unchanged.",
    )
    args = parser.parse_args(argv)

    try:
        result = run_sql_pipeline(args.csv, force=args.force)
    except Exception as exc:
        print(f"SQL load failed ({type(exc).__name__}): {exc}", file=sys.stderr)
        return 1

    if result["status"] == "skipped":
        print("Source unchanged; SQL load skipped (no duplicate rows inserted).")
    else:
        print("SQL snapshot loaded successfully.")

    print(
        "Rows: "
        f"Bronze={result['raw_rows']}, Silver={result['valid_rows']}, "
        f"rejected={result['rejected_rows']}, Gold fact={result['fact_rows']}"
    )
    print(
        "Dimensions: "
        f"clients={result['clients']}, services={result['services']}, "
        f"payments={result['payment_methods']}, dates={result['dates']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
