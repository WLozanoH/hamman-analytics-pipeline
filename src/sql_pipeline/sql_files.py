"""Helpers for executing SQL Server scripts through an ODBC connection."""

import re

_GO_SEPARATOR = re.compile(
    r"(?im)^[ \t]*GO(?:[ \t]+--[^\r\n]*)?[ \t]*(?:\r?\n|$)"
)


def split_batches(sql_text: str) -> list[str]:
    """Split a sqlcmd-style script at standalone GO batch separators."""
    return [batch.strip() for batch in _GO_SEPARATOR.split(sql_text) if batch.strip()]
