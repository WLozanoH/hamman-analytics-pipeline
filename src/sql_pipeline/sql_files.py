
"""Utilidades para ejecutar scripts SQL Server mediante una conexión ODBC."""

import re


# ============================================================
# CONFIGURACIÓN
# ============================================================

# Expresión regular para identificar separadores GO independientes.
#
# Reconoce:
# - GO escrito en mayúsculas o minúsculas.
# - Espacios o tabulaciones antes y después de GO.
# - Comentarios de una línea después de GO.
# - Finales de línea Windows (\r\n) y Unix (\n).
#
# GO debe aparecer como separador independiente en una línea.
_GO_SEPARATOR = re.compile(
    r"(?im)^[ \t]*GO(?:[ \t]+--[^\r\n]*)?[ \t]*(?:\r?\n|$)"
)


# ============================================================
# PROCESAMIENTO DE SCRIPTS SQL
# ============================================================

def split_batches(sql_text: str) -> list[str]:
    """
    Dividir un script SQL en lotes utilizando GO como separador.

    Identifica las líneas que contienen GO de forma independiente,
    separa el contenido del script y devuelve los lotes resultantes.

    Elimina los espacios externos de cada lote y omite los bloques
    que estén vacíos.
    """

    return [
        batch.strip()
        for batch in _GO_SEPARATOR.split(sql_text)
        if batch.strip()
    ]
