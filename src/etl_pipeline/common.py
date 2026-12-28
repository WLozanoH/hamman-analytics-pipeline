"""Helpers generales de texto y estandarización de columnas."""

import pandas as pd


def normalize_text(series):
    return (
        series.astype("string")
        .str.strip()
        .str.upper()
    )


def replace_invalid_names(series):
    invalidos = {"-", "--", "---", "", "NAN", "NONE", "NULL", ".", "  "}

    series = (
        series.astype("string")
        .str.strip()
        .str.upper()
        .replace(r"\s+", " ", regex=True)
    )

    series = series.replace(list(invalidos), pd.NA)
    return series


def standardize_column_names(df):
    """Estandariza nombre de las columnas a minúscula y sin espacios."""

    df.columns = df.columns.str.strip().str.lower().str.replace(" ", "_")
    return df


def clean_specific_column(df, col):
    """Limpia y Estandariza los valores de una columnas específica de tipo texto"""

    df[col] = replace_invalid_names(df[col])

    return df


def extract_first_name_first_surname(nombre):
    """"
    Regla:
    - 4 o más tokens: primer nombre + primer apellido paterno
        GERSON EDUARDO LAVADO GOMEZ -> GERSON LAVADO
    - 3 tokens: primer nombre + segundo token
        JUAN QUISPE CASTILLO -> JUAN QUISPE
    - 2 tokens: se conserva
        XIMENA TORRES -> XIMENA TORRES
    - 1 token: se conserva
    """
    if pd.isna(nombre):
        return pd.NA

    tokens = str(nombre).strip().upper().split()
    tokens = [t for t in tokens if t]

    if len(tokens) >= 4:
        return f"{tokens[0]} {tokens[2]}"

    elif len(tokens) == 3:
        return f"{tokens[0]} {tokens[1]}"

    elif len(tokens) == 2:
        return f"{tokens[0]} {tokens[1]}"

    elif len(tokens) == 1:
        return tokens[0]

    return pd.NA
