"""Limpieza de la hoja de transacciones diarias."""

import pandas as pd

from .common import extract_first_name_first_surname


def remove_empty_rows(df):
    """Remover filas completamente vacías"""

    df = df.dropna(how="all")

    return df


def select_columns(df):
    """Selecciona las primeras 10 columnas relevantes del archivo diario."""

    df = df.iloc[:, :10].copy()

    return df


def normalize_generic_names(df):
    """
    Estandariza nombres genéricos NIÑOS Y NIÑAS.
    Primero limpia, luego homologa.
    """

    mask_niños = df["nombre"].str.startswith("NIÑO", na=False)
    mask_niñas = df["nombre"].str.startswith("NIÑA", na=False)

    df.loc[mask_niños, "nombre"] = "NIÑOS"
    df.loc[mask_niñas, "nombre"] = "NIÑAS"

    df["nombre"] = df["nombre"].replace({
        "BRANDEA TU MARCA": pd.NA,
        "GREATS GROUP": pd.NA
    })

    return df


def clean_dates(df):
    """
    Limpia y estandariza la columna fecha.

        - Convierte valores a datetime usando formato day-first (dd/mm/yyyy).
        - Los valores no válidos se convierten a NaT.
        - Rellena automáticamente las fechas que faltan usando el valor superior.
    """

    df["fecha"] = pd.to_datetime(df["fecha"], errors="coerce", dayfirst=True)
    df["fecha"] = df["fecha"].ffill()

    return df


def create_extract_match_key_diario(diario):
    """
    Extrae solo el primer nombre y primer apellido
    """
    diario["nombre_simple"] = diario["nombre"].apply(extract_first_name_first_surname)

    return diario
