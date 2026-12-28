"""Limpieza de la columna total."""

import pandas as pd


def clean_total(df):
    """Convierte totales a valores numéricos."""

    df["total"] = pd.to_numeric(df["s/._total"], errors="coerce")

    return df


def fill_total_zero(df):
    """Reemplaza totales nulos por cero."""

    df["total"] = df["total"].fillna(0)

    return df
