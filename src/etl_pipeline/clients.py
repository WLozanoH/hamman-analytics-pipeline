"""Limpieza de la hoja de clientes y creación de claves de matching."""

import pandas as pd

from .common import extract_first_name_first_surname


def clean_dni_column(df, column):
    """Limpia y Extrae solo números de la columna DNI."""

    df[column] = (
        df[column]
        .astype(str)
        .str.strip()
        .replace(["-", "", "NAN", "nan", "None"], pd.NA)
        .str.extract(r"(\d+)", expand=False)
    )

    return df


def remove_duplicate_clients(clientes):
    """
    Prioriza registros con DNI.
    Luego elimina duplicados por DNI
    """
    clientes_con_dni = clientes[clientes["dni"].notna()].copy()
    clientes_sin_dni = clientes[clientes["dni"].isna()].copy()

    clientes_con_dni = clientes_con_dni.drop_duplicates(subset="dni", keep="first")

    clientes = pd.concat([clientes_con_dni, clientes_sin_dni], ignore_index=True)

    return clientes


def create_extract_match_key_clientes(clientes):
    """
    Extrae solo el primer nombre y primer apellido
    """
    clientes["nombre_simple"] = clientes["nombre_y_apellido"].apply(
        extract_first_name_first_surname
    )

    return clientes


def keep_unique_match_keys(clientes):
    """
    Solo conserva claves nombre_simple que sean únicas.
    Así evitamos asignar DNI a nombres ambiguos
    """
    freq = clientes["nombre_simple"].value_counts(dropna=True)
    claves_unicas = freq[freq == 1].index

    clientes_unicos = clientes[clientes["nombre_simple"].isin(claves_unicas)].copy()

    return clientes_unicos
