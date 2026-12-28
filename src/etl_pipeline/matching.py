"""Merge de clientes y completado de identidad (DNI, nombre y celular)."""

import pandas as pd


def merge_clients_exact(df, clientes_unicos):
    """
    Merge exacto y conservador por nombre_simple.
    Solo son claves únicas en la base de clientes.
    """

    df = df.merge(
        clientes_unicos[["nombre_simple", "nombre_y_apellido", "dni", "celular"]],
        on="nombre_simple",
        how="left",
        suffixes=("", "_cliente")
    )
    return df


# =========================================================
# COMPLETAR DNI Y NOMBRE
# =========================================================

def build_final_dni(df):
    """
    Prioridad:
    1. dni_cliente del merge
    2. dni original
    """

    df["dni_cliente"] = df["dni_cliente"].fillna(df["dni"])

    df["dni_cliente"] = (
        df["dni_cliente"]
        .astype("string").str.strip()
        .str.replace(r"\.0$", "", regex=True)
        .str.extract(r"(\d+)", expand=False)
    )

    return df


def standardize_invalid_dni(df):
    """Estandarizar DNIs inválidos.
    - Condiciones:
        - Que no haya valores nulos.
        - tamaño menor a 8 caracteres.
        - solo aplicable a dni_genéricos.
    """

    dni_genericos = {"123", "234", "1212"}

    mask = (
        df["dni_cliente"].notna() &
        (df["dni_cliente"].str.len() < 8) &
        (~df["dni_cliente"].isin(dni_genericos))
    )

    df.loc[mask, "dni_cliente"] = pd.NA

    return df


def correction_final_dni(df):
    """
    - Asegurarse que no tenga espacios adicionales.
    - Extraer solo valores numéricos
    - Completa valores nulos por 999999999
    - Asegurarse que sea entero
    """
    df["dni_cliente"] = (
        df["dni_cliente"]
        .astype("string")
        .str.strip()
        .str.extract(r"(\d+)", expand=False)
    )

    df["dni_cliente"] = df["dni_cliente"].fillna("999999999")

    return df


def recover_valid_dni(df):
    """
    Recupera DNIs válidos desde la columna original 'dni'
    cuando 'dni_cliente' quedó como fallback (999999999).
    """

    dni_clean = (
        df["dni"]
        .astype("string")
        .str.strip()
        .str.extract(r"(\d+)", expand=False)
    )

    mask = (
        (dni_clean.str.len() == 8) &
        (df["dni_cliente"] == "999999999")
    )

    df.loc[mask, "dni_cliente"] = dni_clean[mask]

    return df


def finalize_dni(df):
    """
    Valida y estandariza la versión final del DNI:
    - conserva DNIs especiales: 123, 234, 1212
    - conserva fallback: 999999999
    - un DNI normal válido debe:
        * tener exactamente 8 dígitos
        * no comenzar con 0
    - todo lo demás pasa a 999999999
    """

    dni_key = (
        df["dni_cliente"]
        .astype("string")
        .str.strip()
        .str.extract(r"(\d+)", expand=False)
    )

    dni_especiales = {"123", "234", "1212"}
    dni_fallback = "999999999"

    mask_especial = dni_key.isin(dni_especiales)
    mask_fallback = dni_key.eq(dni_fallback)

    mask_valido_normal = (
        dni_key.notna()
        & (dni_key.str.len() == 8)
        & (~dni_key.str.startswith("0", na=False))
    )

    dni_key = dni_key.where(
        mask_especial | mask_fallback | mask_valido_normal,
        dni_fallback
    )

    df["dni_cliente"] = dni_key

    # buscar clientes con DNI 999999999 y colocar al nombre desconocido
    df.loc[df["dni_cliente"] == dni_fallback, "nombre"] = "DESCONOCIDO"

    return df


def fill_name_from_exact_match(df):
    """
    Si hubo match exacto por nombre_simple, usa el nombre canónico
    de la base de clientes para estandarizar variantes.
    """
    mask_match = df["nombre_y_apellido"].notna()
    df.loc[mask_match, "nombre"] = df.loc[mask_match, "nombre_y_apellido"]

    return df


def fill_name_from_dni(df, clientes):
    """Recupera el nombre vacío desde la tabla de clientes usando DNI"""

    clientes_clean = (
        clientes[["dni", "nombre_y_apellido"]]
        .dropna(subset=["dni"])
        .drop_duplicates(subset="dni")
    )
    mapa = dict(zip(clientes_clean["dni"], clientes_clean["nombre_y_apellido"]))
    mask = df["nombre"].isna() & df["dni_cliente"].notna()
    df.loc[mask, "nombre"] = df.loc[mask, "dni_cliente"].map(mapa)

    return df


def fill_phone_from_dni(df, clientes):

    clientes_clean = (
        clientes[["dni", "celular"]]
        .dropna(subset=["dni"])
        .drop_duplicates(subset="dni")
    )

    mapa = dict(zip(clientes_clean["dni"], clientes_clean["celular"]))

    df["celular"] = df["celular"].fillna(df["dni_cliente"].map(mapa))

    return df


def fill_names_by_dni_group(df):
    """Rellena nombres faltantes usando agrupación por DNI."""
    df["nombre"] = (
        df.groupby("dni_cliente")["nombre"]
        .transform(lambda x: x.ffill().bfill())
    )

    return df


def assign_generic_names_by_dni(df):
    """Asigna nombres genéricos a DNIs especiales."""

    dni_key = df["dni_cliente"].astype("string").str.strip()

    df.loc[dni_key == "123", "nombre"] = "NIÑOS"
    df.loc[dni_key == "234", "nombre"] = "NIÑAS"
    df.loc[dni_key == "1212", "nombre"] = "ACOMPAÑANTE"

    return df


def clear_generic_names_without_special_dni(df):
    """
    Si el DNI final es desconocido (999999999), no se deben conservar
    nombres genéricos heredados del diario como NIÑOS, NIÑAS o ACOMPAÑANTE.
    En esos casos se fuerza a nulo para que luego pase a DESCONOCIDO.

    Si el registro ya tiene un nombre real, no se sobreescribe.
    """

    dni_key = df["dni_cliente"].astype("string").str.strip()

    genericos = {"NIÑOS", "NIÑAS", "ACOMPAÑANTE", "DESCONOCIDO"}

    mask = (
        (dni_key == "999999999")
        & (df["nombre"].astype("string").str.strip().isin(genericos))
    )

    df.loc[mask, "nombre"] = pd.NA

    return df


def fill_unknown_names(df):
    """
    Asigna nombre desconocido a registros
    sin nombre o nulos.
    """

    # Para nombres nulos
    df["nombre"] = df["nombre"].fillna("DESCONOCIDO")

    return df
