"""Normalización de servicios y descripción, e inferencia por precio."""

import pandas as pd


def fix_service_typos(df):
    """
    Corrige errores tipográficos en servicios.
    """
    df["servicios"] = (
        df["servicios"]
        .astype("string")
        .str.upper()
        .str.strip()
        .replace({
            r"\bNAHAM\b": "NAJAH",
            r"\bNAJAM\b": "NAJAH",
            r"\bNAHAJ\b": "NAJAH"
        }, regex=True)
    )

    return df


def clean_servicios(df):
    """Normaliza la columna descripción."""

    df["descripcion"] = df["servicios"].astype(str).str.strip().str.upper()

    def clasificar_servicio(texto):

        if pd.isna(texto):
            return "OTRO"

        if "SALAM" in texto:
            return "SALAM HAMMAN"

        if "FALAK" in texto:
            return "FALAK HAMMAN"

        if "NAJAH" in texto:
            return "NAJAH HAMMAN"

        if "CIRCUITO" in texto:
            return "CIRCUITO HAMMAN"

        if "MASAJE" in texto:
            return "MASAJES"

        return "OTRO"

    df["servicios"] = df["descripcion"].apply(clasificar_servicio)

    return df


def clean_descripcion(df):
    """Estandarizar la descripción de servicios."""

    df["descripcion"] = df["descripcion"].str.strip().str.upper()

    df["descripcion"] = df["descripcion"].replace({
        "CIRCUITO HAMMAMM": "CIRCUITO HAMMAM",
        ".": pd.NA,
        "-": pd.NA,
        "NAN": pd.NA,
        "CIRCUITO HAMMMAM": "CIRCUITO HAMMAM",
        "RELAJAN TE": "RELAJANTE"
    })

    def clasificar_descripcion(texto):
        """
        Clasificación estandarizada de la descripción según servicios.
        """

        if pd.isna(texto):
            return "OTROS SERVICIOS"

        texto = str(texto)

        if "CIRCUITO HAMMAM" in texto:
            return "CIRCUITO HAMMAM"

        if "CIRCUITO HAMMMAM 60" in texto:
            return "CIRCUITO HAMMAM"

        if "IND" in texto:
            return "INDIVIDUAL"

        if "DUO" in texto:
            return "DUO"

        if "PISCINA" in texto:
            return "SOLO PISCINA"

        if "RELAJANTE" in texto or "RELAJANTES" in texto:
            return "MASAJES RELAJANTES"

        if "DESCONTRACTURANTE" in texto:
            return "MASAJES DESCONTRACTURANTES"

        if "MIXTO" in texto:
            return "MIXTO"

        if "EXFOLIANTE" in texto:
            return "MASAJES EXFOLIANTES"

        if "RESERVA" in texto:
            return "RESERVA"

        if "MASAJES" in texto or "MASAJE" in texto:
            return "SOLO MASAJES"

        if "SALAM" in texto:
            return "SALAM HAMMAN"

        if "FALAK" in texto:
            return "FALAK HAMMAN"

        return "OTROS SERVICIOS"

    df["descripcion"] = df["descripcion"].apply(clasificar_descripcion)

    return df


def infer_description_from_price(df):
    """
    Clasifica INDIVIDUAL o DUO para SALAM y FALAK
    usando el precio del servicio.
    """

    # SALAM HAMMAN
    df.loc[
        (df["servicios"] == "SALAM HAMMAN") &
        (df["total"] >= 220),
        "descripcion"
    ] = "DUO"

    df.loc[
        (df["servicios"] == "SALAM HAMMAN") &
        (df["total"] >= 120) &
        (df["total"] < 220),
        "descripcion"
    ] = "INDIVIDUAL"

    # FALAK HAMMAN
    df.loc[
        (df["servicios"] == "FALAK HAMMAN") &
        (df["total"] >= 240),
        "descripcion"
    ] = "DUO"

    df.loc[
        (df["servicios"] == "FALAK HAMMAN") &
        (df["total"] >= 130) &
        (df["total"] < 240),
        "descripcion"
    ] = "INDIVIDUAL"

    return df
