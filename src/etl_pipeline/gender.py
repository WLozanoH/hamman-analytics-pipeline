"""Inferencia de género por casillero, nombre y DNI especial."""

import pandas as pd


def generate_gender(df):
    """
    Asigna género usando casillero, nombres y DNIs especiales.
    """
    df["numero_de_casillero"] = (
        df["numero_de_casillero"]
        .astype("string")
        .str.strip()
        .replace(r"-", pd.NA)
    )

    df["genero"] = "DESCONOCIDO"

    df.loc[df["numero_de_casillero"].str.startswith("D", na=False), "genero"] = "FEMENINO"
    df.loc[df["numero_de_casillero"].str.startswith("V", na=False), "genero"] = "MASCULINO"

    df.loc[df["nombre"].str.contains("NIÑOS", na=False), "genero"] = "MASCULINO"
    df.loc[df["nombre"].str.contains("NIÑAS", na=False), "genero"] = "FEMENINO"
    df.loc[df["nombre"].str.contains("ACOMPAÑANTE", na=False), "genero"] = "FEMENINO"

    # Reglas fijas por DNI especial
    dni_key = df["dni_cliente"].astype("string").str.strip()

    df.loc[dni_key == "123", "genero"] = "MASCULINO"
    df.loc[dni_key == "234", "genero"] = "FEMENINO"
    df.loc[dni_key == "1212", "genero"] = "FEMENINO"

    return df


# ==========================
# Inferior Genero por nombre
# ==========================

def extract_first_name(df):
    """EXTRAER PRIMER NOMBRE."""

    df["primer_nombre"] = df["nombre"].str.split().str[0]

    return df


def infer_gender_from_name(df):
    """
    Usa un diccionario con nombres varios H/M para inferior el género.
    """

    male_names = {
        "PEDRO", "KEVIN", "VICTOR", "JAIR", "JOSE", "LUIS", "CARLOS",
        "JUAN", "DIEGO", "MARIO", "EDGAR", "JAIRO", "JEAN", "MATTHEW",
        "ULISES", "OLIVER", "MACLEONI", "ELIAS", "CRISTHIAN", "DENYS",
        "HECTOR", "LEONARDO", "TEODORO", "BRIAN", "CESAR", "ENRIQUE", "IVAN",
        "RODOLFO", "HUGO", "MIGUEL", "HERON", "IZEL", "VLADIMIR"
    }

    female_names = {
        "JULIANA", "DANIELA", "MARITA", "MIA", "KITZYA", "MELANY",
        "MARIA", "ANA", "ROSA", "LUISA", "CARMEN", "KATHIA", "FRANCIS",
        "CLAUDIA", "MAGALY", "STEPHANIE", "MARJORIE", "LOLA",
        "HERSI", "CHRISTINA", "JULIA", "MARIELY", "HELEN",
        "MADELEY", "JANELA", "IVANIA", "ARIANA", "GRECIA",
        "ANGELICA", "GUELLY", "ANITA", "LISET", "MARISELY", "INES",
        "ISAURA", "KAREN", "FABIANA", "MARICIELO", "DAMLI",
        "JESSICA", "KEILI", "MILI", "SHIRLEY", "RITA", "DOMINGA",
        "CAROLINA", "RUBY", "MARISELLA", "CINTYA", "LULLI", "SARA",
        "DOMENICA", "STEFANNIA", "KATERIN", "VERONICA", "VANESA", "SONIA",
        "KATHERINE", "ANTONIA", "ANGIE",
    }

    mask_otro = df["genero"] == "DESCONOCIDO"

    df.loc[mask_otro & df["primer_nombre"].isin(male_names), "genero"] = "MASCULINO"
    df.loc[mask_otro & df["primer_nombre"].isin(female_names), "genero"] = "FEMENINO"

    return df
