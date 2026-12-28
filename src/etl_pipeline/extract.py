"""Fase de extracción de datos desde el archivo Excel."""

import logging

import pandas as pd

try:
    from config import FILE_PATH
except ImportError:  # pragma: no cover - permite importar como src.etl_pipeline
    from ..config import FILE_PATH


def extract_data():
    """Lee las hojas del excel necesarias para el ETL."""
    logging.info("Leyendo archivo de Excel")

    clientes = pd.read_excel(FILE_PATH, sheet_name="BASE DE DATOS", engine="openpyxl")
    diario = pd.read_excel(FILE_PATH, sheet_name="HAMMAM DIARIO", engine="openpyxl")

    logging.info("Archivo leído correctamente")
    logging.info(f"Registros clientes: {len(clientes)}")
    logging.info(f"Registros diarios: {len(diario)}")

    return clientes, diario
