"""Fase de extracción de datos desde el archivo Excel."""

import logging

import pandas as pd

try:
    from config import FILE_PATH
except ImportError:  # pragma: no cover - permite importar como src.etl_pipeline
    from ..config import FILE_PATH

logger = logging.getLogger(__name__)


def extract_data():
    """Lee las hojas del excel necesarias para el ETL."""
    logger.info("Leyendo archivo de Excel")

    clientes = pd.read_excel(FILE_PATH, sheet_name="BASE DE DATOS", engine="openpyxl")
    diario = pd.read_excel(FILE_PATH, sheet_name="HAMMAM DIARIO", engine="openpyxl")

    logger.info("Archivo leído correctamente")
    logger.info(f"Registros clientes: {len(clientes)}")
    logger.info(f"Registros diarios: {len(diario)}")

    return clientes, diario
