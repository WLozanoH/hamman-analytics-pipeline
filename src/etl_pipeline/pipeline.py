"""Orquestación del pipeline ETL completo.

Mantiene exactamente el mismo orden de transformaciones y los mismos
mensajes de logging que la versión monolítica original.
"""

import logging

import pandas as pd

from .clients import (
    clean_dni_column,
    create_extract_match_key_clientes,
    keep_unique_match_keys,
    remove_duplicate_clients,
)
from .common import (
    clean_specific_column,
    standardize_column_names,
)
from .extract import extract_data
from .financial import clean_total, fill_total_zero
from .gender import extract_first_name, generate_gender, infer_gender_from_name
from .matching import (
    assign_generic_names_by_dni,
    build_final_dni,
    clear_generic_names_without_special_dni,
    correction_final_dni,
    fill_name_from_dni,
    fill_name_from_exact_match,
    fill_names_by_dni_group,
    fill_phone_from_dni,
    fill_unknown_names,
    finalize_dni,
    merge_clients_exact,
    recover_valid_dni,
    standardize_invalid_dni,
)
from .output import build_final_dataset, load_data
from .payments import classify_giftcard_membership, clean_payment_method
from .services import (
    clean_descripcion,
    clean_servicios,
    fix_service_typos,
    infer_description_from_price,
)
from .transactions import (
    clean_dates,
    create_extract_match_key_diario,
    normalize_generic_names,
    remove_empty_rows,
    select_columns,
)

# =========================================================
# CONFIGURACIÓN
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

pd.options.mode.chained_assignment = None


# =========================================================
# PIPELINE COMPLETO
# =========================================================

def run_etl():
    """Ejecuta la fase Extract del pipeline ETL."""

    logger.info("Iniciando ETL")

    # ================================
    # EXTRACT
    # ================================

    clientes, diario = extract_data()
    logger.info("Fase Extract completada correctamente")

    # ================================
    # CLEAN CLIENTES
    # ================================
    logger.info("Iniciando fase clean clientes")

    clientes = standardize_column_names(clientes)
    clientes = clean_specific_column(clientes, "nombre_y_apellido")
    clientes = clean_dni_column(clientes, "dni")
    clientes = remove_duplicate_clients(clientes)
    clientes = create_extract_match_key_clientes(clientes)

    clientes_unicos = keep_unique_match_keys(clientes)

    logger.info("Fase clean clientes completada correctamente")

    # ================================
    # CLEAN TRANSACCIONES
    # ================================
    logger.info("Iniciando fase clean transacciones")

    diario = standardize_column_names(diario)
    diario = remove_empty_rows(diario)
    diario = select_columns(diario)
    diario = clean_specific_column(diario, "nombre")
    diario = normalize_generic_names(diario)
    diario = clean_dates(diario)
    diario = create_extract_match_key_diario(diario)

    logger.info("Fase clean transacciones completada correctamente.")

    # ================================
    # MERGE & MATCHING
    # ================================
    logger.info("Iniciando fase merge y matching")

    diario = merge_clients_exact(diario, clientes_unicos)

    # ---- DNI
    diario = build_final_dni(diario)
    diario = standardize_invalid_dni(diario)
    diario = correction_final_dni(diario)
    diario = recover_valid_dni(diario)
    diario = finalize_dni(diario)

    # ---- Nombre y celular
    diario = fill_name_from_exact_match(diario)
    diario = fill_name_from_dni(diario, clientes)
    diario = fill_phone_from_dni(diario, clientes)
    diario = fill_names_by_dni_group(diario)

    # ---- Reglas finales de nombre
    diario = assign_generic_names_by_dni(diario)
    diario = clear_generic_names_without_special_dni(diario)
    diario = fill_unknown_names(diario)

    logger.info("Fase merge y matching completada correctamente")

    # ================================
    # REGLAS DE NEGOCIO
    # ================================
    logger.info("Iniciando fase reglas de negocio")

    # ---- Total
    diario = clean_total(diario)
    diario = fill_total_zero(diario)

    # ---- Métodos de pago
    diario = clean_payment_method(diario)
    diario = classify_giftcard_membership(diario)

    # ---- Servicios
    diario = fix_service_typos(diario)
    diario = clean_servicios(diario)
    diario = clean_descripcion(diario)
    diario = infer_description_from_price(diario)

    # ---- Género
    diario = generate_gender(diario)
    diario = extract_first_name(diario)
    diario = infer_gender_from_name(diario)

    logger.info("Fase Reglas de negocio completada correctamente.")

    # ================================
    # DATASET FINAL & LOAD
    # ================================
    logger.info("Iniciando fase Validación y carga de datos")

    # ---- Columnas seleccionadas
    diario = build_final_dataset(diario)

    # ---- Load clean dataset
    load_data(diario)

    logger.info("Fase validación y carga completada correctamente")
