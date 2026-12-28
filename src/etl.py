"""Fachada compatible del ETL de Hamman.

Conserva los mismos nombres de funciones y el punto de entrada ``run_etl``
para que los scripts existentes sigan funcionando sin cambios. La lógica
vive modularizada en el paquete ``etl_pipeline``.
"""

try:
    from config import FILE_PATH, OUTPUT_PATH
except ImportError:  # pragma: no cover - permite importar como src.etl
    from .config import FILE_PATH, OUTPUT_PATH

try:
    from etl_pipeline.clients import (
        clean_dni_column,
        create_extract_match_key_clientes,
        keep_unique_match_keys,
        remove_duplicate_clients,
    )
    from etl_pipeline.common import (
        clean_specific_column,
        extract_first_name_first_surname,
        normalize_text,
        replace_invalid_names,
        standardize_column_names,
    )
    from etl_pipeline.extract import extract_data
    from etl_pipeline.financial import clean_total, fill_total_zero
    from etl_pipeline.gender import (
        extract_first_name,
        generate_gender,
        infer_gender_from_name,
    )
    from etl_pipeline.matching import (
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
    from etl_pipeline.output import build_final_dataset, load_data
    from etl_pipeline.payments import (
        classify_giftcard_membership,
        clean_payment_method,
    )
    from etl_pipeline.pipeline import run_etl
    from etl_pipeline.services import (
        clean_descripcion,
        clean_servicios,
        fix_service_typos,
        infer_description_from_price,
    )
    from etl_pipeline.transactions import (
        clean_dates,
        create_extract_match_key_diario,
        normalize_generic_names,
        remove_empty_rows,
        select_columns,
    )
except ModuleNotFoundError:  # pragma: no cover - permite importar como src.etl
    from .etl_pipeline.clients import (
        clean_dni_column,
        create_extract_match_key_clientes,
        keep_unique_match_keys,
        remove_duplicate_clients,
    )
    from .etl_pipeline.common import (
        clean_specific_column,
        extract_first_name_first_surname,
        normalize_text,
        replace_invalid_names,
        standardize_column_names,
    )
    from .etl_pipeline.extract import extract_data
    from .etl_pipeline.financial import clean_total, fill_total_zero
    from .etl_pipeline.gender import (
        extract_first_name,
        generate_gender,
        infer_gender_from_name,
    )
    from .etl_pipeline.matching import (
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
    from .etl_pipeline.output import build_final_dataset, load_data
    from .etl_pipeline.payments import (
        classify_giftcard_membership,
        clean_payment_method,
    )
    from .etl_pipeline.pipeline import run_etl
    from .etl_pipeline.services import (
        clean_descripcion,
        clean_servicios,
        fix_service_typos,
        infer_description_from_price,
    )
    from .etl_pipeline.transactions import (
        clean_dates,
        create_extract_match_key_diario,
        normalize_generic_names,
        remove_empty_rows,
        select_columns,
    )

__all__ = [
    "FILE_PATH",
    "OUTPUT_PATH",
    "extract_data",
    "normalize_text",
    "replace_invalid_names",
    "standardize_column_names",
    "clean_specific_column",
    "extract_first_name_first_surname",
    "clean_dni_column",
    "remove_duplicate_clients",
    "create_extract_match_key_clientes",
    "keep_unique_match_keys",
    "remove_empty_rows",
    "select_columns",
    "normalize_generic_names",
    "clean_dates",
    "create_extract_match_key_diario",
    "merge_clients_exact",
    "build_final_dni",
    "standardize_invalid_dni",
    "correction_final_dni",
    "recover_valid_dni",
    "finalize_dni",
    "fill_name_from_exact_match",
    "fill_name_from_dni",
    "fill_phone_from_dni",
    "fill_names_by_dni_group",
    "assign_generic_names_by_dni",
    "clear_generic_names_without_special_dni",
    "fill_unknown_names",
    "clean_total",
    "fill_total_zero",
    "clean_payment_method",
    "classify_giftcard_membership",
    "fix_service_typos",
    "clean_servicios",
    "clean_descripcion",
    "infer_description_from_price",
    "generate_gender",
    "extract_first_name",
    "infer_gender_from_name",
    "build_final_dataset",
    "load_data",
    "run_etl",
]


if __name__ == "__main__":
    run_etl()
