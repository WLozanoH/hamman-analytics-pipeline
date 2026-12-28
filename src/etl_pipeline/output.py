"""Selección del dataset final y exportación a CSV."""

import logging

try:
    from config import OUTPUT_PATH
except ImportError:  # pragma: no cover - permite importar como src.etl_pipeline
    from ..config import OUTPUT_PATH

logger = logging.getLogger(__name__)


def build_final_dataset(df):
    """Selecciona columnas finales del dataset."""

    df_final = df[
        [
            "fecha",
            "nombre",
            "dni_cliente",
            "genero",
            "servicios",
            "descripcion",
            "metodo_de_pago",
            "total"
        ]
    ].copy()

    df_final = df_final.rename(columns={"dni_cliente": "dni"})

    return df_final


def load_data(df_final):
    """Exporta dataset limpio."""

    logger.info("Exportando dataset limpio")
    df_final.to_csv(OUTPUT_PATH, index=False)
