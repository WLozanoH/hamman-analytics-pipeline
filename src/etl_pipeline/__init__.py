"""Paquete modular del ETL de Hamman.

Conserva la lógica y el orden originales del ETL mientras separa las
responsabilidades en módulos independientes.
"""

from .pipeline import run_etl

__all__ = ["run_etl"]
