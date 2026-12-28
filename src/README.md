# Módulo de ETL (`src/`)

> Esta carpeta contiene el proceso que transforma el Excel operativo del negocio en un CSV limpio y listo para cargarse a SQL Server y Power BI.

---

## ¿Qué se hizo?

El ETL funcionaba correctamente, pero toda su lógica estaba en un solo archivo (`etl.py`) de casi 1,000 líneas. Se reorganizó ese código en módulos más pequeños **sin cambiar el orden de las transformaciones ni los resultados**.

La salida sigue siendo exactamente la misma: el mismo CSV, con las mismas columnas y valores, y SQL Server / Power BI no requieren ningún cambio.

---

## ¿Cómo está organizado?

```text
src/
├── config.py                 # Rutas del Excel/CSV y configuración de SQL Server
├── etl.py                    # Fachada compatible: conserva run_etl y las funciones originales
├── run_pipeline.py           # Ejecuta solo el ETL (Excel → CSV)
├── run_sql_pipeline.py       # Carga el CSV a SQL Server
├── run_full_pipeline.py      # Ejecuta el ETL y luego la carga SQL
├── etl_pipeline/             # Lógica modular del ETL
│   ├── common.py             # Helpers de texto y nombres de columnas
│   ├── extract.py            # Lectura de las hojas del Excel
│   ├── clients.py            # Limpieza de clientes y claves de coincidencia
│   ├── transactions.py       # Limpieza del diario de transacciones
│   ├── matching.py           # Unión de clientes y transacciones; DNI, nombre y celular
│   ├── financial.py          # Limpieza de la columna total
│   ├── payments.py           # Clasificación de métodos de pago
│   ├── services.py           # Servicios, descripción y reglas por precio
│   ├── gender.py             # Inferencia de género
│   ├── output.py             # Selección del dataset final y exportación del CSV
│   └── pipeline.py           # Orquesta todas las etapas en el orden original
└── sql_pipeline/             # Lectura del CSV, conexión y carga transaccional a SQL Server
    ├── connection.py
    ├── csv_source.py
    ├── orchestrator.py
    └── sql_files.py
```

---

## Etapas que conserva el ETL

Cada módulo corresponde a una parte del proceso original, en este orden:

1. **Extracción** (`extract.py`): lee las hojas `BASE DE DATOS` y `HAMMAM DIARIO` del Excel.
2. **Limpieza de clientes** (`clients.py`): normaliza nombres y DNI, elimina duplicados y crea claves seguras de coincidencia.
3. **Limpieza de transacciones** (`transactions.py`): estandariza columnas, elimina filas vacías, normaliza nombres genéricos y fechas.
4. **Cruce y completado de identidad** (`matching.py`): relaciona clientes con transacciones y completa DNI, nombre y celular con reglas conservadoras.
5. **Reglas de negocio**:
   - `financial.py`: convierte y completa el total.
   - `payments.py`: estandariza el método de pago y detecta membresías/gift cards.
   - `services.py`: corrige errores de escritura, clasifica servicios y descripciones e infiere individual/duo según el precio.
   - `gender.py`: asigna género por casillero, nombre y DNI especial.
6. **Salida** (`output.py`): arma el dataset final con 8 columnas y lo exporta a `data/processed/sauna_clean.csv`.

---

## ¿Cómo se usa?

Desde la raíz del proyecto:

```bat
:: Solo ETL (Excel → CSV)
venv\Scripts\python.exe src\run_pipeline.py

:: ETL + carga a SQL Server
venv\Scripts\python.exe src\run_full_pipeline.py

:: Solo cargar el CSV existente a SQL Server
venv\Scripts\python.exe src\run_sql_pipeline.py
```

O con los archivos `.bat`:

```bat
run_local.bat
run_full_pipeline.bat
```

---

## Importante para el equipo

- **No se cambió ninguna regla de negocio ni el orden de ejecución.**
- Los scripts existentes siguen importando `run_etl` desde `etl.py` sin modificaciones.
- Si se necesita ajustar una regla, ahora es más fácil ubicarla en el módulo correspondiente sin tocar todo el proceso.
- El detalle técnico de la carga SQL y las vistas de Power BI está en [`../sql/README.md`](../sql/README.md) y en [`../docs/ARQUITECTURA_SQL_MEDALLION.md`](../docs/ARQUITECTURA_SQL_MEDALLION.md).
