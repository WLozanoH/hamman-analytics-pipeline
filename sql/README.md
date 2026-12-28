# Capa SQL Server (`sql/`)

> Scripts que reciben el CSV limpio del ETL, lo organizan en capas tipo Medallion y dejan listas las vistas que consume Power BI.

---

## ¿Qué se hizo?

Se construyó una capa de datos en SQL Server para que el reporte de Power BI tenga una fuente ordenada, confiable y repetible.

El proceso:

1. Toma el CSV limpio generado por Python.
2. Lo guarda primero tal cual llega (capa **Bronze**).
3. Lo valida, tipifica y separa registros rechazados (capa **Silver**).
4. Construye un modelo estrella con dimensiones y tabla de hechos (capa **Gold**).
5. Expone vistas `bi.*` con los nombres y campos que Power BI ya utiliza.

La carga es **transaccional e idempotente**: si el CSV no cambió, no vuelve a insertar datos; si ocurre un error, no deja la base a medias.

---

## Capas de datos

| Capa | Esquema / objetos | ¿Qué guarda? |
|---|---|---|
| Bronze | `raw.sales_csv` | Copia fiel de las filas del CSV como texto. |
| Control | `raw.pipeline_control` | Hash del archivo, versión del proceso, conteos y fecha de última carga. |
| Silver | `staging.sales_clean` | Datos validados y tipificados: fecha, DNI, total, categorías estandarizadas. |
| Cuarentena | `staging.sales_reject` | Filas rechazadas con el motivo (fecha inválida, DNI no numérico, total inválido). |
| Gold | `dw.Dim_Client`, `dw.Dim_Service`, `dw.Dim_Payment`, `dw.Dim_Date`, `dw.Fact_Sales` | Modelo estrella para análisis. |
| Consumo BI | `bi.Dim_Client`, `bi.Dim_Service`, `bi.Dim_Payment`, `bi.Dim_Date`, `bi.Fact_Sales`, `bi.sgt_sales` | Vistas estables para conectar Power BI sin depender de las tablas internas. |

---

## Relación entre tablas

![Relación entre tablas del modelo estrella SQL](images/relaciones_tablas.png)

---

## Scripts y orden

```text
sql/
├── 00_bootstrap_database.sql      # Apoyo manual para preparar la base de datos
├── 01_create_database.sql         # Creación manual de la base de datos
├── 02_create_schemas.sql          # Creación manual de esquemas
├── 03_create_raw_tables.sql       # Tablas Bronze y de control
├── 04_create_staging_tables.sql   # Tablas Silver y de rechazos
├── 05_create_dw_tables.sql        # Tablas del modelo estrella (Gold)
├── 06_create_bi_views.sql         # Vistas para Power BI
├── 07_load_raw.sql                # Procedimientos de control e idempotencia
├── 08_load_staging.sql            # Transformación Silver y cuarentena
├── 09_load_dimensions.sql         # Carga de dimensiones y calendario
├── 10_load_fact_sales.sql         # Carga de la tabla de hechos
└── 99_reset_database.sql          # Elimina toda la base (solo uso destructivo manual)
```

Los scripts `03` a `10` se ejecutan automáticamente desde Python cuando se corre la carga SQL. Los scripts `00` a `02` son de apoyo para una preparación manual, y `99` **no debe ejecutarse** salvo que se quiera borrar toda la base de datos.

---

## Vistas que lee Power BI

| Vista SQL | Uso en el reporte |
|---|---|
| `bi.Dim_Client` | Clientes: `client_id`, `nombre`, `dni`, `genero`. |
| `bi.Dim_Service` | Servicios: `service_id`, `servicios`, `descripcion`. |
| `bi.Dim_Payment` | Métodos de pago: `payment_id`, `[metodo de pago]`. |
| `bi.Dim_Date` | Calendario para análisis por fecha, mes, día de semana, fin de semana, etc. |
| `bi.Fact_Sales` | Ventas/visitas con claves y `total`. |
| `bi.sgt_sales` | Vista de compatibilidad con la tabla oculta del modelo. |

---

## ¿Cómo se usa?

Desde la raíz del proyecto:

```bat
:: Cargar el CSV limpio existente a SQL Server
venv\Scripts\python.exe src\run_sql_pipeline.py

:: Forzar una recarga aunque el CSV no haya cambiado
venv\Scripts\python.exe src\run_sql_pipeline.py --force

:: Ejecutar ETL + carga SQL
venv\Scripts\python.exe src\run_full_pipeline.py
```

La cadena de conexión se configura en `.env` usando `.env.example` como plantilla.

---

## Importante para el equipo

- Si el archivo CSV no cambió, la carga se omite automáticamente para evitar duplicados.
- Si la carga falla, se revierte la transacción y se conserva la última versión válida.
- Power BI no necesita reconfigurarse: las vistas `bi.*` mantienen el mismo contrato de campos.
- Para más detalle técnico de procedimientos y reglas, ver [`../docs/ARQUITECTURA_SQL_MEDALLION.md`](../docs/ARQUITECTURA_SQL_MEDALLION.md).
