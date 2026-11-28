# Arquitectura SQL Server y migración del modelo Power BI

## Objetivo y alcance

Se conserva el ETL Python que ya genera `data/processed/sauna_clean.csv`. La nueva capa toma ese CSV como contrato de entrada, lo carga a SQL Server y construye un esquema estrella para el modelo semántico existente. Así se añade funcionalidad sin reescribir la lógica estable del ETL.

```text
Excel → ETL Python existente → CSV limpio
                               ↓
Bronze: raw.sales_csv → Silver: staging.sales_clean → Gold: dw.Dim_* + dw.Fact_Sales
                                                          ↓
                                                  BI: vistas bi.* → Power BI
```

## Capas Medallion

| Capa | Esquema y objetos | Responsabilidad |
|---|---|---|
| Bronze | `raw.sales_csv` | Copia de los campos del CSV como texto, con `row_id` de origen. No contiene lógica analítica. |
| Control | `raw.pipeline_control` | Hash SHA-256, versión del modelo, conteos y fecha de la última carga confirmada. |
| Silver | `staging.sales_clean` | Fecha, DNI y total tipados; categorías estandarizadas; conserva `source_row_id`. |
| Cuarentena | `staging.sales_reject` | Solo ID de fila y motivo de rechazo; no duplica nombre/DNI del CSV. |
| Gold | `dw.Dim_Client`, `dw.Dim_Service`, `dw.Dim_Payment`, `dw.Dim_Date`, `dw.Fact_Sales` | Dimensiones y hecho con claves sustitutas, restricciones e índices. |
| Consumo BI | Vistas `bi.Dim_*`, `bi.Fact_Sales`, `bi.sgt_sales` | Contrato estable para Power BI; evita acoplar el reporte a las tablas Silver. |

Los nombres de esquemas `raw`, `staging`, `dw` y `bi` conservan compatibilidad con el esqueleto que ya existía: equivalen aquí a Bronze, Silver, Gold y consumo.

## Grano y reglas de modelado

- **Grano de `Fact_Sales`: una fila por cada fila del CSV limpio.** No se inventa un ID de transacción que no existe en la fuente. Esto conserva el significado actual de `COUNTROWS(Fact_Sales)` usado por `Total Visitas`.
- `source_row_id` identifica esa fila de origen y tiene una restricción `UNIQUE` en el hecho.
- `Dim_Client` deduplica por DNI; si hay más de un nombre/género para el mismo DNI, se conserva el primer registro de Silver según `source_row_id`, como la consulta actual de Power Query.
- `Dim_Service` tiene clave natural compuesta (`servicios`, `descripcion`); `Dim_Payment` usa el método de pago. Las claves sustitutas son `service_id` y `payment_id`.
- `Dim_Date` contiene todos los días entre la fecha mínima y máxima del hecho. Los días de semana empiezan en lunes, y `[Is Weekend]` usa exactamente `Weekend`/`Weekday` para que las medidas DAX existentes sigan funcionando.
- `total` es `DECIMAL(18,2)`: en el CSV actual existen importes con decimales. En Power BI se debe tratar como **Decimal Number**, no como entero.

### Transformaciones Silver

- Acepta fechas ISO (`yyyy-MM-dd`) y formatos habituales `dd/MM/yyyy` / ISO con hora.
- Convierte DNI numérico a `BIGINT`; DNI vacío se asigna al identificador desconocido `9999999999`. Un DNI no vacío no numérico se cuarentena.
- Convierte `MASCULINO`/`HOMBRE`/`M` a `M` y `FEMENINO`/`MUJER`/`F` a `F`. Esto alinea `Dim_Client[genero]` con la columna DAX `'género descripción'`; otros valores quedan como `DESCONOCIDO`.
- Limpia espacios y normaliza a mayúsculas servicio y método de pago, conserva la descripción y sustituye campos categóricos vacíos por valores explícitos.
- Fecha inválida, DNI no numérico e importe no convertible quedan registrados en `staging.sales_reject`. La carga expone los conteos para no ocultar pérdida de filas.

Los DNI de excepción `9999999999`, `123`, `234` y `1212` se conservan; las columnas DAX `is_identified`/`is_generic_client` pueden seguir usando las reglas actuales.

## Procedimientos, carga y reintentos

Los scripts `sql/03`–`sql/10` crean tablas, restricciones, vistas y procedimientos mediante `IF OBJECT_ID` / `CREATE OR ALTER`, por lo que se pueden volver a aplicar sin duplicar objetos.

1. Python valida encabezados y forma del CSV, calcula SHA-256 y cuenta filas.
2. `raw.usp_begin_sales_load` toma un application lock de sesión y compara hash, versión y conteos. Si todo coincide, devuelve `should_load = 0` y el proceso no vuelve a insertar datos.
3. Si el archivo cambió, cambió `PIPELINE_VERSION` o se usa `--force`, la carga reemplaza el snapshot completo dentro de una transacción: Bronze → Silver → dimensiones → hecho → marca de control.
4. Si ocurre un error, Python hace `ROLLBACK`; la última carga válida permanece intacta. Un segundo proceso concurrente no puede iniciar otra carga simultánea.
5. `raw.usp_complete_sales_load` confirma el watermark solo al final.

Procedimientos principales:

- `raw.usp_begin_sales_load` / `raw.usp_complete_sales_load`: control de idempotencia y commit del snapshot.
- `staging.usp_load_sales_clean`: transformación set-based y cuarentena.
- `dw.usp_load_dimensions`: reconstrucción idempotente de dimensiones y calendario.
- `dw.usp_load_fact_sales`: carga repetible del hecho y validación del conteo Silver/Gold.

No se añadió una función definida por el usuario: estas reglas se ejecutan en operaciones set-based dentro de procedimientos. Una UDF escalar por fila no aliviaría la carga y puede penalizar el plan de ejecución. La versión `PIPELINE_VERSION` en `src/sql_pipeline/orchestrator.py` se debe incrementar si cambia la lógica SQL; así un mismo CSV vuelve a procesarse con el modelo actualizado.

## Conexión del modelo Power BI existente

El esquema y las vistas preservan el contrato de campos de las tablas del modelo TMDL:

| Tabla del modelo | Vista SQL | Claves/campos para relaciones |
|---|---|---|
| `Dim_Client` | `bi.Dim_Client` | `client_id`, `dni`, `nombre`, `genero` |
| `Dim_Service` | `bi.Dim_Service` | `service_id`, `servicios`, `descripcion` |
| `Dim_Payment` | `bi.Dim_Payment` | `payment_id`, `[metodo de pago]` |
| `Dim_Date` | `bi.Dim_Date` | `[Date]` y atributos de calendario del TMDL |
| `Fact_Sales` | `bi.Fact_Sales` | `sales_id`, `fecha`, `dni`, `client_id`, `service_id`, `payment_id`, `total` |
| `sgt_sales` (oculta/compatibilidad) | `bi.sgt_sales` | Campos de Silver, incluido `[metodo de pago]` |

En Power BI Desktop, para cada tabla anterior, cambia el origen M a `Sql.Database(<SQL_SERVER>, <SQL_DATABASE>)`, elige el esquema `bi` y la vista indicada. Mantén el modo Import y revisa los tipos: fecha como Date, claves/DNI como Whole Number y `total` como Decimal Number. Reemplaza la tabla calculada `Dim_Date` por `bi.Dim_Date` y márcala como tabla de fechas usando `[Date]`.

Conserva las relaciones activas 1:* y filtro en una dirección:

```text
Dim_Date[Date]          1 → * Fact_Sales[fecha]
Dim_Client[client_id]   1 → * Fact_Sales[client_id]
Dim_Service[service_id] 1 → * Fact_Sales[service_id]
Dim_Payment[payment_id] 1 → * Fact_Sales[payment_id]
```

Las medidas DAX sensibles al contexto se mantienen en Power BI: `Total Ingresos`, `Total Visitas`, `Ticket Promedio`, clientes identificados/genéricos, clientes nuevos/recurrentes, ingresos por servicio/método de pago y análisis de fin de semana. No se precalculan como agregados SQL porque deben responder a filtros y segmentadores. Revisa además si las medidas que solo filtran `EFECTIVO`, `YAPE` y `TARJETA` deben incluir `MEMBRESIA / GIFT CARD`, `QR` y `OTRO`; esos métodos sí están incluidos en `Total Ingresos`.

> Los archivos PBIP/TMDL se usaron como contrato de modelado; este cambio no reescribe el reporte ni sus visuales. El origen de las tablas debe cambiarse en Power BI Desktop siguiendo la tabla anterior. La ruta CSV actualmente serializada en el TMDL apunta a otra máquina, por lo que no debe quedar como origen final.

## Ejecución local

1. Copia `.env.example` a `.env` y configura `SQL_SERVER`, `SQL_DATABASE`, `SQL_DRIVER` y autenticación. No subas `.env`.
2. Instala dependencias: `venv\Scripts\python.exe -m pip install -r requirements.txt`.
3. Para conservar la salida CSV solamente: `run_local.bat` o `python src/run_pipeline.py`.
4. Para cargar el CSV existente: `python src/run_sql_pipeline.py`.
5. Para ejecutar Excel → Python → SQL Server: `run_full_pipeline.bat`.
6. Para forzar un snapshot aun sin cambios: `run_full_pipeline.bat --force` o `python src/run_sql_pipeline.py --force`.
7. Pruebas unitarias: `venv\Scripts\python.exe -m unittest discover -s tests -v`.

El bootstrap automático crea la base configurada y los esquemas faltantes; nunca elimina la base. `sql/00_bootstrap_database.sql` sirve para preparar manualmente `HammanDW` si se requiere. No ejecutar `sql/99_reset_database.sql` salvo que se quiera borrar explícitamente la base completa.
