# 🧖 Hamman Analytics Pipeline

> Proyecto end-to-end de ingeniería y análisis de datos que transforma los registros operativos de un centro de bienestar (Excel) en un Data Warehouse confiable en SQL Server y un dashboard ejecutivo en Power BI.

![Resumen Ejecutivo del dashboard](power_bi/images/1-ResumenEjecutivo.png)

**Resumen del resultado:** el pipeline procesa **2,714 visitas** y **S/ 178,382 en ventas** del periodo enero-marzo 2026, con un ticket promedio de **S/ 65.7** y un tablero de cuatro páginas que responde las principales preguntas del negocio.

---

## El problema

El negocio registraba a sus clientes y sus visitas diarias en hojas de Excel donde los nombres, DNI, servicios, descripciones y métodos de pago estaban escritos de muchas formas distintas. Esto hacía que los reportes fueran lentos de armar, difíciles de comparar entre meses y poco confiables para tomar decisiones.

El equipo necesitaba responder preguntas como:

- ¿Cuánto ingresa el negocio y cuántas visitas recibe?
- ¿Cuál es el ticket promedio y qué servicios generan más ingresos?
- ¿Cómo se distribuyen los pagos entre efectivo, Yape, tarjeta y otros medios?
- ¿Cuántos clientes son nuevos, recurrentes o de alto valor?
- ¿Cómo se comporta la demanda en fines de semana frente a días de semana?

Para resolverlo se construyó un pipeline que automatiza la limpieza, valida las reglas de negocio, organiza la información en un Data Warehouse con arquitectura Medallion y la expone a Power BI mediante vistas estables.

---

## Conjunto de datos

El origen es un archivo Excel operativo del centro de bienestar con dos hojas:

| Hoja | Contenido | Columnas principales |
|---|---|---|
| `BASE DE DATOS` | Maestro de clientes | nombre y apellido, DNI, celular |
| `HAMMAM DIARIO` | Registro diario de atenciones | fecha, nombre, DNI, casillero, servicios, descripción, método de pago, total |

Por confidencialidad, los archivos de datos reales **no se versionan** en el repositorio. Se ubican en:

```text
data/raw/       → Excel de entrada
data/processed/ → CSV limpio generado por el ETL
```

La ejecución de referencia procesó **2,083 registros de clientes** y **3,078 registros diarios** del Excel de entrada, generando **2,714 filas válidas** en el Data Warehouse. El periodo analítico abarca del **1 de enero al 8 de marzo de 2026** (67 días en el calendario, 58 días con atención registrada).

Los principales retos de calidad de los datos fueron:

- Variantes de escritura en nombres, servicios y métodos de pago (`TC`, `T`, `TARJETA`, `YA`, `EFECTIVO`, entre otros).
- Registros genéricos (`NIÑOS`, `NIÑAS`, `ACOMPAÑANTE`) y clientes sin DNI válido.
- Errores tipográficos en servicios y descripciones.
- Fechas incompletas y filas vacías.
- Pagos en cero asociados a membresías o gift cards.

---

## Flujo del proyecto

```text
Excel operativo (2 hojas)
          ↓
ETL Python: extracción, limpieza y reglas de negocio
          ↓
CSV limpio (8 columnas estandarizadas)
          ↓
SQL Server · Bronze: raw.sales_csv
          ↓
SQL Server · Silver: staging.sales_clean + staging.sales_reject
          ↓
SQL Server · Gold: modelo estrella (Dim_* + Fact_Sales)
          ↓
Vistas bi.* para Power BI
          ↓
Dashboard de clientes, visitas, ingresos y pagos
```

![Arquitectura del pipeline](docs/data_architecture.jpeg)

---

## ¿Qué hicimos para solucionarlo?

### 1. ETL en Python: limpieza y reglas de negocio

Se modularizó el proceso ETL en el paquete `src/etl_pipeline/`, conservando la misma salida CSV y el orden original de las transformaciones. Antes de cargar los datos, el ETL aplica reglas para que la información sea consistente:

- **Clientes:** estandariza nombres y DNI, elimina duplicados y crea claves seguras de coincidencia para no asignar datos a clientes ambiguos.
- **Transacciones:** elimina filas vacías, normaliza fechas, estandariza nombres genéricos (`NIÑOS`, `NIÑAS`, `ACOMPAÑANTE`) y corrige errores de escritura.
- **Identidad:** cruza clientes y visitas, completa DNI y nombre con reglas conservadoras y asigna `DESCONOCIDO` / `999999999` cuando no hay coincidencia válida.
- **Métodos de pago:** unifica variantes como `TC`, `T`, `TARJETA` o `EFECTIVO`; los pagos en cero se clasifican como membresía o gift card.
- **Servicios:** estandariza servicios y descripciones, y clasifica `INDIVIDUAL` o `DUO` según el precio para SALAM y FALAK.
- **Género:** se infiere por casillero, nombre y reglas fijas de DNI especiales.

El detalle de los módulos está en [`src/README.md`](src/README.md).

### 2. Data Warehouse en SQL Server: arquitectura Medallion

La carga en SQL Server se ejecuta de forma **transaccional e idempotente** y separa las responsabilidades en capas:

| Capa | Objetos principales | Responsabilidad |
|---|---|---|
| Bronze | `raw.sales_csv`, `raw.pipeline_control` | Copia fiel del CSV y control de hash/versión de carga. |
| Silver | `staging.sales_clean`, `staging.sales_reject` | Validación, tipificación y cuarentena de filas inválidas. |
| Gold | `dw.Dim_Client`, `dw.Dim_Service`, `dw.Dim_Payment`, `dw.Dim_Date`, `dw.Fact_Sales` | Modelo estrella con claves sustitutas y restricciones. |
| Consumo BI | `bi.Dim_*`, `bi.Fact_Sales`, `bi.sgt_sales` | Contrato estable que lee el reporte de Power BI. |

- **Idempotencia:** si el CSV no cambió, la carga SQL se omite automáticamente; se puede forzar con `--force`.
- **Integridad:** si ocurre un error durante la carga, se revierte la transacción completa y se conserva la última versión válida.
- **Escalabilidad del consumo:** Power BI solo depende de las vistas `bi.*`, sin acoplarse a las tablas internas.

El resumen está en [`sql/README.md`](sql/README.md) y la especificación técnica completa en [`docs/ARQUITECTURA_SQL_MEDALLION.md`](docs/ARQUITECTURA_SQL_MEDALLION.md).

### 3. Dashboard en Power BI

Se construyó un reporte de cuatro páginas conectado a las vistas `bi.*`:

1. **Resumen Ejecutivo:** KPI de ingresos, visitas, ticket promedio, visitas identificadas, tendencia mensual, distribución por género, métodos de pago y servicios.
2. **Servicios y Pagos:** Pareto de servicios, detalle operativo por servicio y evolución de ventas por método de pago.
3. **Clientes y Fidelización:** clientes identificados, recurrencia, alto valor, recencia, distribución de visitas y comportamiento por día de semana.
4. **Operaciones:** demanda por día y mes, comparación fin de semana vs. día de semana, servicios top en fines de semana y centro de acciones.

Las capturas y la descripción de cada página están en [`power_bi/README.md`](power_bi/README.md). El proyecto local de Power BI (`.pbip`, reporte y modelo semántico) **no se versiona** porque contiene datos sensibles de clientes; solo se publican las capturas.

### 4. Pruebas y calidad

La suite de pruebas automatizadas con `unittest` valida el contrato del CSV, la carga SQL, la construcción de la cadena de conexión, la división de scripts y la existencia de procedimientos y vistas `bi.*`. El detalle está en [`tests/README.md`](tests/README.md).

---

## Resultados

### Del pipeline

En la ejecución de referencia:

| Indicador | Resultado |
|---|---:|
| Registros leídos en Bronze | 2,714 |
| Registros válidos en Silver | 2,714 |
| Registros rechazados | 0 |
| Filas en la tabla de hechos (`Fact_Sales`) | 2,714 |
| Clientes únicos (`Dim_Client`) | 1,470 |
| Servicios (`Dim_Service`) | 18 |
| Métodos de pago (`Dim_Payment`) | 6 |
| Fechas en el calendario (`Dim_Date`) | 67 |

El CSV resultante se mantiene **byte a byte idéntico** tras la modularización del ETL, garantizando que SQL Server y Power BI conserven exactamente los mismos resultados.

### Del dashboard

| Indicador | Resultado |
|---|---:|
| Ventas totales | S/ 178,382 |
| Visitas totales | 2,714 |
| Ticket promedio | S/ 65.7 |
| Visitas de clientes identificados | 71.3% |
| Clientes identificados | 1,466 |
| Ingresos de fin de semana | S/ 79,498 (44.6%) |
| Ticket promedio de fin de semana | S/ 65.97 |

### Servicios y pagos

![Servicios y Pagos](power_bi/images/2-ServiciosYPagos.png)

### Clientes y fidelización

![Clientes y Fidelización](power_bi/images/3-ClientesYFidelizacion.png)

### Operaciones

![Operaciones](power_bi/images/4-Operaciones.png)

---

## Hallazgos de negocio

El análisis corresponde al periodo **1 de enero – 8 de marzo de 2026**, con 58 días de atención registrados (no se registran visitas los lunes-día no laborable).

### Servicios

| Servicio | Ingresos | Visitas | Ticket promedio | Participación |
|---|---:|---:|---:|---:|
| CIRCUITO HAMMAN | S/ 115,510 | 1,879 | S/ 61.5 | 64.75% |
| SALAM HAMMAN | S/ 24,408 | 228 | S/ 107.1 | 13.68% |
| FALAK HAMMAN | S/ 17,190 | 154 | S/ 111.6 | 9.64% |
| OTRO | S/ 15,144 | 394 | S/ 38.4 | 8.49% |
| NAJAH HAMMAN | S/ 5,600 | 49 | S/ 114.3 | 3.14% |
| MASAJES | S/ 530 | 10 | S/ 53.0 | 0.30% |

- **CIRCUITO HAMMAN** es el motor del negocio: concentra el **64.75% de los ingresos** y el **69.2% de las visitas**. Junto con **SALAM HAMMAN** representa cerca del **78% de la facturación**.
- Los servicios de mayor ticket (**NAJAH**, **FALAK** y **SALAM**) tienen baja participación en visitas, lo que deja espacio para estrategias de venta cruzada.
- La categoría **OTRO** agrupa 394 visitas y el 8.49% de los ingresos; refinarla permitiría medir mejor el negocio y detectar servicios con potencial.

**Acciones recomendadas:**

- Priorizar campañas, combos y promociones alrededor de CIRCUITO HAMMAN para proteger el principal motor de ingresos.
- Diseñar paquetes o upgrades que acerquen a los clientes de CIRCUITO a SALAM, FALAK y NAJAH.
- Revisar la clasificación de servicios para reducir el peso de la categoría OTRO.

### Medios de pago

- **Tarjeta** concentra el **47.7% de los ingresos**, seguida de **Yape** con **30.7%** y **Efectivo** con **21.4%**.
- El modelo reconoce seis métodos de pago, incluyendo membresías/gift cards, QR y otros.

**Acciones recomendadas:**

- Optimizar la experiencia de pago con tarjeta, al ser el canal principal.
- Promover Yape y otros medios digitales para reducir el manejo de efectivo.
- Revisar costos asociados a medios de pago y considerar promociones por canal.

### Clientes y fidelización

- Hay **1,466 clientes identificados** y el **71.3% de las visitas (1,936)** proviene de clientes identificados.
- El **28.7% restante (778 visitas)** corresponde a clientes genéricos o no identificados, lo que impide medir su recurrencia y valor de por vida.
- **1,218 clientes (83.1%)** registran una sola visita; 172 tienen 2 visitas, 62 entre 3 y 5, 10 entre 6 y 10 y solo 4 superan las 10 visitas.
- El tablero reporta **21 clientes recurrentes** y **21 clientes de alto valor**, con una recencia promedio de **29 días**.

**Acciones recomendadas:**

- Registrar el DNI en cada atención para reducir el porcentaje de visitas no identificadas.
- Implementar un programa de fidelización para clientes recurrentes y de alto valor.
- Crear campañas de reactivación para quienes visitaron una sola vez.
- Ampliar el historial de datos para medir recurrencia real y valor de vida con mayor precisión.

### Operación y demanda

- Los **fines de semana** concentran **1,205 visitas (44.4%)** y **S/ 79,498 en ingresos (44.6%)**, con un ticket promedio de S/ 65.97.
- Los **días de semana** suman 1,509 visitas e ingresos por S/ 98,884 (55.4%).
- El **domingo** es el día de mayor demanda: **609 visitas (22.4% del total)** y aproximadamente S/ 40,943 en ingresos. Le siguen sábado (596) y jueves (463); los días más bajos son miércoles (273) y martes (381).
- El ingreso promedio por día de atención es **S/ 3,076**.
- La evolución mensual muestra S/ 85,801 en enero (1,302 visitas), S/ 71,355 en febrero (1,087) y S/ 21,226 en marzo (325, mes parcial al 8 de marzo). En la comparación del 1 al 8 de marzo frente al 1 al 8 de febrero, los ingresos subieron **1.9%** y las visitas **3.5%**, mientras que el ticket promedio bajó **1.6%**: el crecimiento del periodo reciente se explica por más visitas y no por un mayor ticket.

**Acciones recomendadas:**

- Reforzar capacidad operativa, personal y disponibilidad de servicios en fines de semana, especialmente los domingos.
- Diseñar promociones para martes y miércoles, los días de menor demanda.
- Monitorear el ticket promedio y la evolución mensual con datos completos de marzo en adelante.

### Calidad y alcance de los datos

- La carga de referencia no presentó filas rechazadas y mantuvo los 2,714 registros en todas las capas.
- **Limitación principal:** la ventana de datos es corta (enero-marzo 2026), por lo que las conclusiones de recurrencia y estacionalidad deben interpretarse como una señal inicial.
- El **28.7% de visitas no identificadas** y la categoría **OTRO** son las principales oportunidades de mejora en captura y clasificación de datos.

---

## Tecnologías utilizadas

- **Python** — extracción, limpieza y reglas de negocio.
- **Pandas / OpenPyXL** — procesamiento del Excel y exportación del CSV.
- **SQL Server** — Data Warehouse en capas Medallion y modelo estrella.
- **pyodbc / python-dotenv** — conexión y configuración segura.
- **Power BI** — modelo semántico y dashboard interactivo.
- **unittest / ruff** — pruebas automatizadas y análisis estático.
- **Git / GitHub** — control de versiones.

---

## Estructura del repositorio

```text
hamman-analytics-pipeline/
│
├── data/
│   ├── raw/                          # Excel de entrada (no versionado)
│   └── processed/                    # CSV limpio generado (no versionado)
│
├── docs/
│   ├── ARQUITECTURA_SQL_MEDALLION.md
│   ├── data_architecture.jpeg
│   └── dataflow.jpeg
│
├── power_bi/
│   ├── images/
│   │   ├── 1-ResumenEjecutivo.png
│   │   ├── 2-ServiciosYPagos.png
│   │   ├── 3-ClientesYFidelizacion.png
│   │   └── 4-Operaciones.png
│   └── README.md                     # Proyecto .pbip local no versionado
│
├── sql/
│   ├── README.md
│   ├── 00_bootstrap_database.sql
│   ├── 01_create_database.sql
│   ├── 02_create_schemas.sql
│   ├── 03_create_raw_tables.sql
│   ├── 04_create_staging_tables.sql
│   ├── 05_create_dw_tables.sql
│   ├── 06_create_bi_views.sql
│   ├── 07_load_raw.sql
│   ├── 08_load_staging.sql
│   ├── 09_load_dimensions.sql
│   ├── 10_load_fact_sales.sql
│   └── 99_reset_database.sql
│
├── src/
│   ├── README.md
│   ├── config.py
│   ├── etl.py                        # Fachada compatible del ETL
│   ├── run_pipeline.py               # Solo Excel → CSV
│   ├── run_sql_pipeline.py           # Solo CSV → SQL Server
│   ├── run_full_pipeline.py          # ETL + SQL Server
│   ├── etl_pipeline/                 # Módulos del ETL
│   └── sql_pipeline/                 # Módulos de carga SQL
│
├── tests/
│   ├── README.md
│   ├── test_hashing.py
│   ├── test_sql_assets.py
│   ├── test_sql_pipeline.py
│   └── test_sql_settings.py
│
├── .env.example
├── .gitignore
├── requirements.txt
├── run_local.bat
├── run_full_pipeline.bat
└── README.md
```

---

## Documentación por carpeta

| Carpeta / documento | Contenido |
|---|---|
| [`src/README.md`](src/README.md) | Organización del ETL modular, etapas y comandos de ejecución. |
| [`sql/README.md`](sql/README.md) | Capas Medallion, scripts SQL y vistas que consume Power BI. |
| [`tests/README.md`](tests/README.md) | Pruebas automáticas, alcance y cómo ejecutarlas. |
| [`power_bi/README.md`](power_bi/README.md) | Páginas del dashboard, modelo de datos y capturas de pantalla. |
| [`docs/ARQUITECTURA_SQL_MEDALLION.md`](docs/ARQUITECTURA_SQL_MEDALLION.md) | Especificación técnica de la carga SQL y del modelo para Power BI. |

---

## Cómo ejecutar el proyecto

### 1. Clonar el repositorio

```bash
git clone https://github.com/WLozanoH/hamman-analytics-pipeline.git
cd hamman-analytics-pipeline
```

### 2. Crear el entorno virtual e instalar dependencias

```bat
py -3.14 -m venv venv
venv\Scripts\python.exe -m pip install -r requirements.txt
```

### 3. Configurar variables de entorno

Copia `.env.example` como `.env` y ajusta los datos de tu instancia de SQL Server (`SQL_SERVER`, `SQL_DATABASE`, `SQL_DRIVER` y autenticación). El archivo `.env` no se versiona.

### 4. Ejecutar solo el ETL (Excel → CSV)

```bat
run_local.bat
```

o:

```bat
venv\Scripts\python.exe src\run_pipeline.py
```

### 5. Ejecutar ETL + carga a SQL Server

```bat
run_full_pipeline.bat
```

o:

```bat
venv\Scripts\python.exe src\run_full_pipeline.py
```

### 6. Cargar solo el CSV existente a SQL Server

```bat
venv\Scripts\python.exe src\run_sql_pipeline.py
```

Para forzar una recarga aunque el archivo no haya cambiado:

```bat
venv\Scripts\python.exe src\run_sql_pipeline.py --force
```

### 7. Ejecutar pruebas y análisis estático

```bat
venv\Scripts\python.exe -m unittest discover -s tests -v
venv\Scripts\ruff.exe check src tests
```

> No ejecutes `sql/99_reset_database.sql` salvo que quieras borrar explícitamente toda la base de datos.

---

## Mejoras futuras

- Incorporar carga incremental en lugar de reemplazar la instantánea completa.
- Añadir orquestación programada (por ejemplo, una tarea diaria o Airflow).
- Implementar alertas cuando aparezcan filas rechazadas o cambios inesperados en la calidad de datos.
- Ampliar las pruebas unitarias a las reglas de negocio del ETL y agregar una prueba de integración con SQL Server.
- Reducir las visitas no identificadas capturando DNI al momento de la atención.
- Versionar los archivos Excel de origen en un almacenamiento seguro en lugar del repositorio.
- Publicar el reporte de Power BI en el servicio en línea con actualización automática y control de acceso.

---

## Conclusiones clave

- El proyecto convierte datos operativos desordenados en información consistente y confiable para el negocio.
- La arquitectura Medallion en SQL Server separa ingesta, validación y consumo analítico, con cargas idempotentes y transaccionales.
- El dashboard demuestra que el negocio depende principalmente de **CIRCUITO HAMMAN** y de los fines de semana, y que existe una oportunidad clara en fidelización y captura de datos de clientes.
- La modularización del ETL y las vistas `bi.*` facilitan el mantenimiento sin romper los resultados ni el reporte de Power BI.

Este proyecto demuestra un flujo completo de ingeniería y análisis de datos —desde el Excel hasta el tablero— combinando limpieza de datos, SQL transaccional, documentación por módulos y habilitación de Business Intelligence.

---

## 👤 Autor

Wilmer Lozano  
Data Analyst | ETL Developer
