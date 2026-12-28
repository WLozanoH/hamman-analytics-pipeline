# Dashboard de Power BI (`power_bi/`)

> Reporte interactivo que consume las vistas `bi.*` del Data Warehouse y presenta indicadores de ingresos, servicios, pagos, clientes y operación del centro de bienestar.

---

## ¿Qué se hizo?

Se construyó un tablero de Power BI de cuatro páginas sobre el modelo estrella (`Dim_Client`, `Dim_Service`, `Dim_Payment`, `Dim_Date` y `Fact_Sales`), usando como contrato de lectura las vistas SQL `bi.*`. El reporte permite filtrar por mes y navegar entre una vista ejecutiva y tres vistas analíticas especializadas.

Por confidencialidad, **el archivo del proyecto de Power BI (`.pbip`, reporte y modelo semántico) no se versiona** porque contiene datos operativos sensibles de clientes. En el repositorio solo se incluyen este README y las capturas de pantalla de las cuatro páginas.

---

## Páginas del reporte

### 1. Resumen Ejecutivo

![Resumen Ejecutivo](images/1-ResumenEjecutivo.png)

Vista general del negocio con los KPI principales, tendencia mensual de ventas, distribución por género, ingresos por método de pago, ingresos por servicio y una lectura ejecutiva automática.

### 2. Servicios y Pagos

![Servicios y Pagos](images/2-ServiciosYPagos.png)

Análisis de participación de servicios con curva de Pareto (80/20), detalle operativo por servicio (ventas, visitas, ticket promedio y participación) y evolución de ventas por método de pago.

### 3. Clientes y Fidelización

![Clientes y Fidelización](images/3-ClientesYFidelizacion.png)

Seguimiento de clientes identificados, recurrencia, clientes de alto valor, recencia promedio, distribución de visitas por cliente, visitas por día de la semana y clientes nuevos frente a recurrentes.

### 4. Operaciones

![Operaciones](images/4-Operaciones.png)

Análisis de demanda por día y mes, comparación entre fines de semana y días de semana, ticket promedio e ingresos promedio por día, ranking de servicios en fines de semana y un centro de acciones con hallazgos y recomendaciones.

---

## Resultados que muestra el tablero

Periodo analizado: **enero a marzo de 2026** (67 días en el calendario analítico).

| Indicador | Valor |
|---|---:|
| Ventas totales | S/ 178,382 |
| Visitas totales | 2,714 |
| Ticket promedio | S/ 65.7 |
| Visitas de clientes identificados | 71.3% |
| Clientes identificados | 1,466 |
| Participación de `CIRCUITO HAMMAN` | 64.75% de los ingresos |
| Participación de tarjeta | 47.7% de los ingresos |
| Ingresos de fin de semana | S/ 79,498 (44.6%) |

Hallazgos principales:

- **CIRCUITO HAMMAN** es el servicio que lidera la facturación (S/ 115,510) y, junto con **SALAM HAMMAN**, concentra cerca del 80% de los ingresos.
- **Tarjeta** es el método de pago predominante (47.7%), seguido de **Yape** (30.7%) y **Efectivo** (21.4%).
- Los **fines de semana** concentran el 44.6% de los ingresos (S/ 79,498) con el 44.4% de las visitas; **domingo** es el día de mayor demanda (609 visitas).
- El **28.7% de las visitas** proviene de clientes genéricos o no identificados, lo que limita medir su recurrencia y valor de por vida.
- La **ventana de datos es corta (enero-marzo 2026)**, por lo que la recurrencia y las comparaciones mensuales deben interpretarse como una señal inicial y no como una tendencia consolidada.

---

## Modelo y origen de datos

- **Origen:** vistas `bi.Dim_Client`, `bi.Dim_Service`, `bi.Dim_Payment`, `bi.Dim_Date`, `bi.Fact_Sales` y `bi.sgt_sales` del Data Warehouse en SQL Server.
- **Relaciones principales:** `Dim_Date[Date]`, `Dim_Client[client_id]`, `Dim_Service[service_id]` y `Dim_Payment[payment_id]` con relación uno a muchos hacia `Fact_Sales`.
- **Medidas DAX:** ingresos, visitas, ticket promedio, clientes identificados/genéricos, nuevos/recurrentes, ingresos por fin de semana y por servicio/método de pago.
- **Actualización:** el modelo usa modo Import y toma el snapshot generado por el pipeline SQL. Los detalles de las vistas y de la carga están en [`../sql/README.md`](../sql/README.md) y en [`../docs/ARQUITECTURA_SQL_MEDALLION.md`](../docs/ARQUITECTURA_SQL_MEDALLION.md).

![Modelo estrella del tablero](images/modelo_estrella.png)

---

## Nota sobre datos sensibles

- El proyecto de Power BI y su caché local **no están en el repositorio** (ver reglas en `.gitignore`).
- Las capturas incluidas pueden contener nombres de clientes en tablas de detalle; se comparten únicamente como evidencia visual del resultado del proyecto.
- Los archivos `data/raw/` y `data/processed/` y el archivo `.env` tampoco se versionan.
