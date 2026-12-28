# Pruebas automáticas (`tests/`)

> Pruebas unitarias del pipeline que validan el contrato del CSV, la carga SQL, la configuración de conexión y la presencia de los objetos del Data Warehouse.

---

## ¿Qué se hizo?

Se implementó una suite de pruebas con `unittest` para proteger las partes críticas del pipeline sin necesidad de tener Excel, SQL Server ni Power BI disponibles al momento de probar. Esto permite verificar cambios de forma rápida y segura antes de ejecutar el pipeline completo.

La suite cubre los siguientes frentes:

- **Contrato del CSV:** confirma que el archivo limpio tenga exactamente las 8 columnas esperadas, en el orden correcto, y que se rechacen filas mal formadas.
- **Carga SQL:** valida la división de scripts `.sql` por lotes `GO`, el cálculo de hash SHA-256 para la idempotencia y la construcción de la cadena de conexión (autenticación integrada y SQL).
- **Activos SQL:** comprueba que existan los procedimientos idempotentes, las vistas `bi.*` que consume Power BI y las claves del modelo estrella.

---

## Archivos de prueba

| Archivo | Qué valida |
|---|---|
| `test_sql_pipeline.py` | Lectura del CSV respetando BOM UTF-8, campos entrecomillados y columnas; rechazo de encabezados o filas inválidas; separación de lotes SQL por `GO`. |
| `test_hashing.py` | Que `sha256_file` calcule correctamente el hash del contenido y detecte cambios en el archivo. |
| `test_sql_settings.py` | Construcción de la cadena de conexión con autenticación de Windows y con usuario/contraseña, incluyendo el escapado de llaves. |
| `test_sql_assets.py` | Existencia de `raw.usp_begin_sales_load`, `raw.usp_complete_sales_load`, `staging.usp_load_sales_clean`, `dw.usp_load_dimensions`, `dw.usp_load_fact_sales`, de las vistas `bi.*` y de las claves de `Fact_Sales`. |

---

## ¿Cómo ejecutarlas?

Desde la raíz del proyecto, con el entorno virtual activo o usando su intérprete directamente:

```bat
venv\Scripts\python.exe -m unittest discover -s tests -v
```

También se pueden ejecutar sin conexión a SQL Server ni acceso a los archivos de datos reales.

---

## Resultado esperado

```text
Ran 11 tests in 0.454s

OK
```

Las 11 pruebas deben pasar en verde. Si alguna falla, revisa primero los cambios recientes en `src/sql_pipeline/`, en el contrato de columnas del CSV o en los scripts de `sql/`.

---

## Alcance y limitaciones

- Las pruebas actuales son unitarias y **no reemplazan** una prueba de integración contra una instancia real de SQL Server.
- No se prueban todavía las reglas de negocio específicas del ETL (limpieza de DNI, métodos de pago, inferencia de género, servicios o descripciones).
- Tampoco se valida visualmente el reporte de Power BI, ya que el archivo del proyecto no se versiona por contener datos sensibles.

Estas brechas están registradas como mejoras futuras en el [README principal](../README.md#mejoras-futuras).
