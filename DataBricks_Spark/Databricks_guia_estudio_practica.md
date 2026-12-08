# Databricks | Guía de estudio y práctica de comandos

**Azure Databricks · SQL · PySpark · Python · Delta Lake · Unity Catalog · MLflow**  
Enfoque: Data Scientist / analista avanzado en un workspace corporativo.  
Edición: 8 de diciembre de 2026. Ejemplos propios con datos sintéticos.

> Objetivo: pasar del descubrimiento de una arquitectura existente a la exploración, preparación, versionado, experimentación y operación de modelos. La guía combina comandos de uso cotidiano con prácticas reproducibles y referencias oficiales. No presupone permisos de administración ni autorización para modificar producción.

## Índice

1. [Mapa funcional y lenguajes](#01-mapa-funcional-y-lenguajes)
2. [Notebooks y compute](#02-notebooks-y-compute)
3. [Workspace, Git y CLI](#03-workspace-git-y-cli)
4. [Unity Catalog, permisos y linaje](#04-unity-catalog-permisos-y-linaje)
5. [Archivos, volúmenes y dbutils](#05-archivos-volúmenes-y-dbutils)
6. [Laboratorio sintético](#06-laboratorio-sintético)
7. [SQL y EDA](#07-sql-y-eda)
8. [PySpark y preparación](#08-pyspark-y-preparación)
9. [Delta Lake y transacciones](#09-delta-lake-y-transacciones)
10. [ETL y arquitectura medallion](#10-etl-y-arquitectura-medallion)
11. [Rendimiento y diagnóstico](#11-rendimiento-y-diagnóstico)
12. [Jobs, pipelines y observabilidad](#12-jobs-pipelines-y-observabilidad)
13. [Databricks SQL, BI y dashboards](#13-databricks-sql-bi-y-dashboards)
14. [Feature engineering y series temporales](#14-feature-engineering-y-series-temporales)
15. [MLflow, modelos y scoring](#15-mlflow-modelos-y-scoring)
16. [IA generativa, búsqueda, agentes y Gateway](#16-ia-generativa-búsqueda-agentes-y-gateway)
17. [Marketplace, Discover y otras áreas](#17-marketplace-discover-y-otras-áreas)
18. [Aplicación a un repositorio existente](#18-aplicación-a-un-repositorio-existente)
19. [Ejercicios y soluciones orientativas](#19-ejercicios-y-soluciones-orientativas)
20. [Chuleta y diagnóstico de errores](#20-chuleta-y-diagnóstico-de-errores)
21. [Documentación y límites de la guía](#21-documentación-y-límites-de-la-guía)

---

## 01. Mapa funcional y lenguajes

### Áreas identificadas en las capturas del workspace

| Área | Función | Herramienta habitual | Prioridad DS |
|---|---|---|---|
| Workspace / Notebooks | Código interactivo, carpetas, Git | Python, SQL, PySpark, magics | Alta |
| Catalog | Datos, esquemas, tablas, vistas, permisos, linaje | SQL, Catalog Explorer | Alta |
| Compute / All-purpose | Ejecutar notebooks y Spark | UI, SDK, CLI | Alta |
| Jobs & Pipelines | Orquestación de tareas y ETL | UI, SDK, CLI, YAML | Alta |
| SQL Editor / Queries | Consultas guardadas | SQL | Alta |
| Query History | Diagnóstico de consultas | UI, system tables | Alta |
| SQL Warehouses | Compute para consultas y BI | UI, CLI, SQL connector | Alta |
| Dashboards | Visualización y publicación | SQL + UI | Media |
| Visual data prep | Transformación visual | UI; revisar salida y dependencias | Media |
| SQL connection / integrations | Clientes externos, Power BI | UI, JDBC/ODBC, connector | Media |
| Data Ingestion | Conectores y carga incremental | UI, Auto Loader, SQL, pipelines | Media |
| Discover | Descubrimiento guiado de recursos | UI | Media |
| Marketplace | Productos y conjuntos de datos compartidos | UI, Delta Sharing | Baja |
| Playground | Probar modelos generativos | UI, serving API | Según proyecto |
| Agents | Desarrollar/evaluar soluciones agentic | Python, MLflow, UI | Según proyecto |
| Unity Gateway | Gobierno de acceso a modelos de IA | UI/API, políticas | Según proyecto |
| Experiments | Tracking de experimentos | MLflow | Alta |
| Features | Catálogo y reutilización de variables | Feature Engineering SDK, SQL | Alta |

Una captura de SQL no se lee con precisión suficiente para identificar su subárea exacta; se cubren las funciones SQL generales, sin atribuirle un nombre no confirmado. Ver un recurso en pantalla no demuestra que puedas usarlo, modificarlo o ejecutarlo.

### Lenguajes y contexto de ejecución

| Lenguaje/interfaz | Cuándo usarlo | Dónde se ejecuta |
|---|---|---|
| SQL | Descubrimiento, filtros, joins, agregaciones, DDL/DML | Notebook o SQL warehouse |
| PySpark | EDA grande, joins complejos, ventanas, ETL distribuida | Notebook/job con compute Spark compatible |
| Python | Orquestación, MLflow, SDK, scikit-learn, lógica de control | Proceso Python, normalmente driver |
| pandas / NumPy | Dataset que cabe en RAM, análisis estadístico o modelado local | Driver/proceso Python |
| Python UDF | Lógica fila a fila sin equivalente nativo adecuado | Workers Python, según compute |
| pandas UDF | Lógica vectorizada por lotes Arrow | Workers Python, según compute |
| CLI / Git | Repositorios, despliegue y automatización | Terminal autorizada |
| YAML | Definición declarativa de recursos, bundles | Repositorio y CLI |

SQL y las funciones nativas de PySpark comparten el motor de Spark en contextos Spark. Priorízalas frente a UDF si expresan correctamente la operación; permiten al optimizador razonar sobre la consulta. Python no es automáticamente distribuido por estar dentro de un notebook de Databricks.

### Convenciones de seguridad y ejecución

- **[L]** lectura o inspección: no modifica los datos de negocio, pero puede generar costes y registros de auditoría.
- **[S]** escritura en sandbox: requiere un esquema de prácticas autorizado, propiedad/permisos adecuados y nombres no usados por otros.
- **[O]** operación de infraestructura, despliegue, consumo externo o cambio de permisos: requiere autorización específica.
- **[D]** operación destructiva o potencialmente irreversible: no ejecutar en producción desde esta guía.
- Los ejemplos usan `lab_ds.practica` como nombre ficticio de catálogo y esquema. **Sustitúyelo globalmente por tu esquema autorizado** antes de ejecutar escrituras. No se crea un catálogo corporativo desde esta guía.
- `lab_` identifica tablas del ejercicio; elige un esquema personal o aislado, no uno compartido con datos reales.
- Bloques `sql`: SQL Editor o notebook de lenguaje SQL; en notebook Python anteponer `%sql` en una celda separada. Bloques `python`: notebook Python; `bash`: terminal local autorizada, salvo que se indique lo contrario.
- No ejecutar todas las secciones de golpe. Los capítulos 06–10 usan el laboratorio en orden; los comandos marcados opcionales alteran el estado y deben probarse por separado.
- Nunca copiar datos bancarios, secretos, tokens ni rutas internas a un servicio externo no autorizado. No usar credenciales de otros usuarios ni intentar sortear restricciones.

---

## 02. Notebooks y compute

### 2.1 Magics y utilidades básicas [L/S]

| Comando | Función | Observación |
|---|---|---|
| `%sql` | Ejecuta SQL en una celda | Debe encabezar la celda |
| `%python` | Ejecuta Python | Depende del compute |
| `%md` | Documentación Markdown | No ejecuta código de datos |
| `%fs ls /Volumes/...` | Lista archivos | Acceso según permisos y compute |
| `%run ./otro_notebook` | Ejecuta otro notebook en el contexto actual | Celda propia; no es un import de módulo |
| `%pip install paquete==version` | Instala dependencia del notebook | Solo repositorios y versiones permitidos |
| `%sh` | Shell del entorno que ejecuta la celda | Puede estar bloqueado o no disponible; no es shell de todos los workers |
| `display(df)` | Visualiza DataFrame | Función propia de notebook Databricks |
| `df.show(10, truncate=False)` | Muestra filas en consola | Acción Spark |

```python
import sys
print(sys.version)
print(spark.version)  # versión Spark, no necesariamente versión DBR
print(spark.catalog.currentCatalog(), spark.catalog.currentDatabase())
```

```sql
SELECT current_user(), current_catalog(), current_schema(), current_date();
```

Para conocer el Databricks Runtime exacto, modo de acceso, workers, Photon y políticas, consulta **Compute → recurso → Configuration**. No deduzcas la configuración completa a partir de `spark.version`.

```python
# S: solo para un notebook de prácticas; parámetros de ejecución
# Cada llamada puede ir en su propia celda.
dbutils.widgets.text("fecha_inicio", "2025-01-01")
fecha_inicio = dbutils.widgets.get("fecha_inicio")
print(fecha_inicio)
# dbutils.widgets.remove("fecha_inicio")  # opcional, en otra celda
```

En versiones compatibles, SQL usa marcadores como `:fecha_inicio`; para SQL desde Python, usar `spark.sql("SELECT ... WHERE fecha >= :fecha", args={"fecha": fecha_inicio})` si la versión lo admite. Evitar concatenar entradas externas al SQL.

### 2.2 Elegir capacidad computacional

| Compute | Uso típico | Advertencia |
|---|---|---|
| All-purpose clásico | Exploración, depuración interactiva | Arranque, coste, políticas y bibliotecas |
| Single node | Datos pequeños o librerías de ML local | Sin escalado horizontal de workers |
| Multi-node | Joins, agregaciones y transformaciones distribuidas | Particiones, shuffle, sesgo de claves |
| Serverless notebook | EDA sin gestionar máquinas | APIs/configuraciones no soportadas, entorno dependiente de versión |
| Jobs compute | Ejecuciones automatizadas | Identidad, dependencias, reintentos y costes |
| SQL warehouse | Consultas SQL y BI | No equivale a notebook Python general |

**Standard (antes Shared)** y **Dedicated (antes Single User)** son modos de acceso, no tamaños del clúster. Standard admite PySpark en configuraciones compatibles; ciertas APIs RDD, JVM, librerías y operaciones específicas pueden restringirse. Dedicated también puede estar sujeto a políticas. Photon acelera operaciones compatibles de SQL/DataFrame, pero no todo código Python ni todo algoritmo de ML.

Práctica: adjuntar un notebook al compute autorizado, ejecutar `SELECT 1` y `spark.range(10).count()` (el segundo requiere Python/Spark), y comprobar el historial de ejecución. No arrancar un clúster ajeno ni ampliar recursos sin permiso.

---

## 03. Workspace, Git y CLI

### 3.1 Git Folder frente a Job

- Git Folder: copia de trabajo del código en el workspace. No copia automáticamente las tablas Delta ni ejecuta ETL.
- Rama: línea de trabajo dentro del repositorio. Fork: repositorio independiente en el proveedor Git.
- Job: definición de ejecución, tareas, parámetros, identidad y compute. Puede leer una ruta del workspace o un origen Git remoto; este último fija una instantánea del código para la ejecución.
- Crear una rama no crea un entorno de datos aislado. Dos ramas pueden escribir en la misma tabla si comparten configuración.

Desde la UI: Workspace → Git folder → Create → URL base del repositorio (sin `/tree/development`) → elegir rama base → Pull → crear rama de análisis → revisar cambios → commit → push si está permitido. Usa el mecanismo de credenciales corporativo, nunca pegues el token en una celda.

```bash
# L: terminal local autorizada, no necesariamente disponible en notebook
# Sustituir URL antes de ejecutar; no incluye tokens.
git clone https://github.com/ORGANIZACION/REPOSITORIO.git
git status
git branch -a
git switch development
git pull --ff-only origin development
git switch -c feature/eda-seguimiento
git log -5 --oneline
git diff
git diff --stat
# S/O: revisar archivos concretos antes de publicar
git add notebooks/01_inventario.py
git commit -m "Añade inventario de fuentes para EDA"
git push -u origin feature/eda-seguimiento
```

`git clone` debe ir seguido de `cd REPOSITORIO` antes de los demás comandos. Los ejemplos no asumen que la rama `development` exista en todos los repositorios. En Git Folders usa la UI salvo que el workspace disponga de soporte Git CLI aprobado.

### 3.2 Databricks CLI [L/O]

CLI moderna, autenticación unificada y perfil autorizado. No confundir con CLI antigua (`databricks-cli`).

```bash
databricks --version
databricks auth profiles
databricks current-user me --profile dev
databricks workspace list /Workspace --profile dev
databricks catalogs list --profile dev
databricks clusters list --profile dev
databricks warehouses list --profile dev
databricks jobs list --profile dev
```

Si la organización permite OAuth interactivo: `databricks auth login --host https://<workspace-host> --profile dev` (reemplazar host). En caso de error consulta `databricks <grupo> <comando> --help` y las restricciones del equipo. No configures un método de autenticación alternativo para saltarte controles.

---

## 04. Unity Catalog, permisos y linaje

### 4.1 Descubrimiento de objetos [L]

Jerarquía: metastore → catálogo → esquema → tabla/vista/volumen/función/modelo. Una tabla se identifica normalmente por `catalog.schema.table`.

```sql
SHOW CATALOGS;
SHOW SCHEMAS IN lab_ds;
SHOW TABLES IN lab_ds.practica;
SHOW VIEWS IN lab_ds.practica;
SHOW VOLUMES IN lab_ds.practica;
DESCRIBE CATALOG EXTENDED lab_ds;
DESCRIBE SCHEMA EXTENDED lab_ds.practica;
```

```sql
-- Tras crear el laboratorio, o sustituyendo por un objeto real autorizado:
DESCRIBE TABLE lab_ds.practica.lab_silver;
DESCRIBE TABLE EXTENDED lab_ds.practica.lab_silver;
SHOW CREATE TABLE lab_ds.practica.lab_silver;
SHOW TBLPROPERTIES lab_ds.practica.lab_silver;
```

`SHOW CREATE TABLE` permite examinar también la definición de una vista persistente compatible. `DESCRIBE DETAIL` y `DESCRIBE HISTORY` se reservan aquí para tablas Delta compatibles, no vistas SQL ordinarias.

| Tipo | Qué contiene | Gestión |
|---|---|---|
| Managed table | Metadatos y archivos de datos gestionados | Unity Catalog gestiona el ciclo de vida |
| External table | Metadatos + referencia a almacenamiento externo | Datos gestionados fuera del ciclo de vida de la tabla UC |
| View | Consulta guardada | Evalúa fuentes al consultarla |
| Materialized view | Resultado mantenido mediante refresco | Ciclo de actualización propio |
| Streaming table | Datos actualizados incrementalmente | Pipeline y estado asociados |
| Volume | Archivos no tabulares | Managed o external |

### 4.2 Inventario SQL reutilizable [L]

```sql
SELECT table_catalog, table_schema, table_name, table_type, data_source_format
FROM system.information_schema.tables
WHERE table_name LIKE '%seguimiento%'
ORDER BY 1, 2, 3;
```

```sql
SELECT table_name, ordinal_position, column_name, data_type, is_nullable
FROM lab_ds.information_schema.columns
WHERE table_schema = 'practica'
ORDER BY table_name, ordinal_position;
```

`information_schema` muestra metadatos de Unity Catalog visibles para tu identidad; no es un inventario garantizado de todo el entorno. En el caso de vistas homónimas en catálogos diferentes, confirma la ruta completa en el código y en el Job, no por parecido del nombre.

### 4.3 Permisos [L/O]

```sql
SELECT current_user();
SHOW GRANTS ON CATALOG lab_ds;
SHOW GRANTS ON SCHEMA lab_ds.practica;
SHOW GRANTS ON TABLE lab_ds.practica.lab_silver;
```

Puede que `SHOW GRANTS` no revele todas las asignaciones a un usuario sin privilegios suficientes. Para leer una tabla normalmente necesitas `USE CATALOG`, `USE SCHEMA` y `SELECT`, directos o heredados. `BROWSE` permite descubrir metadatos donde esté concedido, no leer filas.

```sql
-- O: ejemplos documentales, solo administrador/propietario autorizado.
-- GRANT USE CATALOG ON CATALOG lab_ds TO `grupo_lectores`;
-- GRANT USE SCHEMA ON SCHEMA lab_ds.practica TO `grupo_lectores`;
-- GRANT SELECT ON TABLE lab_ds.practica.lab_silver TO `grupo_lectores`;
-- REVOKE SELECT ON TABLE lab_ds.practica.lab_silver FROM `grupo_lectores`;
```

Prueba mínima de lectura, tras confirmar clasificación de datos: `SELECT id FROM ... LIMIT 1;`. No asumir que tener acceso a Git o a un Job implica acceso a tablas. Para ejecutar jobs puede exigirse además permiso sobre el job y compute; la identidad **Run as** puede ser diferente de la tuya.

### 4.4 Linaje y auditoría [L]

En Catalog Explorer → tabla → Lineage, revisar upstream, downstream, notebooks, consultas y jobs visibles. Para vistas, usar además la definición SQL. Si se han habilitado y concedido permisos sobre system tables:

```sql
SELECT event_time, source_table_full_name, target_table_full_name
FROM system.access.table_lineage
WHERE target_table_full_name = 'lab_ds.practica.lab_silver'
ORDER BY event_time DESC
LIMIT 30;
```

No hay garantía de linaje exhaustivo para todos los patrones (código externo, rutas, procesos no instrumentados). No confundir `DESCRIBE HISTORY` de una tabla con linaje entre tablas.

---

## 05. Archivos, volúmenes y dbutils

| Ruta | Uso | Consideración |
|---|---|---|
| `/Workspace/Users/...` | Notebooks y archivos del workspace | No es almacenamiento de tablas Delta |
| `/Volumes/catalog/schema/volume/...` | Archivos gobernados por UC | Preferible para ficheros de prácticas |
| `abfss://...` | ADLS Gen2 | Acceso regulado por ubicaciones/credenciales autorizadas |
| `dbfs:/...` | Esquema de rutas DBFS | DBFS root y mounts son mecanismos heredados; no asumir habilitación |

```python
# L: requiere un volumen existente y permisos READ VOLUME
ruta = "/Volumes/lab_ds/practica/archivos"
dbutils.fs.ls(ruta)
# dbutils.fs.head(f"{ruta}/ejemplo.txt", 200)  # solo fichero sintético
# dbutils.fs.help()
```

```sql
-- S: opcional, solo si puedes crear volúmenes en el esquema autorizado
CREATE VOLUME IF NOT EXISTS lab_ds.practica.archivos;
```

```python
# S: ficheros sintéticos exclusivamente
ruta = "/Volumes/lab_ds/practica/archivos"
dbutils.fs.mkdirs(f"{ruta}/entrada")
# No sobrescribe si existe; usa un nombre nuevo si repites.
dbutils.fs.put(f"{ruta}/entrada/demo.csv", "id,importe\n1,20\n2,30\n", False)
```

```python
# L: CSV y Parquet
csv_df = (spark.read.option("header", True)
          .schema("id LONG, importe DOUBLE")
          .csv(f"{ruta}/entrada/demo.csv"))
display(csv_df)
# spark.read.parquet(f"{ruta}/parquet_demo")
```

`dbutils.fs.cp`, `mv`, `rm` copian, mueven y eliminan respectivamente. No ejecutar sobre ubicaciones de tablas Delta; escribir/borrar sus archivos manualmente puede corromperlas. `dbutils.secrets.get(scope=..., key=...)` solo cuando el equipo autorice el secreto; nunca imprimirlo, registrarlo en MLflow ni guardarlo en Git. `dbutils.secrets.listScopes()` lista ámbitos visibles, no concede acceso.

---

## 06. Laboratorio sintético

### 6.1 Preparación [S]

Requiere un catálogo existente y un esquema aislado aprobado con `CREATE TABLE`, lectura y modificación de tus tablas. Si ya tienes un esquema autorizado, sustituye `lab_ds.practica` y omite la creación de esquema. Ejecutar una vez en un esquema vacío; los nombres existentes provocan error deliberadamente para no sobrescribir recursos.

```sql
-- Opcional, requiere CREATE SCHEMA en el catálogo autorizado
CREATE SCHEMA IF NOT EXISTS lab_ds.practica;
```

```sql
CREATE TABLE lab_ds.practica.lab_bronze (
  id BIGINT, cliente_id BIGINT, fecha DATE, importe DOUBLE,
  canal STRING, objetivo DOUBLE
) USING DELTA;

INSERT INTO lab_ds.practica.lab_bronze VALUES
  (1, 101, DATE '2025-01-01', 100.0, 'web', 1.0),
  (2, 101, DATE '2025-01-02', 120.0, 'oficina', 0.0),
  (3, 102, DATE '2025-01-02', 80.0, 'web', 0.0),
  (4, 102, DATE '2025-01-03', NULL, 'web', 1.0),
  (5, 103, DATE '2025-01-03', -10.0, 'oficina', 0.0),
  (6, 103, DATE '2025-01-04', 200.0, 'web', 1.0),
  (6, 103, DATE '2025-01-04', 200.0, 'web', 1.0),
  (7, 101, DATE '2025-01-04', 50.0, 'web', 0.0),
  (8, 104, DATE '2025-01-05', 150.0, 'oficina', 1.0);
```

```sql
CREATE TABLE lab_ds.practica.lab_silver USING DELTA AS
SELECT DISTINCT id, cliente_id, fecha, importe, canal, objetivo
FROM lab_ds.practica.lab_bronze
WHERE id IS NOT NULL AND importe >= 0 AND fecha IS NOT NULL;

CREATE TABLE lab_ds.practica.lab_gold USING DELTA AS
SELECT fecha, canal, COUNT(*) AS n_operaciones, SUM(importe) AS importe_total
FROM lab_ds.practica.lab_silver
GROUP BY fecha, canal;
```

Estado esperado inicial: bronze 9 filas, silver 6 filas y suma 700.0, gold 5 filas. El duplicado exacto se elimina con `DISTINCT`; en un caso real se debe definir la clave de negocio y una regla determinista de deduplicación. Los registros con importe nulo o negativo se excluyen por una regla didáctica; en datos reales no debes asumir que todo importe negativo sea erróneo.

### 6.2 Alternativa sin permisos de escritura persistente [L]

```python
from datetime import date
from pyspark.sql import functions as F

# Muestra íntegramente ficticia, no requiere leer datos de negocio.
local_df = spark.createDataFrame([
    (1, 101, date(2025, 1, 1), 100.0, "web"),
    (2, 101, date(2025, 1, 2), 120.0, "oficina"),
    (3, 102, date(2025, 1, 2), 80.0, "web"),
    (4, 102, date(2025, 1, 3), None, "web")
], "id LONG, cliente_id LONG, fecha DATE, importe DOUBLE, canal STRING")
local_df.createOrReplaceTempView("lab_temp")
spark.sql("SELECT canal, count(*) AS n FROM lab_temp GROUP BY canal").show()
```

Puedes adaptar los ejercicios SQL/EDA a `lab_temp`. La vista temporal vive en la sesión; no permite practicar historial Delta, `CLONE`, CDF o `VACUUM` como una tabla persistente.

---

## 07. SQL y EDA

### 7.1 Perfil inicial [L]

```sql
SELECT * FROM lab_ds.practica.lab_bronze LIMIT 10;

SELECT COUNT(*) AS filas,
       COUNT(DISTINCT id) AS ids_distintos,
       COUNT(DISTINCT cliente_id) AS clientes,
       COUNT_IF(importe IS NULL) AS nulos_importe,
       COUNT_IF(importe < 0) AS negativos,
       MIN(fecha) AS inicio, MAX(fecha) AS fin
FROM lab_ds.practica.lab_bronze;
```

`COUNT(*)` incluye todas las filas; `COUNT(col)` excluye los nulos. `LIMIT` limita resultados, no garantiza un escaneo barato ni una muestra representativa. Un `COUNT(*)` puede consumir compute según la tabla y el plan.

```sql
SELECT id, COUNT(*) AS n
FROM lab_ds.practica.lab_bronze
GROUP BY id HAVING COUNT(*) > 1;

SELECT canal, COUNT(*) AS n, AVG(importe) AS media,
       STDDEV_SAMP(importe) AS desviacion,
       PERCENTILE_APPROX(importe, ARRAY(0.25, 0.5, 0.75)) AS cuartiles
FROM lab_ds.practica.lab_silver
GROUP BY canal;
```

```sql
SELECT fecha, COUNT(*) AS n, SUM(importe) AS importe,
       TRY_DIVIDE(SUM(importe), COUNT(DISTINCT cliente_id)) AS importe_por_cliente
FROM lab_ds.practica.lab_silver
GROUP BY fecha ORDER BY fecha;
```

### 7.2 Fechas, condiciones y calidad

```sql
SELECT id, fecha, DATE_TRUNC('MONTH', fecha) AS mes,
       DATE_ADD(fecha, 7) AS semana_siguiente,
       CASE WHEN importe >= 100 THEN 'alto' ELSE 'bajo' END AS tramo,
       COALESCE(canal, 'sin_canal') AS canal_limpio,
       TRY_CAST('no numerico' AS DOUBLE) AS conversion_segura
FROM lab_ds.practica.lab_silver;
```

`TRY_CAST` convierte entradas inválidas compatibles en NULL en lugar de abortar; auditar el porcentaje de conversiones fallidas, no ocultar errores de origen.

### 7.3 Joins, CTE y granularidad

```sql
WITH clientes AS (
  SELECT * FROM VALUES (101L, 'A'), (102L, 'B'), (103L, 'A')
    AS c(cliente_id, segmento)
)
SELECT v.id, v.cliente_id, v.importe, c.segmento
FROM lab_ds.practica.lab_silver v
LEFT JOIN clientes c ON v.cliente_id = c.cliente_id;
```

- `INNER JOIN`: coincidencias; `LEFT JOIN`: conserva la izquierda; `LEFT ANTI JOIN`: filas sin correspondencia; `LEFT SEMI JOIN`: comprueba existencia sin incorporar columnas derechas.
- Antes y después de un join comprobar filas, unicidad de la clave derecha y cobertura. Una dimensión duplicada puede multiplicar importes y observaciones de entrenamiento.

### 7.4 Ventanas SQL

```sql
SELECT cliente_id, fecha, id, importe,
       LAG(importe) OVER (PARTITION BY cliente_id ORDER BY fecha, id) AS anterior,
       ROW_NUMBER() OVER (PARTITION BY cliente_id ORDER BY fecha DESC, id DESC) AS rn,
       AVG(importe) OVER (PARTITION BY cliente_id ORDER BY fecha, id
          ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING) AS media_3_previas
FROM lab_ds.practica.lab_silver;
```

`PARTITION BY` en una ventana no equivale al particionado físico de una tabla. `ROWS` mide observaciones, no días. Si hay varias operaciones por día, usar una definición temporal de negocio explícita y evitar incluir información posterior al momento de predicción.

---

## 08. PySpark y preparación

### 8.1 DataFrames: operaciones básicas [L]

```python
from pyspark.sql import functions as F, Window
from pyspark.sql.types import DoubleType

bronze = spark.table("lab_ds.practica.lab_bronze")
df = spark.table("lab_ds.practica.lab_silver")
df.printSchema()
print(df.columns)
print(df.dtypes)
display(df.limit(10))

seleccion = (df.select("cliente_id", "fecha", "importe", "canal")
             .filter(F.col("importe") >= 100)
             .withColumn("mes", F.trunc("fecha", "month")))
seleccion.show()
```

| API | Función | Tipo |
|---|---|---|
| `select`, `filter`, `where` | Proyección y filtros | Transformación |
| `withColumn`, `drop`, `withColumnRenamed` | Cambiar columnas | Transformación |
| `groupBy().agg()`, `join`, `unionByName` | Agregación/combinación | Transformación |
| `orderBy`, `distinct`, `dropDuplicates` | Orden/unicidad | Transformación |
| `count`, `show`, `collect`, `take`, `toPandas` | Materializar resultados | Acción |
| `write.saveAsTable` | Persistir tabla | Acción de escritura |

Spark construye un plan de forma perezosa (lazy evaluation). Una acción desencadena la ejecución; no convertir un DataFrame grande a pandas sin dimensionarlo.

### 8.2 Nulos, cardinalidad y estadísticos

```python
nulos = bronze.agg(*[
    F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in bronze.columns
])
display(nulos)
display(bronze.groupBy("id").count().filter("count > 1"))
display(df.select("importe").summary("count", "mean", "stddev", "min", "25%", "50%", "75%", "max"))
print(df.approxQuantile("importe", [0.25, 0.5, 0.75], 0.01))
print(df.stat.corr("importe", "objetivo"))
```

`isNull` no detecta NaN de punto flotante: usar `F.isnan` en columnas float/double cuando proceda. No imputar todos los nulos de forma indiscriminada.

```python
limpio = (bronze.filter(F.col("importe") >= 0)
          .dropna(subset=["id", "fecha"])
          .dropDuplicates())
# dropDuplicates(["id"]) no garantiza cuál de las filas conflictivas conserva.
# Para conflictos: ordenar por timestamp de ingestión y desempate estable.
```

### 8.3 Joins, ventanas y reshaping

```python
segmentos = spark.createDataFrame([(101, "A"), (102, "B"), (103, "A")],
                                 "cliente_id LONG, segmento STRING")
unido = df.join(segmentos, on="cliente_id", how="left")
sin_segmento = df.join(segmentos, on="cliente_id", how="left_anti")
display(sin_segmento)

w = Window.partitionBy("cliente_id").orderBy("fecha", "id")
features = (df.withColumn("importe_anterior", F.lag("importe").over(w))
            .withColumn("media_3_previas", F.avg("importe").over(w.rowsBetween(-3, -1))))
display(features)

display(df.groupBy("fecha").pivot("canal", ["web", "oficina"]).sum("importe"))
```

### 8.4 SQL ↔ PySpark ↔ pandas

```python
resultado = spark.sql("""
 SELECT canal, SUM(importe) AS total FROM lab_ds.practica.lab_silver GROUP BY canal
""")
resultado.createOrReplaceTempView("lab_resumen_temp")
# Agregado pequeño y acotado: adecuado para pandas.
pdf = resultado.limit(100).toPandas()
print(pdf)
```

### 8.5 UDF: cuándo y cómo

```python
# Nativo (preferente):
nativo = df.withColumn("importe_log", F.log1p("importe"))

# Python UDF: ejemplo mecánico, no justificado para log1p.
import math
@F.udf(DoubleType())
def log_python(x):
    return math.log1p(x) if x is not None and x >= 0 else None

# pandas UDF: vectorización Arrow, requiere entorno compatible.
import pandas as pd
import numpy as np
@F.pandas_udf("double")
def log_vectorizado(s: pd.Series) -> pd.Series:
    return np.log1p(s.where(s >= 0))

# display(df.withColumn("log_udf", log_python("importe")))
# display(df.withColumn("log_pandas", log_vectorizado("importe")))
```

Los ejemplos UDF están comentados para evitar ejecutarlos sin comprobar runtime y modo de acceso. Una pandas UDF no convierte todo el DataFrame en pandas; opera por lotes. Para vectores de embeddings, primero considerar funciones SQL/PySpark de arrays, productos escalares, o AI Search para recuperar top-k; NumPy puede ser útil para un lote acotado o una UDF vectorizada si no hay operador nativo apropiado. Evitar joins cartesianos masivos para similitud.

---
## 09. Delta Lake y transacciones

### 9.1 Modelo mental

Una tabla Delta mantiene datos en archivos y un registro transaccional (`_delta_log`). Cada commit define cambios en el estado lógico de la tabla: añadir archivos, retirar referencias, cambiar metadatos o protocolo, etc. Los JSON de commit pueden contener acciones `add`, `remove`, `metaData`, `protocol`, `commitInfo`; los checkpoints ayudan a reconstruir el estado sin leer todo el historial desde cero. El mecanismo es el mismo en Bronze, Silver y Gold si son tablas Delta ordinarias; la capa medallion expresa finalidad, no formato de almacenamiento.

| Comando | Qué observa | Qué NO significa |
|---|---|---|
| `DESCRIBE DETAIL` | Estado actual: formato, ubicación, `numFiles`, tamaño, propiedades | Número de versiones o archivos históricos |
| `DESCRIBE HISTORY` | Commits/versiones todavía disponibles y metadatos de operación | Número de archivos ni garantía de recuperar todas las versiones |
| `%fs ls ...` | Archivos/directorios existentes y visibles en una ruta | Recuento acumulado de todos los archivos creados desde el inicio |
| `SHOW TBLPROPERTIES` | Propiedades configuradas | Estado fila a fila |
| `VERSION AS OF` | Snapshot de una versión recuperable | Una copia física independiente |

`numFiles` cuenta archivos de datos activos del snapshot, no es necesariamente 1 después de una inserción ni 2 después de una actualización. Un archivo puede quedar físicamente presente sin pertenecer a la versión vigente; `VACUUM` puede eliminar archivos obsoletos. La retención del log también puede limitar el historial visible.

### 9.2 Inspección y time travel [L]

```sql
DESCRIBE DETAIL lab_ds.practica.lab_silver;
DESCRIBE HISTORY lab_ds.practica.lab_silver LIMIT 10;
SHOW TBLPROPERTIES lab_ds.practica.lab_silver;
SELECT * FROM lab_ds.practica.lab_silver VERSION AS OF 0;
-- Sustituir timestamp por uno posterior a la creación y dentro de retención:
-- SELECT * FROM lab_ds.practica.lab_silver TIMESTAMP AS OF '2026-12-08 10:00:00';
```

```python
from delta.tables import DeltaTable
nombre = "lab_ds.practica.lab_silver"
delta = DeltaTable.forName(spark, nombre)
display(delta.history(5))
version0 = spark.read.option("versionAsOf", 0).table(nombre)
display(version0)
```

Acceder a la ruta física de una tabla managed UC puede estar prohibido, aun teniendo SELECT. No se debe intentar eludir UC para leer `_delta_log`. Si existe una tabla externa de laboratorio y autorización explícita sobre la ruta, se pueden observar los archivos con `%fs ls /ruta/autorizada/tabla` y `%fs ls /ruta/autorizada/tabla/_delta_log`, sin editarlos. El listado puede contener carpetas, checkpoints y otros archivos auxiliares.

### 9.3 Predicados y DML [S]

El predicado es la condición lógica que selecciona registros candidatos a una operación. Por ejemplo, `id = 2` en un UPDATE. En el historial, `operationParameters` puede recoger el predicado de la operación; `operationMetrics` puede mostrar métricas de filas y archivos, según operación/runtime. No confundas el predicado con el archivo JSON completo ni supongas que cada commit registra todos los filtros de todas las lecturas.

```sql
-- Registrar la versión actual antes de modificar.
DESCRIBE HISTORY lab_ds.practica.lab_silver LIMIT 1;
UPDATE lab_ds.practica.lab_silver SET importe = 130.0 WHERE id = 2;
INSERT INTO lab_ds.practica.lab_silver VALUES
  (9, 104, DATE '2025-01-06', 90.0, 'web', 0.0);
DELETE FROM lab_ds.practica.lab_silver WHERE id = 7;
DESCRIBE HISTORY lab_ds.practica.lab_silver LIMIT 5;
```

Esperado después de estas tres operaciones: 6 filas y suma 750.0 (700 + 10 + 90 - 50). Comprobar `numFiles`, `operation`, `operationParameters`, `operationMetrics`, `version`. El número de archivos reescritos depende del plan y características como deletion vectors; no se presupone que cada UPDATE reescriba todos los Parquet afectados.

```python
# Variante Python; NO repetir si ya ejecutaste el UPDATE SQL salvo para experimentar.
delta.update(condition="id = 2", set={"importe": "130.0"})
```

### 9.4 MERGE e idempotencia [S]

```sql
MERGE INTO lab_ds.practica.lab_silver AS t
USING (
  SELECT * FROM VALUES
    (3L, 102L, DATE '2025-01-02', 85.0D, 'web', 0.0D),
    (10L, 105L, DATE '2025-01-07', 70.0D, 'oficina', 1.0D)
  AS s(id, cliente_id, fecha, importe, canal, objetivo)
) AS s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

Esperado después de 9.3 y 9.4: 7 filas, suma 825.0. Si repites el MERGE con la misma fuente, no añade nuevas filas para esas claves. Puede producir nuevos commits aun sin alterar el contenido lógico. Garantiza previamente una sola fila fuente por clave de destino; la semántica de coincidencias múltiples y validación varía con la versión del runtime.

### 9.5 Clonaciones [S]

```sql
CREATE TABLE lab_ds.practica.lab_deep DEEP CLONE lab_ds.practica.lab_silver;
-- Shallow clone: solo si el tipo de tabla y runtime son compatibles.
CREATE TABLE lab_ds.practica.lab_shallow SHALLOW CLONE lab_ds.practica.lab_silver;
```

| Modalidad | Archivos de datos | Evolución posterior |
|---|---|---|
| Deep clone | Copia propia de los datos del snapshot | No sincroniza cambios automáticamente |
| Shallow clone | Referencias a archivos existentes | No sincroniza cambios automáticamente; dependencia de archivos según tipo de tabla |
| CTAS | Materializa resultado de SELECT en nueva tabla | No replica automáticamente metadatos ni historial |
| View | Consulta guardada | Lee fuentes actuales según definición |

```sql
-- S: solo para verificar aislamiento en el laboratorio.
UPDATE lab_ds.practica.lab_silver SET importe = 95.0 WHERE id = 9;
SELECT importe FROM lab_ds.practica.lab_deep WHERE id = 9; -- 90 antes de reclonar
SELECT importe FROM lab_ds.practica.lab_silver WHERE id = 9; -- 95
-- S: reemplaza el estado lógico del destino de prácticas.
CREATE OR REPLACE TABLE lab_ds.practica.lab_deep DEEP CLONE lab_ds.practica.lab_silver;
```

`REPLACE ... CLONE` vuelve a clonar/refrescar el destino en esa ejecución; no configura replicación continua. Un clon no hereda íntegramente el historial transaccional de la fuente y el destino tiene historial propio. En UC, la protección de archivos compartidos por shallow clones tiene reglas específicas; no extrapolar la semántica de Hive metastore ni external tables. Un clone de datos reales sigue conteniendo datos reales y exige autorización aunque sea shallow.

### 9.6 CDF: Change Data Feed [S/L]

```sql
ALTER TABLE lab_ds.practica.lab_silver SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
DESCRIBE HISTORY lab_ds.practica.lab_silver LIMIT 1;
UPDATE lab_ds.practica.lab_silver SET importe = 140.0 WHERE id = 2;
```

Anota la versión devuelta por `DESCRIBE HISTORY` tras activar CDF. Sustituye `V_CDF` por esa versión entera antes de ejecutar:

```sql
-- SELECT * FROM table_changes('lab_ds.practica.lab_silver', V_CDF);
```

```python
# Sustituir None por la versión real a partir de la activación del CDF.
v_cdf = None
if v_cdf is not None:
    cambios = (spark.read.option("readChangeFeed", "true")
               .option("startingVersion", v_cdf)
               .table("lab_ds.practica.lab_silver"))
    display(cambios.select("id", "importe", "_change_type", "_commit_version", "_commit_timestamp"))
```

CDF captura modificaciones posteriores a la activación, con tipos `insert`, `delete`, `update_preimage`, `update_postimage`. Útil para ETL incremental, pero no es un registro de auditoría perpetuo: está sujeto a retención. Diferenciarlo de CDC de un sistema origen.

### 9.7 Restauración, mantenimiento y retención [S/D]

```sql
-- L/O: inspeccionar candidatos en tu tabla sandbox, si está permitido.
VACUUM lab_ds.practica.lab_silver DRY RUN;
-- D: ejemplos documentales. No ejecutar como parte del itinerario normal.
-- RESTORE TABLE lab_ds.practica.lab_silver TO VERSION AS OF 0;
-- VACUUM lab_ds.practica.lab_silver RETAIN 168 HOURS;
-- DROP TABLE lab_ds.practica.lab_silver;
```

`RESTORE` crea un nuevo commit que intenta recuperar un snapshot anterior; no rebobina ni elimina el historial. Puede afectar a consumidores incrementales. `VACUUM` elimina archivos no necesarios según retención; puede impedir time travel y lecturas antiguas. Los valores habituales por defecto son 7 días para archivos eliminados y 30 días de retención del log, sujetos a propiedades y reglas vigentes. No desactivar la comprobación de retención ni reducirla para hacer prácticas. El time travel depende tanto del log como de los archivos disponibles, no solo de `DESCRIBE HISTORY`.

### 9.8 DDL y evolución del esquema [S]

```sql
-- Opcional: realizar después del MERGE o adaptar sus columnas explícitamente.
ALTER TABLE lab_ds.practica.lab_deep ADD COLUMNS (nota STRING);
DESCRIBE TABLE lab_ds.practica.lab_deep;
-- CHECK opcional, solo si todos los registros existentes cumplen la regla.
ALTER TABLE lab_ds.practica.lab_deep ADD CONSTRAINT importe_valido CHECK (importe >= 0);
```

`NOT NULL` y `CHECK` pueden imponer reglas de integridad; PK/FK declaradas en UC no deben suponerse aplicadas físicamente. Evitar `mergeSchema`, `overwriteSchema` o reemplazos indiscriminados; primero validar cambios y consumidores downstream.

---

## 10. ETL y arquitectura medallion

### 10.1 Persistir DataFrames [S]

```python
# Crear una tabla nueva de prácticas; error si existe.
(df.filter(F.col("importe") >= 100)
 .write.format("delta").mode("errorifexists")
 .saveAsTable("lab_ds.practica.lab_importes_altos"))
```

| Modo | Efecto |
|---|---|
| `errorifexists` | Falla si existe; apropiado para primera prueba |
| `append` | Añade filas; puede duplicar si se reejecuta |
| `overwrite` | Reemplaza datos según opciones; riesgo alto |
| `ignore` | No escribe si existe; puede ocultar un resultado no actualizado |
| `MERGE` | Actualización/inserción condicionada por claves |

No usar overwrite en una tabla corporativa para comprobar permisos. Para reemplazar una partición/rango mediante `replaceWhere`, validar predicado, contenido y soporte; no desactivar sus comprobaciones.

### 10.2 Actualizar Gold tras cambiar Silver [S]

```sql
-- Antes del refresco, Gold sigue mostrando los agregados originales.
SELECT SUM(importe_total) FROM lab_ds.practica.lab_gold;
SELECT SUM(importe) FROM lab_ds.practica.lab_silver;

-- Solo para esta tabla aislada, recálculo completo controlado.
INSERT OVERWRITE lab_ds.practica.lab_gold
SELECT fecha, canal, COUNT(*) AS n_operaciones, SUM(importe) AS importe_total
FROM lab_ds.practica.lab_silver
GROUP BY fecha, canal;

DESCRIBE HISTORY lab_ds.practica.lab_gold LIMIT 5;
```

Una tabla Gold materializada por una ETL no se actualiza automáticamente cuando Silver cambia; requiere ejecutar la lógica de actualización prevista. Una vista ordinaria sí evalúa las fuentes al consultarla; una materialized view tiene su propio refresco. Un informe Power BI puede necesitar además actualización de su modelo semántico (Import) o una nueva consulta (DirectQuery).

### 10.3 Auto Loader / Structured Streaming [S/O]

Ejemplo independiente del volumen del capítulo 05; requiere que exista el volumen y su CSV. Un checkpoint y una ubicación de esquema exclusivos por flujo. No reutilizar checkpoints entre jobs distintos.

```python
ruta = "/Volumes/lab_ds/practica/archivos"
entrada = (spark.readStream.format("cloudFiles")
           .option("cloudFiles.format", "csv")
           .option("header", "true")
           .schema("id LONG, importe DOUBLE")
           .load(f"{ruta}/entrada"))

# O/S: ejecutar solo en compute y sandbox compatibles con streaming.
# q = (entrada.writeStream.format("delta")
#      .option("checkpointLocation", f"{ruta}/checkpoints/lab_autoloader")
#      .trigger(availableNow=True)
#      .toTable("lab_ds.practica.lab_ingesta"))
# q.awaitTermination()
```

`availableNow` procesa el backlog disponible y termina; útil para ingesta programada. Si se usa inferencia/evolución de esquema de Auto Loader, configurar `cloudFiles.schemaLocation` según el patrón soportado. El checkpoint conserva progreso; borrarlo puede provocar reprocesamiento. El procesamiento incremental no garantiza por sí solo ausencia de duplicados de negocio.

### 10.4 Lakeflow Spark Declarative Pipelines [O]

Código de pipeline, no una celda SQL genérica. Configurar destino de laboratorio y permisos antes de crear la pipeline. La fuente `lab_bronze` debe existir.

```sql
CREATE OR REFRESH MATERIALIZED VIEW lab_pipeline_silver AS
SELECT DISTINCT id, cliente_id, fecha, importe, canal, objetivo
FROM lab_ds.practica.lab_bronze
WHERE importe >= 0;
```

```python
# Alternativa Python dentro de una pipeline compatible, no ejecutar fuera de ella.
from pyspark import pipelines as dp

@dp.materialized_view(name="lab_pipeline_silver_py")
@dp.expect_or_drop("importe_valido", "importe >= 0")
def silver_pipeline():
    return spark.read.table("lab_ds.practica.lab_bronze").dropDuplicates()
```

`CREATE OR REFRESH STREAMING TABLE` y `STREAM(...)` son opciones para fuentes de streaming; `AUTO CDC` ayuda a aplicar cambios de origen con orden y claves. No elegir streaming solo porque una tabla recibe actualizaciones. Una actualización normal y un full refresh tienen consecuencias distintas: este último puede reprocesar la fuente completa.

---

## 11. Rendimiento y diagnóstico

### 11.1 Plan de ejecución [L]

```sql
EXPLAIN FORMATTED
SELECT canal, SUM(importe) FROM lab_ds.practica.lab_silver
WHERE fecha >= DATE '2025-01-02' GROUP BY canal;
```

```python
plan = (spark.table("lab_ds.practica.lab_silver")
        .filter(F.col("fecha") >= F.lit("2025-01-02").cast("date"))
        .groupBy("canal").agg(F.sum("importe")))
plan.explain("formatted")
```

Buscar: escaneos, filtros empujados, exchanges (shuffle), tipo de join, estimaciones, particiones y skew. Query Profile y Spark UI (cuando estén disponibles) permiten observar tiempos, lecturas, spill y stages. No interpretar un plan estático como medición real de latencia.

### 11.2 Reducir costes

```python
# Proyectar columnas y filtrar antes de operaciones grandes.
reducido = df.select("cliente_id", "fecha", "importe").filter("importe >= 100")
# Broadcast solo para una dimensión realmente pequeña.
con_dim = reducido.join(F.broadcast(segmentos), "cliente_id", "left")
# No fijar reparticiones sin medir. Ejemplo conceptual:
# repartido = reducido.repartition(8, "cliente_id")
# reducido.cache(); reducido.count(); reducido.unpersist()  # solo compute que lo soporte
```

Serverless restringe determinadas APIs de caché, SparkContext/RDD y configuraciones Spark. La alternativa habitual es DataFrames/SQL compatibles y evitar ajustes de infraestructura no autorizados. `collect`, `toPandas`, `display` con muchos datos y joins cartesianos son riesgos de coste/memoria.

### 11.3 Mantenimiento físico [O/S]

```sql
-- Solo tabla de prácticas, no durante horario de cargas de producción.
-- OPTIMIZE lab_ds.practica.lab_silver;
-- ANALYZE TABLE lab_ds.practica.lab_silver COMPUTE STATISTICS;
-- Para una tabla sin liquid clustering, si está justificado:
-- OPTIMIZE lab_ds.practica.lab_silver ZORDER BY (cliente_id);
-- Alternativa: liquid clustering (compatibilidad y protocolo deben revisarse):
-- ALTER TABLE lab_ds.practica.lab_silver CLUSTER BY (cliente_id, fecha);
-- OPTIMIZE lab_ds.practica.lab_silver;
```

`OPTIMIZE` cambia el layout físico, no la lógica de negocio. Liquid clustering no se combina con ZORDER ni particionado tradicional en la misma tabla. Revisar si Predictive Optimization ya gestiona mantenimiento de tablas UC managed. No forzar particiones por columnas de gran cardinalidad ni ejecutar mantenimiento periódico sin observar tamaño, acceso y costes.

---

## 12. Jobs, pipelines y observabilidad

### 12.1 Inspeccionar antes de ejecutar [L]

En **Jobs & Pipelines** abrir el job y anotar: ID, propietario, Run as, origen de código, rama/commit, tareas, DAG, compute, librerías, parámetros, triggers, destinos, duración, último resultado y reintentos. Un Job existente no concede necesariamente un clúster interactivo. Revisar si ejecutarlo escribe en Gold, actualiza informes o dispara otras tareas.

```bash
databricks jobs list --profile dev
databricks jobs get 123 --profile dev
databricks jobs list-runs --job-id 123 --profile dev
databricks jobs get-run 456 --profile dev
# O: solo job de laboratorio expresamente autorizado
# databricks jobs run-now 123 --profile dev
# databricks jobs cancel-run 456 --profile dev
```

Los IDs 123/456 son ficticios; sustituir antes de ejecutar. Cancelar una ejecución no deshace transacciones ya confirmadas.

```python
# L: Databricks SDK, identidad autorizada y paquete compatible.
from databricks.sdk import WorkspaceClient
wsc = WorkspaceClient()
for job in wsc.jobs.list():
    print(job.job_id, job.settings.name if job.settings else None)
# job = wsc.jobs.get(job_id=123)
```

### 12.2 Parametrización y dependencias [S]

```python
# Notebook hijo de laboratorio: valor pequeño para señal de control, no dataset.
# dbutils.jobs.taskValues.set(key="filas", value=6)
# Notebook de otra tarea del mismo job:
# filas = dbutils.jobs.taskValues.get(taskKey="validar", key="filas", debugValue=0)
# dbutils.notebook.exit("OK")  # finaliza el notebook; no ejecutar a mitad de guía
```

Preferir tareas independientes con dependencias explícitas. `dbutils.notebook.run` permite invocar otro notebook, pero no sustituye un DAG observable y añade una ejecución efímera. `taskValues` no es un mecanismo para pasar grandes DataFrames.

### 12.3 Declarative Automation Bundles (antes Asset Bundles) [O]

Ejemplo mínimo de `databricks.yml` para un job de notebook serverless (solo donde esté soportado). El archivo de notebook debe existir en la ruta indicada del proyecto. Si no hay serverless, el equipo debe configurar compute clásico compatible en la definición.

```yaml
bundle:
  name: lab_ds
resources:
  jobs:
    lab_eda:
      name: lab-eda
      tasks:
        - task_key: inventario
          notebook_task:
            notebook_path: ./notebooks/01_inventario.py
      max_concurrent_runs: 1
targets:
  dev:
    mode: development
    default: true
```

```bash
databricks bundle validate -t dev
# O: validación no equivale a autorización para desplegar.
# databricks bundle deploy -t dev
# databricks bundle run -t dev lab_eda
```

### 12.4 System tables [L]

```sql
-- Solo si están habilitadas y accesibles a tu rol.
SELECT job_id, run_id, period_start_time, period_end_time, result_state
FROM system.lakeflow.job_run_timeline
WHERE period_start_time >= current_timestamp() - INTERVAL 7 DAYS
ORDER BY period_start_time DESC LIMIT 50;
```

Consultar también `system.query.history`, `system.billing.usage`, `system.access.audit` cuando exista autorización. Estas tablas pueden contener datos sensibles de operación, textos SQL o identidades. `job_run_timeline` puede tener varias filas por run; no contar filas como ejecuciones sin agrupar por las claves correctas.

---

## 13. Databricks SQL, BI y dashboards

### 13.1 Consulta para consumo [L]

```sql
SELECT fecha, canal, n_operaciones, importe_total,
       SUM(importe_total) OVER (PARTITION BY canal ORDER BY fecha) AS acumulado
FROM lab_ds.practica.lab_gold
WHERE fecha >= DATE '2025-01-01'
ORDER BY fecha, canal;
```

En SQL Editor: elegir warehouse permitido → ejecutar → guardar consulta → revisar Query History/Profile → añadir a dashboard de laboratorio. Un dashboard AI/BI puede definir datasets propios; no requiere siempre una consulta guardada aparte. Publicar o compartir es una operación con implicaciones de acceso y posibles credenciales de ejecución; no usar datos reales sin autorización.

### 13.2 Power BI y conectividad [O]

| Elemento | Qué comprobar |
|---|---|
| SQL Warehouse | Permiso CAN USE, estado, tamaño, coste y política |
| Server hostname / HTTP path | Obtener de Connection details; no inventarlos |
| Autenticación | Entra ID/OAuth u opción corporativa aprobada |
| Tabla/Vista Gold | Granularidad, medidas, claves, filtros, propietario |
| Import | Copia en modelo semántico; refresco y RLS según configuración |
| DirectQuery | Consultas al origen; latencia, concurrencia, seguridad e identidad efectiva |

SQL connector desde Python (independiente de PySpark), ejemplo documental: `from databricks import sql` y `sql.connect(server_hostname=..., http_path=..., ...)`. Usar la autenticación aprobada y no guardar tokens en código. Para Power BI utilizar el conector Azure Databricks y las instrucciones del equipo; no iniciar una conexión desde dispositivo personal si no está autorizado.

### 13.3 Query History y Visual data prep

Query History registra consultas visibles según permisos y tipo de ejecución. Revisar duración, bytes leídos, estado, warehouse y plan. Visual data prep permite componer transformaciones desde interfaz; antes de adoptar su salida, revisar joins, granularidad, tipos, reglas de calidad, ubicación y mecanismo de actualización. No existe un comando SQL universal para crear todos los objetos de interfaz visual.

---
## 14. Feature engineering y series temporales

### 14.1 Grano, fecha de corte y snapshots

Definir una fila de entrenamiento antes de crear features: por ejemplo, cliente × fecha de predicción, con objetivo observado durante los próximos 7 días. La disponibilidad real de cada variable debe ser anterior o igual a la fecha de corte. Guardar definición del objetivo, ventanas, fuentes, versiones Delta, filtros y fechas de split; una tabla de features no es por sí sola un dataset reproducible.

```python
from pyspark.sql import functions as F, Window
origen = "lab_ds.practica.lab_silver"
from delta.tables import DeltaTable
v = DeltaTable.forName(spark, origen).history(1).select("version").first()[0]
base = spark.read.option("versionAsOf", v).table(origen)
w = Window.partitionBy("cliente_id").orderBy("fecha", "id")
feat = (base.withColumn("lag_1", F.lag("importe", 1).over(w))
        .withColumn("media_3", F.avg("importe").over(w.rowsBetween(-3, -1))))
# S: persistir snapshot de laboratorio, no sobrescribir uno existente.
# feat.write.format("delta").mode("errorifexists").saveAsTable("lab_ds.practica.lab_features_snapshot")
print("Versión fuente:", v)
```

Esta ventana es por operación previa, no por día. Si el grano es diario, agregar primero por cliente y fecha, construir calendario si procede y decidir cómo tratar días sin actividad. Una ventana con `ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING` mide siete filas anteriores; para siete días se puede usar un orden por fecha convertida a días y una ventana `rangeBetween(-7, -1)` sobre una única expresión numérica.

```python
diario = (base.groupBy("cliente_id", "fecha")
          .agg(F.sum("importe").alias("importe_dia"))
          .withColumn("dia_num", F.datediff("fecha", F.lit("1970-01-01"))))
w7 = Window.partitionBy("cliente_id").orderBy("dia_num").rangeBetween(-7, -1)
diario = diario.withColumn("suma_7d_previos", F.sum("importe_dia").over(w7))
display(diario)
```

### 14.2 Split temporal y prevención de leakage [L]

```python
# Ejemplo didáctico; para el laboratorio de 7 filas no hay validez estadística.
train = feat.filter(F.col("fecha") < F.lit("2025-01-04").cast("date"))
valid = feat.filter((F.col("fecha") >= F.lit("2025-01-04").cast("date")) &
                    (F.col("fecha") < F.lit("2025-01-06").cast("date")))
test = feat.filter(F.col("fecha") >= F.lit("2025-01-06").cast("date"))
```

En un proyecto real: fit del preprocesador solo en train, selección en validación, test reservado, validación walk-forward y purga/gap si hay objetivos con horizonte solapado. Los lags deben respetar la disponibilidad en inferencia. Delta time travel resuelve la versión física/lógica de datos, no el point-in-time join de features.

### 14.3 Feature Store en Unity Catalog [S/O]

Una tabla de features necesita claves de entidad claras y, para series temporales, timestamp de observación. Ejemplo basado en la tabla de operaciones sintéticas; usa el cliente de Feature Engineering instalado y soportado.

```python
# O/S: ejecutar una sola vez en el esquema autorizado, tras comprobar dependencias.
from databricks.feature_engineering import FeatureEngineeringClient, FeatureLookup
fe = FeatureEngineeringClient()
feature_df = feat.select("id", "lag_1", "media_3")
# fe.create_table(name="lab_ds.practica.lab_feature_table",
#                 primary_keys=["id"], df=feature_df,
#                 description="Features sintéticas por operación")
# lookups = [FeatureLookup(table_name="lab_ds.practica.lab_feature_table",
#                          lookup_key="id", feature_names=["lag_1", "media_3"])]
# training_set = fe.create_training_set(df=base.select("id", "objetivo"),
#     feature_lookups=lookups, label="objetivo", exclude_columns=["id"])
# training_df = training_set.load_df()
```

Para point-in-time con tablas temporales: declarar `timeseries_columns` al crear la tabla y proporcionar `timestamp_lookup_key` en `FeatureLookup`, de acuerdo con la API disponible. Revisar también Feature Views (API declarativa) si está habilitada; permite definir cálculos de features desde fuentes con corrección temporal. No registrar datos ficticios como features empresariales compartidas.

---

## 15. MLflow, modelos y scoring

### 15.1 Experiments: práctica ejecutable con un dataset sintético separado [S]

Requiere MLflow, scikit-learn y pandas. En un notebook de Databricks se puede usar el experimento asociado al notebook; para elegir uno existente usa `mlflow.set_experiment("/Workspace/.../experimento")` con ruta autorizada. En un job o script externo configurar tracking según entorno. Se usa regresión sintética para ilustrar el ciclo sin pretender obtener un modelo real de negocio.

```python
import numpy as np
import pandas as pd
import mlflow
import mlflow.sklearn
from sklearn.datasets import make_regression
from sklearn.model_selection import train_test_split
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_absolute_error, mean_squared_error
from mlflow.models import infer_signature

X, y = make_regression(n_samples=400, n_features=3, noise=10, random_state=42)
X = pd.DataFrame(X, columns=["x1", "x2", "x3"])
X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)
# Split aleatorio solo porque este dataset es sintético i.i.d., no temporal.
with mlflow.start_run(run_name="ridge_sintetico") as run:
    model = make_pipeline(StandardScaler(), Ridge(alpha=1.0))
    model.fit(X_train, y_train)
    pred = model.predict(X_test)
    mlflow.log_params({"alpha": 1.0, "seed": 42, "dataset": "make_regression"})
    mlflow.log_metrics({"mae": mean_absolute_error(y_test, pred),
                        "rmse": float(np.sqrt(mean_squared_error(y_test, pred)))})
    mlflow.set_tag("uso", "laboratorio_sintetico")
    info = mlflow.sklearn.log_model(model, "modelo",
        signature=infer_signature(X_train, model.predict(X_train)),
        input_example=X_train.head(3))
    model_uri = info.model_uri
    run_id = run.info.run_id
print(run_id, model_uri)
```

En MLflow 3 se recomienda el parámetro `name="modelo"` en `log_model`; el argumento posicional del ejemplo mantiene compatibilidad con versiones anteriores donde se denominaba `artifact_path`. Comprueba `mlflow.__version__`. En modelos reales separar validación y test, registrar versión del código, versiones de datos, firma y parámetros del pipeline. No registrar filas reales como ejemplos o artifacts sin autorización.

```python
# Consultar runs del experimento del notebook o del experimento configurado.
# En caso de tracking externo, indicar el ID del experimento explícitamente.
resultados = mlflow.search_runs()
display(resultados[[c for c in ["run_id", "metrics.mae", "metrics.rmse", "params.alpha"]
                    if c in resultados.columns]].head(10))
```

### 15.2 Registro de modelos y aliases [O]

```python
from mlflow import MlflowClient
mlflow.set_registry_uri("databricks-uc")
# Ejecutar únicamente si está autorizado CREATE MODEL y existe el esquema.
# mv = mlflow.register_model(model_uri, "lab_ds.practica.lab_ridge")
# client = MlflowClient()
# client.set_registered_model_alias("lab_ds.practica.lab_ridge", "Candidate", mv.version)
# modelo = mlflow.pyfunc.load_model("models:/lab_ds.practica.lab_ridge@Candidate")
```

Run ≠ modelo registrado ≠ endpoint. Un experimento conserva ejecuciones y métricas; el registry gestiona modelos/versiones; un endpoint de serving expone inferencia bajo permisos y compute propios. Usar alias como `Candidate` o `Champion` según política de promoción, no asumir que asignar un alias despliega automáticamente el modelo.

### 15.3 Inferencia batch y monitorización [L/S/O]

```python
# Predicción local sobre una muestra sintética compatible con la firma.
cargado = mlflow.pyfunc.load_model(model_uri)
print(cargado.predict(X_test.head(3)))
# Para scoring masivo: considerar mlflow.pyfunc.spark_udf en compute compatible
# o FeatureEngineeringClient.score_batch si el modelo registra sus features.
```

En scoring batch persistir ID, fecha de predicción, modelo y versión/alias resuelto, versión de features y predicción en tabla autorizada. Monitorizar errores, drift de datos, cobertura, rendimiento con etiquetas retrasadas, coste y latencia. Serving online requiere endpoint, control de acceso, requisitos de red y presupuesto; no crearlo como prueba de permisos.

---

## 16. IA generativa, búsqueda, agentes y Gateway

Estas áreas pueden estar visibles en el menú, sin que necesariamente estén habilitados sus modelos o permisos. Los comandos aquí son ejemplos documentales: requieren endpoint/index autorizados y pueden generar costes. Utilizar solo prompts y contenidos sintéticos.

### 16.1 Playground y AI Functions [O]

Playground permite comparar prompts y modelos, explorar respuestas y parámetros. No es un entorno autorizado por defecto para introducir información confidencial. El endpoint, permisos de consulta y región condicionan el acceso.

```sql
-- Sustituir por endpoint autorizado y compatible con ai_query.
-- SELECT ai_query('endpoint_autorizado', 'Resume en una frase: dato ficticio de ejemplo');
```

Si hay una función AI especializada adecuada, preferirla a un prompt genérico. Para procesamiento de una tabla completa, estimar coste, controlar errores por fila y revisar salidas antes de persistirlas.

### 16.2 AI Search (antes Vector Search) [O]

El índice se crea a partir de una fuente y una estrategia de embeddings; puede sincronizarse mediante Delta Sync, dependiendo de configuración, o recibir vectores mediante API. No equivale a crear una columna array en una tabla Delta.

```python
# Ejemplo SDK clásico compatible: revisar paquete y versión aprobados
# (el SDK actualizado también puede usar la denominación AI Search).
# from databricks.vector_search.client import VectorSearchClient
# vs = VectorSearchClient()
# idx = vs.get_index(endpoint_name="endpoint_autorizado",
#                    index_name="lab_ds.practica.indice_autorizado")
# resultados = idx.similarity_search(query_text="ejemplo sintético",
#                                    columns=["id", "texto"], num_results=5)
```

`query_text` supone que el índice admite embeddings gestionados para consultas; un índice de embeddings propios puede requerir `query_vector`. Evaluar recall@k, precisión, relevancia, latencia, cobertura de fuentes y controles de acceso. Para pequeñas colecciones, SQL/PySpark puede ser suficiente; para búsqueda repetida a escala, valorar un índice específico.

### 16.3 Agents, evaluación y Unity Gateway [O]

- Agents: construir herramientas de acceso controlado a SQL/documentos/modelos; limitar argumentos y permisos, registrar trazas y evaluar respuestas.
- MLflow Tracing: `mlflow.trace` como decorador compatible para instrumentar funciones; las integraciones y APIs de evaluación dependen de la versión. No guardar en trazas información sensible.
- Unity Gateway: revisar endpoints, políticas de uso, modelos permitidos, identidad, límites, auditoría y consumo. La gestión requiere roles autorizados; no existe un comando universal que habilite acceso.
- Model serving: inspeccionar endpoints y permisos mediante UI o `databricks serving-endpoints list --profile dev`, si se dispone de CLI y autorización.

```python
# S: ejemplo de trazado local de una función puramente sintética,
# solo en entorno MLflow autorizado y compatible.
# @mlflow.trace
# def herramienta_demo(texto):
#     return {"longitud": len(texto)}
# herramienta_demo("ejemplo ficticio")
```

---

## 17. Marketplace, Discover y otras áreas

| Área | Práctica recomendada | Restricción |
|---|---|---|
| Discover | Revisar recomendaciones y rutas a recursos | No confundir visibilidad con permisos |
| Marketplace | Examinar ficha, licencia, proveedor, requisitos de consumo | Solicitar aprobación antes de instalar/consumir datos |
| Data Ingestion | Identificar conectores, origen, destino, CDC/incremental | Credenciales y configuración gestionadas por equipo |
| Dashboards | Consultar datasets y granularidad; dashboard de sandbox | Revisar identidad de ejecución y sharing |
| Genie / espacios conversacionales (si habilitados) | Preguntar sobre tablas autorizadas y contrastar SQL | No asumir exactitud ni acceso a todas las fuentes |
| Apps (si habilitadas) | Aplicación propia conectada a recursos gobernados | Despliegue e identidad de aplicación autorizados |

Delta Sharing: los catálogos compartidos pueden ofrecer datos de solo lectura según configuración. No asumir permiso para copiarlos, modificarlos o entrenar modelos. La gestión de proveedores, shares y recipients no forma parte del rol lector habitual.

---

## 18. Aplicación a un repositorio existente

### 18.1 Estructura sugerida para un análisis de seguimiento comercial

```text
repo/
  ...                         # conservar estructura de proyecto existente
  notebooks/
    exploracion/
      01_inventario_fuentes.py
      02_eda_calidad.py
      03_eda_temporal.py
      04_features_experimentacion.py
  docs/
    inventario_fuentes.md
    decisiones_eda.md
```

Adaptar la propuesta a las convenciones del equipo. Las pruebas temporales personales pueden empezar fuera de Git si el procedimiento lo permite; trasladar a rama los notebooks reproducibles y revisados. No versionar resultados sensibles, exportaciones de clientes, credenciales ni artefactos grandes.

### 18.2 Notebook 01: inventario y lectura del código [L]

1. Identificar rama, commit y configuración del Job; documentar qué archivos ejecuta y con qué parámetros.
2. Localizar `spark.table`, `read.table`, `saveAsTable`, SQL `FROM`, `JOIN`, `MERGE`, `INSERT`, rutas de entrada/salida y referencias dinámicas.
3. Resolver los nombres con su catálogo y esquema efectivo, incluidos parámetros y configuraciones de entorno.
4. Inspeccionar objetos mediante `DESCRIBE TABLE`, `SHOW CREATE TABLE`, grants visibles y linaje.
5. Registrar qué acceso está comprobado, qué queda pendiente, granularidad prevista, dependencia upstream/downstream y dueño del dato.

```bash
# L: en terminal de repositorio autorizada; no volcar contenido a terceros.
git status --short
git log -1 --oneline
git grep -n -i -E 'saveAsTable|spark\.table|merge into|insert into|insert overwrite|from |join ' -- '*.py' '*.sql'
```

La búsqueda textual no resuelve SQL dinámico, imports, configuración YAML ni dependencias indirectas. Revisar resultados manualmente. Para vistas homónimas como `customer_360` en distintas capas, validar la ruta que efectivamente resuelve el código, no escoger arbitrariamente una de ellas.

```python
# L: introducir únicamente rutas completas ya confirmadas en el código.
fuentes = ["lab_ds.practica.lab_silver", "lab_ds.practica.lab_gold"]
for tabla in fuentes:
    try:
        info = spark.table(tabla)
        print(tabla, info.dtypes)
    except Exception as exc:
        # En entorno real no publicar mensajes que revelen rutas internas.
        print(tabla, type(exc).__name__)
```

Plantilla de inventario:

| Objeto completo | Tipo | Grano | Claves | Fuente | Destino | Acceso lectura | Frecuencia | Observaciones |
|---|---|---|---|---|---|---|---|---|
| lab_ds.practica.lab_silver | Delta | Operación | id | Bronze | Gold | Pendiente/verificado | Según job | Sintético |

### 18.3 Notebook 02 y siguientes: EDA y ML [L/S]

Primero, perfilado sin escrituras: tamaño aproximado si está disponible, filas en un rango acotado, columnas, nulos, duplicados, cardinalidad, distribución y cobertura temporal. Después, auditar joins y discrepancias entre medidas del modelo semántico y SQL. Validar definiciones con el responsable funcional antes de diseñar objetivos o features. Si el análisis necesita persistir muestras o snapshots, solicitar destino de sandbox y autorización explícita.

**Antes de ejecutar una ETL existente:** revisar si es incremental o full refresh, tabla destino, identidad Run as, parámetros, fecha de corte, concurrencia, impacto sobre Power BI y responsable de rollback. Si no está autorizado, limitarse a inspección de código y pruebas con datos sintéticos. No asumir que una nueva rama protege las tablas de producción.

---

## 19. Ejercicios y soluciones orientativas

### Ruta de estudio (10 sesiones, sin duración obligatoria)

| Sesión | Práctica | Resultado que debes poder explicar |
|---|---|---|
| 1 | Notebooks, compute y Git | Dónde se ejecuta cada lenguaje; rama ≠ entorno |
| 2 | Catalog y permisos | Nombre completo, tipo y acceso real |
| 3 | SQL EDA | Calidad, grano y cardinalidad |
| 4 | PySpark | Transformación vs acción, plan y memoria |
| 5 | Delta Lake | Snapshot, archivos activos e historial |
| 6 | DML, clone y CDF | Idempotencia, retención y cambios |
| 7 | ETL y Gold | Dependencias, refresco, reconciliación |
| 8 | Jobs y SQL BI | Identidad, compute, warehouse y diagnóstico |
| 9 | Features temporales | Point-in-time, leakage y snapshot |
| 10 | MLflow y scoring | Run, dataset, modelo, registro y seguimiento |

### Ejercicios

- **E1.** Lista los catálogos y los esquemas visibles; identifica una vista y una tabla Delta autorizadas. ¿Por qué no usar `DESCRIBE HISTORY` sobre una vista ordinaria?
- **E2.** Con el laboratorio recién creado, calcula el número de IDs distintos y localiza nulos, negativos y duplicados.
- **E3.** Compara un join izquierdo con un inner join de la sección 07. ¿Qué cliente se pierde?
- **E4.** Repite el perfilado SQL mediante PySpark. Compara los resultados y el plan, no solo el tiempo de una ejecución.
- **E5.** Compara `DESCRIBE DETAIL` e `HISTORY` antes y después de 9.3; verifica la versión inicial por time travel.
- **E6.** Repite el MERGE de 9.4 sin cambiar la fuente y comprueba el número de filas.
- **E7.** Clona Silver, modifica solo Silver y consulta el clon antes y después de reclonar. ¿Existe sincronización automática?
- **E8.** Activa CDF, anota la versión y detecta preimage y postimage del UPDATE posterior.
- **E9.** Contrasta Gold y Silver antes y después de 10.2. ¿Se actualiza Power BI automáticamente?
- **E10.** Diseña una variable de suma de importes de los siete días anteriores, sin incluir el día de predicción. Distingue días y observaciones.
- **E11.** Ejecuta el ejemplo MLflow con `alpha=1.0` y luego `alpha=10.0` como demostración de tracking. Para seleccionar un hiperparámetro real, usa validación independiente y no el test de ese ejemplo.
- **E12.** Inspecciona un Job sin lanzarlo: código, Run as, tareas, compute, parámetros y tablas de destino.

### Soluciones / criterios de comprobación

| Ejercicio | Comprobación esperada |
|---|---|
| E1 | Vista = consulta; historial corresponde a tablas Delta compatibles, no a una vista ordinaria |
| E2 | 9 filas, 8 IDs únicos, 1 nulo de importe, 1 negativo, ID 6 duplicado |
| E3 | Cliente 104 sin segmento; left conserva sus filas, inner las descarta |
| E4 | Totales y perfiles equivalentes con las mismas reglas; planes pueden variar |
| E5 | Silver inicial 6 filas y 700; tras 9.3, 6 filas y 750; no predecir `numFiles` |
| E6 | 7 filas y 825, tras 9.3 + 9.4; repetir MERGE no duplica |
| E7 | Clon conserva 90 para id=9; Silver tiene 95; tras reclonar, destino 95 |
| E8 | UPDATE de id=2: 130 a 140; cambios desde activación según retención |
| E9 | Gold inicial suma 700; tras 9.3–9.6, Silver suma 840 y Gold refrescado suma 840; Power BI depende del modo |
| E10 | `rangeBetween(-7, -1)` sobre días numéricos o calendario diario equivalente |
| E11 | Dos runs con sus parámetros y métricas, sin necesidad de registrar endpoint |
| E12 | Ficha del Job con fuente Git, identidad, destino e impacto; ninguna escritura |

Las cifras presuponen ejecutar el camino principal en orden, sin restauraciones ni mutaciones opcionales adicionales. Si repites INSERT o DELETE, usa otro esquema de laboratorio para recuperar el estado inicial. No limpiar tablas compartidas automáticamente; solicita el procedimiento de retirada de recursos al equipo.

---

## 20. Chuleta y diagnóstico de errores

### Comandos imprescindibles por objetivo

| Objetivo | SQL | PySpark / herramienta |
|---|---|---|
| Contexto | `SELECT current_user(), current_catalog(), current_schema()` | `spark.catalog.currentCatalog()` |
| Inventario | `SHOW CATALOGS`, `SHOW SCHEMAS`, `SHOW TABLES`, `SHOW VIEWS` | `spark.catalog.listTables()` |
| Esquema | `DESCRIBE TABLE EXTENDED` | `df.printSchema()` |
| Definición | `SHOW CREATE TABLE` | Catalog Explorer |
| Acceso | `SHOW GRANTS` | UI permisos |
| Vista previa | `SELECT ... LIMIT 10` | `df.limit(10)` |
| Perfil | `COUNT`, `COUNT_IF`, `PERCENTILE_APPROX` | `summary`, `agg`, `approxQuantile` |
| Cardinalidad | `GROUP BY ... HAVING COUNT(*) > 1` | `groupBy().count()` |
| Cruce | `LEFT JOIN`, `LEFT ANTI JOIN` | `join` |
| Temporal | `LAG`, `OVER` | `Window`, `lag` |
| Plan | `EXPLAIN FORMATTED` | `df.explain("formatted")` |
| Estado Delta | `DESCRIBE DETAIL` | `DeltaTable.detail()` si compatible |
| Historial | `DESCRIBE HISTORY` | `DeltaTable.history()` |
| Snapshot | `VERSION AS OF` | `read.option("versionAsOf", v)` |
| Actualización | `MERGE`, `UPDATE` | `DeltaTable.merge`, `update` |
| Clon | `DEEP CLONE`, `SHALLOW CLONE` | SQL |
| Incremental | `table_changes` | `readChangeFeed` |
| Mantenimiento | `OPTIMIZE`, `VACUUM ... DRY RUN` | UI/SQL con autorización |
| Orquestación | — | Jobs UI, `databricks jobs get` |
| Tracking | — | `mlflow.start_run`, `log_metrics` |
| Registro | — | `mlflow.register_model` |
| Feature Store | — | `FeatureEngineeringClient` |

### Errores habituales

| Síntoma | Causa a investigar | Acción segura |
|---|---|---|
| `TABLE_OR_VIEW_NOT_FOUND` | Catálogo/esquema incorrecto, contexto distinto, visibilidad | Nombre completo, Catalog Explorer, confirmar con responsable |
| `PERMISSION_DENIED` / `INSUFFICIENT_PRIVILEGES` | Falta de permiso, identidad o modo de acceso | Solicitar rol autorizado, no cambiar identidad |
| `UNRESOLVED_COLUMN` | Columna renombrada, alias o esquema distinto | `DESCRIBE TABLE`, revisar SQL |
| `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE` | Más de una coincidencia fuente para destino | Auditar clave y deduplicar determinísticamente |
| `FileNotFoundException` en time travel | Archivos retirados, retención o almacenamiento | Revisar historial, retención y responsable |
| `OutOfMemoryError` | Datos al driver, broadcast grande, shuffle o skew | Reducir muestra, proyectar, inspeccionar plan |
| API no soportada | Serverless, Spark Connect, DBR o modo de acceso | Consultar matriz de compatibilidad; no sortear política |
| Git authentication failed | Token/SSO/allowlist/credenciales | Revisar Git Integration y solicitar acceso |
| Job funciona, notebook no | Run as, compute, parámetros o entorno distintos | Comparar identidades y configuraciones |
| Warehouse inaccesible | Falta CAN USE, estado o política | Consultar propietario; no iniciar recursos sin permiso |

---

## 21. Documentación y límites de la guía

Referencias oficiales de Azure Databricks consultadas para contrastar áreas y comandos (8 de diciembre de 2026):

- [Referencia SQL completa (español)](https://learn.microsoft.com/es-es/azure/databricks/sql/language-manual/)
- [Desarrollo de notebooks y magics](https://learn.microsoft.com/en-us/azure/databricks/notebooks/notebooks-code)
- [Databricks Utilities: dbutils](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/databricks-utils)
- [Limitaciones de serverless](https://learn.microsoft.com/en-us/azure/databricks/compute/serverless/limitations)
- [Git folders](https://learn.microsoft.com/en-us/azure/databricks/repos/git-operations-with-repos)
- [CLI de Databricks](https://learn.microsoft.com/es-es/azure/databricks/dev-tools/cli/commands)
- [Explorar objetos de base de datos](https://learn.microsoft.com/es-es/azure/databricks/discover/database-objects)
- [Information schema](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/sql-ref-information-schema)
- [SHOW GRANTS](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/security-show-grant)
- [Historial y time travel Delta](https://learn.microsoft.com/en-us/azure/databricks/tables/history)
- [Clonación de tablas](https://learn.microsoft.com/en-us/azure/databricks/delta/clone)
- [Change Data Feed](https://learn.microsoft.com/en-us/azure/databricks/delta/delta-change-data-feed)
- [VACUUM](https://learn.microsoft.com/en-us/azure/databricks/delta/vacuum)
- [OPTIMIZE](https://learn.microsoft.com/en-us/azure/databricks/tables/operations/optimize)
- [Liquid clustering](https://learn.microsoft.com/en-us/azure/databricks/delta/clustering)
- [Tutoriales Lakeflow pipelines](https://learn.microsoft.com/en-us/azure/databricks/ldp/tutorials)
- [Código SQL de pipelines](https://learn.microsoft.com/en-us/azure/databricks/ldp/developer/sql-dev)
- [Uso de Git en Jobs](https://learn.microsoft.com/en-us/azure/databricks/jobs/git)
- [Ejemplos de bundles](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/bundles/examples)
- [System tables de Jobs](https://learn.microsoft.com/en-us/azure/databricks/admin/system-tables/jobs)
- [Feature Store](https://learn.microsoft.com/en-us/azure/databricks/machine-learning/feature-store/)
- [Point-in-time joins](https://learn.microsoft.com/en-us/azure/databricks/machine-learning/feature-store/time-series)
- [Entrenar modelos con feature tables](https://learn.microsoft.com/en-us/azure/databricks/machine-learning/feature-store/train-models-with-feature-store)
- [Feature Views](https://learn.microsoft.com/en-us/azure/databricks/machine-learning/feature-store/declarative-apis)
- [Primer modelo ML con Databricks](https://learn.microsoft.com/en-us/azure/databricks/getting-started/ml-get-started)
- [AI Search](https://learn.microsoft.com/en-us/azure/databricks/ai-search/ai-search)
- [Consultar índices de AI Search](https://learn.microsoft.com/en-us/azure/databricks/ai-search/query-ai-search)
- [AI Function ai_query](https://learn.microsoft.com/en-us/azure/databricks/large-language-models/ai-query)

**Alcance y validación:** se ha tomado como referencia el conjunto de 20 capturas aportadas y el flujo de análisis de un repositorio existente. No se ha conectado al workspace corporativo ni ejecutado los ejemplos contra un runtime Databricks real. Los comandos dependen de versiones, región, modo de acceso, políticas y permisos; las funciones recientes, SDK y CLI requieren comprobación local. Las cifras del laboratorio son resultados teóricos verificables a partir de sus datos sintéticos. No es un catálogo exhaustivo de toda la API ni un manual de administración. La estructura de 21 capítulos y los datos de laboratorio son decisiones didácticas, no instrucciones de la organización.
