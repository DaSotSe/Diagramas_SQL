# Azure Databricks — Manual teórico y referencia de comandos

**SQL · Delta Lake · Unity Catalog · Notebooks · PySpark · Álgebra vectorial**  
Edición: 8 de diciembre de 2026 | Enfoque: Data Scientist y analista técnico

> Este documento es un manual de consulta y estudio, no un guion de laboratorio. Explica qué hace cada instrucción, cómo se interpreta su sintaxis, qué modifica, cuándo conviene utilizarla y cómo combinarla con otras. Los ejemplos son independientes salvo cuando se indica una dependencia. Se presupone Azure Databricks con Delta Lake; se señalan diferencias con Hive Metastore y dependencias del Runtime.

## Índice

- [0. Modelo mental y convenciones](#0-modelo-mental-y-convenciones)
- [A. Comandos para cuadernos](#a-comandos-para-cuadernos)
- [B. Creación de tablas e inserción](#b-creación-de-tablas-e-inserción)
- [C. Exploración, historial y mantenimiento de tablas](#c-exploración-historial-y-mantenimiento-de-tablas)
- [D. Bases de datos, esquemas, clonación y vistas](#d-bases-de-datos-esquemas-clonación-y-vistas)
- [E. Operaciones vectoriales y NumPy](#e-operaciones-vectoriales-y-numpy)
- [F. Referencia rápida para el trabajo cotidiano](#f-referencia-rápida-para-el-trabajo-cotidiano)
- [G. Documentación oficial](#g-documentación-oficial)

## 0. Modelo mental y convenciones

### 0.1. Qué se está manipulando realmente

| Capa | Objeto | Función | Ejemplo |
|---|---|---|---|
| Gobierno | Metastore de Unity Catalog | Registro central de objetos y permisos | Metastore asignado al workspace |
| Organización | Catálogo | Agrupa esquemas | `sandbox` |
| Organización | Esquema (database) | Agrupa tablas, vistas, funciones y otros objetos | `analitica` |
| Lógica | Tabla | Datos con esquema y, en Delta, estado transaccional | `sandbox.analitica.ventas` |
| Lógica | Vista | Consulta guardada que expone un resultado | `sandbox.analitica.v_ventas` |
| Física | Archivos de datos | Habitualmente Parquet para Delta | `part-....parquet` |
| Física/lógica | `_delta_log` | Registro de acciones y checkpoints que reconstruyen snapshots | `00000000000000000000.json` |
| Ejecución | Compute | Recursos que ejecutan operaciones | Compute clásico, serverless, SQL warehouse |

Una tabla Delta no es un único archivo Parquet ni una carpeta que deba leerse indiscriminadamente. Es un conjunto de archivos y metadatos cuyo estado válido se determina mediante el registro Delta. El catálogo registra el objeto, su identidad, su localización y su gobierno; Spark y Delta ejecutan el acceso a su contenido.

```text
Unity Catalog: catálogo → esquema → tabla
                                  │
                                  ▼
                     almacenamiento de objetos
                        ├── archivos Parquet
                        └── _delta_log/
                            ├── commits JSON (según implementación)
                            └── checkpoints
```

En Unity Catalog se usa normalmente el identificador de tres niveles `catalogo.esquema.tabla`. En el Hive Metastore tradicional se usaba `database.tabla`; en Databricks también puede identificarse como `hive_metastore.database.tabla`.

### 0.2. Convenciones de sintaxis

- `MAYÚSCULAS`: palabras clave SQL; normalmente no distinguen mayúsculas de minúsculas.
- `nombre_tabla`, `ruta`, `consulta`: elementos que hay que sustituir.
- `[ ... ]`: parte opcional de una gramática, no se escriben los corchetes.
- `{ A | B }`: alternativas mutuamente excluyentes, no se escriben las llaves.
- `...`: repetición o fragmento omitido; no es código ejecutable.
- `'texto'`: literal SQL; `DATE '2026-01-01'` y `TIMESTAMP '2026-01-01 10:00:00'`: literales tipados.
- `` `nombre con espacios` ``: identificador delimitado. En nombres multinivel delimitar cada componente cuando sea necesario.
- `sandbox.analitica`: nombres ficticios que deben sustituirse por un catálogo y esquema autorizados. No se presupone que existan.

| Etiqueta | Implicación |
|---|---|
| LECTURA | No cambia los datos de la tabla, aunque puede consumir compute o revelar metadatos sensibles. |
| ESCRITURA | Crea objetos, añade registros o cambia el estado de una tabla. |
| MANTENIMIENTO | Puede reescribir muchos archivos y consumir recursos; requiere coordinación. |
| DESTRUCTIVO | Puede eliminar datos u objetos, o comprometer la recuperación. |

Los bloques `sql` se ejecutan en una celda SQL (añade `%sql` como primera línea si el cuaderno es Python). Los bloques `python` se ejecutan en una celda Python. Los bloques `text` ilustran sintaxis o salidas. No introduzcas `%sql` dentro de `spark.sql()` ni en el editor de SQL Warehouse. Los ejemplos `abfss://...` son marcadores de rutas Azure, no destinos reales.

### 0.3. Comprobar contexto antes de operar

```sql
SELECT current_catalog() AS catalogo,
       current_schema() AS esquema,
       current_user() AS usuario;
SHOW CATALOGS;
SHOW SCHEMAS IN sandbox;
SHOW TABLES IN sandbox.analitica;
```

```python
import sys
print(sys.version)
print(spark.version)  # versión de Apache Spark, no equivale al DBR
```

La versión de Databricks Runtime (DBR) y el modo de acceso deben consultarse en la configuración del compute; en serverless y SQL warehouses se comprueba la versión/canal y las capacidades disponibles. No deduzcas que una función está disponible únicamente a partir de `spark.version`.

`USE CATALOG` y `USE SCHEMA` cambian el contexto de la sesión, no los datos. En código productivo, emplea nombres completos y parámetros validados. Para leer una tabla Unity Catalog suelen ser necesarios `USE CATALOG`, `USE SCHEMA` y `SELECT`; para escribir, además `MODIFY` según operación; para crear, `CREATE TABLE` en el esquema y los permisos de uso. La gestión de objetos, ubicaciones o grants puede requerir propiedad u otros privilegios. El acceso a un notebook o repositorio Git no concede acceso a las tablas.

---

# A. Comandos para cuadernos

## A.1. Comandos mágicos de lenguaje: `%python`, `%sql`, `%scala`, `%r`

**Naturaleza:** directivas de celda de Databricks. No son operadores SQL ni funciones Python. Cada notebook tiene un lenguaje predeterminado; la magia selecciona el intérprete de una celda concreta. Solo una directiva de celda por celda, en su primera línea.

```text
%python
```
```python
from pyspark.sql import functions as F
df = spark.table("sandbox.analitica.ventas")
display(df.limit(20))
```

```text
%sql
SELECT categoria, SUM(importe) AS total
FROM sandbox.analitica.ventas
GROUP BY categoria;
```

```text
%scala
val df = spark.table("sandbox.analitica.ventas")
df.show(5)
```

```text
%r
x <- c(1, 2, 3)
mean(x)
```

No existe un comando literal `%Lenguaje`: se sustituye por el nombre del lenguaje. R y Scala dependen del modo de acceso, Runtime y compute; serverless no equivale a un clúster clásico multilenguaje. PySpark se ejecuta en `%python`, no hay una magia `%pyspark`. SQL y PySpark son interfaces de Spark que pueden generar planes equivalentes. NumPy y pandas, en cambio, operan normalmente dentro del proceso Python, salvo uso explícito de operaciones distribuidas.

**Compartición entre lenguajes:** las variables Python y Scala no se convierten automáticamente entre intérpretes. Para pasar datos tabulares utiliza una vista temporal si comparten sesión compatible, o una tabla Delta para persistencia. En notebooks que soportan esta función, `_sqldf` contiene el resultado de la última celda SQL para consumirlo desde Python; puede ser sustituido por la siguiente consulta y no está disponible en todos los tipos de compute.

```python
# Celda Python
ventas = spark.table("sandbox.analitica.ventas")
ventas.createOrReplaceTempView("tmp_ventas")
```
```sql
SELECT COUNT(*) FROM tmp_ventas;
```

**Recomendación:** SQL para inspección, joins y agregaciones legibles; PySpark para flujos parametrizados y lógica distribuida; Python/NumPy para algoritmos numéricos locales. No cambies de lenguaje solamente por preferencia si ello obliga a materializar datos innecesariamente.

## A.2. `%md`: documentación del notebook

```text
%md
# Análisis de calidad
**Objetivo:** comprobar duplicados y nulos.
- Fuente: tabla Silver.
- Grano esperado: una fila por transacción.
```

`%md` renderiza Markdown. No ejecuta SQL, Python ni código de un bloque cercado. Admite títulos, enlaces, listas, tablas y bloques de código de acuerdo con el renderizador del notebook. La interfaz también permite seleccionar una celda Markdown directamente. Úsalo para documentar hipótesis, grano, filtros temporales, versiones de entrada, decisiones y limitaciones. Evita guardar credenciales, datos de clientes y resultados sensibles en Markdown o salidas del notebook.

## A.3. `%run`: ejecución e inclusión de otro notebook

```text
%run ./utilidades
```
```text
%run /Workspace/Users/usuario@ejemplo.com/proyecto/configuracion
```

El comando ocupa su propia celda. La ruta relativa se resuelve respecto al notebook que invoca; el formato de ruta absoluta depende de la ubicación del objeto. Si la ruta contiene espacios, usa comillas. Ejecuta las celdas del notebook referenciado en línea y permite utilizar sus definiciones en el contexto del llamador (según lenguaje). No es una simple importación de funciones: también ejecuta instrucciones de nivel superior, escrituras, consultas e instalaciones que contenga.

Si el notebook destino define widgets, se pueden proporcionar valores con la forma:

```text
%run ./configuracion $entorno="dev"
```

**Diferencias con otros mecanismos:**

| Mecanismo | Qué hace | Cuándo conviene |
|---|---|---|
| `%run` | Ejecuta otro notebook en línea | Reutilizar utilidades pequeñas y configuraciones de notebooks existentes |
| `import paquete.modulo` | Carga módulos Python, con su caché de importación | Código mantenible, funciones testeables, repos Git |
| `dbutils.notebook.run()` | Ejecuta un notebook como trabajo efímero y devuelve un string | Orquestación dinámica cuando no encaja en Jobs |
| Lakeflow Jobs | Orquesta tareas con dependencias, parámetros, logs y reintentos | ETL y procesos recurrentes/productivos |

```python
# El notebook hijo debe aceptar el widget fecha y puede devolver un string.
resultado = dbutils.notebook.run("./proceso", 600, {"fecha": "2026-12-01"})
print(resultado)
# En el hijo: dbutils.notebook.exit("OK")
```

El segundo parámetro es timeout en segundos (0 significa sin límite explícito de ese parámetro, sujeto a límites del servicio). Los argumentos y retorno son cadenas; para estructuras pequeñas se puede usar JSON. No se heredan las variables como con `%run`. No utilices `%run` para lanzar notebooks que desconozcas en producción: revisa primero su código y efectos.

## A.4. `%fs`: operaciones sobre el sistema de archivos

**Naturaleza:** interfaz abreviada a utilidades `dbutils.fs`. No ejecuta SQL ni es un shell Linux completo. Con volúmenes Unity Catalog, utiliza rutas `/Volumes/<catalogo>/<esquema>/<volumen>/...`.

| Comando | Equivalente Python | Finalidad |
|---|---|---|
| `%fs ls /Volumes/sandbox/analitica/docs` | `dbutils.fs.ls(ruta)` | Listar archivos y subdirectorios |
| `%fs head /Volumes/sandbox/analitica/docs/info.json` | `dbutils.fs.head(ruta, 4096)` | Leer el principio de un fichero de texto |
| `%fs mkdirs /Volumes/sandbox/analitica/docs/nuevo` | `dbutils.fs.mkdirs(ruta)` | Crear directorios |
| `%fs cp ...` | `dbutils.fs.cp(origen, destino, recurse=False)` | Copiar archivos |
| `%fs mv ...` | `dbutils.fs.mv(origen, destino, recurse=False)` | Mover archivos; puede implicar copia y borrado |
| `%fs rm ...` | `dbutils.fs.rm(ruta, recurse=False)` | Eliminar archivos; destructivo |
| `%fs put ...` | `dbutils.fs.put(ruta, contenido, overwrite=False)` | Escribir un fichero de texto |

```python
ruta = "/Volumes/sandbox/analitica/docs"
for f in dbutils.fs.ls(ruta):
    print(f.name, f.size, f.path)
```

`ls` no es recursivo por defecto. `head` devuelve hasta el número de bytes solicitado como texto UTF-8 (65536 bytes por defecto); no equivale a `SELECT ... LIMIT`. No lo uses sobre Parquet binario. `put`, `rm`, `mv` y `cp` requieren permisos de escritura apropiados. En Unity Catalog se recomienda usar Volumes para archivos no tabulares y tablas por nombre para datos gobernados; DBFS root y mounts son mecanismos heredados. No intentes gestionar a mano archivos físicos de una tabla Delta mediante `rm`, `mv` o `put`.

## A.5. `dbutils.help()` y módulos de utilidades

El nombre correcto es `dbutils.help()` (minúsculas, sin `t`). `dbutils` es un objeto disponible en notebooks compatibles; no es un comando SQL.

```python
dbutils.help()
dbutils.fs.help()
dbutils.fs.help("ls")
dbutils.fs.help("head")
dbutils.notebook.help("run")
dbutils.widgets.help()
```

| Módulo | Métodos frecuentes | Uso |
|---|---|---|
| `fs` | `ls`, `head`, `cp`, `mkdirs`, `rm`, `put` | Archivos y volúmenes |
| `widgets` | `text`, `dropdown`, `get`, `getAll`, `remove` | Parámetros de notebook |
| `notebook` | `run`, `exit` | Invocación y retorno |
| `secrets` | `get`, `list`, `listScopes` | Acceso a secretos con ACL |
| `jobs.taskValues` | `set`, `get` | Pasar valores pequeños entre tareas de Jobs |
| `library` | `restartPython` | Reiniciar proceso Python, si compatible |

Algunos módulos o métodos dependen del entorno. No imprimas secretos ni los copies a notebooks de documentación; el enmascaramiento no sustituye controles de acceso.

### Widgets: parámetros en el trabajo diario

```python
dbutils.widgets.text("fecha_desde", "2026-01-01")
dbutils.widgets.dropdown("capa", "silver", ["bronze", "silver", "gold"])
fecha = dbutils.widgets.get("fecha_desde")
```

```sql
-- En notebooks que admiten marcadores de parámetros de widgets
SELECT * FROM sandbox.analitica.ventas
WHERE fecha >= CAST(:fecha_desde AS DATE);
```

```python
# Spark SQL con parámetros, en versiones compatibles
from datetime import date
fecha_valida = date.fromisoformat(fecha)
df = spark.sql("SELECT * FROM sandbox.analitica.ventas WHERE fecha >= :f",
               args={"f": fecha_valida})
```

Los parámetros se usan para valores; los identificadores requieren mecanismos específicos como `IDENTIFIER()` en versiones compatibles o una lista blanca de nombres. Evita concatenar entrada de usuario en SQL. Los widgets son strings y deben validarse/castearse. Los marcadores de widgets modernos se documentan para DBR 15.2+; sintaxis heredadas pueden diferir.

## A.6. Otros comandos mágicos y herramientas de celda

| Comando | Función | Recomendación |
|---|---|---|
| `%sh` | Ejecuta comandos shell en el driver, no en cada worker | Inspeccionar archivos locales y entorno; no administrar infraestructura corporativa sin autorización |
| `%pip` | Instala dependencias Python de ámbito notebook | Fijar versiones y ejecutar al principio; usar repositorios aprobados |
| `%time` / `%%time` | Medición IPython de línea/celda si soportada | Medidas exploratorias, no benchmark definitivo |
| `%timeit` / `%%timeit` | Repite código para medir tiempo si soportada | Solo funciones sin efectos secundarios; nunca DML ni llamadas facturables |
| `?` / `help(objeto)` | Ayuda interactiva Python/IPython | Ver firma y documentación del entorno instalado |

```text
%sh
pwd
ls -lah /tmp
```
```text
%pip install paquete==1.2.3
```

El nombre de paquete anterior es ilustrativo. Las dependencias instaladas con `%pip` no necesariamente sobreviven a nuevas sesiones; no sustituyen la definición reproducible de dependencias del proyecto. Desde DBR 13.0, `%pip` no reinicia automáticamente Python; si hace falta, `dbutils.library.restartPython()` en otra celda reinicia el estado de variables. No instales librerías sin autorización en entornos restringidos.

```python
# Herramientas habituales que NO son magias
print(df.schema.simpleString())
df.printSchema()
df.explain("formatted")
display(df.limit(50))
```

Spark es perezoso: medir `df.filter(...)` mide construcción del plan, no la ejecución. Para medir una acción real se necesita, por ejemplo, `count()` o una materialización controlada; los resultados dependen de caché, arranque de compute, datos y optimizaciones. `display`, `show`, `count`, `collect` desencadenan trabajo; `collect()` y `toPandas()` pueden agotar memoria del driver.

---

# B. Creación de tablas e inserción

## B.1. `CREATE TABLE`: definición del contrato de datos

**Tipo:** DDL / ESCRITURA. Registra una tabla y establece su esquema, formato, localización y propiedades. Para Delta, si se crea una tabla vacía nueva se inicializa su estado transaccional. `CREATE TABLE` no equivale a insertar filas.

### Sintaxis esencial

```text
CREATE [ OR REPLACE ] TABLE [ IF NOT EXISTS ] nombre
  (columna tipo [NOT NULL] [COMMENT 'texto'], ...)
  [USING formato]
  [PARTITIONED BY (columna, ...)]
  [LOCATION 'ruta']
  [COMMENT 'texto']
  [TBLPROPERTIES ('clave' = 'valor', ...)];
```

Es una gramática simplificada: `OR REPLACE` e `IF NOT EXISTS` no se combinan. `CLUSTER BY` es alternativa a particionado estático para Delta y se explica en D.4. `REPLACE` está soportado para determinados formatos (entre ellos Delta); reemplaza la definición/contenido de la tabla, no es un comando de evolución de esquema inocuo.

```sql
CREATE TABLE IF NOT EXISTS sandbox.analitica.ventas (
    venta_id BIGINT NOT NULL COMMENT 'Identificador de la transacción',
    fecha DATE NOT NULL,
    categoria STRING,
    importe DECIMAL(18,2) NOT NULL,
    cantidad INT,
    fecha_carga TIMESTAMP
)
USING DELTA
COMMENT 'Ventas a grano de transacción';
```

| Tipo | Significado y uso |
|---|---|
| `INT`, `BIGINT` | Enteros; BIGINT para IDs y contadores de mayor rango |
| `DECIMAL(p,s)` | Decimal de precisión fija: importes monetarios; p total de dígitos, s decimales |
| `FLOAT`, `DOUBLE` | Coma flotante; adecuados para medidas, embeddings y estadística, no importes exactos |
| `STRING` | Texto, identificadores alfanuméricos |
| `DATE`, `TIMESTAMP` | Día o instante temporal; considerar zona de sesión para timestamps |
| `BOOLEAN` | Indicadores lógicos |
| `ARRAY<FLOAT>` | Vector denso de dimensiones numéricas; no impone longitud por sí solo |
| `STRUCT<...>`, `MAP<K,V>` | Datos compuestos o clave-valor |

`NOT NULL` es una restricción real, no un comentario. `COMMENT` facilita descubrimiento y documentación. `USING DELTA` explicita el formato aunque Delta sea el valor habitual por defecto de Databricks. `IF NOT EXISTS` evita error por existencia; **no verifica que la tabla que ya existía tenga el esquema deseado**.

### Tabla administrada frente a externa

```sql
-- Administrada: sin LOCATION explícito.
CREATE TABLE sandbox.analitica.productos (
    producto_id BIGINT, nombre STRING
) USING DELTA;
```
```sql
-- Externa: la ruta debe estar autorizada y ser adecuada para tablas.
CREATE TABLE sandbox.analitica.productos_ext (
    producto_id BIGINT, nombre STRING
) USING DELTA
LOCATION 'abfss://datos@cuenta.dfs.core.windows.net/tablas/productos';
```

La administrada delega la ubicación física y ciclo de vida al catálogo. La externa registra datos en una ubicación elegida; el propietario del almacenamiento conserva responsabilidad sobre los archivos. `DROP TABLE` se comporta de manera distinta (C.8). En Unity Catalog, una ruta externa debe pertenecer a una external location apropiada, no solaparse con ubicaciones prohibidas y contar con privilegios requeridos.

Si ya existe una tabla Delta física válida en esa ruta, se puede registrar sin declarar columnas:

```sql
CREATE TABLE sandbox.analitica.productos_registrados
USING DELTA
LOCATION 'abfss://datos@cuenta.dfs.core.windows.net/tablas/productos_existentes';
```

En ese caso el esquema procede del Delta existente, no de una inferencia arbitraria sobre Parquet. No crees registros duplicados sobre la misma ruta ni asumas que `CREATE TABLE ... LOCATION` importa/copía datos; normalmente los referencia. Evita escribir directamente en rutas de tablas administradas por Unity Catalog.

### Alternativa PySpark

```python
from pyspark.sql.types import StructType, StructField, LongType, StringType
schema = StructType([
    StructField("producto_id", LongType(), False),
    StructField("nombre", StringType(), True),
])
vacio = spark.createDataFrame([], schema)
vacio.write.format("delta").mode("errorifexists").saveAsTable(
    "sandbox.analitica.productos_python"
)
```

`saveAsTable` registra una tabla; `save(ruta)` escribe por ruta y no implica registro en catálogo. Para contratos de datos complejos, comentarios, constraints y propiedades, DDL explícito suele ser más claro. No confundir esquema de DataFrame (`StructType`) con esquema de catálogo (`catalogo.esquema`).

## B.2. `INSERT INTO ... VALUES`: añadir registros

**Tipo:** DML / ESCRITURA. Añade filas a una tabla existente. No borra filas anteriores. Una inserción Delta exitosa se registra de forma transaccional, y normalmente genera una nueva versión de la tabla.

```text
INSERT INTO [TABLE] nombre_tabla [(columna1, columna2, ...)]
VALUES (valor1, valor2, ...), (valor1, valor2, ...);
```

Lo situado entre paréntesis tras la tabla es la **lista de columnas destino**, no un esquema de tipos ni el nombre del database. Este último se incluye en el identificador de la tabla.

```sql
INSERT INTO sandbox.analitica.ventas
    (venta_id, fecha, categoria, importe, cantidad, fecha_carga)
VALUES
    (101, DATE '2026-12-01', 'A', 125.50, 2, CURRENT_TIMESTAMP()),
    (102, DATE '2026-12-02', 'B', 70.00, 1, CURRENT_TIMESTAMP());
```

El número y orden de valores debe corresponder a las columnas enumeradas; los tipos deben ser compatibles. Las columnas omitidas se resuelven según defaults/nulabilidad y soporte de la versión; si no existe un valor válido, la inserción falla. Las columnas generadas o identity tienen reglas propias. Sin lista de columnas se depende del orden de la tabla, lo cual es más frágil frente a cambios de esquema.

### Inserción a partir de una consulta

```sql
INSERT INTO sandbox.analitica.ventas
    (venta_id, fecha, categoria, importe, cantidad, fecha_carga)
SELECT id, fecha_operacion, familia, CAST(total AS DECIMAL(18,2)),
       unidades, current_timestamp()
FROM sandbox.analitica.ventas_staging;
```

```sql
-- Variante por nombre, en motores compatibles; los alias deben coincidir.
INSERT INTO sandbox.analitica.ventas BY NAME
SELECT id AS venta_id, fecha_operacion AS fecha, familia AS categoria,
       CAST(total AS DECIMAL(18,2)) AS importe, unidades AS cantidad,
       current_timestamp() AS fecha_carga
FROM sandbox.analitica.ventas_staging;
```

`VALUES` es apropiado para pruebas, tablas pequeñas de configuración o códigos de referencia. Para lotes utiliza `INSERT ... SELECT` o escritura DataFrame. Reejecutar `INSERT INTO` puede duplicar datos; Delta no deduplica por clave automáticamente.

```python
# Escritura append de un DataFrame previamente validado.
(df.write.format("delta").mode("append")
   .saveAsTable("sandbox.analitica.ventas"))
```

`saveAsTable` en append resuelve columnas por nombre; `insertInto` utiliza posición. Asegura que tipos, nombres y columnas coinciden antes de escribir. No habilites evolución de esquema globalmente para resolver errores sin comprender el contrato.

### Comparación con otras operaciones de escritura

| Instrucción | Efecto | Uso recomendado |
|---|---|---|
| `INSERT INTO` | Añade filas | Eventos nuevos, cargas append-only |
| `INSERT OVERWRITE` | Sustituye datos dentro del alcance indicado (toda tabla si no hay delimitación) | Recálculo completo controlado |
| `UPDATE ... WHERE` | Modifica filas que cumplen un predicado | Correcciones puntuales |
| `DELETE ... WHERE` | Elimina filas lógicamente | Depuración autorizada |
| `MERGE INTO` | Combina inserción, actualización y, opcionalmente, borrado | Upsert idempotente por clave si fuente y lógica son correctas |
| `CREATE OR REPLACE TABLE ... AS SELECT` | Sustituye tabla/definición con el resultado | Reconstrucción controlada de dataset |

Ejemplo de uso diario de `MERGE` (complemento a la inserción):

```sql
MERGE INTO sandbox.analitica.ventas AS t
USING sandbox.analitica.ventas_staging_validada AS s
ON t.venta_id = s.venta_id
WHEN MATCHED THEN UPDATE SET
    t.importe = s.importe, t.cantidad = s.cantidad,
    t.fecha_carga = s.fecha_carga
WHEN NOT MATCHED THEN INSERT
    (venta_id, fecha, categoria, importe, cantidad, fecha_carga)
VALUES (s.venta_id, s.fecha, s.categoria, s.importe, s.cantidad, s.fecha_carga);
```

Debe existir una regla determinista para deduplicar la fuente por `venta_id`; varias filas fuente coincidentes pueden causar error o resultados no deseados. Revisa cuántas filas se modificarán, si la clave es realmente única y la política temporal de actualizaciones. Escribir explícitamente las columnas evita sorpresas con `UPDATE SET *` e `INSERT *`.

---

# C. Exploración, historial y mantenimiento de tablas

## C.0. Fundamento: archivos, transacciones y snapshots de Delta Lake

Para comprender los comandos de esta sección es necesario separar cuatro conceptos:

1. **Versión:** número entero de un commit confirmado de Delta. Una tabla recién creada normalmente comienza en versión 0.
2. **Snapshot:** estado lógico de una tabla en una versión: esquema, propiedades, protocolo y archivos activos (incluidas las referencias de deletion vectors cuando proceda).
3. **Archivo activo:** archivo que forma parte del snapshot consultado. El archivo puede contener filas lógicamente eliminadas mediante un deletion vector.
4. **Archivo físico existente:** archivo que todavía existe en almacenamiento; puede ser activo, obsoleto, auxiliar, no registrado o fruto de una escritura no confirmada.

Delta utiliza un modelo de transacciones ACID con control optimista de concurrencia. Una escritura prepara cambios, comprueba conflictos y confirma acciones en el log. El lector reconstruye un snapshot coherente; no lee todos los Parquet que encuentra en la carpeta. Checkpoints periódicos reducen el coste de reconstruir el estado desde los commits. Los mecanismos modernos de catálogo y commits pueden introducir estructuras adicionales; no se debe depender de que cada detalle interno se exponga siempre como un JSON de acceso directo.

Ejemplo conceptual, suponiendo que las operaciones reescriben archivos y aún no se ha ejecutado VACUUM:

| Versión | Operación | Acciones conceptuales | Archivos activos | Archivos de datos físicos |
|---|---|---|---|---|
| 0 | CREATE TABLE vacía | Metadata, protocol | ninguno | ninguno |
| 1 | INSERT | add A | A | A |
| 2 | UPDATE | remove A, add B | B | A, B |
| 3 | INSERT | add C | B, C | A, B, C |
| 4 | OPTIMIZE | remove B y C, add D | D | A, B, C, D |

En v4, `DESCRIBE DETAIL` daría `numFiles=1`; una enumeración física completa encontraría cuatro Parquet; `DESCRIBE HISTORY` mostraría cinco versiones si se conserva todo el historial. Esto no es una regla uno-a-uno: una transacción puede añadir, retirar o no modificar archivos; algunos cambios usan deletion vectors, y la historia visible depende de retención. No hay un archivo que sea «el histórico de la tabla» y otro «el actual». Cada snapshot puede incluir muchos archivos, compartidos entre versiones.

**Predicado:** expresión booleana que selecciona registros, por ejemplo `fecha >= DATE '2026-01-01' AND importe > 100`. Se usa en `SELECT`, `UPDATE`, `DELETE`, `MERGE` y algunos comandos de mantenimiento. El historial puede reflejarlo en `operationParameters`, pero no registra necesariamente todas las filas individuales ni el plan completo. Para cambios de filas, considera Change Data Feed si está habilitado y autorizado.

## C.1. Exploración de metadatos: `DESCRIBE DETAIL`

**Tipo:** LECTURA. Devuelve una fila de metadatos de la tabla Delta en su estado actual, sin escanear todas las filas para contar registros.

```text
DESCRIBE DETAIL nombre_tabla;
DESCRIBE DETAIL delta.`ruta_de_tabla_delta`;
```

```sql
DESCRIBE DETAIL sandbox.analitica.ventas;
```

| Campo | Qué representa | Interpretación práctica |
|---|---|---|
| `format` | Formato de tabla | Confirmar `delta` antes de usar comandos Delta |
| `id` | Identificador de tabla | Distinguir objetos de igual nombre |
| `name` | Nombre registrado cuando está disponible | Contexto de catálogo |
| `description` | Comentario de tabla | Documentación funcional |
| `location` | Ruta física registrada | Identificar almacenamiento; no concede permiso sobre la ruta |
| `createdAt` | Fecha de creación | Antigüedad del objeto |
| `lastModified` | Última modificación registrada | No equivale necesariamente a la fecha del último evento de negocio |
| `partitionColumns` | Columnas de particionado estático | Detectar organización física |
| `numFiles` | Número de archivos activos de datos | Diagnóstico de fragmentación; no número de filas ni total histórico |
| `sizeInBytes` | Tamaño registrado de archivos activos | Aproximación al volumen lógico de archivos; no coste facturado total |
| `properties` | Propiedades de tabla | Retención, CDF, configuraciones específicas |
| `minReaderVersion`, `minWriterVersion` | Versiones mínimas de protocolo | Compatibilidad de lectores y escritores Delta |
| `tableFeatures` | Características habilitadas | Compatibilidad con capacidades Delta modernas |
| `clusteringColumns` | Claves de clustering cuando se exponen | Revisar liquid clustering |

La lista de campos puede variar según DBR y características. No asumas que existe una columna `version` en DETAIL; para eso utiliza HISTORY. La ruta física tampoco informa por sí sola de los permisos de acceso. `sizeInBytes` no incluye necesariamente archivos obsoletos, log y otros costes de almacenamiento.

```python
from pyspark.sql import functions as F

tabla = "sandbox.analitica.ventas"
detalle = spark.sql(f"DESCRIBE DETAIL {tabla}")  # tabla fija y de confianza

display(detalle.select("format", "location", "numFiles", "sizeInBytes",
                       "partitionColumns", "properties"))

display(detalle.select(
    "numFiles",
    (F.col("sizeInBytes") / 1024**3).alias("GiB_activos"),
    F.when(F.col("numFiles") > 0,
           F.col("sizeInBytes") / F.col("numFiles") / 1024**2)
     .alias("MiB_promedio_por_archivo")
))
```

Un tamaño medio muy bajo y un número elevado de archivos pueden apuntar al problema de small files; no bastan para decidir OPTIMIZE: también importan latencias, lecturas, particiones, patrón de escritura, compresión y mantenimiento automático. La media oculta la dispersión de tamaños.

### Otros comandos de metadatos complementarios

```sql
DESCRIBE TABLE sandbox.analitica.ventas;
DESCRIBE TABLE EXTENDED sandbox.analitica.ventas;
SHOW CREATE TABLE sandbox.analitica.ventas;
SHOW TBLPROPERTIES sandbox.analitica.ventas;
SHOW COLUMNS IN sandbox.analitica.ventas;
```

| Comando | Pregunta que responde |
|---|---|
| `DESCRIBE TABLE` | ¿Qué columnas y tipos contiene? |
| `DESCRIBE TABLE EXTENDED` | ¿Qué tipo de objeto, propietario, proveedor y otros metadatos presenta? |
| `SHOW CREATE TABLE` | ¿Qué DDL permite representar su definición? |
| `SHOW TBLPROPERTIES` | ¿Qué configuraciones de tabla tiene? |
| `DESCRIBE DETAIL` | ¿Cuál es la estructura física/lógica de su snapshot actual? |
| `SELECT COUNT(*)` | ¿Cuántas filas visibles tiene? Puede requerir trabajo significativo. |

### `%fs ls`: exploración de archivos físicos

```text
%fs ls abfss://datos@cuenta.dfs.core.windows.net/tablas/ventas
```

En una tabla externa de laboratorio con acceso directo autorizado:

```python
ruta = "abfss://datos@cuenta.dfs.core.windows.net/tablas/ventas"
archivos = dbutils.fs.ls(ruta)
for archivo in archivos:
    print(archivo.name, archivo.size)
```

`%fs ls` lista un nivel de directorio. Puede mostrar carpetas de partición, `_delta_log`, archivos activos, retirados y auxiliares. No calcula el snapshot ni la versión. En tablas administradas por Unity Catalog el acceso directo a la ruta no está soportado como método de lectura normal: trabaja con nombres de tabla. Tener `SELECT` sobre una tabla no autoriza listar el almacenamiento subyacente; nunca eludas esos controles. No enumeres recursivamente directorios gigantes en el driver.

## C.2. Historial: `DESCRIBE HISTORY` y `%fs head`

**Tipo:** LECTURA. Presenta las operaciones confirmadas de una tabla por orden de versión descendente.

```text
DESCRIBE HISTORY nombre_tabla [LIMIT n];
```

```sql
DESCRIBE HISTORY sandbox.analitica.ventas LIMIT 10;
```

| Columna habitual | Significado |
|---|---|
| `version` | Número de commit |
| `timestamp` | Momento del commit |
| `userId`, `userName` | Identidad cuando está disponible |
| `operation` | WRITE, MERGE, UPDATE, DELETE, OPTIMIZE, RESTORE, etc. |
| `operationParameters` | Mapa de parámetros: predicados, modo, configuración según operación |
| `operationMetrics` | Mapa de métricas de la operación; claves y disponibilidad variables |
| `job`, `notebook`, `clusterId` | Contexto de ejecución cuando se registra |
| `readVersion` | Versión leída por la operación, cuando aplica |
| `isolationLevel` | Nivel de aislamiento |
| `isBlindAppend` | Indica si se trata de un append ciego |
| `userMetadata` | Metadato de commit aportado por el usuario, si existe |

El historial no es un sistema completo de auditoría de seguridad: las lecturas normales no crean versiones de tabla. Algunos campos pueden ser nulos. Para auditar accesos y consultas, consulta las herramientas autorizadas de auditoría y system tables, no solo el log Delta.

```python
h = spark.sql("DESCRIBE HISTORY sandbox.analitica.ventas")
display(h.select("version", "timestamp", "operation",
                 "operationParameters", "operationMetrics"))

# Extraer métricas por clave, sabiendo que dependen de la operación.
display(h.select(
    "version", "operation",
    F.col("operationMetrics").getItem("numOutputRows").cast("long").alias("filas_salida"),
    F.col("operationMetrics").getItem("numTargetRowsUpdated").cast("long").alias("filas_actualizadas"),
    F.col("operationParameters").getItem("predicate").alias("predicado")
))
```

`numOutputRows` no es necesariamente el total de filas de la tabla. Para un MERGE existen métricas diferentes (insertadas, actualizadas, eliminadas, copiadas). Para OPTIMIZE interesan los archivos añadidos/eliminados y tamaños. Una métrica ausente debe interpretarse como no disponible, no como cero.

```python
from delta.tables import DeltaTable
# API Delta en compute que la soporte.
dt = DeltaTable.forName(spark, "sandbox.analitica.ventas")
display(dt.history(10))
display(dt.detail())
```

### `%fs head`: lectura de un commit JSON cuando hay acceso físico permitido

```text
%fs ls abfss://datos@cuenta.dfs.core.windows.net/tablas/ventas/_delta_log/
%fs head abfss://datos@cuenta.dfs.core.windows.net/tablas/ventas/_delta_log/00000000000000000002.json
```

Son dos celdas independientes. En la API Python:

```python
# Solo en tabla externa de estudio y con acceso directo concedido.
contenido = dbutils.fs.head(
    "abfss://datos@cuenta.dfs.core.windows.net/tablas/ventas/"
    "_delta_log/00000000000000000002.json", 8192
)
print(contenido)
```

Un commit JSON tradicional contiene acciones JSON delimitadas por líneas, no necesariamente un único documento JSON. `head` puede cortar una línea; no lo uses como parser de un commit completo. Un ejemplo conceptual de acciones (simplificado; no debe escribirse a un log real):

```json
{"commitInfo":{"operation":"UPDATE","operationParameters":{"predicate":"venta_id = 101"}}}
{"remove":{"path":"part-A.parquet","dataChange":true}}
{"add":{"path":"part-B.parquet","size":4096,"dataChange":true}}
```

- `commitInfo`: contexto de transacción y métricas cuando se incluyen.
- `add`: incorpora un archivo al estado lógico; puede incluir valores de partición, estadísticas min/max, etc.
- `remove`: retira un archivo del conjunto activo; no implica borrado físico inmediato.
- `metaData`: cambios de esquema, configuración u otros metadatos.
- `protocol`: requisitos de compatibilidad; pueden existir otras acciones.
- `dataChange=false`: cambio de representación física que no modifica las filas lógicas, típico de compactación.

No se puede conocer el estado completo de la tabla con un único JSON: requiere aplicar las acciones desde un checkpoint o el inicio, según versión. El log puede contener datos sensibles en estadísticas, predicados y metadatos. No leerlo ni exportarlo si el gobierno del entorno lo impide.

## C.3. Revisión temporal: `VERSION AS OF` y `TIMESTAMP AS OF`

**Tipo:** LECTURA. Time Travel consulta un snapshot anterior sin cambiar el actual.

```text
SELECT expresiones FROM nombre_tabla VERSION AS OF numero_version;
SELECT expresiones FROM nombre_tabla TIMESTAMP AS OF expresion_timestamp;
```

```sql
SELECT * FROM sandbox.analitica.ventas VERSION AS OF 2;
SELECT * FROM sandbox.analitica.ventas
TIMESTAMP AS OF '2026-12-01T10:00:00Z';
```

`VERSION AS OF` identifica un commit preciso; `TIMESTAMP AS OF` busca el estado confirmado a esa fecha/hora. Es el timestamp del commit, no la fecha de negocio de los registros. Ten cuidado con la zona horaria; usa instantes inequívocos, idealmente UTC, y revisa `current_timezone()`. Si se necesita un dataset reproducible, registra versión y nombre/identidad de tabla; la versión 10 de una tabla no equivale a la 10 de otra.

```python
anterior = (spark.read.option("versionAsOf", 2)
            .table("sandbox.analitica.ventas"))
por_fecha = (spark.read.option("timestampAsOf", "2026-12-01T10:00:00Z")
             .table("sandbox.analitica.ventas"))
```

### Comparar dos estados

```sql
SELECT 'v2' AS estado, COUNT(*) AS filas, SUM(importe) AS importe
FROM sandbox.analitica.ventas VERSION AS OF 2
UNION ALL
SELECT 'actual', COUNT(*), SUM(importe)
FROM sandbox.analitica.ventas;
```

```sql
-- Diferencia multiconjunto: conserva diferencias de multiplicidad.
SELECT venta_id, fecha, importe
FROM sandbox.analitica.ventas VERSION AS OF 2
EXCEPT ALL
SELECT venta_id, fecha, importe
FROM sandbox.analitica.ventas;
```

Para identificar cambios por clave, utiliza FULL OUTER JOIN entre versiones y comparación null-safe (`<=>`) de atributos; confirma unicidad de la clave y compatibilidad de esquema. `EXCEPT ALL` no reconstruye el orden de eventos intermedios. CDF es otra herramienta si se necesita la secuencia de modificaciones.

### Retención y límites

La retención habitual de logs Delta es 30 días (`delta.logRetentionDuration`) y la de archivos retirados 7 días (`delta.deletedFileRetentionDuration`), salvo política distinta. Son dimensiones independientes: que HISTORY muestre una versión no garantiza que sus archivos sigan disponibles. En DBR recientes también existen comprobaciones de antigüedad para Time Travel (por ejemplo DBR 18.0+ bloquea consultas anteriores a la retención de archivos eliminados). Verifica las reglas de la versión y configuración reales.

No confíes en Time Travel como copia de seguridad indefinida. Para ML, si se exige reproducibilidad a largo plazo, documenta fuentes/versiones y conserva un snapshot o dataset autorizado con su propia política de retención. Una clonación superficial no es una copia independiente de los datos.

## C.4. Retroceder versiones: `RESTORE TABLE`

**Tipo:** ESCRITURA / MANTENIMIENTO. Cambia el estado actual al estado de una versión anterior mediante **una nueva transacción**. No borra la secuencia de commits intermedios ni mueve el contador hacia atrás.

```text
RESTORE TABLE nombre_tabla TO VERSION AS OF numero;
RESTORE TABLE nombre_tabla TO TIMESTAMP AS OF expresion_timestamp;
```

```sql
-- Solo tras revisar impactos y obtener autorización.
RESTORE TABLE sandbox.analitica.ventas TO VERSION AS OF 2;
```

Si la versión actual es 8 y se restaura v2, normalmente se crea v9, cuyo conjunto de datos corresponde al estado restaurado. La v8 sigue en la historia mientras sea recuperable. La operación puede devolver métricas del estado restaurado y archivos afectados. No necesariamente copia todos los archivos de nuevo: cambia las referencias necesarias, siempre que los datos existan.

```python
# API Delta equivalente en entornos compatibles:
dt = DeltaTable.forName(spark, "sandbox.analitica.ventas")
# dt.restoreToVersion(2)
# dt.restoreToTimestamp("2026-12-01T10:00:00Z")
```

**Antes de restaurar:** localizar commit problemático; inspeccionar versión objetivo mediante SELECT; identificar consumidores de streaming/CDF, Gold y Power BI; suspender o coordinar escritores concurrentes; verificar disponibilidad de archivos; obtener autorización y definir plan de recuperación. Una restauración también se considera cambio de datos: un proceso incremental puede interpretar archivos reintroducidos como nuevos y duplicar procesamiento si no se controla. No es un rollback multi-tabla: si una ETL modifica cinco tablas, restaurar una sola no recupera necesariamente la consistencia del pipeline.

Si VACUUM eliminó archivos necesarios, RESTORE puede fallar. No desactives protecciones ni intentes recuperar una versión parcial como si fuese íntegra. Comprueba después el historial, recuentos, totales, claves y esquema. Si el objetivo era solamente investigar, utiliza Time Travel, no RESTORE.

## C.5. Optimización: `OPTIMIZE`

**Tipo:** MANTENIMIENTO. Reorganiza archivos para mejorar eficiencia de lectura. Sin clustering especial, realiza compactación (bin-packing): combina archivos pequeños en otros mayores, reduciendo apertura de archivos y overhead. Mantiene las filas lógicas; confirma un nuevo estado físico cuando hay cambios.

```text
OPTIMIZE nombre_tabla [WHERE predicado_de_particiones];
```

```sql
OPTIMIZE sandbox.analitica.ventas;
```

```sql
-- Solo si fecha es columna de particionado estático de esta tabla.
OPTIMIZE sandbox.analitica.ventas_part
WHERE fecha >= DATE '2026-12-01';
```

En la compactación clásica, `WHERE` se restringe a predicados compatibles con las particiones físicas, no a cualquier columna de negocio. Las variantes modernas para tablas con liquid clustering y `FULL` tienen restricciones propias; consulta la versión. Si no existen archivos candidatos, la compactación puede no producir cambios. La operación bin-packing es idempotente sobre un conjunto ya compactado; no garantiza idéntico coste en todas las variantes.

```python
# Revisión antes y después, sin ejecutar automáticamente OPTIMIZE.
display(spark.sql("DESCRIBE DETAIL sandbox.analitica.ventas")
             .select("numFiles", "sizeInBytes"))
display(spark.sql("DESCRIBE HISTORY sandbox.analitica.ventas LIMIT 5"))
```

Los archivos antiguos pasan a estar retirados, pero siguen físicamente presentes hasta limpieza. OPTIMIZE no equivale a VACUUM; puede aumentar temporalmente almacenamiento. Tampoco crea un índice B-tree ni corrige duplicados ni reduce necesariamente el tamaño lógico de los datos.

**Cuándo:** muchas microcargas o MERGE, consultas frecuentes con alto coste por archivo, tiempos de lectura degradados. **Cuándo no:** tablas pequeñas ya eficientes o mantenimiento automático suficiente. No añadas OPTIMIZE al final de cada notebook por defecto. Comprueba si Unity Catalog predictive optimization ya gestiona OPTIMIZE, VACUUM y otras tareas de mantenimiento. Evalúa tiempos, bytes/archivos leídos y coste en Query Profile o Spark UI.

## C.6. Reorganización: `ZORDER BY` y alternativas

**Tipo:** MANTENIMIENTO. Z-ordering reorganiza la distribución de los registros entre archivos según una o varias dimensiones. Su finalidad es favorecer data skipping: descartar archivos cuyas estadísticas (por ejemplo rangos min/max) demuestran que no contienen coincidencias.

```text
OPTIMIZE nombre_tabla [WHERE predicado_de_particiones]
ZORDER BY (columna1 [, columna2 ...]);
```

```sql
OPTIMIZE sandbox.analitica.ventas
ZORDER BY (venta_id, fecha);
```

ZORDER no es una instrucción SQL autónoma ni una «reindexación» tradicional. No crea una estructura de búsqueda fila a fila. Reescribe archivos para que valores próximos según la curva de orden Z queden físicamente más agrupados. El motor puede descartar archivos usando estadísticas. Si las columnas carecen de estadísticas útiles, el beneficio puede ser escaso. No confundir orden físico aproximado con `ORDER BY` de una consulta; la lectura no garantiza orden de salida.

**Selección de columnas:** prioriza filtros selectivos frecuentes, columnas de cardinalidad apropiada, patrones reales de consulta. No incluyas diez columnas por si acaso: diluye la localidad y puede encarecer mantenimiento. En tablas particionadas, ZORDER organiza dentro del alcance de partición. ZORDER no es compatible con liquid clustering en la misma tabla.

### Liquid clustering: enfoque moderno

```sql
CREATE TABLE sandbox.analitica.ventas_cluster (
    venta_id BIGINT, fecha DATE, importe DECIMAL(18,2)
) USING DELTA
CLUSTER BY (fecha, venta_id);
```

```sql
-- Para una tabla Delta NO particionada compatible, y con autorización.
ALTER TABLE sandbox.analitica.ventas CLUSTER BY (fecha, venta_id);
OPTIMIZE sandbox.analitica.ventas;
```

Liquid clustering permite modificar las claves de organización sin fijar una jerarquía rígida de carpetas. Sustituye el particionado estático y ZORDER, no se acumula sobre ambos. Los datos previos pueden requerir mantenimiento para adoptar la nueva organización; no supongas que cambiar las claves reorganiza inmediatamente toda la tabla. Algunas versiones soportan `CLUSTER BY AUTO`, `OPTIMIZE FULL` y migración directa desde particiones (DBR 18.1+ para `REPLACE PARTITIONED BY WITH CLUSTER BY`). Verifica compatibilidad y protocolos antes de activar características.

| Mecanismo | Qué cambia | Cuándo considerar |
|---|---|---|
| Compactación `OPTIMIZE` | Tamaño y número de archivos | Fragmentación de archivos |
| `PARTITIONED BY` | Directorios/grupos físicos estáticos | Tablas muy grandes con filtros estables y particiones suficientemente grandes |
| `ZORDER BY` | Localidad física multidimensional | Tablas Delta existentes sin liquid clustering, con filtros selectivos |
| `CLUSTER BY` | Organización adaptable con mantenimiento | Diseño moderno de tablas Delta, especialmente nuevos datasets |
| `ANALYZE TABLE` | Estadísticas para optimizador | Planes y estimación de cardinalidad; no reorganiza filas |
| Índice vectorial | Estructura especializada para similitud | Búsqueda semántica, no sustituto de optimización general |

```sql
EXPLAIN FORMATTED
SELECT * FROM sandbox.analitica.ventas
WHERE fecha >= DATE '2026-12-01' AND venta_id = 101;
```

Compara perfiles reales antes/después, con filtros y volúmenes representativos. Un plan `EXPLAIN` informa de estrategia y filtros pero no sustituye métricas reales de ejecución.

## C.7. Limpieza: `VACUUM`

**Tipo:** DESTRUCTIVO / MANTENIMIENTO. Elimina físicamente archivos que ya no son necesarios para los snapshots protegidos por retención. No borra filas activas para reducir el dataset de negocio; no compacta. El comportamiento exacto depende de modo, tipo de tabla, archivos y protección de clones.

```text
VACUUM nombre_tabla [RETAIN horas HOURS] [DRY RUN];
```

```sql
-- Inspección de candidatos, no borra archivos.
VACUUM sandbox.analitica.ventas DRY RUN;
```

```sql
-- Ejemplo con retención de 14 días. SOLO con política aprobada.
VACUUM sandbox.analitica.ventas RETAIN 336 HOURS;
```

La retención predeterminada de archivos retirados suele ser 168 horas (7 días); puede estar configurada de otro modo. `DRY RUN` muestra candidatos sujetos a los límites del resultado (no es un inventario ilimitado ni una garantía de que la ejecución posterior sea idéntica). VACUUM no se utiliza para limpiar directamente `_delta_log`: la limpieza de logs tiene su mecanismo y configuración propios.

| Propiedad | Función |
|---|---|
| `delta.deletedFileRetentionDuration` | Umbral de protección de archivos retirados |
| `delta.logRetentionDuration` | Retención del historial del log, limpieza asociada a checkpoints |

```sql
SHOW TBLPROPERTIES sandbox.analitica.ventas;
```

```sql
-- Ejemplo de política de retención, NO ejecutar sin aprobación.
ALTER TABLE sandbox.analitica.ventas SET TBLPROPERTIES (
    'delta.deletedFileRetentionDuration' = 'interval 30 days',
    'delta.logRetentionDuration' = 'interval 60 days'
);
```

Aumentar retención no recupera archivos ya eliminados. Debe cubrir lectores/streaming de larga duración, recuperación, ventanas de reejecución y reproducibilidad. Las comprobaciones de seguridad suelen impedir retenciones demasiado cortas; **no desactives el control de retención ni uses `RETAIN 0 HOURS` en entornos compartidos**. En versiones compatibles existen modos `FULL` y `LITE`; LITE usa información de log y tiene requisitos previos, no es un reemplazo universal. En Unity Catalog con shallow clones hay reglas específicas de protección de archivos compartidos (D.6).

**Secuencia causal:** DELETE/UPDATE/OPTIMIZE pueden retirar archivos → el log conserva la historia → tras el umbral, VACUUM puede eliminarlos → Time Travel y RESTORE antiguos pueden dejar de funcionar. Los borrados lógicos con deletion vectors pueden requerir una reescritura aprobada (p. ej. `REORG TABLE ... APPLY (PURGE)` en casos compatibles) antes de que VACUUM retire los archivos que aún contienen físicamente los datos. El cumplimiento de borrado físico debe gestionarse mediante políticas corporativas, no inferirse solo del resultado de DELETE.

## C.8. Borrado de tablas: `DROP TABLE`

**Tipo:** DDL / DESTRUCTIVO. Elimina el objeto registrado; la gestión de sus archivos depende del tipo de tabla y metastore.

```text
DROP TABLE [IF EXISTS] nombre_tabla;
```

```sql
-- Exclusivamente objeto de prueba autorizado.
DROP TABLE IF EXISTS sandbox.analitica.ventas_prueba;
```

| Objeto | Consecuencia habitual |
|---|---|
| Delta administrada Unity Catalog | Elimina registro; datos sujetos al ciclo de recuperación y purga gestionado por el servicio |
| Delta externa Unity Catalog | Elimina registro; archivos permanecen en almacenamiento externo |
| Administrada Hive Metastore | Normalmente elimina datos y metadatos, según configuración |
| Vista | Se elimina con `DROP VIEW`, no `DROP TABLE` |

`IF EXISTS` solo evita error si no existe; no protege ante borrado del objeto equivocado. En Unity Catalog existe `UNDROP` para objetos y versiones compatibles, con ventana configurada (habitualmente 7 días para recuperación de tablas administradas). No debe tratarse como backup ni promesa de recuperación de cualquier objeto. Comprueba tipo, fecha de borrado, permisos, conflictos de nombre y condiciones del servicio.

```sql
-- Diagnóstico de objetos borrados si la funcionalidad está disponible:
SHOW TABLES DROPPED IN sandbox.analitica;
-- Recuperación explícita de una tabla elegible:
-- UNDROP TABLE sandbox.analitica.ventas_prueba;
```

**Diferencias:** `DELETE FROM tabla WHERE ...` elimina filas manteniendo la tabla; `TRUNCATE TABLE` vacía datos cuando es compatible, conservando definición; `DROP TABLE` elimina el objeto. `CREATE OR REPLACE TABLE` es preferible a DROP + CREATE cuando se necesita sustituir de forma controlada una Delta existente: puede preservar identidad lógica, historia y privilegios según formato/operación, pero cambia el contenido y puede afectar consumidores. No utilizar como solución rápida a problemas de permisos.

## C.9. Aplicabilidad a Bronze, Silver y Gold

La capa medallion no modifica la semántica de Delta. Si Bronze, Silver y Gold son tablas Delta, soportan los mismos principios de log, snapshot, transacciones y mantenimiento. Lo que cambia es su propósito y política:

| Capa | Patrón habitual | Recomendación |
|---|---|---|
| Bronze | Ingesta, append, datos cercanos al origen | Conservación y trazabilidad; cuidado con microarchivos |
| Silver | Limpieza, conformado, deduplicación, MERGE | Calidad, claves y retención alineadas con reejecuciones |
| Gold | Agregaciones, indicadores, tablas para BI o ML | Estabilidad del contrato, optimización de consultas, consistencia temporal |

Si Gold es una vista, no tiene log Delta propio; el historial está en las tablas subyacentes. Si es materialized view o streaming table, tiene un ciclo de mantenimiento propio; no apliques DML/DDL de tabla ordinaria sin comprobar soporte. Una actualización de una Gold Delta genera versiones; Power BI en Import necesita refresco para incorporar cambios, mientras DirectQuery consulta el origen según sus políticas de ejecución y caché. RESTORE de Gold no restaura automáticamente Silver, ni Power BI ni otros consumidores.

---

# D. Bases de datos, esquemas, clonación y vistas

## D.1. `CREATE DATABASE`, `CREATE SCHEMA` y localización

**Tipo:** DDL / ESCRITURA. En Databricks SQL, `DATABASE` y `SCHEMA` son sinónimos para este comando. Un esquema es un contenedor lógico de objetos, no una instancia de un servidor relacional. En Unity Catalog vive dentro de un catálogo.

```text
CREATE { SCHEMA | DATABASE } [IF NOT EXISTS] [catalogo.]esquema
  [COMMENT 'descripcion']
  [MANAGED LOCATION 'ruta']
  [WITH DBPROPERTIES ('clave' = 'valor', ...)];
```

La variante `MANAGED LOCATION` es para Unity Catalog. Para Hive Metastore se emplea `LOCATION` en su lugar.

```sql
CREATE SCHEMA IF NOT EXISTS sandbox.analitica
COMMENT 'Espacio de análisis autorizado';

CREATE DATABASE IF NOT EXISTS sandbox.experimentacion;
```

Estos comandos no crean un catálogo ni reservan un clúster de ejecución. Si se omite catálogo, se usa el actual. Necesitas permiso `CREATE SCHEMA` en el catálogo, junto con los permisos de uso correspondientes. Evita crear esquemas dentro de catálogos de producción sin acuerdo de gobierno.

### Localización de almacenamiento: Unity Catalog frente a Hive Metastore

```sql
-- Unity Catalog: raíz gestionada del esquema.
CREATE SCHEMA sandbox.analitica_gestionada
MANAGED LOCATION 'abfss://datos@cuenta.dfs.core.windows.net/managed/analitica';
```

`MANAGED LOCATION` define una raíz de almacenamiento gestionado para objetos administrados del esquema. Unity Catalog asigna subdirectorios internos; no se presupone que una tabla de nombre ventas viva exactamente en `/managed/analitica/ventas`. La ubicación debe estar autorizada y exige los privilegios de almacenamiento correspondientes (por ejemplo `CREATE MANAGED STORAGE` en la external location aplicable). Sin raíz propia, se hereda la jerarquía catálogo/metastore de acuerdo con su configuración.

```sql
-- Hive Metastore tradicional (solo si está autorizado).
CREATE DATABASE IF NOT EXISTS hive_metastore.analitica_legacy
LOCATION 'abfss://datos@cuenta.dfs.core.windows.net/legacy/analitica';
```

En Hive Metastore, `LOCATION` especifica el directorio por defecto de tablas del database. **No intercambiar** ambas sintaxis. El borrado `DROP SCHEMA ... CASCADE` puede tener consecuencias graves: en Hive Metastore puede borrar recursivamente archivos de la ubicación incluso si eran de tablas externas. En UC se aplica su ciclo de vida de objetos administrados, mientras los datos externos permanecen. Evita CASCADE salvo operación expresamente planificada.

```sql
SHOW SCHEMAS IN sandbox;
DESCRIBE SCHEMA EXTENDED sandbox.analitica;
```

### Diferencia entre managed location, external location y tabla externa

- Managed location: raíz en que Unity Catalog gestiona los datos de objetos administrados.
- External location: objeto securizable de Unity Catalog que asocia una ruta cloud a una credencial de almacenamiento. No es por sí mismo una tabla.
- Tabla externa: tabla cuyo DDL usa `LOCATION` para referenciar una ruta de datos apropiada. La creación no convierte la raíz en una managed location.
- Volume: objeto para acceso gobernado a archivos no tabulares (documentos, artefactos, etc.). No es un contenedor recomendado para registrar tablas Delta de Unity Catalog.

## D.2. `USE DATABASE`, `USE SCHEMA` y tablas de esquema predefinido

```text
USE CATALOG catalogo;
USE [SCHEMA | DATABASE] [catalogo.]esquema;
```

```sql
USE CATALOG sandbox;
USE SCHEMA analitica;
SELECT current_catalog(), current_schema();
```

`USE DATABASE analitica` equivale a `USE SCHEMA analitica`. `USE CATALOG` establece catálogo y puede cambiar/reiniciar el esquema actual; por eso se indican ambos. Las instrucciones no conceden permisos ni trasladan datos; únicamente cambian resolución de nombres no cualificados en esa sesión.

```sql
CREATE TABLE IF NOT EXISTS clientes (
    cliente_id BIGINT NOT NULL,
    segmento STRING,
    alta DATE,
    activo BOOLEAN
) USING DELTA;
```

Con el contexto anterior, `clientes` se resuelve como `sandbox.analitica.clientes`. Es preferible usar nombres completos en notebooks versionados, Jobs y vistas persistentes para evitar escribir en un esquema equivocado.

```sql
CREATE TABLE sandbox.analitica.clientes_ext (
    cliente_id BIGINT NOT NULL, segmento STRING, alta DATE, activo BOOLEAN
) USING DELTA
LOCATION 'abfss://datos@cuenta.dfs.core.windows.net/tablas/clientes';
```

Un esquema de columnas predefinido resulta útil cuando la tabla es un contrato entre ETL y consumidores, cuando deben garantizarse los tipos de importes y fechas o cuando se definen constraints. El hecho de declarar la columna `cliente_id` no la convierte en clave única automáticamente.

### Evolución explícita con `ALTER TABLE`

```sql
ALTER TABLE sandbox.analitica.clientes ADD COLUMNS (
    fecha_actualizacion TIMESTAMP COMMENT 'Última actualización del registro'
);
```

```sql
ALTER TABLE sandbox.analitica.clientes
ALTER COLUMN segmento COMMENT 'Segmentación de negocio';
```

`ALTER TABLE` modifica el objeto existente. Añadir una columna nullable normalmente no exige reescribir los datos anteriores: las filas históricas pueden leerse con NULL en dicha columna. Renombrar, eliminar o cambiar tipos puede tener requisitos de column mapping, type widening o reescritura y afectar consumidores. No ejecutar cambios de esquema sin comprobar dependencias. En vez de habilitar `mergeSchema` indiscriminadamente, documentar cada modificación intencional.

## D.3. Creación flexible: `CREATE TABLE AS SELECT` (CTAS)

**Tipo:** DDL + materialización / ESCRITURA. Crea una tabla cuyo esquema deriva de las expresiones de una consulta y almacena el resultado de esa consulta. No queda vinculada automáticamente a futuras modificaciones del origen.

```text
CREATE [OR REPLACE] TABLE [IF NOT EXISTS] destino
[USING DELTA] [PARTITIONED BY (columna, ...)]
[LOCATION 'ruta'] [TBLPROPERTIES (...)]
AS consulta_select;
```

Para CTAS, no se declara una lista convencional de columnas con tipos antes del `AS`; se definen nombres y tipos mediante alias y casts en la consulta.

```sql
CREATE TABLE sandbox.analitica.ventas_diarias
USING DELTA
COMMENT 'Agregados diarios por categoría'
AS
SELECT fecha,
       categoria,
       COUNT(*) AS num_ventas,
       CAST(SUM(importe) AS DECIMAL(20,2)) AS total_importe
FROM sandbox.analitica.ventas
GROUP BY fecha, categoria;
```

El grano cambia de transacción a combinación fecha-categoría. `COUNT(*)` genera un BIGINT. `SUM` puede ampliar precisión en decimales; el cast explicita el contrato. CTAS puede consumir un escaneo, shuffle y escritura significativos. Si origen está vacío, crea una tabla con las columnas derivadas y sin registros.

```sql
-- Snapshot histórico para experimentación (si la versión existe).
CREATE TABLE sandbox.analitica.ventas_snapshot_v2 USING DELTA AS
SELECT venta_id, fecha, categoria, importe, cantidad, fecha_carga
FROM sandbox.analitica.ventas VERSION AS OF 2;
```

```sql
-- Solo estructura derivada de la proyección, sin filas.
CREATE TABLE sandbox.analitica.ventas_vacia USING DELTA AS
SELECT venta_id, fecha, importe FROM sandbox.analitica.ventas WHERE 1 = 0;
```

No se debe asumir que CTAS copia todas las constraints, propiedades, comentarios, privilegios, particiones o historial de origen. Si se requiere un contrato exacto, crea la tabla con DDL y luego inserta. `CREATE TABLE LIKE origen` es una opción de copia de definición sin filas en entornos/formato compatibles; verifica qué atributos reproduce. Un CLONE copia metadatos Delta específicos y un snapshot; tiene propósito distinto (D.6).

```python
(df.select("venta_id", "fecha", "importe")
   .write.format("delta").mode("errorifexists")
   .saveAsTable("sandbox.analitica.ventas_proyeccion"))
```

### `CREATE OR REPLACE TABLE ... AS SELECT` (refresco completo)

```sql
-- ESCRITURA: reemplaza el resultado anterior, no lo amplía.
CREATE OR REPLACE TABLE sandbox.analitica.ventas_diarias
USING DELTA AS
SELECT fecha, categoria, COUNT(*) AS num_ventas,
       CAST(SUM(importe) AS DECIMAL(20,2)) AS total_importe
FROM sandbox.analitica.ventas
GROUP BY fecha, categoria;
```

En Delta, `REPLACE` preserva la historia y privilegios según las reglas del comando, frente al patrón DROP + CREATE. No implica que conserve exactamente el esquema, constraints, propiedades o todos los atributos anteriores: comprueba la definición resultante. Es una reconstrucción explícita en el momento de la ejecución, no una vista ni sincronización automática. Si es costoso recalcular todo, considera MERGE, recálculo incremental, una vista materializada o streaming table apropiada. Una Gold que alimenta Power BI debe conservar nombres, tipos y grano esperados.

## D.4. `PARTITIONED BY`: organización física estática

**Tipo:** DDL. Distribuye archivos por valores de una o varias columnas en grupos/particiones físicos. El motor puede aplicar partition pruning: si una consulta filtra por columna particionada, omite particiones incompatibles.

```text
CREATE TABLE nombre (columnas...)
USING DELTA PARTITIONED BY (columna1 [, columna2 ...]);
```

```sql
CREATE TABLE sandbox.analitica.ventas_part (
    venta_id BIGINT,
    fecha DATE,
    categoria STRING,
    importe DECIMAL(18,2),
    anio INT,
    mes INT
) USING DELTA
PARTITIONED BY (anio, mes);
```

```sql
INSERT INTO sandbox.analitica.ventas_part
    (venta_id, fecha, categoria, importe, anio, mes)
SELECT venta_id, fecha, categoria, importe, YEAR(fecha), MONTH(fecha)
FROM sandbox.analitica.ventas;

SELECT * FROM sandbox.analitica.ventas_part
WHERE anio = 2026 AND mes = 12;
```

Estructura conceptual: `anio=2026/mes=12/part-...parquet`. La representación exacta de ruta depende de características del sistema. Un filtro sobre `fecha` no garantiza que el motor derive automáticamente el filtro sobre `anio` y `mes`, salvo optimizaciones/columnas generadas compatibles. Usa los filtros de partición de manera consciente cuando convenga.

**Cardinalidad**: número de valores distintos. Particionar por ID de cliente, UUID o timestamp de alta resolución puede generar demasiados directorios pequeños. Particionar por fecha diaria también puede ser excesivo con poco volumen. El objetivo no es producir una partición por fila ni necesariamente una por día, sino permitir poda eficaz con tamaño suficiente.

**Recomendación actual:** Databricks favorece liquid clustering para tablas nuevas. Su documentación consultada indica que la mayoría de tablas de menos de 100 TB no necesitan particionado estático; si se decide particionar, procura al menos alrededor de 1 GB de datos por partición como orientación. No es una obligación ni un umbral de activación: los patrones de acceso y mediciones reales mandan. En tablas muy grandes, prueba primero clustering y verifica el beneficio antes de optar por particiones rígidas. Las guías antiguas pueden usar otros umbrales, como 1 TB; no los tomes como regla actual universal.

### Particiones de tabla y particiones Spark no son lo mismo

```python
# Organización de ejecución; puede generar shuffle.
repartido = df.repartition(16, "categoria")
# Reducir número de particiones de ejecución; no define layout de tabla.
reducido = df.coalesce(4)
# Organización física de salida al crear una tabla nueva.
(df.write.format("delta").partitionBy("categoria")
   .mode("errorifexists").saveAsTable("sandbox.analitica.ventas_por_categoria"))
```

`repartition(n, cols)` define particiones del DataFrame durante procesamiento. `partitionBy` del writer define layout de salida. Ninguno equivale a ZORDER, y `repartition(1)` no es una buena solución general de small files: concentra el trabajo y reduce paralelismo. No cambies la estrategia de particionado existente mediante un append con un layout incompatible. Para migrar diseño se requiere operación de cambio soportada o reconstrucción controlada.

```sql
SHOW PARTITIONS sandbox.analitica.ventas_part;
DESCRIBE DETAIL sandbox.analitica.ventas_part;
```

`SHOW PARTITIONS` depende de que la tabla esté particionada y de soporte del comando; no sirve para enumerar particiones de ejecución ni claves liquid clustering. No uses reparaciones de particiones Hive como sustituto del registro Delta.

## D.5. Restricciones: `ALTER TABLE ... ADD CONSTRAINT`

**Tipo:** DDL / ESCRITURA. Las restricciones expresan invariantes del contrato de datos. Algunas son verificadas por Delta y otras solo declaran relaciones informativas.

| Restricción | ¿Se aplica a las escrituras? | Uso |
|---|---|---|
| `NOT NULL` | Sí | Obligar presencia de valor |
| `CHECK` | Sí | Rangos, dominios, consistencia intra-fila |
| `PRIMARY KEY` | No para unicidad (informativa en UC); columnas deben ser NOT NULL | Documentar clave candidata y relaciones |
| `FOREIGN KEY` | No (informativa en UC) | Relaciones entre tablas |
| `UNIQUE` | No (informativa en versiones compatibles, DBR 18.2+) | Declarar clave única alternativa |
| `DEFAULT` | No es restricción de validación; define valor por defecto | Completar columnas omitidas |

No existe `ADD CONSTRAIN`: la palabra correcta es `ADD CONSTRAINT`. PK/FK/UNIQUE no convierten Delta Lake en un motor OLTP con unicidad o integridad referencial automática. Los CHECK y NOT NULL pueden provocar rechazo de datos inválidos; añadirlos a una tabla existente valida datos previos y puede elevar requisitos de protocolo de escritura.

### CHECK: sintaxis y condiciones admitidas

```text
ALTER TABLE nombre_tabla ADD CONSTRAINT nombre_restriccion
CHECK (expresion_booleana);
ALTER TABLE nombre_tabla DROP CONSTRAINT nombre_restriccion;
```

```sql
ALTER TABLE sandbox.analitica.ventas
ADD CONSTRAINT ck_fecha_valida
CHECK (fecha >= DATE '1900-01-01' AND fecha <= DATE '2100-12-31');

ALTER TABLE sandbox.analitica.ventas
ADD CONSTRAINT ck_importe_no_negativo CHECK (importe >= 0);

ALTER TABLE sandbox.analitica.ventas
ADD CONSTRAINT ck_cantidad_positiva CHECK (cantidad IS NULL OR cantidad > 0);

ALTER TABLE sandbox.analitica.ventas
ADD CONSTRAINT ck_categoria CHECK (categoria IS NULL OR categoria IN ('A','B','C'));
```

Cada nombre identifica una restricción de la tabla. El valor de CHECK debe ser verdadero; en Delta una evaluación NULL también incumple, salvo que se contemple explícitamente con `IS NULL`. Ejemplo: `cantidad > 0` no permite NULL; `cantidad IS NULL OR cantidad > 0` sí. Si hay devoluciones con importes negativos, la segunda regla sería incorrecta: la semántica de negocio decide, no el tipo numérico.

Son apropiadas comparaciones, operadores booleanos, funciones SQL nativas deterministas y relaciones entre columnas de la misma fila. No se admiten subconsultas, agregaciones sobre otras filas, funciones de ventana ni UDF arbitrarias dentro de CHECK. Evita expresiones no deterministas como `current_date()` y `rand()`; una regla cuyo valor cambia con el tiempo no es un invariante estable de la fila.

### Fecha válida: rango, relación entre fechas y control dinámico

```sql
CREATE TABLE sandbox.analitica.contratos (
    contrato_id BIGINT NOT NULL,
    fecha_inicio DATE NOT NULL,
    fecha_fin DATE,
    fecha_carga DATE NOT NULL
) USING DELTA;

ALTER TABLE sandbox.analitica.contratos ADD CONSTRAINT ck_inicio_rango
CHECK (fecha_inicio >= DATE '1900-01-01' AND fecha_inicio <= DATE '2100-12-31');

ALTER TABLE sandbox.analitica.contratos ADD CONSTRAINT ck_fin_posterior
CHECK (fecha_fin IS NULL OR fecha_fin >= fecha_inicio);

ALTER TABLE sandbox.analitica.contratos ADD CONSTRAINT ck_inicio_carga
CHECK (fecha_inicio <= fecha_carga);
```

La tercera regla compara con una fecha materializada, adecuada solo si no se admiten contratos de inicio futuro. Si se requiere «la fecha no puede ser posterior a hoy», se valida en la ETL, no con un CHECK dependiente del reloj. `DATE` ya impide almacenar como fecha tipada valores imposibles como 30 de febrero; el problema previo es convertir cadenas inválidas y decidir qué hacer con ellas.

```sql
-- Control de calidad sobre una fuente de cadenas; no modifica la tabla.
WITH tipada AS (
    SELECT *, TRY_CAST(fecha_texto AS DATE) AS fecha_valida
    FROM sandbox.analitica.contratos_staging
)
SELECT * FROM tipada
WHERE fecha_valida IS NULL OR fecha_valida > CURRENT_DATE();
```

`TRY_CAST` devuelve NULL ante muchas conversiones inválidas; no todas las conversiones de tipos están permitidas. Conserva el valor bruto y motivo del rechazo en una cuarentena gobernada si el pipeline lo exige. `CURRENT_DATE()` es válido en una consulta de validación; no es una recomendación para CHECK.

### Validar antes de imponer una restricción

```sql
SELECT COUNT(*) AS incumplimientos
FROM sandbox.analitica.ventas
WHERE NOT COALESCE(importe >= 0, FALSE);
```

La condición reproduce que únicamente TRUE satisface el CHECK. Si existen incumplimientos, no ocultarlos con un cast ni eliminarlos automáticamente; resolver la regla de negocio y tratamiento de errores. Si hay escrituras concurrentes, la validación previa no garantiza que el DDL posterior tenga éxito: el motor vuelve a comprobar según su semántica.

```sql
ALTER TABLE sandbox.analitica.ventas ALTER COLUMN fecha SET NOT NULL;
-- Para retirar una restricción NOT NULL con autorización:
-- ALTER TABLE sandbox.analitica.ventas ALTER COLUMN fecha DROP NOT NULL;

SHOW TBLPROPERTIES sandbox.analitica.ventas;
```

Los CHECK suelen aparecer como propiedades `delta.constraints.<nombre>`; `DESCRIBE TABLE EXTENDED` y la definición de tabla complementan la inspección. No alteres manualmente propiedades internas para eludir constraints. Para retirar una regla, usa `DROP CONSTRAINT`.

### Claves primarias, foráneas e integridad referencial

```sql
-- Requiere Unity Catalog y soporte de la versión; informativo.
ALTER TABLE sandbox.analitica.clientes
ADD CONSTRAINT pk_clientes PRIMARY KEY (cliente_id);

-- Tabla de ejemplo: su clave cliente_id debe estar definida en la tabla padre.
CREATE TABLE sandbox.analitica.operaciones (
    operacion_id BIGINT NOT NULL,
    cliente_id BIGINT,
    importe DECIMAL(18,2)
) USING DELTA;

ALTER TABLE sandbox.analitica.operaciones
ADD CONSTRAINT fk_operaciones_clientes FOREIGN KEY (cliente_id)
REFERENCES sandbox.analitica.clientes (cliente_id);
```

```sql
-- Verificación de unicidad, que la PK informativa NO realiza.
SELECT cliente_id, COUNT(*) AS n
FROM sandbox.analitica.clientes
GROUP BY cliente_id HAVING COUNT(*) > 1 OR cliente_id IS NULL;

-- Huérfanos referenciales, ignorando FK nula si el contrato la permite.
SELECT o.* FROM sandbox.analitica.operaciones o
LEFT ANTI JOIN sandbox.analitica.clientes c ON o.cliente_id = c.cliente_id
WHERE o.cliente_id IS NOT NULL;
```

Opciones `RELY`/`NORELY` controlan si el optimizador puede confiar en constraints informativas en versiones compatibles. No uses RELY sin garantizar las condiciones en tus procesos: una restricción declarada incorrectamente puede causar resultados incorrectos por optimización. Para unicidad real en un dataset Delta, combina validaciones de lote, deduplicación determinista y un proceso de escritura coordinado; MERGE por sí solo no garantiza unicidad global bajo cualquier concurrencia.

## D.6. Clonación: `DEEP CLONE`, `SHALLOW CLONE` y `REPLACE TABLE`

**Tipo:** DDL / ESCRITURA. Crea una tabla destino a partir de un snapshot del origen, copiando determinados metadatos Delta. El destino tiene historia propia y puede modificarse de manera independiente. No es una rama Git ni una réplica continua.

```text
CREATE [OR REPLACE] TABLE [IF NOT EXISTS] destino
{ DEEP | SHALLOW } CLONE origen
[VERSION AS OF n | TIMESTAMP AS OF expresion_timestamp]
[LOCATION 'ruta'] [TBLPROPERTIES (...)];
```

La palabra correcta consta de dos tokens: `DEEP CLONE`, no `DEEPCLONE`. El tipo deep es el valor predeterminado del comando cuando se omite; conviene escribirlo explícitamente. No combinar `OR REPLACE` e `IF NOT EXISTS`.

### Deep clone: copia independiente

```sql
CREATE TABLE sandbox.analitica.ventas_deep
DEEP CLONE sandbox.analitica.ventas;
```

```sql
CREATE TABLE sandbox.analitica.ventas_deep_v2
DEEP CLONE sandbox.analitica.ventas VERSION AS OF 2;
```

Copia los datos físicos necesarios del snapshot y metadatos relevantes al destino. No copia el historial transaccional completo del origen: la versión del clon y la versión de origen son referencias diferentes. Algunos metadatos de catálogo, como permisos, tags o configuraciones específicas, requieren verificación/reaplicación; no supongas que un CLONE reproduce todo el gobierno del objeto.

Ventajas: aislamiento de los archivos fuente, preparación de snapshots de ML, pruebas de actualización o migraciones autorizadas. Coste: almacenamiento adicional, lectura/escritura y tiempo de copia. Deep clone no sustituye un plan de backup con políticas, acceso y recuperación; puede duplicar datos sensibles y requerir permiso explícito para su nueva ubicación.

### `CREATE OR REPLACE TABLE ... DEEP CLONE`: refresco explícito, no sincronización automática

```sql
-- En una ejecución posterior, refresca la tabla destino.
CREATE OR REPLACE TABLE sandbox.analitica.ventas_deep
DEEP CLONE sandbox.analitica.ventas;
```

```text
T0: origen v10  ── DEEP CLONE ──► destino con snapshot equivalente a origen v10
T1: origen v11  ── sin ejecutar nada ──► destino sigue en estado anterior
T2: origen v12  ── REPLACE ... CLONE ──► destino actualizado al snapshot v12
```

Para un destino Delta ya clonado, Databricks puede aplicar una clonación incremental, reutilizando lo que no cambió y copiando únicamente los datos/metadatos necesarios respecto al clon anterior. **Incremental en una ejecución no significa replicación continua**. El nuevo commit se produce en el destino. Los cambios propios del destino pueden quedar sustituidos: no utilices el mismo clon simultáneamente como copia de refresco y como espacio de trabajo que deba conservar modificaciones locales.

Para mantener una réplica periódica, programa un Job autorizado que ejecute el refresco, controle el snapshot fuente y registre cuándo terminó correctamente. Para replicación de cambios de filas o reconciliación de múltiples tablas, evalúa CDF y MERGE u otra arquitectura; CLONE no garantiza consistencia transaccional entre múltiples tablas.

### Shallow clone: referencias a datos de origen

```sql
CREATE TABLE sandbox.analitica.ventas_shallow
SHALLOW CLONE sandbox.analitica.ventas;
```

Copia metadatos relevantes y referencias a los archivos del snapshot de origen, sin copiar inicialmente todos esos archivos de datos. Es una tabla distinta, no una vista dinámica: las inserciones posteriores en origen no aparecen automáticamente en el clon. Las escrituras del clon crean sus propios cambios sin alterar las filas del origen. Consume menos almacenamiento y tiempo inicialmente, pero mantiene dependencias sobre archivos compartidos.

**Compatibilidad importante:** Unity Catalog permite shallow clone de tablas administradas Delta desde DBR 13.3 LTS; las tablas externas y combinaciones de tipo tienen condiciones específicas (consulta la documentación y compute). En Unity Catalog, `CREATE OR REPLACE` no permite sobrescribir un shallow clone existente. No reutilices mecánicamente el patrón REPLACE de deep clone. Para refrescar un shallow clone UC, diseña creación de un nuevo destino o reemplazo planificado compatible y revisa sus dependencias; no borres tablas de producción para hacerlo.

**Interacción con VACUUM:**

- Fuera de las reglas de protección de Unity Catalog (por ejemplo clones clásicos Hive Metastore), VACUUM en el origen puede eliminar archivos referenciados por un shallow clone, causando errores de archivo no encontrado.
- En Unity Catalog, los shallow clones registrados compatibles tienen una semántica especial: el mantenimiento tiene en cuenta archivos válidos para la fuente y clones, de acuerdo con retención y tipo de tabla. No significa que todo histórico se conserve siempre ni que se pueda eliminar origen sin evaluar las restricciones y dependencias.
- Si necesitas independencia física, elige deep clone; si necesitas reproducibilidad, diseña retención adecuada.

| Característica | DEEP CLONE | SHALLOW CLONE | CTAS | VIEW |
|---|---|---|---|---|
| Materialización inicial | Copia archivos | Referencias a archivos | Escribe resultado SELECT | No |
| Selección/transformación de columnas | No es su objetivo | No es su objetivo | Sí | Sí |
| Cambios origen visibles automáticamente | No | No | No | Sí, al consultar el origen actualizado |
| Historia Delta propia | Sí | Sí | Sí, si Delta | No |
| Dependencia de archivos fuente | No para datos copiados | Sí | No | Depende de tablas fuente |
| Coste inicial | Mayor | Menor | Depende de consulta | Bajo de creación; coste en lectura |

## D.7. Vistas persistentes, temporales y globales

Una vista ordinaria almacena una definición de consulta; no materializa permanentemente las filas. Al consultarla se ejecuta la lógica sobre los objetos subyacentes según snapshot, permisos y optimizador. No confundir con una materialized view, que persiste resultados y tiene mecanismos de refresco. Las vistas son adecuadas para contratos de consumo, simplificación de joins, proyecciones y lógica reutilizable. Para seguridad, elige el mecanismo UC apropiado (p. ej. vistas dinámicas, filtros, máscaras) y prueba los permisos; ocultar una columna en una vista no revoca acceso a su tabla fuente.

### `CREATE VIEW ... AS`: vista persistente almacenada

```text
CREATE [OR REPLACE] VIEW [IF NOT EXISTS] nombre_vista
[(alias_columna, ...)] [COMMENT 'texto'] AS consulta;
```

```sql
CREATE OR REPLACE VIEW sandbox.analitica.v_ventas_diarias
COMMENT 'Vista lógica de ventas agregadas por fecha y categoría'
AS
SELECT fecha, categoria, COUNT(*) AS num_ventas,
       SUM(importe) AS total_importe
FROM sandbox.analitica.ventas
GROUP BY fecha, categoria;

SELECT * FROM sandbox.analitica.v_ventas_diarias
WHERE fecha >= DATE '2026-12-01';
```

El nombre calificado permite consulta desde diferentes notebooks y sesiones autorizadas. La vista se registra en catálogo; requiere permisos de creación y acceso a sus dependencias. Los permisos de quien consulta y el modo de ejecución dependen del tipo de vista, acceso y Runtime. `CREATE OR REPLACE VIEW` puede cambiar identidad/privilegios de la vista según semántica del motor; para conservar grants cuando sea necesario, verifica `ALTER VIEW ... AS` y su soporte. Evita `SELECT *` en contratos de larga vida: un cambio de esquema fuente puede romper o alterar el resultado. Una vista normal no tiene `DESCRIBE HISTORY` Delta propio; inspecciona el historial de las tablas fuente.

```sql
SHOW CREATE TABLE sandbox.analitica.v_ventas_diarias;
DESCRIBE TABLE EXTENDED sandbox.analitica.v_ventas_diarias;
```

`SHOW CREATE TABLE` también permite recuperar la definición de vistas soportadas; no es solo para tablas físicas.

### `SHOW TABLES`: inventario de tablas y vistas

```text
SHOW TABLES [IN | FROM esquema] [LIKE 'patron'];
SHOW VIEWS [IN | FROM esquema] [LIKE 'patron'];
```

```sql
SHOW TABLES IN sandbox.analitica;
SHOW TABLES IN sandbox.analitica LIKE 'ventas*';
SHOW VIEWS IN sandbox.analitica;
```

El resultado de SHOW TABLES suele incluir namespace/database, tableName e isTemporary. Incluye tablas y vistas visibles; no basta para distinguir tabla administrada de externa. El patrón LIKE de estos comandos administrativos no se comporta necesariamente como LIKE de un SELECT (usa patrones del comando, por ejemplo `*`). Las vistas temporales pueden aparecer según sesión y comando.

```sql
-- Unity Catalog: inventario con tipo de objeto y visibilidad según permisos.
SELECT table_catalog, table_schema, table_name, table_type, data_source_format
FROM sandbox.information_schema.tables
WHERE table_schema = 'analitica'
ORDER BY table_type, table_name;

SELECT table_name, view_definition
FROM sandbox.information_schema.views
WHERE table_schema = 'analitica';
```

`INFORMATION_SCHEMA` devuelve metadatos visibles al usuario; ausencia no siempre significa inexistencia. `view_definition` puede no estar disponible según privilegios. Para inventario global permitido, `system.information_schema` es otra alternativa en UC. En Hive Metastore se usan comandos SHOW/DESCRIBE. No hagas un COUNT de todas las tablas para inventariarlas: puede ser caro y requiere permisos de lectura adicionales.

### `CREATE TEMP VIEW ... AS`: vista temporal local

```sql
CREATE OR REPLACE TEMP VIEW tmp_ventas_recientes AS
SELECT venta_id, fecha, categoria, importe
FROM sandbox.analitica.ventas
WHERE fecha >= DATE '2026-12-01';

SELECT categoria, SUM(importe) AS total
FROM tmp_ventas_recientes
GROUP BY categoria;
```

```python
from pyspark.sql import functions as F
recientes = spark.table("sandbox.analitica.ventas").filter(
    F.col("fecha") >= F.lit("2026-12-01").cast("date")
)
recientes.createOrReplaceTempView("tmp_ventas_recientes")
display(spark.sql("SELECT * FROM tmp_ventas_recientes LIMIT 20"))
```

No se registra como objeto persistente de Unity Catalog. Su alcance es la sesión Spark/SQL correspondiente (en notebooks y warehouses pueden existir reglas de sesión propias). No queda guardada por cerrar sesión ni se comparte automáticamente entre notebooks, aunque usen el mismo compute. Su nombre debe ser no cualificado. Una vista temporal puede ocultar un nombre persistente no cualificado: usa nombres `tmp_...` y referencias completas para tablas permanentes.

```python
spark.catalog.listTables()  # lista objetos visibles en el contexto
spark.catalog.dropTempView("tmp_ventas_recientes")
```

```sql
DROP VIEW IF EXISTS tmp_ventas_recientes;
```

`createOrReplaceTempView` no cachea ni escribe el DataFrame: registra su plan lógico. Si se consulta varias veces, puede volver a ejecutarse. Si la necesidad es una materialización reproducible, escribe una tabla Delta; si es reutilización temporal costosa, evalúa caché cuando el compute lo soporte y libera después.

### `CREATE GLOBAL TEMP VIEW ... AS`: vista temporal global

```sql
CREATE OR REPLACE GLOBAL TEMP VIEW gtmp_ventas AS
SELECT venta_id, fecha, importe FROM sandbox.analitica.ventas;

-- Namespace tradicional de Spark:
SELECT * FROM global_temp.gtmp_ventas;
SHOW TABLES IN global_temp;
```

```python
recientes.createOrReplaceGlobalTempView("gtmp_ventas_recientes")
# Consulta desde una sesión compatible que comparta la aplicación Spark.
display(spark.table("global_temp.gtmp_ventas_recientes"))
spark.catalog.listTables("global_temp")
spark.catalog.dropGlobalTempView("gtmp_ventas_recientes")
```

```sql
-- En entornos Databricks donde se expone el namespace de sistema documentado:
SELECT * FROM system.global_temp.gtmp_ventas;
SHOW VIEWS IN system.global_temp;
```

`global_temp` es el namespace tradicional reservado de Spark; la documentación actual de Databricks describe el namespace `system.global_temp`. La forma aceptada depende de entorno y versión: verifica cuál resuelve tu compute. No deben crearse manualmente catálogos/esquemas con estos nombres para simular una vista global. `GLOBAL TEMPORARY` es una funcionalidad heredada que permite compartir dentro del compute/aplicación Spark que la soporta, no con todo el workspace, otros clústeres, SQL warehouses o serverless por definición. Su duración depende de la aplicación/compute, no de la vida del catálogo. La visibilidad puede implicar exposición a otras sesiones del mismo compute; no almacenar datos sensibles de esa forma sin autorización.

```sql
-- Borrado en el namespace tradicional, si compatible:
DROP VIEW IF EXISTS global_temp.gtmp_ventas;
```

| Tipo de vista | Alcance | Persistencia | Recomendación |
|---|---|---|---|
| Persistente | Catálogo, con permisos | Hasta DROP | Consumo BI y contratos compartidos |
| TEMP | Sesión | Temporal | CTE reutilizable durante EDA, puente Python-SQL |
| GLOBAL TEMP | Aplicación/compute compatible | Hasta final de aplicación | Compatibilidad con notebooks heredados; preferir alternativas gobernadas |
| Materializada | Objeto gobernado con refresco | Resultado materializado | Consultas repetidas costosas, si refresco y producto encajan |

Una CTE (`WITH nombre AS (...) SELECT ...`) vive solo dentro de una consulta. Para compartir resultados con Jobs o equipos y permitir auditoría, una tabla o vista persistente gobernada es preferible a global temp. Para un Data Scientist, TEMP VIEW es muy útil para alternar PySpark y SQL sin escribir tablas intermedias innecesariamente.

# D. Bases de datos, esquemas, clonación y vistas

## D.1. `CREATE DATABASE`, `CREATE SCHEMA` y localización

En Spark SQL y Databricks, DATABASE y SCHEMA son sinónimos para este objeto de organización. Unity Catalog añade el nivel catálogo: `catalogo.esquema.tabla`. Crear un esquema no crea un servidor de base de datos ni un motor independiente. Tampoco crea un clúster ni concede permisos automáticamente a otros usuarios.

```sql
CREATE SCHEMA IF NOT EXISTS sandbox.analitica
COMMENT 'Espacio de análisis autorizado';
CREATE DATABASE IF NOT EXISTS sandbox.experimentacion;
SHOW CATALOGS;
SHOW SCHEMAS IN sandbox;
DESCRIBE SCHEMA EXTENDED sandbox.analitica;
```

Sintaxis orientativa:

```sql
CREATE SCHEMA [IF NOT EXISTS] nombre
  [COMMENT 'descripcion']
  [MANAGED LOCATION 'ruta_cloud']
  [WITH DBPROPERTIES ('clave' = 'valor')];
```

Los corchetes indican opciones, no caracteres que deban escribirse. Algunas cláusulas solo son válidas en Unity Catalog o Hive Metastore. El esquema necesita un catálogo existente y privilegios `USE CATALOG` y `CREATE SCHEMA`. La ubicación administrada de UC se hereda del catálogo/metastore si no se especifica otra. La creación con ubicación explícita requiere además una external location apropiada y privilegio `CREATE MANAGED STORAGE` sobre ella.

```sql
-- Unity Catalog: raíz de almacenamiento administrado, autorizada por el equipo.
CREATE SCHEMA sandbox.analitica_managed
MANAGED LOCATION 'abfss://datos@cuenta.dfs.core.windows.net/managed/analitica';

-- Hive Metastore (legado): directorio por defecto de la base de datos.
CREATE DATABASE IF NOT EXISTS hive_metastore.analitica_legacy
LOCATION 'abfss://datos@cuenta.dfs.core.windows.net/legacy/analitica';
```

`MANAGED LOCATION` no significa que se creen tablas externas. Define la raíz bajo la que UC asignará rutas a los objetos administrados (con directorios gestionados por UC). `LOCATION` en CREATE SCHEMA corresponde al metastore legado. En CREATE TABLE, por el contrario, LOCATION especifica la ruta de una tabla externa. No mezclar raíces administradas, ubicaciones externas de tablas y rutas de volumes. No usar DBFS root o mounts nuevos como alternativa a gobierno de UC.

## D.2. Contexto de sesión: `USE DATABASE`, `USE SCHEMA` y creación con esquema explícito

```sql
USE CATALOG sandbox;
USE SCHEMA analitica;
-- Equivalente:
USE DATABASE sandbox.analitica;
SELECT current_catalog(), current_schema(), current_user();
```

USE cambia el contexto de resolución de nombres de la sesión, no mueve tablas ni cambia su propietario. USE CATALOG normalmente establece el esquema por defecto de ese catálogo; volver a seleccionar el esquema explícitamente. En notebooks, jobs y conexiones SQL independientes no asumir que comparten contexto.

```sql
CREATE TABLE IF NOT EXISTS ventas_tipadas (
    venta_id BIGINT NOT NULL COMMENT 'Identificador de venta',
    fecha DATE NOT NULL,
    categoria STRING,
    importe DECIMAL(12,2),
    cantidad INT,
    fecha_carga TIMESTAMP
) USING DELTA;
```

En código productivo, utilizar `sandbox.analitica.ventas_tipadas` evita depender de USE. La declaración de columnas fija tipos, nulabilidad, comentarios y otras propiedades compatibles. DATE es día calendario, TIMESTAMP es un instante sujeto a semántica de zona horaria y DECIMAL evita la imprecisión binaria de FLOAT/DOUBLE para importes monetarios. BIGINT es entero de 64 bits. `NOT NULL` es una garantía de escritura, no una clave primaria.

```sql
CREATE TABLE sandbox.analitica.ventas_externas (
    venta_id BIGINT,
    fecha DATE,
    importe DECIMAL(12,2)
) USING DELTA
LOCATION 'abfss://datos@cuenta.dfs.core.windows.net/externas/ventas';
```

Si la ubicación ya contiene una tabla Delta válida, para registrarla suele bastar:

```sql
CREATE TABLE sandbox.analitica.ventas_registradas
USING DELTA
LOCATION 'abfss://datos@cuenta.dfs.core.windows.net/externas/ventas_existentes';
```

Delta recupera el esquema desde el log. Si declaras columnas, propiedades o particiones explícitamente, deben ser compatibles con los metadatos existentes. No registrar rutas de tablas administradas ni crear varias referencias externas a la misma ruta como diseño habitual. La ruta debe estar cubierta por una external location y los privilegios correspondientes (`CREATE EXTERNAL TABLE`, además de los permisos de catálogo/esquema). Si la ruta está vacía y no se proporciona un esquema ni consulta, no hay definición de datos que inferir.

## D.3. Creación flexible: `CREATE TABLE AS SELECT` (CTAS)

```sql
CREATE TABLE sandbox.analitica.ventas_2026
USING DELTA
AS
SELECT venta_id, fecha, categoria,
       CAST(importe AS DECIMAL(12,2)) AS importe,
       cantidad, fecha_carga
FROM sandbox.analitica.ventas
WHERE fecha >= DATE '2026-01-01' AND fecha < DATE '2027-01-01';
```

CTAS combina la definición del objeto y la escritura de los datos resultantes de una consulta. Infiere nombres y tipos a partir de las expresiones SELECT. Puede incorporar joins, agregaciones, filtros, conversiones y funciones de ventana. Es especialmente útil para snapshots analíticos, capas Silver/Gold y datasets de features.

No es una copia integral de la tabla de origen: no presupongas que hereda constraints, comentarios, propiedades, particiones, permisos, historial o linaje histórico. Si necesitas preservar la definición y los datos sin transformación, evalúa CLONE. Si necesitas crear solo la estructura sin filas, `CREATE TABLE ... LIKE origen` (según formatos y runtime), o CTAS con `WHERE 1 = 0` para reproducir los tipos de la consulta. Ninguna de esas opciones garantiza copiar todos los metadatos.

```sql
CREATE TABLE sandbox.analitica.ventas_diarias USING DELTA AS
SELECT fecha, categoria, COUNT(*) AS n_ventas,
       SUM(importe) AS importe_total
FROM sandbox.analitica.ventas
GROUP BY fecha, categoria;

-- Reconstrucción controlada de una tabla Delta existente:
CREATE OR REPLACE TABLE sandbox.analitica.ventas_diarias USING DELTA AS
SELECT fecha, categoria, COUNT(*) AS n_ventas,
       SUM(importe) AS importe_total
FROM sandbox.analitica.ventas
GROUP BY fecha, categoria;
```

REPLACE conserva el historial y los privilegios concedidos de tablas Delta compatibles, pero redefine datos y esquema según la instrucción. Revisar constraints, columnas, políticas, dependencias y metadatos concretos: no garantiza preservar toda configuración. Una reconstrucción puede ser más costosa que MERGE incremental. `IF NOT EXISTS` no refresca una tabla que ya existe. CTAS no es una vista: sus resultados quedan materializados y no se actualizan automáticamente si cambia la fuente.

Alternativa PySpark:

```python
from pyspark.sql import functions as F
resumen = (spark.table('sandbox.analitica.ventas')
           .groupBy('fecha', 'categoria')
           .agg(F.count('*').alias('n_ventas'), F.sum('importe').alias('importe_total')))
# En un destino nuevo, fallo explícito si ya existe:
resumen.write.format('delta').mode('errorifexists').saveAsTable('sandbox.analitica.resumen_nuevo')
```

`mode('overwrite')` y `overwriteSchema` son decisiones explícitas que pueden eliminar datos o modificar contratos. `DataFrameWriter.insertInto()` resuelve por posición y no por nombre: preferir columnas explícitas y `saveAsTable`/SQL cuando proceda.

## D.4. Particionar: `PARTITIONED BY`

```sql
CREATE TABLE sandbox.analitica.ventas_part (
  venta_id BIGINT, fecha DATE, importe DECIMAL(12,2), anio INT, mes INT
) USING DELTA
PARTITIONED BY (anio, mes);
```

La partición física agrupa archivos por valores discretos de las columnas. Un filtro `WHERE anio = 2026 AND mes = 12` permite al motor excluir particiones completas (partition pruning). No confundir con `PARTITION BY` en funciones de ventana SQL, que agrupa filas lógicamente durante el cálculo sin modificar el almacenamiento, ni con `df.repartition()`, que redistribuye datos durante una ejecución Spark.

```sql
CREATE TABLE sandbox.analitica.ventas_part_ctas
USING DELTA PARTITIONED BY (anio, mes) AS
SELECT venta_id, fecha, importe, year(fecha) AS anio, month(fecha) AS mes
FROM sandbox.analitica.ventas;
```

```python
# Solo para un destino nuevo autorizado:
(df.write.format('delta').partitionBy('anio', 'mes')
   .mode('errorifexists').saveAsTable('sandbox.analitica.ventas_part_py'))
```

Elegir claves con filtros frecuentes, cardinalidad moderada y tamaño suficiente por partición. Databricks desaconseja normalmente particionar tablas inferiores a 1 TB y recomienda que cada partición tenga aproximadamente 1 GB o más como criterio orientativo, no como requisito del motor. Fecha diaria puede resultar apropiada en grandes tablas, pero generar miles de particiones diminutas en tablas pequeñas. Evitar ID de cliente, UUID, timestamp de segundos o categorías muy desequilibradas como claves físicas por defecto. El orden de columnas influye en la jerarquía física. Cambiar particionamiento suele requerir una reescritura/migración; no asumir que un ALTER simple transforma los archivos existentes.

Para tablas nuevas considerar liquid clustering antes que particionamiento tradicional. Inspeccionar patrones reales de filtros, volumen, sesgo y tamaño de archivos; no aplicar simultáneamente liquid clustering y particiones físicas en Delta.

## D.5. Restricciones: `ALTER TABLE` y `ADD CONSTRAINT`

Una constraint es una regla declarativa sobre el contrato de datos. No todas las constraints de Databricks son equivalentes a las de un motor OLTP.

| Restricción | Aplicación | Ejemplo |
|---|---|---|
| NOT NULL | Obligatoria en escritura | `fecha DATE NOT NULL` |
| CHECK | Obligatoria en escritura Delta | `CHECK (importe >= 0)` |
| PRIMARY KEY | Informativa en UC; no garantiza unicidad | `PRIMARY KEY (venta_id)` |
| FOREIGN KEY | Informativa en UC; no garantiza integridad referencial | `FOREIGN KEY (cliente_id) REFERENCES ...` |
| UNIQUE | Informativa, en versiones compatibles (18.2+) | `UNIQUE (codigo)` |
| DEFAULT | Valor por defecto, no es una restricción de integridad | `DEFAULT 0` |

### CHECK: sintaxis y validación de fechas

```sql
ALTER TABLE sandbox.analitica.ventas
ADD CONSTRAINT chk_importe CHECK (importe >= 0);

ALTER TABLE sandbox.analitica.ventas
ADD CONSTRAINT chk_fecha_valida
CHECK (fecha >= DATE '2000-01-01' AND fecha < DATE '2100-01-01');

ALTER TABLE sandbox.analitica.ventas
ADD CONSTRAINT chk_cantidad CHECK (cantidad BETWEEN 1 AND 100000);

ALTER TABLE sandbox.analitica.ventas
ADD CONSTRAINT chk_categoria CHECK (categoria IN ('A', 'B', 'C'));
```

CHECK requiere una expresión booleana determinista sobre columnas de la propia fila. Delta verifica datos existentes al añadir la restricción y valida las escrituras posteriores. Evita confiar en el comportamiento de NULL de una expresión: añade NOT NULL explícito o define de manera inequívoca cuándo se permiten ausencias. Para permitir una fecha desconocida de forma expresa se puede usar `CHECK (fecha IS NULL OR fecha >= DATE '2000-01-01')`. Si la fecha es obligatoria, usa NOT NULL más la regla de rango.

Una condición relativa a la fecha actual como `CHECK (fecha <= current_date())` no es una buena constraint persistente y puede rechazarse por no determinista. Si se necesita validar que una fecha no supera el día de carga, registrar `fecha_ingesta DATE NOT NULL` y utilizar `CHECK (fecha <= fecha_ingesta)`; comprobar que `fecha_ingesta` tiene procedencia fiable. También se puede filtrar en el proceso de ingestión y enviar registros inválidos a cuarentena. Una cadena con una fecha imposible puede fallar en el cast antes de alcanzar CHECK; usar `try_cast` en staging para diagnosticar.

```sql
SELECT COUNT(*) AS invalidas
FROM sandbox.analitica.ventas
WHERE fecha IS NULL OR fecha < DATE '2000-01-01' OR fecha >= DATE '2100-01-01';

ALTER TABLE sandbox.analitica.ventas ALTER COLUMN fecha SET NOT NULL;
ALTER TABLE sandbox.analitica.ventas ALTER COLUMN fecha DROP NOT NULL;
ALTER TABLE sandbox.analitica.ventas DROP CONSTRAINT chk_importe;
```

La comprobación inicial puede escanear toda la tabla; añadir constraints puede cambiar requisitos de protocolo para escritores. Revisar impacto y compatibilidad. CHECK no permite implementar reglas que requieran otras filas, agregaciones, ventanas o subconsultas, como unicidad global o saldo total.

### Claves informativas y verificaciones reales

```sql
-- Si venta_id se ha validado y definido NOT NULL:
ALTER TABLE sandbox.analitica.ventas
ADD CONSTRAINT pk_ventas PRIMARY KEY (venta_id);

-- Ejemplo independiente: requiere tablas/columnas existentes y clave de referencia válida.
ALTER TABLE sandbox.analitica.pedidos
ADD CONSTRAINT fk_cliente FOREIGN KEY (cliente_id)
REFERENCES sandbox.analitica.clientes (cliente_id);
```

Las claves informativas describen relaciones; no impiden duplicados ni referencias huérfanas. Una tabla Delta no funciona automáticamente como una base relacional transaccional con PK/FK enforced. RELY permite al optimizador utilizar ciertas constraints como supuestos; solo configurarlo si se garantiza su cumplimiento porque resultados incorrectos son posibles de otro modo. Antes de declarar PK/FK, comprobar calidad con consultas:

```sql
SELECT venta_id, COUNT(*) AS n
FROM sandbox.analitica.ventas
GROUP BY venta_id HAVING COUNT(*) > 1 OR venta_id IS NULL;

SELECT p.cliente_id, COUNT(*) AS n
FROM sandbox.analitica.pedidos p
LEFT ANTI JOIN sandbox.analitica.clientes c ON p.cliente_id = c.cliente_id
WHERE p.cliente_id IS NOT NULL GROUP BY p.cliente_id;
```

Metadatos y reglas registradas:

```sql
SHOW TBLPROPERTIES sandbox.analitica.ventas;
SELECT * FROM sandbox.information_schema.table_constraints
WHERE table_schema = 'analitica' AND table_name = 'ventas';
```

La disponibilidad y visibilidad de `information_schema` dependen de UC y de permisos. Para CHECK, las propiedades `delta.constraints.*` son una referencia útil en Delta. Las reglas de calidad de pipeline (expectations) y constraints de tabla son complementarias: las primeras pueden permitir cuarentena o métricas, las segundas impiden escrituras que violen las reglas enforced.

## D.6. Clonación: DEEP CLONE, SHALLOW CLONE y REPLACE

CLONE crea una tabla Delta a partir del snapshot de una fuente. La sintaxis utiliza dos palabras: `DEEP CLONE`, no `DEEPCLONE`. El clon obtiene su propio historial; no copia todo el historial transaccional de la tabla original. Las propiedades de gobierno, grants, etiquetas y otros metadatos no se deben dar por heredados.

```sql
CREATE TABLE sandbox.analitica.ventas_deep
DEEP CLONE sandbox.analitica.ventas;

CREATE TABLE sandbox.analitica.ventas_snapshot_v5
DEEP CLONE sandbox.analitica.ventas VERSION AS OF 5;

CREATE TABLE sandbox.analitica.ventas_shallow
SHALLOW CLONE sandbox.analitica.ventas;
```

| Propiedad | DEEP CLONE | SHALLOW CLONE |
|---|---|---|
| Metadatos de snapshot | Copia | Copia |
| Archivos originales | Copia física de los archivos necesarios | Referencias a los archivos fuente |
| Historial | Propio | Propio |
| Cambios posteriores del original | No se reflejan automáticamente | No se reflejan automáticamente |
| Independencia física inicial | Sí | No, depende de archivos referenciados |
| Coste inicial | Mayor almacenamiento/I/O | Normalmente menor |
| Uso típico | Backup lógico de snapshot, reproducibilidad | Sandbox, exploración económica |

El shallow clone tiene transacciones propias: escribir en él no modifica la tabla original. No es una vista. En Hive Metastore, VACUUM de la fuente puede borrar archivos que el shallow clone todavía necesita. Unity Catalog coordina retención de archivos referenciados para clones compatibles; existen reglas específicas según tablas administradas/externas, Runtime y borrado. No usar la dependencia de un shallow clone como estrategia de archivo permanente. UC soporta shallow clones de tablas Delta administradas desde DBR 13.3 LTS y de tablas externas según versión y tipo; revisar requisitos concretos. No se puede asumir que `CREATE OR REPLACE` sobrescribe shallow clones existentes de UC.

### REPLACE con deep clone: refresco explícito, no sincronización continua

```sql
CREATE OR REPLACE TABLE sandbox.analitica.ventas_deep
DEEP CLONE sandbox.analitica.ventas;
```

En una tabla Delta clonada compatible, la nueva ejecución puede reutilizar copias previas y copiar únicamente los archivos/metadatos necesarios desde el último clone. Esto reduce I/O, pero la actualización es unidireccional y solo sucede cuando se ejecuta la sentencia. El destino adopta el snapshot de origen solicitado: cambios propios del clon pueden quedar sustituidos. No es una fusión bidireccional.

Ejemplo temporal: el lunes se clona la fuente v5; el martes la fuente llega a v8; el clon sigue con su snapshot del lunes. El miércoles se ejecuta de nuevo `CREATE OR REPLACE ... DEEP CLONE`; ahora refleja el snapshot elegido de la fuente, y el historial del clon registra su propia nueva operación. El número de versión del clon no debe confundirse con el de la fuente.

Si el requisito es sincronización periódica, programar un Job autorizado que ejecute el refresh explícitamente. Si el requisito es seguir cambios de filas, considerar CDF, MERGE incremental o un pipeline. Si se quiere consultar siempre los datos vigentes sin materializar copia, utilizar una vista. Para reproducibilidad científica, registrar identificador de fuente, versión, destino, fecha y operación. Un clon no sustituye una política completa de backup/DR.

## D.7. Vistas persistentes, temporales y globales

Una vista ordinaria almacena la consulta (definición lógica), no una copia independiente de los registros. Al consultarla se resuelve su definición y se accede a las fuentes según semántica y gobierno aplicables. Puede ocultar columnas, centralizar reglas de negocio y dar un contrato estable a consumidores.

```sql
CREATE VIEW sandbox.analitica.v_ventas_positivas AS
SELECT venta_id, fecha, categoria, importe
FROM sandbox.analitica.ventas
WHERE importe > 0;

SELECT * FROM sandbox.analitica.v_ventas_positivas LIMIT 20;
SHOW CREATE TABLE sandbox.analitica.v_ventas_positivas;
DESCRIBE TABLE EXTENDED sandbox.analitica.v_ventas_positivas;
```

Preferir columnas explícitas a SELECT * para evitar cambios inesperados de contrato. `CREATE OR REPLACE VIEW` reemplaza la definición; revisar preservación de permisos y metadatos según versión. `ALTER VIEW ... AS SELECT ...` permite modificar la definición en casos compatibles. Una vista no necesita OPTIMIZE o VACUUM propios: esas operaciones corresponden a sus tablas Delta fuente. Las vistas materializadas son objetos diferentes, con almacenamiento y mecanismos de refresh gestionados; no confundirlas con una vista ordinaria ni con CTAS.

### SHOW TABLES y catálogo de objetos

```sql
SHOW TABLES IN sandbox.analitica;
SHOW TABLES IN sandbox.analitica LIKE 'ventas*';
SHOW VIEWS IN sandbox.analitica;
SELECT table_name, table_type, data_source_format
FROM sandbox.information_schema.tables
WHERE table_schema = 'analitica' ORDER BY table_name;
```

`SHOW TABLES` puede listar tanto tablas como vistas y objetos temporales visibles, según sesión y motor. La columna `isTemporary` identifica objetos temporales, no distingue por sí sola una vista persistente de una tabla. `SHOW VIEWS`, `DESCRIBE TABLE EXTENDED` e INFORMATION_SCHEMA ayudan a diferenciarlos. No aparecer en la lista no demuestra inexistencia: puede ser falta de permisos.

### Vistas temporales de sesión

```sql
CREATE OR REPLACE TEMP VIEW tmp_ventas AS
SELECT fecha, importe FROM sandbox.analitica.ventas WHERE importe > 0;
SELECT AVG(importe) FROM tmp_ventas;
DROP VIEW IF EXISTS tmp_ventas;
```

```python
df = spark.table('sandbox.analitica.ventas').filter('importe > 0')
df.createOrReplaceTempView('tmp_ventas')
display(spark.sql('SELECT fecha, SUM(importe) FROM tmp_ventas GROUP BY fecha'))
spark.catalog.dropTempView('tmp_ventas')
```

TEMP VIEW es local a la sesión Spark/SQL que la crea. No se registra como vista permanente de Unity Catalog, no tiene nombre de tres partes y su definición desaparece al cerrar la sesión. Crear una vista no ejecuta necesariamente la consulta ni cachea datos. Puede permitir trabajar con SQL sobre un DataFrame PySpark sin persistirlo. Un nombre temporal puede ocultar un objeto persistente no cualificado: utilizar nombres inequívocos.

### Vistas temporales globales

```sql
CREATE GLOBAL TEMP VIEW tmp_global_ventas AS
SELECT fecha, importe FROM sandbox.analitica.ventas;
SELECT * FROM global_temp.tmp_global_ventas;
SHOW TABLES IN global_temp;
DROP VIEW IF EXISTS global_temp.tmp_global_ventas;
```

```python
spark.table('sandbox.analitica.ventas').createOrReplaceGlobalTempView('tmp_global_ventas')
display(spark.table('global_temp.tmp_global_ventas'))
# En otra sesión de la misma aplicación Spark, si el entorno lo permite:
# spark.newSession().sql('SELECT * FROM global_temp.tmp_global_ventas')
spark.catalog.dropGlobalTempView('tmp_global_ventas')
```

La vista global vive durante la aplicación Spark, no eternamente ni a escala del workspace. Puede compartirse entre sesiones de esa aplicación si el compute y aislamiento lo permiten. El esquema especial suele referenciarse como `global_temp`; documentación reciente lo identifica también como `system.global_temp`. No se crea manualmente ese esquema. Las global temp views son una funcionalidad de Spark/Databricks Runtime; no presuponer soporte en SQL Warehouse, serverless o modos de acceso que restringen determinadas APIs. Si no funciona entre notebooks, puede tratarse de aislamiento de sesiones o compute diferente. Para compartir resultados entre usuarios, jobs, warehouses o clústeres, usar una tabla o vista persistente gobernada por UC.

| Objeto | Persiste | Materializa filas | Actualización |
|---|---|---|---|
| CTE (`WITH ...`) | Una sentencia | No por definición | Se evalúa en la consulta |
| TEMP VIEW | Sesión | No | Consulta sobre su definición |
| GLOBAL TEMP VIEW | Aplicación Spark compatible | No | Consulta sobre su definición |
| VIEW persistente | Catálogo | No | Consulta sobre su definición |
| MATERIALIZED VIEW | Catálogo | Sí | Refresh gestionado |
| CTAS / tabla Delta | Catálogo | Sí | Escritura explícita |
| CLONE | Catálogo | Deep: copia; shallow: referencias | Refresh explícito |

# E. Operaciones vectoriales y NumPy

## E.1. Conceptos: vector, espacio vectorial, embedding y representación en Databricks

Un vector de dimensión d es una secuencia ordenada de d componentes numéricos. Una matriz X de forma (n, d) representa n observaciones de dimensión d. Un embedding es un vector aprendido por un modelo que representa un objeto (texto, imagen, entidad, producto) en un espacio en el que las relaciones geométricas tienen significado para la tarea. No todos los vectores son embeddings: también pueden ser variables de negocio estandarizadas, series temporales transformadas o features de modelos.

Dos embeddings solo son directamente comparables si corresponden a espacios compatibles: mismo modelo/versionado y preprocesamiento (o un procedimiento de alineación validado), dimensiones y métrica coherentes. Tener 768 dimensiones en dos modelos diferentes no implica que sus coordenadas sean comparables.

| Representación | Entorno | Uso |
|---|---|---|
| `ARRAY<FLOAT>` | Spark SQL/Delta | Almacenamiento y funciones vectoriales nativas recientes |
| `ARRAY<DOUBLE>` | Spark SQL/Delta | Mayor precisión, funciones genéricas de arrays |
| `DenseVector` / `SparseVector` (`VectorUDT`) | PySpark ML | Estimadores y transformadores Spark ML |
| `numpy.ndarray` | Python/NumPy | Álgebra lineal en memoria de un proceso |
| Índice vectorial | Databricks AI Search u otros motores compatibles | Recuperación de vecinos eficientes a gran escala |

```sql
CREATE TABLE sandbox.analitica.entidades_embeddings (
  entidad_id STRING NOT NULL,
  texto STRING,
  embedding ARRAY<FLOAT>,
  modelo_embedding STRING,
  dimension INT,
  fecha_generacion TIMESTAMP
) USING DELTA;

ALTER TABLE sandbox.analitica.entidades_embeddings
ADD CONSTRAINT chk_dimension
CHECK (dimension > 0 AND size(embedding) = dimension);
```

La dimensión almacenada no garantiza por sí sola que todas las filas utilicen un modelo compatible. Validar también el nombre y versión de modelo, NULL, arrays vacíos, NaN, infinitos y vectores cero. La restricción de tamaño no es un índice ni acelera la búsqueda de vecinos. Para embeddings de una única dimensión fija puede utilizarse `CHECK (size(embedding) = 768)` junto con NOT NULL cuando proceda.

```sql
SELECT modelo_embedding, size(embedding) AS d, COUNT(*) AS n
FROM sandbox.analitica.entidades_embeddings
GROUP BY modelo_embedding, size(embedding);

SELECT entidad_id FROM sandbox.analitica.entidades_embeddings
WHERE embedding IS NULL OR size(embedding) = 0
   OR exists(embedding, x -> x IS NULL OR isnan(x) OR abs(x) = CAST('Infinity' AS FLOAT));
```

## E.2. Fundamentos matemáticos de las métricas

Sean a y b vectores reales de igual dimensión d. Las métricas se calculan sobre componentes alineadas.

| Operación | Expresión | Interpretación |
|---|---|---|
| Producto escalar | a·b = sum(a_i b_i) | Alineación influida por las magnitudes; mayor suele ser mejor en recuperación MIPS |
| Norma L1 | sum(abs(a_i)) | Longitud Manhattan |
| Norma L2 | sqrt(sum(a_i²)) | Longitud euclídea |
| Norma L∞ | max(abs(a_i)) | Máximo valor absoluto |
| Similitud coseno | (a·b) / (norma2(a) norma2(b)) | Dirección; de -1 a 1 |
| Distancia coseno | 1 - cos(a,b) | Menor indica mayor similitud; no siempre cumple axiomas de métrica |
| Distancia euclídea | sqrt(sum((a_i-b_i)²)) | Distancia geométrica, sensible a escala |
| Distancia Manhattan | sum(abs(a_i-b_i)) | Diferencia absoluta acumulada |
| Mahalanobis | sqrt((a-b)^T Σ⁻¹ (a-b)) | Distancia que tiene en cuenta varianzas y correlaciones |
| Normalización L2 | a / norma2(a) | Convierte a vector unitario sin cambiar dirección |

Ejemplo a=(3,4), b=(4,3): producto escalar=24, norma L2 de ambos=5, coseno=0,96, distancia euclídea=sqrt(2), Manhattan=2. El vector a normalizado es (0,6; 0,8). Si ambos vectores tienen norma L2 igual a 1, se cumple `distancia_L2² = 2 - 2*coseno`. Por ello, el ranking por coseno descendente y por L2 ascendente coincide en vectores unitarios, salvo empates/precisión. No ocurre necesariamente en vectores sin normalizar.

### Normalización frente a estandarización

- Normalizar por fila (L2) modifica la magnitud de cada vector. Adecuado si interesa dirección y el modelo/índice lo contempla.
- Estandarizar por columna transforma cada variable usando media y desviación estándar de la población de entrenamiento. Adecuado para variables tabulares en escalas distintas. No equivale a normalizar embeddings.
- Min-max por columna transforma una variable a un rango, por ejemplo [0,1], usando extremos aprendidos. Sensible a outliers.
- Whitening transforma mediante la covarianza para descorrelacionar y escalar. Puede cambiar la geometría semántica original de embeddings.

No normalizar automáticamente cualquier embedding: respetar métrica y recomendaciones del modelo. En ML ajustar parámetros de transformación únicamente con train y reutilizarlos en validación, test y producción.

## E.3. Funciones vectoriales nativas de Databricks SQL

La familia SQL `vector_*` documentada para DBR 18.1 y superiores opera con `ARRAY<FLOAT>`. No significa que DBR 18.1 sea el Runtime recomendado hoy: elegir una versión soportada y autorizada que incluya las funciones. Verificar disponibilidad real en el warehouse o compute del proyecto. No confundir las funciones escalares con una API de índice vectorial.

```sql
SHOW FUNCTIONS LIKE 'vector_*';
DESCRIBE FUNCTION EXTENDED vector_cosine_similarity;
DESCRIBE FUNCTION EXTENDED vector_norm;
```

| Función | Sintaxis | Resultado / uso |
|---|---|---|
| `vector_inner_product` | `vector_inner_product(a,b)` | Producto escalar FLOAT; mayor puntuación según objetivo |
| `vector_cosine_similarity` | `vector_cosine_similarity(a,b)` | Similitud angular FLOAT; ordenar DESC |
| `vector_l2_distance` | `vector_l2_distance(a,b)` | Distancia euclídea FLOAT; ordenar ASC |
| `vector_norm` | `vector_norm(a[,degree])` | Norma del vector |
| `vector_normalize` | `vector_normalize(a[,degree])` | Array float unitario; grado 1, 2 (default) o infinito según función |

```sql
WITH vectores AS (
  SELECT array(3.0F, 4.0F) AS a, array(4.0F, 3.0F) AS b
)
SELECT vector_inner_product(a,b) AS dot,
       vector_cosine_similarity(a,b) AS coseno,
       1.0 - vector_cosine_similarity(a,b) AS distancia_coseno,
       vector_l2_distance(a,b) AS distancia_l2,
       vector_norm(a, 2.0F) AS norma_l2,
       vector_norm(a, 1.0F) AS norma_l1,
       vector_normalize(a, 2.0F) AS unitario
FROM vectores;
```

El sufijo `F` fuerza literales FLOAT; `array(3.0,4.0)` puede inferir DECIMAL, y `ARRAY<DOUBLE>` no es aceptado por estas funciones. Conversión explícita: `CAST(embedding AS ARRAY<FLOAT>)`. El cast puede reducir precisión, por lo que conservar DOUBLE si el algoritmo lo exige y utilizar funciones compatibles.

Casos límite: dimensiones distintas causan error; entradas NULL o componentes NULL producen NULL en las funciones documentadas de coseno, distancia L2 y normalización. El coseno no está definido para norma cero y devuelve NULL; la normalización de un vector cero también devuelve NULL. Coseno de arrays vacíos devuelve NULL, L2 de dos arrays vacíos devuelve cero y normalización de array vacío devuelve un array vacío. Ninguno representa un embedding válido de negocio. Filtrar datos no válidos antes de ordenar o indexar. SQL puede colocar NULL primero en ASC si no se explicita `NULLS LAST`.

### Recuperación de entidades por similitud (búsqueda exacta)

```sql
WITH consulta AS (
  -- Ilustración de dimensión 3; sustituir por el embedding real del mismo modelo.
  SELECT array(0.10F, 0.30F, 0.90F) AS q
), puntuadas AS (
  SELECT e.entidad_id, e.texto,
         CASE WHEN size(e.embedding) = size(c.q)
              THEN vector_cosine_similarity(e.embedding, c.q) END AS similitud
  FROM sandbox.analitica.entidades_embeddings e CROSS JOIN consulta c
  WHERE e.modelo_embedding = 'modelo-demo-v1' AND e.dimension = 3
)
SELECT * FROM puntuadas WHERE similitud IS NOT NULL
ORDER BY similitud DESC, entidad_id ASC LIMIT 10;
```

La consulta calcula el score de candidatos en la tabla. El LIMIT no evita necesariamente calcular todas las similitudes. Complejidad aproximada O(n*d) para una consulta contra n vectores; comparar todas las parejas de dos conjuntos de n y m registros cuesta O(n*m*d). Filtrar primero por permisos, modelo, categoría u otros criterios relevantes. Evitar cross joins masivos indiscriminados.

Para millones de embeddings y muchas consultas de baja latencia, evaluar un índice de Databricks AI Search (antes Vector Search) con estrategia ANN y medir recall@k, latencia, actualización, coste y filtros de seguridad. Las capacidades SQL `NEAREST BY` / `APPROX NEAREST BY` y optimización vectorial de tablas Unity Catalog son funcionalidades diferenciadas y dependientes de versión/preview; no asumir que crear una columna ARRAY crea automáticamente un índice. Consultar documentación y habilitaciones del entorno.

## E.4. Spark SQL compatible: funciones de orden superior y operaciones vectoriales

Si no están disponibles las funciones `vector_*`, construir las métricas con expresiones nativas de Spark, sin UDF Python. `zip_with(a,b,(x,y)->...)` combina componentes; si las longitudes difieren puede rellenar con NULL, por lo que validar dimensión. `transform(a,x->...)` aplica una función a cada componente; `aggregate(a,inicial,(acc,x)->...)` reduce el array. Usar acumuladores DOUBLE para precisión y compatibilidad de tipos.

```sql
WITH entrada AS (
  SELECT array(3.0D,4.0D) AS a, array(4.0D,3.0D) AS b
), metricas AS (
  SELECT a, b,
    aggregate(zip_with(a,b,(x,y) -> x*y), 0.0D, (s,x) -> s+x) AS dot,
    sqrt(aggregate(a,0.0D,(s,x) -> s+x*x)) AS na,
    sqrt(aggregate(b,0.0D,(s,x) -> s+x*x)) AS nb,
    sqrt(aggregate(zip_with(a,b,(x,y) -> (x-y)*(x-y)),0.0D,(s,x) -> s+x)) AS l2,
    aggregate(zip_with(a,b,(x,y) -> abs(x-y)),0.0D,(s,x) -> s+x) AS l1
  FROM entrada
  WHERE a IS NOT NULL AND b IS NOT NULL
    AND size(a) > 0 AND size(a) = size(b)
    AND NOT exists(a, x -> x IS NULL OR isnan(x) OR abs(x) = CAST('Infinity' AS DOUBLE))
    AND NOT exists(b, x -> x IS NULL OR isnan(x) OR abs(x) = CAST('Infinity' AS DOUBLE))
)
SELECT dot, na, nb, l2, l1,
       CASE WHEN na > 0 AND nb > 0 THEN dot/(na*nb) END AS coseno,
       CASE WHEN na > 0 THEN transform(a,x -> x/na) END AS a_normalizado
FROM metricas;
```

Las expresiones nativas permanecen dentro del plan Spark y evitan transferir cada fila al intérprete Python. Catalyst puede analizarlas, optimizarlas y distribuirlas. El grado concreto de aceleración (incluido Photon) depende de operadores soportados y plan físico; verificar `EXPLAIN FORMATTED`.

## E.5. PySpark: operaciones distribuidas con arrays y Spark ML

PySpark no significa ejecutar todo en Python: `F.expr`, `F.col`, `F.transform`, `F.aggregate` y otras funciones construyen expresiones que ejecuta Spark. A diferencia de una Python UDF tradicional, no serializan cada fila para aplicar lógica Python arbitraria. Esta es la primera alternativa para operaciones vectoriales repetibles por fila a gran escala.

```python
from pyspark.sql import functions as F

# DataFrame con una fila por entidad y dos arrays del mismo modelo.
pares = spark.createDataFrame([('e1', [3.0, 4.0], [4.0, 3.0])], ['id', 'a', 'b'])
validos = pares.filter('a IS NOT NULL AND b IS NOT NULL AND size(a) > 0 AND size(a) = size(b)')
validos = validos.filter('NOT exists(a, x -> x IS NULL OR isnan(x)) AND NOT exists(b, x -> x IS NULL OR isnan(x))')
metricas = (validos
    .withColumn('dot', F.expr('aggregate(zip_with(a,b,(x,y)->x*y),0.0D,(s,x)->s+x)'))
    .withColumn('na', F.expr('sqrt(aggregate(a,0.0D,(s,x)->s+x*x))'))
    .withColumn('nb', F.expr('sqrt(aggregate(b,0.0D,(s,x)->s+x*x))'))
    .withColumn('coseno', F.when((F.col('na') > 0) & (F.col('nb') > 0),
                                 F.col('dot')/(F.col('na')*F.col('nb'))))
    .withColumn('a_unitario', F.when(F.col('na') > 0, F.expr('transform(a,x->x/na)'))))
display(metricas)
```

Si el Runtime dispone de funciones vectoriales nativas, utilizar sus nombres SQL desde PySpark, independientemente de dónde esté expuesto el wrapper Python:

```python
nativas = pares.select('id', F.expr('vector_cosine_similarity(CAST(a AS ARRAY<FLOAT>), CAST(b AS ARRAY<FLOAT>))').alias('sim'))
```

### Spark ML: vectorización de features, escalado y PCA

```python
from pyspark.ml.feature import VectorAssembler, StandardScaler, Normalizer, PCA

# df_train y df_test contienen features numéricas válidas e idéntico esquema.
assembler = VectorAssembler(inputCols=['f1','f2','f3'], outputCol='features')
train_v = assembler.transform(df_train)
test_v = assembler.transform(df_test)
scaler = StandardScaler(inputCol='features', outputCol='scaled', withMean=True, withStd=True)
scaler_model = scaler.fit(train_v)
train_s = scaler_model.transform(train_v)
test_s = scaler_model.transform(test_v)
pca_model = PCA(k=2, inputCol='scaled', outputCol='pca').fit(train_s)
train_pca = pca_model.transform(train_s)
test_pca = pca_model.transform(test_s)
print(pca_model.explainedVariance)
# Normalización L2 por fila, alternativa cuando es adecuada:
normalizer = Normalizer(inputCol='features', outputCol='unit_vector', p=2.0)
```

`withMean=True` puede densificar vectores dispersos y aumentar memoria; no aplicarlo ciegamente a matrices sparse. VectorAssembler requiere un tratamiento explícito de nulos/NaN. `fit` aprende parámetros; `transform` aplica parámetros existentes. La API Spark ML y su soporte en Spark Connect/serverless o modos de acceso varía por Runtime. Si no está disponible, utilizar compute autorizado compatible o un método alternativo. Para convertir entre arrays y vectores ML, consultar `pyspark.ml.functions.array_to_vector` y `vector_to_array`.

Spark ML PCA es útil para muchas filas y un número de features manejable, pero no significa que la covarianza de millones de dimensiones sea barata. La PCA depende de la dimensión y del algoritmo utilizado, no solo del número de filas.

## E.6. NumPy: sintaxis de álgebra lineal y operaciones habituales

NumPy es una biblioteca de arrays multidimensionales y operaciones matriciales optimizadas. En un notebook, el código NumPy ordinario opera en la memoria del proceso Python (generalmente el driver en Spark). No se distribuye automáticamente por tener un clúster. Es adecuado para matrices pequeñas/medianas, parámetros de un modelo, cálculos analíticos y prototipos. No convertir una tabla masiva a NumPy mediante `collect()` o `toPandas()` sin estimar y limitar memoria.

```python
import numpy as np

a = np.array([3., 4.], dtype=np.float64)
b = np.array([4., 3.], dtype=np.float64)
assert a.shape == b.shape and a.ndim == 1
assert np.isfinite(a).all() and np.isfinite(b).all()

dot = a @ b                  # Producto escalar para vectores 1D
l2 = np.linalg.norm(a-b)      # Euclídea
l1 = np.linalg.norm(a-b, ord=1)
linf = np.linalg.norm(a-b, ord=np.inf)
na, nb = np.linalg.norm(a), np.linalg.norm(b)
cos = float(np.clip(dot/(na*nb), -1, 1)) if na > 0 and nb > 0 else np.nan
unit = a/na if na > 0 else np.full_like(a, np.nan)
```

| Función | Sintaxis / resultado | Recomendación |
|---|---|---|
| `np.array`, `np.asarray` | Construye/convierte arrays | Fijar dtype y comprobar shape |
| `np.dot(a,b)`, `a @ b` | Producto escalar/matricial según dimensiones | Usar `@` para álgebra matricial explícita |
| `a*b` | Multiplicación elemento a elemento | No confundir con producto matricial |
| `np.linalg.norm` | Norma con `ord`, `axis`, `keepdims` | `axis=1` para norma por fila |
| `np.sum`, `np.mean`, `np.std` | Reducciones | Especificar axis y ddof cuando corresponda |
| `np.outer(a,b)` | Matriz de productos a_i b_j | Covarianza, proyecciones, rank-1 |
| `np.transpose`, `X.T` | Transposición | En vector 1D, `.T` no cambia forma |
| `np.cov(X,rowvar=False)` | Covarianza entre columnas | Filas son observaciones |
| `np.corrcoef(X,rowvar=False)` | Correlación entre columnas | Revisar varianza cero |
| `np.linalg.solve(A,b)` | Resuelve A x=b | Preferible a calcular inv(A) @ b |
| `np.linalg.inv(A)` | Inversa cuadrada no singular | Evitar cuando solve basta |
| `np.linalg.pinv(A)` | Pseudoinversa | Útil en singularidad, con criterio de corte |
| `np.linalg.lstsq(A,b,rcond=None)` | Mínimos cuadrados | Sistemas sobredeterminados |
| `np.linalg.matrix_rank(A)` | Rango numérico | Diagnóstico de dependencia lineal |
| `np.linalg.cond(A)` | Número de condición | Detectar inestabilidad |
| `np.linalg.eigh(A)` | Autovalores/vectores para simétrica | Covarianzas y PCA |
| `np.linalg.eig(A)` | Autovalores/vectores generales | Puede devolver complejos |
| `np.linalg.svd(A,full_matrices=False)` | U, s, Vh | Reducción de dimensión, rango bajo |
| `np.linalg.qr(A)` | Q, R | Bases ortogonales y mínimos cuadrados |
| `np.linalg.cholesky(A)` | L tal que A=L L.T | Matrices simétricas definidas positivas |

`axis=0` reduce observaciones (una estadística por feature); `axis=1` reduce features (una estadística por observación). Broadcasting permite operar una matriz (n,d) con un vector (d,) sin replicar explícitamente el vector. Sin embargo, un tensor de diferencias (n,m,d) para todas las parejas puede ser enorme: evitar materialización masiva.

### Comparación de un vector con una matriz de embeddings

```python
X = np.array([[3.,4.], [4.,3.], [-3.,-4.]])
q = np.array([3.,4.])
normas = np.linalg.norm(X, axis=1, keepdims=True)
X_unit = np.divide(X, normas, out=np.zeros_like(X), where=normas > 0)
q_norm = np.linalg.norm(q)
if q_norm == 0:
    raise ValueError('Consulta con norma cero')
scores = X_unit @ (q/q_norm)
scores[normas[:,0] == 0] = -np.inf  # Excluir candidatos no válidos
orden = np.argsort(-scores, kind='stable')
print(orden[:2], scores[orden[:2]])
```

Para gran n, `np.argpartition` selecciona candidatos top-k sin ordenar todos; ordenar posteriormente esos candidatos y resolver empates. No confundir posiciones de matriz con IDs de entidades; mantener correspondencia explícita. FLOAT32 ocupa 4 bytes por componente y FLOAT64 8: un millón de vectores de 768 componentes requiere aproximadamente 3,07 GB solo en FLOAT32, sin overhead, copias, buffers ni índices.

## E.7. Distancia de Mahalanobis: concepto, estimación y cálculo

La distancia euclídea supone que cada dirección tiene escala comparable y no corrige correlaciones. Mahalanobis utiliza una matriz de covarianza Σ estimada en una población de referencia. Una desviación en una dirección muy variable pesa menos; una desviación en una dirección poco variable pesa más. Resulta útil para detección de anomalías multivariantes, comparación de perfiles y diagnóstico de distribuciones correlacionadas. No es automáticamente mejor que el coseno para embeddings semánticos.

Para dos vectores a y b, d_M(a,b)=sqrt((a-b)^T Σ⁻¹ (a-b)). Para detectar anomalías con respecto a una población, b puede ser la media μ de train. Si Σ=I, Mahalanobis coincide con L2; si Σ es diagonal, es L2 ponderada por varianzas. Si Σ es singular o está mal condicionada, la inversa puede no existir o amplificar ruido. Es habitual con variables redundantes o d >= n.

```python
import numpy as np

# Filas: observaciones de entrenamiento; columnas: variables.
X_train = np.array([[1.,2.],[2.,1.],[3.,5.],[4.,3.],[5.,7.]])
mu = X_train.mean(axis=0)
S = np.atleast_2d(np.cov(X_train, rowvar=False, ddof=1))
print('Condicion:', np.linalg.cond(S))

# Regularización ilustrativa: ajustar lambda con datos de train/validación.
lam = 1e-6 * max(np.trace(S)/S.shape[0], 1.0)
S_reg = S + lam*np.eye(S.shape[0])

x = np.array([6.,8.])
delta = x-mu
# Resolver S_reg y = delta, sin formar una inversa explícita.
y = np.linalg.solve(S_reg, delta)
d2 = float(delta @ y)
if d2 < -1e-9:
    raise ValueError('Covarianza o cálculo inválido')
mahal = np.sqrt(max(d2, 0.0))
print(mahal)
```

Cálculo eficiente para un lote utilizando Cholesky (Σ=L L^T):

```python
L = np.linalg.cholesky(S_reg)
X_eval = np.array([[2.,2.],[6.,8.],[20.,30.]])
Z = np.linalg.solve(L, (X_eval-mu).T).T
scores = np.linalg.norm(Z, axis=1)
```

La transformación `L⁻¹(x-μ)` lleva a un espacio donde la distancia euclídea equivale a Mahalanobis respecto a Σ regularizada. Si se usan varios lotes, estimar μ y Σ una vez, versionarlos y reutilizarlos. En SciPy `scipy.spatial.distance.mahalanobis(a,b,VI)` recibe la inversa de covarianza, no la covarianza; en sklearn `LedoitWolf` permite estimación con shrinkage y `.mahalanobis(X)` retorna distancias cuadráticas. Para alta dimensión valorar covarianza diagonal, shrinkage, reducción PCA, estimadores robustos y validación de falsos positivos. No elegir umbrales chi-cuadrado sin revisar supuestos de distribución y estimación.

## E.8. Descomposiciones y reducción de dimensionalidad

### SVD (Singular Value Decomposition)

Para una matriz X de forma (n,d), la SVD reducida factoriza X = U diag(s) Vh. Si r=min(n,d), U tiene forma (n,r), s tiene r valores singulares no negativos y Vh tiene forma (r,d). Una aproximación de rango k conserva las k primeras direcciones de mayor energía. SVD se aplica también a matrices rectangulares y no requiere formar una covarianza explícita.

```python
X = np.array([[1.,2.,3.],[2.,3.,5.],[3.,5.,8.],[4.,6.,10.]])
U, s, Vh = np.linalg.svd(X, full_matrices=False)
k = 2
X_aprox = (U[:,:k] * s[:k]) @ Vh[:k,:]
error_frobenius = np.linalg.norm(X-X_aprox, ord='fro')
print(s, error_frobenius)
```

Aplicaciones: reducción de rango, compresión, diagnóstico de colinealidad, sistemas de recomendación y análisis de texto. TruncatedSVD de scikit-learn evita centrar automáticamente datos sparse; no es idéntico a PCA centrada.

### PCA (Principal Component Analysis)

PCA encuentra direcciones ortogonales de máxima varianza en datos centrados; si las variables tienen unidades distintas, considerar estandarizar con parámetros de train. La SVD de X centrada proporciona componentes principales en las filas de Vh. No confundir las coordenadas proyectadas (scores) con los vectores de componentes (loadings/direcciones).

```python
X_train = X
mu = X_train.mean(axis=0)
Xc = X_train-mu
U, s, Vh = np.linalg.svd(Xc, full_matrices=False)
k = 2
componentes = Vh[:k,:]
Z_train = Xc @ componentes.T
varianzas = s**2/(X_train.shape[0]-1)
if varianzas.sum() > 0:
    ratio = varianzas/varianzas.sum()
    print('Varianza acumulada:', ratio[:k].sum())
X_test = np.array([[5.,8.,13.]])
Z_test = (X_test-mu) @ componentes.T
X_reconstruida = Z_test @ componentes + mu
```

Usar `np.linalg.eigh` sobre una covarianza simétrica es otra implementación; autovalores se devuelven en orden ascendente, ordenar descendente antes de seleccionar componentes. PCA maximiza varianza, no necesariamente calidad predictiva ni relevancia semántica. Seleccionar k con validación y guardar media, escala y componentes. Los signos de componentes pueden variar entre ajustes sin cambiar el subespacio. Evaluar pérdida de señal antes de reemplazar embeddings originales por sus proyecciones.

### Otras descomposiciones

| Método | Factorización | Uso típico |
|---|---|---|
| Eigendecomposition | A=VΛV⁻¹ cuando diagonalizable | Dinámica lineal, sistemas de autovalores |
| Eigh simétrica | A=VΛVᵀ | Covarianzas y PCA |
| QR | A=QR | Ortogonalización, mínimos cuadrados |
| Cholesky | A=LLᵀ | Resolver sistemas SPD y whitening |
| SVD | A=UΣVᵀ | Rango bajo y pseudoinversa |

No invertir una matriz por costumbre; `solve`/factorizaciones suelen ser más estables y eficientes. Comprobar dimensiones, finitud, rango y condición. Utilizar bibliotecas como SciPy, scikit-learn y Spark ML cuando aportan algoritmos específicos, en vez de reimplementarlos siempre.

## E.9. Cuándo utilizar SQL, PySpark, NumPy o UDF

| Necesidad diaria | Primera opción | Motivo |
|---|---|---|
| Coseno o L2 por fila de una tabla Delta | SQL vector_* o PySpark expr | Operaciones distribuidas y simples |
| Normalizar millones de embeddings | Spark SQL/PySpark nativo | Evita recoger datos en el driver |
| Features y joins con varias tablas | PySpark/SQL | Plan distribuido y gobierno UC |
| Álgebra matricial de una muestra acotada | NumPy/SciPy | BLAS/LAPACK y control numérico |
| PCA o escalado sobre datos distribuidos | Spark ML compatible | Estimadores distribuidos y transformaciones reproducibles |
| Algoritmo NumPy personalizado por lotes | pandas UDF / mapInPandas autorizado | Procesamiento vectorizado por lotes, overhead Arrow y memoria |
| Función Python no expresable nativamente | Python UDF, como último recurso | Flexibilidad a cambio de serialización y menor optimización |
| Vecinos semánticos con baja latencia | Índice vectorial compatible | Evita escaneo completo repetitivo |

Una UDF Python normal ejecuta lógica Python por fila o según mecanismo de ejecución; una pandas UDF suele procesar lotes mediante Arrow. Ambas dependen del entorno, y una pandas UDF no convierte automáticamente toda la tabla en una única matriz global. Si Mahalanobis se calcula por lotes, la covarianza debe ser una referencia común estimada previamente; estimarla por lote produciría puntuaciones incompatibles. No instalar paquetes o usar broadcast variables si las políticas del compute no lo permiten.

Para tu caso de entidades/tablas con embeddings: mantener identificador, modelo, dimensión y vector en Delta; filtrar y cruzar relaciones con SQL/PySpark; calcular similitudes nativas; usar NumPy para experimentación matemática acotada y estimación de transformaciones; persistir resultados y métricas en tablas gobernadas. Si se necesitan búsquedas semánticas recurrentes, diseñar un índice separado y validar su consistencia con la fuente. Power BI puede consumir scores y resultados tabulares en Gold sin importar vectores completos al modelo semántico.

# F. Referencia rápida para el trabajo cotidiano

## F.1. Elegir un comando según intención

| Intención | Comando o API |
|---|---|
| Confirmar catálogo/esquema/sesión | `SELECT current_catalog(), current_schema(), current_user()` |
| Enumerar objetos accesibles | `SHOW CATALOGS`, `SHOW SCHEMAS`, `SHOW TABLES`, `SHOW VIEWS` |
| Inspeccionar columnas y tipos | `DESCRIBE TABLE` / `df.printSchema()` |
| Ver ubicación, tamaño y archivos activos | `DESCRIBE DETAIL` |
| Recuperar definición | `SHOW CREATE TABLE` |
| Ver propiedades y constraints | `SHOW TBLPROPERTIES`, `information_schema` |
| Ver commits recientes | `DESCRIBE HISTORY ... LIMIT 10` |
| Consultar snapshot anterior | `SELECT ... VERSION AS OF` |
| Comparar snapshot anterior y actual | `FULL OUTER JOIN` por clave única o `EXCEPT ALL` |
| Recuperar estado anterior actual | `RESTORE TABLE` (autorización) |
| Crear contrato de tabla | `CREATE TABLE (...) USING DELTA` |
| Crear dataset materializado por consulta | `CREATE TABLE ... AS SELECT` |
| Añadir filas | `INSERT INTO ... (columnas) VALUES ...` |
| Refrescar por clave | `MERGE INTO` |
| Conservar snapshot autónomo | `DEEP CLONE` |
| Copia de exploración dependiente | `SHALLOW CLONE` (compatibilidad) |
| Compartir definición de consulta | `CREATE VIEW ... AS SELECT` |
| SQL sobre DataFrame | `createOrReplaceTempView()` |
| Compactar archivos pequeños | `OPTIMIZE` (evaluar costes) |
| Reorganizar por filtros habituales | `ZORDER` o liquid clustering, no combinarlos |
| Ver candidatos a limpieza | `VACUUM ... DRY RUN` |
| Limpiar físicamente histórico elegible | `VACUUM` (autorización/retención) |
| Borrar objeto del catálogo | `DROP TABLE` / `DROP VIEW` (autorización) |
| Similitud distribuida | `vector_cosine_similarity` o funciones de arrays |
| Descomposición matricial local | `np.linalg.svd`, `np.linalg.eigh` |

## F.2. Secuencia recomendada para analizar una tabla desconocida

```sql
-- Solo lectura, sustituir el nombre por una tabla autorizada.
DESCRIBE TABLE EXTENDED sandbox.analitica.ventas;
DESCRIBE DETAIL sandbox.analitica.ventas;
SHOW CREATE TABLE sandbox.analitica.ventas;
SHOW TBLPROPERTIES sandbox.analitica.ventas;
DESCRIBE HISTORY sandbox.analitica.ventas LIMIT 10;
SELECT * FROM sandbox.analitica.ventas LIMIT 20;
```

Aplicar DETAIL/HISTORY únicamente cuando el tipo de objeto los admite; una vista común exige analizar su definición y tablas fuente. Después revisar granularidad, claves, nulos, fechas, duplicados, cardinalidad y relaciones. COUNT(*), DISTINCT y agregaciones pueden ser costosos en grandes volúmenes: revisar filtros y plan. LIMIT no es muestreo estadísticamente representativo. Identificar fuentes mediante Catalog Explorer y linaje autorizado. Para revisar permisos usar `SHOW GRANTS ON TABLE ...` cuando el usuario tiene autorización para verlos; permisos efectivos también pueden proceder de grupos y niveles superiores.

## F.3. Diagnóstico de incidencias frecuentes

| Situación | Qué revisar |
|---|---|
| TABLE_OR_VIEW_NOT_FOUND | Catálogo/esquema actual, nombre completo, visibilidad y permisos |
| Permiso denegado en ruta con %fs | Gobierno UC, tipo managed/external, permisos de almacenamiento; usar nombre de tabla |
| DESCRIBE HISTORY falla | Objeto no Delta o permiso/compute incompatible |
| Time Travel no disponible | Retención de log y datos, VACUUM, versión solicitada |
| INSERT falla por tipos | Esquema destino, casts, columnas explícitas y constraints |
| Shallow clone falla con REPLACE | Limitaciones UC y tipo de clon; no borrar para sortear sin autorización |
| ZORDER incompatible | Tabla liquid clustered o estadísticas/layout no apropiados |
| Función vector_* no resuelta | Runtime/warehouse y habilitación; alternativa SQL de arrays |
| VECTOR_DIMENSION_MISMATCH | Tamaño y modelo de ambos embeddings |
| Out of memory en NumPy | Evitar collect/toPandas masivo; procesar distribuido o limitar tamaño |
| Temp view no visible | Sesión distinta, compute diferente o aislamiento |

# G. Documentación oficial y referencias

Documentación de Azure Databricks consultada como referencia de sintaxis y compatibilidad. Verificar la versión concreta del entorno, pues las funciones, requisitos y previews evolucionan.

- [Referencia SQL completa](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/)
- [CREATE TABLE USING](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/sql-ref-syntax-ddl-create-table-using)
- [CREATE SCHEMA](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/sql-ref-syntax-ddl-create-schema)
- [Historial y Time Travel](https://learn.microsoft.com/en-us/azure/databricks/delta/history)
- [VACUUM](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/delta-vacuum)
- [Clonación de tablas](https://learn.microsoft.com/en-us/azure/databricks/tables/operations/clone)
- [Shallow clones en Unity Catalog](https://learn.microsoft.com/en-us/azure/databricks/tables/operations/clone-unity-catalog)
- [Restricciones de tablas](https://learn.microsoft.com/en-us/azure/databricks/tables/constraints)
- [ADD CONSTRAINT](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/sql-ref-syntax-ddl-alter-table-add-constraint)
- [CREATE VIEW](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/sql-ref-syntax-ddl-create-view)
- [Resolución de nombres](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/sql-ref-name-resolution)
- [Funciones integradas SQL](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/sql-ref-functions-builtin)
- [vector_cosine_similarity](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/functions/vector_cosine_similarity)
- [vector_l2_distance](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/functions/vector_l2_distance)
- [vector_normalize](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/functions/vector_normalize)
- [Funciones PySpark en Databricks](https://learn.microsoft.com/en-us/azure/databricks/pyspark/reference/functions/)
- [NEAREST BY](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/sql-ref-syntax-qry-select-nearest-by)
- [Optimización vectorial](https://learn.microsoft.com/en-us/azure/databricks/optimizations/vector-optimization)
- [NumPy: álgebra lineal](https://numpy.org/doc/stable/reference/routines.linalg.html)
- [Spark: ML features](https://spark.apache.org/docs/latest/ml-features.html)
- [SciPy: distancias](https://docs.scipy.org/doc/scipy/reference/spatial.distance.html)

**Alcance y comprobaciones:** ejemplos redactados como referencia independiente, con nombres y rutas ficticios. El documento no ha ejecutado operaciones sobre un workspace real. La disponibilidad de instrucciones depende de permisos, formato, versión, compute y gobierno. Las operaciones de escritura, sustitución, mantenimiento y borrado requieren un destino autorizado. Los fragmentos NumPy que utilizan datos sintéticos son ilustrativos; los parámetros estadísticos requieren validación con datos reales. El alcance se centra en los cinco bloques solicitados, con complementos directamente relacionados y sin convertirlo en un laboratorio guiado.
