# Guía de estudio: Apache Spark, PySpark y Databricks

**Del procesamiento distribuido con RDD al análisis de datos con DataFrames, SQL y Delta Lake**  
**Perfil:** Data Scientist / Analista de datos · **Nivel:** inicial–intermedio  
**Edición:** 8 de diciembre de 2026

---

## 0. Cómo utilizar esta guía

Esta guía desarrolla la hoja de referencia de DataCamp *Python for Data Science Cheat Sheet — PySpark RDD Basics* (`spark_cheat_sheet.pdf`, página 1). El documento original presenta la API RDD de Spark: inicialización, configuración, carga, inspección, estadística, transformación, selección, agrupación, operaciones entre conjuntos, ordenación, particionamiento, escritura y ejecución.

La guía conserva esos bloques y añade su interpretación en Azure Databricks. **Las operaciones RDD identificadas como originales proceden de la hoja; los ejemplos didácticos, equivalencias DataFrame/SQL, advertencias, ejercicios y extensiones Delta Lake son elaboraciones de esta guía**, contrastadas con las referencias oficiales del apartado final. Los ejemplos no se han ejecutado en tu workspace corporativo; las APIs disponibles dependen del Runtime, modo de acceso, configuración y permisos.

### Objetivos

- Comprender cómo Spark distribuye los datos, calcula resultados y optimiza consultas.
- Reconocer la sintaxis RDD de código heredado y saber traducirla a PySpark moderno.
- Utilizar DataFrames y SQL para un EDA, controles de calidad y feature engineering.
- Diferenciar las particiones computacionales de los archivos y particiones de una tabla Delta.
- Interpretar el coste de acciones, shuffles, agregaciones y joins.
- Trabajar con seguridad en un entorno corporativo, sin modificar tablas de producción.

### Índice y ruta de aprendizaje

| Bloque | Contenido | Prioridad |
|---|---|---|
| 1–2 | Arquitectura, compatibilidad y dataset de estudio | Esencial |
| 3 | Inicialización, inspección y configuración | Alta |
| 4 | Carga de datos | Alta |
| 5–6 | Información y estadística descriptiva | Esencial |
| 7–8 | Transformaciones, filtrado y selección | Esencial |
| 9 | Reducción, agrupación y agregación | Esencial |
| 10–11 | Comparación de datasets y ordenación | Alta |
| 12 | Particiones, shuffle y planes de ejecución | Alta |
| 13–14 | Persistencia, ejecución y ciclo de vida | Alta |
| 15 | Relación con Delta Lake, Unity Catalog y capas | Alta |
| 16–18 | Práctica integrada, ejercicios y soluciones | Esencial |
| 19–20 | Chuleta de equivalencias y referencias | Consulta |

**Método de estudio:** lee primero el fundamento, interpreta la firma de la función, predice el resultado del ejemplo y después ejecútalo. Los fragmentos RDD son opcionales y requieren compute compatible; los fragmentos DataFrame constituyen el itinerario principal. SQL se puede ejecutar en una celda `%sql` o mediante `spark.sql(...)`.

## 1. Spark, PySpark y Databricks: relación conceptual

### 1.1. Qué es cada tecnología

| Concepto | Qué es | Función |
|---|---|---|
| Apache Spark | Motor distribuido de análisis | Planificar y ejecutar procesamiento de datos |
| PySpark | API Python de Spark | Expresar operaciones distribuidas mediante Python |
| RDD | Colección distribuida, inmutable y tolerante a fallos | Control de bajo nivel sobre elementos y particiones |
| Spark DataFrame | Colección distribuida de filas con columnas y esquema | Consultas y transformaciones estructuradas |
| Spark SQL | Motor y lenguaje de consultas relacionales | Consultar los mismos datos mediante SQL |
| Databricks | Plataforma administrada de datos e IA | Notebooks, compute, Jobs, gobernanza, ML y colaboración |
| Databricks Runtime | Entorno de ejecución de Databricks | Spark y componentes, librerías y optimizaciones de la plataforma |
| Photon | Motor vectorizado nativo de Databricks para operaciones compatibles | Acelerar determinados planes SQL/DataFrame |
| Delta Lake | Formato/protocolo de tablas con registro transaccional | ACID, versiones y gestión de archivos |
| Unity Catalog | Capa de gobernanza y catálogo | Nombres, permisos, descubrimiento y linaje cuando está disponible |

Spark no es lo mismo que Databricks: el primero es el motor de procesamiento; el segundo proporciona un entorno para utilizarlo y añade capacidades de plataforma. PySpark no es una librería local como Pandas: muchas operaciones describen cálculos que se ejecutan en otros procesos o máquinas. SQL y DataFrames suelen compartir el mismo motor de optimización; no hay una ventaja universal de rendimiento de uno sobre otro.

```text
Notebook Python/PySpark/SQL          Lakeflow Job
              |                         |
              +----------+--------------+
                         |
                Spark / Databricks Runtime
                  /                  \
           DataFrame / SQL        RDD (si se admite)
           Catalyst / Photon       API de bajo nivel
                  \                  /
                  ejecución distribuida
                   tareas y particiones
                         |
          Delta / Parquet / CSV / otras fuentes
```

### 1.2. Driver, executors, particiones y tolerancia a fallos

El driver coordina el trabajo. Los executors procesan tareas sobre particiones y pueden almacenar datos intermedios. Un dataset de cuatro particiones puede generar cuatro tareas en una etapa; que se ejecuten simultáneamente depende de los recursos disponibles. Spark puede reconstruir particiones perdidas a partir del linaje de transformaciones, aunque las garantías concretas dependen de la fuente y el tipo de operación.

Un RDD permite operar con objetos Python y tuplas sin esquema tabular obligatorio. Un DataFrame expresa las operaciones como columnas y expresiones estructuradas. Eso permite que Catalyst analice filtros, proyecciones, joins y agregaciones; las funciones Python arbitrarias pueden limitar estas optimizaciones.

### 1.3. Evaluación perezosa, transformaciones y acciones

```python
from pyspark.sql import functions as F

base = spark.range(0, 1000)
resultado = base.filter(F.col("id") > 500).select("id")  # transformación
resultado.count()                                        # acción: 499
```

Las transformaciones normalmente construyen un plan (lazy evaluation). Las acciones solicitan resultados o escritura y disparan el cálculo necesario. Algunas operaciones de lectura o análisis de metadatos pueden realizar trabajo antes de la acción; Spark Connect también puede diferir la resolución de nombres.

| Transformaciones | Acciones / materialización |
|---|---|
| `map`, `flatMap`, `filter` | `collect`, `take`, `first` |
| `select`, `withColumn`, `distinct` | `count`, `show`, `display` |
| `groupBy().agg()`, `join` | `reduce`, `sum` de RDD |
| `orderBy`, `repartition` | `write.saveAsTable`, `toPandas` |

`groupBy()` solo construye un agrupamiento; `agg()` define el cálculo. Ninguna de ellas devuelve todavía el resultado local. Ejecutar varias acciones sobre el mismo plan puede repetir trabajo si no existe reutilización de resultados. La caché, si está soportada, debe emplearse con criterio, no automáticamente.

### 1.4. Compatibilidad en Databricks

| Compute | PySpark DataFrame | RDD / SparkContext de bajo nivel | Observación |
|---|---|---|---|
| Classic Dedicated | Sí | Generalmente sí | Sujeto a Runtime y políticas |
| Classic Standard | Sí | API RDD no soportada | Recomendable para trabajo tabular compartido |
| Serverless para notebooks | Sí, con restricciones | No | Spark Connect; revisar APIs y configuraciones admitidas |
| SQL Warehouse | SQL | No | No es un clúster para ejecutar código RDD arbitrario |

En Standard o Serverless no intentes sortear las restricciones de acceso utilizando interfaces privadas (`_jvm`, `_jdf`, etc.). No es necesario disponer de RDD para completar el itinerario de DataFrames. Consulta las referencias [3]–[5] para las restricciones concretas.

## 2. Dataset común para los ejemplos

Crea un notebook Python conectado a compute autorizado. Las siguientes filas son **sintéticas** y no contienen datos corporativos. Ejecuta esta celda primero; no escribe archivos ni tablas persistentes.

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window

filas = [
    (1, "A", "2026-01-01", 100.0, "web", "spark sql"),
    (2, "A", "2026-01-02", 200.0, "oficina", "python spark"),
    (3, "B", "2026-01-01", 150.0, "web", "delta lake"),
    (4, "B", "2026-01-03", None, "web", "spark"),
    (5, "C", "2026-01-03", 300.0, "oficina", "datos sql"),
    (6, "A", "2026-01-04", 100.0, "web", "python"),
]

df = spark.createDataFrame(
    filas,
    "id_cliente INT, segmento STRING, fecha STRING, importe DOUBLE, canal STRING, texto STRING"
).withColumn("fecha", F.to_date("fecha"))

df.createOrReplaceTempView("estudio_ventas")
display(df.orderBy("id_cliente"))
```

| id_cliente | segmento | fecha | importe | canal |
|---:|---|---|---:|---|
| 1 | A | 2026-01-01 | 100 | web |
| 2 | A | 2026-01-02 | 200 | oficina |
| 3 | B | 2026-01-01 | 150 | web |
| 4 | B | 2026-01-03 | NULL | web |
| 5 | C | 2026-01-03 | 300 | oficina |
| 6 | A | 2026-01-04 | 100 | web |

La vista temporal permite probar las mismas operaciones en SQL dentro de la sesión correspondiente. No crea una tabla Delta persistente.

```sql
SELECT * FROM estudio_ventas ORDER BY id_cliente;
```

**Solo para compute con RDD disponible**, inicializa las colecciones auxiliares de la hoja de referencia. Se utilizan en los ejemplos de sintaxis RDD de los siguientes capítulos:

```python
# No ejecutar esta celda en Standard o Serverless.
sc = spark.sparkContext
rdd = sc.parallelize([("a", 7), ("a", 2), ("b", 2)])
rdd2 = sc.parallelize([("a", 2), ("d", 1), ("b", 1)])
rdd3 = sc.parallelize(range(100))
rdd4 = sc.parallelize([("a", ["x", "y", "z"]), ("b", ["p", "r"])])
```

Los ejemplos RDD reproducen o adaptan los datos de la hoja; los DataFrames de ventas ilustran conceptos equivalentes con otro dataset. Por eso sus resultados no tienen por qué coincidir numéricamente.

## 3. Inicialización, inspección y configuración

### 3.1. `SparkContext` y `SparkSession`

**Original (página 1, Initializing Spark):**

```python
from pyspark import SparkContext
sc = SparkContext(master="local[2]")
```

`master` selecciona el entorno de ejecución: `local` usa un hilo de ejecución local, `local[2]` dos y `local[*]` tantos como núcleos lógicos disponibles. Una URL `spark://...` puede identificar un clúster Spark Standalone.

En un programa local moderno que utilice DataFrames se suele inicializar `SparkSession`:

```python
# Ejemplo fuera de Databricks; no ejecutar para reinicializar un notebook.
from pyspark.sql import SparkSession
spark = SparkSession.builder.master("local[2]").appName("Estudio").getOrCreate()
```

**En Databricks:** utiliza el objeto `spark` ya proporcionado por la plataforma. No crees otro contexto ni fuerces `local[2]`. `SparkContext` es la entrada de bajo nivel; `SparkSession` proporciona APIs SQL, DataFrame, catálogo y configuración de sesión.

### 3.2. Inspección del contexto

| Sintaxis original | Qué devuelve | Recomendación en Databricks |
|---|---|---|
| `sc.version` | Versión de Spark | `spark.version` |
| `sc.pythonVer` | Versión mayor y menor de Python del contexto | `sys.version` para el intérprete local del notebook |
| `sc.master` | Configuración del master | Consultar Compute / detalles de la ejecución |
| `sc.sparkHome` | Directorio de Spark, si está definido | Diagnóstico específico; no depender de esa ruta |
| `sc.sparkUser()` | Usuario de ejecución de Spark | `current_user()` para identidad SQL; no son necesariamente iguales |
| `sc.appName` | Nombre de aplicación | Detalles de ejecución / Spark UI donde esté disponible |
| `sc.applicationId` | ID de aplicación | Diagnóstico y monitorización |
| `sc.defaultParallelism` | Paralelismo predeterminado del contexto | No equivale al número real de tareas de cada consulta |
| `sc.defaultMinPartitions` | Mínimo predeterminado de ciertas lecturas RDD | No equivale a archivos Delta ni a particiones SQL |

```python
import sys
print("Spark:", spark.version)
print("Python local:", sys.version)
display(spark.sql("SELECT current_user(), current_catalog(), current_schema()"))
```

**Uso:** primera celda de diagnóstico del notebook. No imprimir tokens, credenciales ni configuraciones completas que puedan contener información sensible.

### 3.3. `SparkConf` y `spark.conf`

Original (para Spark autónomo):

```python
from pyspark import SparkConf, SparkContext
conf = (SparkConf().setMaster("local").setAppName("My app")
        .set("spark.executor.memory", "1g"))
sc = SparkContext(conf=conf)
```

`setMaster` fija el entorno; `setAppName` nombra la aplicación; `set(clave, valor)` configura una propiedad. La memoria de ejecutores es una propiedad de infraestructura y no se cambia sin más en una sesión ya iniciada.

En Databricks, consulta propiedades de sesión cuando estén disponibles:

```python
spark.conf.get("spark.sql.shuffle.partitions")
spark.conf.get("spark.sql.adaptive.enabled")
```

Sintaxis para cambiar una propiedad modificable: `spark.conf.set(clave, valor)`; `spark.conf.unset(clave)` elimina un ajuste explícito cuando se admite. Ejemplo conceptual: `spark.conf.set("spark.sql.shuffle.partitions", "200")`. **No es una recomendación de fijar 200**. Serverless y las políticas corporativas pueden restringir estas operaciones. AQE (Adaptive Query Execution) puede ajustar la ejecución a partir de estadísticas reales.

## 4. Carga de datos y creación de colecciones

### 4.1. `parallelize()`

```python
sc.parallelize([1, 2, 3], 2)  # RDD, 2 particiones solicitadas
```

Distribuye una colección local. Es útil para pruebas pequeñas, no para cargar grandes listas que ya saturan el driver. La alternativa tabular es:

```python
mini = spark.createDataFrame([(1, "A"), (2, "B")], "id INT, grupo STRING")
mini.show()
```

Para secuencias numéricas, `spark.range(start, end, step, numPartitions)` evita construir una lista enorme en Python:

```python
spark.range(0, 10, 2, 2).show()  # 0, 2, 4, 6, 8 (fin excluido)
```

### 4.2. `textFile()` y `wholeTextFiles()`

| Original | Unidad de lectura | Alternativa DataFrame |
|---|---|---|
| `sc.textFile("/mydirectory/*.txt")` | Una línea por elemento | `spark.read.text(ruta)` |
| `sc.wholeTextFiles("/mydirectory/")` | Par `(ruta, contenido completo)` | `spark.read.option("wholetext", True).text(ruta)` + metadatos |

Ejemplos de lectura en un volumen autorizado (sustituye la ruta):

```python
ruta = "/Volumes/catalogo/esquema/volumen/textos/*.txt"
lineas = spark.read.text(ruta)  # columna value
archivos = spark.read.option("wholetext", True).text(ruta)
archivos = archivos.select(F.col("_metadata.file_path").alias("ruta"),
                           F.col("value").alias("contenido"))
```

`wholetext` es útil para documentos completos, NLP o preparación de corpus; cada archivo debe poder procesarse como un registro. La disponibilidad de `_metadata` depende de la fuente; selecciónalo directamente al leer archivos. No utilices rutas ficticias sin sustituirlas. Para datos binarios, utiliza un lector específico en vez de tratar un PDF o imagen como texto plano.

### 4.3. Ampliación: lectores de datos en Databricks

| Fuente | Sintaxis | Recomendación |
|---|---|---|
| Tabla / vista | `spark.table("catalogo.esquema.objeto")` | Preferir el catálogo para datos registrados |
| CSV | `spark.read.option("header", True).schema(esquema).csv(ruta)` | Definir esquema en procesos estables |
| JSON | `spark.read.json(ruta)` | Verificar estructura y modo multiline si procede |
| Parquet | `spark.read.parquet(ruta)` | Formato columnar con esquema |
| Delta | `spark.read.format("delta").load(ruta)` | Solo con acceso a la ruta autorizado |
| SQL | `spark.sql("SELECT ...")` | Retorna DataFrame para consultas |

```python
# Ejemplo realista de lectura, no ejecutar sin sustituir el nombre.
# datos = spark.table("catalogo.silver.clientes").select("id_cliente", "segmento")
```

La lectura por ruta no sustituye a la gobernanza de Unity Catalog. Las tablas administradas deben consumirse normalmente por nombre y los archivos no tabulares mediante volúmenes o ubicaciones autorizadas.

## 5. Recuperación de información

### 5.1. `getNumPartitions()`

`rdd.getNumPartitions()` devuelve cuántas particiones componen el RDD. En Classic Dedicated, `df.rdd.getNumPartitions()` puede inspeccionar la representación RDD de un DataFrame, pero no es portable a Standard/Serverless.

Para diagnóstico de distribución, cuando la función se admita:

```python
display(df.groupBy(F.spark_partition_id().alias("particion")).count())
```

Esto muestra particiones no vacías observadas en ese plan de ejecución, no un inventario exacto de todas las particiones posibles. Usa el perfil de consulta o Spark UI si está disponible para estudiar tareas y shuffles. El número de archivos Delta no es equivalente.

### 5.2. `count`, `countByKey`, `countByValue`, `collectAsMap`, `isEmpty`, `sum`

| RDD original | Retorno | Alternativa DataFrame |
|---|---|---|
| `rdd.count()` | Número de elementos (3) | `df.count()` |
| `rdd.countByKey()` | Diccionario de frecuencias por clave (`a:2, b:1`) | `df.groupBy("segmento").count()` |
| `rdd.countByValue()` | Diccionario de frecuencias por elemento completo | `df.groupBy("segmento", "importe").count()` |
| `rdd.collectAsMap()` | Diccionario clave-valor; una entrada por clave | Recuperar solo un resultado pequeño con `collect()` |
| `rdd3.sum()` | Suma de valores (4950) | `df.agg(F.sum("importe"))` |
| `sc.parallelize([]).isEmpty()` | Booleano `True` | `df.isEmpty()` |

```python
print(df.count())  # 6
print(df.isEmpty())  # False
display(df.groupBy("segmento").count().orderBy("segmento"))
```

Resultado: A=3, B=2, C=1. Para contar frecuencias de un valor numérico:

```python
display(df.groupBy("importe").count().orderBy("importe"))
```

`NULL` también constituye un grupo. `countByKey` y `countByValue` recuperan los resultados en el driver; evita usarlos con cardinalidad elevada. `collectAsMap` pierde la multiplicidad de claves repetidas: no confiar en qué valor prevalece para resolver duplicados.

```python
# Diccionario pequeño y con claves únicas gracias a groupBy.
frecuencias = {r["segmento"]: r["count"]
               for r in df.groupBy("segmento").count().collect()}
```

**Recomendación:** usar `isEmpty()` para comprobar ausencia de registros sin exigir un recuento exacto. Puede requerir ejecución. Usar `count()` para validaciones de volumen y evitar repetirlo innecesariamente.

## 6. Estadística descriptiva y distribuciones

### 6.1. Equivalencias de las funciones de la hoja

| RDD numérico | Resultado sobre `range(100)` | PySpark DataFrame |
|---|---:|---|
| `rdd3.max()` | 99 | `F.max("importe")` |
| `rdd3.min()` | 0 | `F.min("importe")` |
| `rdd3.mean()` | 49.5 | `F.avg("importe")` |
| `rdd3.stdev()` | ≈28.8661 | `F.stddev_pop("importe")` |
| `rdd3.variance()` | 833.25 | `F.var_pop("importe")` |
| `rdd3.stats()` | count, mean, stdev, min, max | `describe()` / `agg()` |
| `rdd3.histogram(3)` | Límites y recuentos por intervalo | `WIDTH_BUCKET` o discretización explícita |

Los estadísticos `stdev()` y `variance()` de RDD son poblacionales. En DataFrames `stddev()` y `variance()` son muestrales; utiliza `_pop` o `_samp` explícitamente para evitar ambigüedad. `describe()` usa desviación muestral, por lo que no es una equivalencia numérica exacta de `stats()`.

### 6.2. Agregación múltiple: una consulta, varios resultados

```python
estad = df.agg(
    F.count("*").alias("filas"),
    F.count("importe").alias("validos"),
    F.sum("importe").alias("suma"),
    F.avg("importe").alias("media"),
    F.min("importe").alias("minimo"),
    F.max("importe").alias("maximo"),
    F.stddev_pop("importe").alias("sd_poblacional"),
    F.var_samp("importe").alias("var_muestral")
)
display(estad)
```

Resultados: 6 filas, 5 importes válidos, suma 850, media 170, mínimo 100 y máximo 300. Desviación poblacional ≈74.8331 y varianza muestral 7000. Los nulos no cuentan en `count(columna)` y se ignoran en estas agregaciones numéricas.

```sql
SELECT COUNT(*) AS filas, COUNT(importe) AS validos,
       SUM(importe) AS suma, AVG(importe) AS media,
       STDDEV_POP(importe) AS sd_poblacional
FROM estudio_ventas;
```

Agrupar varias métricas en `agg()` permite planificarlas conjuntamente. No ejecutar ocho acciones separadas sin motivo.

### 6.3. `describe()`, `summary()` y cuantiles (ampliación)

```python
display(df.describe("importe"))
display(df.select("importe").summary("count", "mean", "stddev", "min", "25%", "50%", "75%", "max"))
cuantiles = df.stat.approxQuantile("importe", [0.25, 0.5, 0.75], 0.01)
```

`describe` facilita una primera lectura; `summary` añade percentiles aproximados y `approxQuantile` controla el error de rango (no el error relativo del valor numérico). `relativeError=0` solicita cuantiles exactos y puede resultar costoso. Los percentiles de Spark pueden diferir de los interpolados por Pandas.

### 6.4. `histogram()`

```python
rdd3.histogram(3)  # ([0, 33, 66, 99], [33, 33, 34])
rdd3.histogram([0, 25, 50, 75, 100])  # 25 elementos por intervalo
```

Los intervalos RDD incluyen el límite inferior y excluyen el superior, salvo el último que incluye su extremo superior. En SQL podemos usar `WIDTH_BUCKET(valor, minimo, maximo, n_intervalos)`, que devuelve 0 para valores inferiores y `n+1` para valores iguales o superiores al límite máximo, si el rango es ascendente.

```sql
SELECT WIDTH_BUCKET(importe, 0, 400, 4) AS intervalo,
       COUNT(*) AS frecuencia
FROM estudio_ventas
WHERE importe IS NOT NULL
GROUP BY 1 ORDER BY 1;
```

Para este dataset, los intervalos 2 ([100,200)), 3 ([200,300)) y 4 ([300,400)) contienen 3, 1 y 1 valores. No confundir los límites de WIDTH_BUCKET con el último intervalo de RDD.histogram. Para visualización, devuelve solo los recuentos agregados y representa ese pequeño resultado.

**Uso:** estudiar asimetrías, valores extremos, segmentación y discretización. No convertir una tabla masiva a Pandas solo para dibujar un histograma.

## 7. Aplicación de funciones: `map`, `flatMap` y `flatMapValues`

### 7.1. `map(func)`

Aplica una función a cada elemento, generando un elemento de salida por cada entrada. No modifica el RDD original.

```python
# RDD: intercambiar clave y valor (adaptado de la hoja).
rdd.map(lambda x: (x[1], x[0])).collect()
# [(7, 'a'), (2, 'a'), (2, 'b')]
```

Con DataFrames, `select()` construye una proyección y `withColumn(nombre, expresion)` añade o reemplaza una columna:

```python
con_iva = df.withColumn("importe_iva", F.round(F.col("importe") * 1.21, 2))
display(con_iva.select("id_cliente", "importe", "importe_iva").orderBy("id_cliente"))
```

```sql
SELECT id_cliente, importe, ROUND(importe * 1.21, 2) AS importe_iva
FROM estudio_ventas;
```

La función `F.col` referencia una columna; `F.lit` representa un valor literal; `alias` asigna nombre a una expresión. La operación es una transformación: no altera la tabla de origen. Un importe nulo sigue siendo nulo.

**Uso:** variables derivadas, conversiones, normalización, reglas de negocio y preparación de features. Prioriza funciones nativas. Una UDF Python se justifica cuando no hay una expresión nativa razonable; Pandas UDF o `mapInPandas()` pueden ser útiles para algoritmos vectorizados personalizados, sujetos a compatibilidad y coste de transferencia. No confundir `RDD.map` con `DataFrame.transform`, que recibe el DataFrame completo y devuelve otro DataFrame.

### 7.2. `flatMap(func)`

Cada elemento puede generar cero, uno o varios resultados. Spark aplana las colecciones devueltas por la función.

```python
rdd.flatMap(lambda x: [x[1], x[0]]).collect()
# [7, 'a', 2, 'a', 2, 'b']
```

En DataFrames, `split()` genera arrays y `explode()` crea una fila por elemento:

```python
palabras = df.select("id_cliente", F.explode(F.split("texto", " ")).alias("palabra"))
display(palabras.orderBy("id_cliente", "palabra"))
```

Se generan 10 filas a partir de las 6 filas originales. `explode` omite arrays nulos o vacíos; `explode_outer` permite conservar filas con salida nula. `posexplode` también devuelve la posición. Esta diferencia importa cuando se quiere conservar el orden de tokens o fragmentos.

### 7.3. `flatMapValues(func)`

En un RDD clave-valor, expande los valores manteniendo sus claves:

```python
rdd4.flatMapValues(lambda x: x).collect()
# [('a','x'), ('a','y'), ('a','z'), ('b','p'), ('b','r')]
```

Equivalencia DataFrame: conservar el identificador al aplicar `explode`, como en el ejemplo anterior. Sirve para arrays de eventos, etiquetas múltiples y documentos con fragmentos. Para transformar elementos de un array **sin** aumentar las filas, utiliza funciones de orden superior:

```python
arrays = df.withColumn("tokens", F.split("texto", " "))
arrays = arrays.withColumn("tokens_mayus", F.transform("tokens", lambda x: F.upper(x)))
```

Aquí la lambda construye una expresión Spark, no una UDF Python fila a fila.

## 8. Selección de datos e iteración

### 8.1. `collect`, `take`, `first`, `top`

| RDD original | Resultado / semántica | Alternativa DataFrame |
|---|---|---|
| `rdd.collect()` | Lista local con todos los elementos | `df.collect()` (mismo riesgo) |
| `rdd.take(2)` | Hasta dos elementos locales | `df.take(2)` |
| `rdd.first()` | Primer elemento; error si RDD vacío | `df.first()` (devuelve `None` si vacío) |
| `rdd.top(2)` | Dos mayores según orden de elementos | `df.orderBy(F.desc("importe")).limit(2)` |

```python
display(df.limit(3))
df.show(3, truncate=False)
mayores = df.orderBy(F.desc_nulls_last("importe"), F.asc("id_cliente")).limit(2)
display(mayores)  # cliente 5: 300; cliente 2: 200
```

No hay orden relacional garantizado sin `orderBy()`. Un criterio adicional resuelve empates. `limit()` es una transformación; `take()` recupera filas locales. `collect()` y `toPandas()` llevan datos al proceso local y pueden agotar memoria; `display()` es para inspección, no para exportar sin límites. Incluso un top pequeño puede requerir examinar mucha información.

### 8.2. `sample(withReplacement, fraction, seed)`

```python
rdd3.sample(False, 0.15, 81).collect()  # hoja original
muestra = df.sample(withReplacement=False, fraction=0.5, seed=81)
```

- `withReplacement=False`: sin reemplazo; cada fila puede aparecer como máximo una vez.
- `fraction`: proporción esperada, no tamaño exacto. Sin reemplazo debe estar entre 0 y 1.
- `seed`: ayuda a reproducir el resultado cuando el plan y la distribución son estables; no garantiza idéntica muestra tras cambios de particiones o datos.

Para estratificar por segmento:

```python
muestra_estratificada = df.sampleBy("segmento", {"A": 0.5, "B": 1.0, "C": 1.0}, seed=81)
```

Las categorías no indicadas tienen fracción cero. El muestreo no garantiza un recuento fijo por estrato. Puede reducir el volumen posterior, pero no implica necesariamente leer solo esa fracción de archivos. En series temporales, utiliza ventanas cronológicas para conservar continuidad y evitar fuga de información.

### 8.3. `filter(func)` y predicados

```python
rdd.filter(lambda x: "a" in x).collect()  # [('a',7), ('a',2)]
```

Un predicado es una expresión lógica. En DataFrames se puede expresar con columnas o SQL:

```python
filtrado = df.filter((F.col("importe") >= 150) & (F.col("canal") == "web"))
# Equivalente: df.where("importe >= 150 AND canal = 'web'")
display(filtrado)  # id_cliente = 3
```

| Expresión PySpark | Significado |
|---|---|
| `(a) & (b)` | AND |
| `(a) \| (b)` | OR |
| `~(a)` | NOT |
| `col == valor`, `col != valor` | Igualdad y desigualdad |
| `col.isin("A", "B")` | Pertenencia |
| `col.between(100, 200)` | Rango inclusivo |
| `col.isNull()`, `col.isNotNull()` | Ausencia/presencia de valor |
| `col.contains("spark")` | Contiene texto |
| `col.like("sp%")` | Patrón SQL |
| `col.eqNullSafe(otra_col)` | Igualdad segura respecto a NULL |

No usar `and`, `or`, `not` de Python para combinar columnas; utilizar paréntesis. SQL usa lógica de tres valores: una condición desconocida por `NULL` no supera el filtro. `NULL` y `NaN` no son equivalentes.

**Rendimiento:** filtros y selección de columnas pueden permitir predicate pushdown, column pruning y Delta data skipping. No todos los filtros permiten estas optimizaciones; comprueba el plan y evita UDF innecesarias.

### 8.4. `distinct()` y `keys()`

```python
rdd3.distinct()  # elimina elementos repetidos
rdd.keys().collect()  # ['a', 'a', 'b']
```

```python
display(df.select("segmento").distinct().orderBy("segmento"))  # A, B, C
print(df.select("id_cliente").distinct().count())  # 6
```

`df.distinct()` compara todas las columnas; `df.dropDuplicates(["id_cliente"])` compara solo la clave indicada. No garantiza conservar la fila más reciente. Si se necesita una regla reproducible, usar ventana y desempate:

```python
w = Window.partitionBy("id_cliente").orderBy(F.desc("fecha"), F.desc_nulls_last("importe"))
ultimos = df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
```

En una tabla real incorpora un identificador de evento o fecha de ingestión que permita desempatar completamente. `F.countDistinct` cuenta valores distintos no nulos; `approx_count_distinct` aproxima cardinalidad. `keys()` por sí solo no elimina duplicados.

### 8.5. `foreach(func)`

```python
rdd.foreach(lambda x: print(x))
```

Ejecuta una función por elemento para sus efectos secundarios, no devuelve un dataset transformado. El orden no está garantizado y los mensajes pueden aparecer en logs de executors. Existe `DataFrame.foreach` en determinados runtimes/modos; consultar compatibilidad.

**Recomendación:** para análisis usar `select`, `withColumn`, `agg` y `display`. Para escrituras usar APIs de persistencia. Las tareas pueden reintentarse: un efecto externo no idempotente puede ejecutarse más de una vez. No enviar información corporativa a destinos no autorizados.

## 9. Reshaping Data: reducir, agrupar y agregar

### 9.1. `reduce(func)` y `reduceByKey(func)`

`reduce` combina todo el RDD en un único valor. La función debe ser asociativa y conmutativa para que la combinación distribuida sea correcta; el RDD no puede estar vacío. En la hoja, `reduce` combina tuplas; la concatenación de tuplas no ofrece un orden global garantizado. Para estudiar una reducción numérica:

```python
rdd3.reduce(lambda a, b: a + b)  # 4950
rdd.reduceByKey(lambda a, b: a + b).collect()  # [('a',9), ('b',2)] en orden no garantizado
```

`reduceByKey` combina valores de la misma clave y puede realizar agregaciones parciales antes del shuffle. `reduce` es acción; `reduceByKey` es transformación. En SQL/DataFrame:

```python
display(df.groupBy("segmento").agg(F.sum("importe").alias("total")).orderBy("segmento"))
```

| Segmento | Total |
|---|---:|
| A | 400 |
| B | 150 |
| C | 300 |

```sql
SELECT segmento, SUM(importe) AS total FROM estudio_ventas GROUP BY segmento ORDER BY segmento;
```

### 9.2. `groupBy(func)` y `groupByKey()`

```python
rdd3.groupBy(lambda x: x % 2).mapValues(list)  # pares e impares; transformación
rdd.groupByKey().mapValues(list).collect()     # a -> [7,2], b -> [2]; orden no garantizado
```

`groupBy(func)` calcula una clave; `groupByKey` usa claves existentes. `mapValues(list)` convierte los valores agrupados en una lista conservando la clave. En DataFrames:

```python
display(df.groupBy("segmento").agg(F.collect_list("importe").alias("importes")))
```

`collect_list` conserva repetidos, omite nulos y no garantiza orden. `collect_set` elimina repetidos. Agrupar todos los valores puede consumir mucha memoria en grupos grandes. Si solo necesitas suma/media, usa agregaciones parciales nativas en vez de listas.

### 9.3. `aggregate(zeroValue, seqOp, combOp)`

Permite acumular un estado de tipo diferente al elemento original. `seqOp` actualiza el acumulador con un elemento; `combOp` combina dos acumuladores. `zeroValue` debe ser un estado inicial neutro compatible.

```python
seqOp = lambda estado, x: (estado[0] + x, estado[1] + 1)
combOp = lambda a, b: (a[0] + b[0], a[1] + b[1])
suma, n = rdd3.aggregate((0, 0), seqOp, combOp)
media = suma / n if n else None  # 49.5
```

Ejemplo conceptual: dos particiones producen `(suma=30, n=2)` y `(suma=70, n=2)`; se combinan en `(100,4)`, media 25. No promediar medias parciales sin ponderarlas por su número de observaciones.

```python
display(df.agg(F.sum("importe").alias("suma"), F.count("importe").alias("n"), F.avg("importe").alias("media")))
```

### 9.4. `aggregateByKey(zeroValue, seqFunc, combFunc)`

La misma idea, aplicada a cada clave:

```python
rdd.aggregateByKey((0, 0), seqOp, combOp).collect()
# [('a',(9,2)), ('b',(2,1))], orden no garantizado
```

```python
resumen = df.groupBy("segmento").agg(
    F.count("*").alias("filas"),
    F.count("importe").alias("validos"),
    F.sum("importe").alias("total"),
    F.avg("importe").alias("media")
)
display(resumen.orderBy("segmento"))
```

| Segmento | Filas | Válidos | Total | Media |
|---|---:|---:|---:|---:|
| A | 3 | 3 | 400 | 133.333… |
| B | 2 | 1 | 150 | 150 |
| C | 1 | 1 | 300 | 300 |

### 9.5. `fold(zeroValue, op)` y `foldByKey(zeroValue, func)`

```python
from operator import add
rdd3.fold(0, add)  # 4950
rdd.foldByKey(0, add).collect()  # a:9, b:2
```

`fold` aplica la misma función asociativa y conmutativa al combinar elementos y resultados parciales. El valor cero debe ser neutro: 0 para suma, 1 para producto. Puede incorporarse más de una vez en una reducción distribuida. `aggregate` admite funciones distintas y estado con otro tipo; `foldByKey` conserva un resultado por clave. Equivalencia habitual: `agg(F.sum(...))` / `groupBy().agg(...)`.

### 9.6. `keyBy(func)`

```python
rdd3.keyBy(lambda x: x*x).take(4)  # [(0,0), (1,1), (4,2), (9,3)]
```

Genera una pareja `(clave_calculada, elemento_original)` por elemento. No agrupa ni reduce.

```python
display(df.withColumn("mes", F.date_trunc("month", "fecha")).select("id_cliente", "mes", "importe"))
```

**Uso:** generar claves temporales, categorías derivadas, reglas de segmentación y características previas a agregaciones. En SQL/DataFrame, crear la columna y agrupar cuando corresponda.

## 10. Operaciones entre datasets

### 10.1. `subtract(other)`

```python
rdd.subtract(rdd2).collect()  # [('a',7), ('b',2)] en cualquier orden
```

RDD conserva las repeticiones de elementos del primero que no aparecen en el segundo. `DataFrame.subtract` representa `EXCEPT DISTINCT`: elimina duplicados. `exceptAll` representa `EXCEPT ALL` y descuenta multiplicidades. No son exactamente equivalentes para duplicados.

```python
a = spark.createDataFrame([(1,), (1,), (2,), (3,)], "id INT")
b = spark.createDataFrame([(1,), (3,)], "id INT")
a.subtract(b).show()    # 2
a.exceptAll(b).show()   # 1, 2 (orden no garantizado)
```

Ambas comparan columnas por posición; alinea tipos y orden explícitamente. Las operaciones de conjuntos tratan los nulos según semántica SQL de conjuntos.

### 10.2. `subtractByKey(other)` y `LEFT ANTI JOIN`

```python
rdd.subtractByKey(rdd2).collect()  # []: a y b están en rdd2
```

En Databricks:

```python
procesados = spark.createDataFrame([(2,), (4,), (6,)], "id_cliente INT")
nuevos = df.join(procesados, "id_cliente", "left_anti")
display(nuevos.orderBy("id_cliente"))  # 1, 3, 5
```

```sql
WITH procesados AS (SELECT * FROM VALUES (2), (4), (6) AS t(id_cliente))
SELECT v.* FROM estudio_ventas v LEFT ANTI JOIN procesados p
ON v.id_cliente = p.id_cliente ORDER BY v.id_cliente;
```

El anti join conserva la multiplicidad de filas de la izquierda sin correspondencia. Con igualdad ordinaria, las claves nulas no coinciden; si el negocio considera que dos nulos representan la misma clave, utiliza una condición `eqNullSafe` / `<=>` de forma explícita. No usar `NOT IN` sin evaluar la presencia de nulos.

**Uso prioritario:** registros nuevos, ausencias, controles de integridad, comparación de snapshots y ETL incremental. Para cambios de valores en claves existentes se necesita además comparar atributos, no solo el anti join.

### 10.3. `cartesian(other)` / `crossJoin()`

```python
rdd.cartesian(rdd2)  # 3 x 3 = 9 parejas
escenarios = spark.createDataFrame([("base",), ("alto",)], "escenario STRING")
combinaciones = df.crossJoin(escenarios)  # 6 x 2 = 12 filas
```

Producto cartesiano: N × M combinaciones. Dos tablas de 100.000 y 10.000 filas pueden producir 1.000 millones de filas. El coste real depende del plan y del ancho de los registros. Utilízalo para combinaciones intencionadas y acotadas (escenarios, calendarios), nunca como sustituto de un join por clave.

## 11. Ordenación

| Original | Significado | Alternativa |
|---|---|---|
| `rdd2.sortBy(lambda x: x[1])` | Orden por valor calculado | `df.orderBy("importe")` |
| `rdd2.sortByKey()` | Orden por clave | `df.orderBy("id_cliente")` |

```python
display(df.orderBy(F.asc("segmento"), F.desc_nulls_last("importe"), F.asc("id_cliente")))
```

`sort` es alias de `orderBy`; `sortWithinPartitions` ordena dentro de cada partición, no globalmente. La ordenación global puede producir shuffle y ser costosa. Las funciones de ventana necesitan su propio `orderBy`, independientemente de que el DataFrame se haya ordenado antes. La escritura a Delta tampoco garantiza que una futura lectura esté ordenada.

## 12. Reparticionamiento, shuffle y rendimiento

### 12.1. `repartition(numPartitions)`

```python
rdd.repartition(4)
df4 = df.repartition(4)
df8 = df.repartition(8, "segmento")
```

Solicita redistribución, normalmente mediante shuffle. Con una columna, las filas con la misma clave se asignan a una misma partición hash en el plan correspondiente; claves muy frecuentes pueden causar skew (desequilibrio). No significa que una partición física de una tabla Delta vaya a corresponder con cada segmento.

### 12.2. `coalesce(numPartitions)`

```python
rdd.coalesce(1)
df2 = df4.coalesce(2)
```

Reduce particiones normalmente sin shuffle completo; puede conservar el desequilibrio existente. `RDD.coalesce` tiene un parámetro `shuffle` opcional; DataFrame `coalesce` no lo ofrece.

| Aspecto | `repartition` | `coalesce` |
|---|---|---|
| Aumentar particiones | Sí | No normalmente |
| Reducir | Sí | Sí |
| Redistribución | Habitualmente global | Generalmente combina particiones existentes |
| Coste | Mayor intercambio potencial | Menor intercambio potencial |
| Riesgo | Shuffle innecesario, skew | Menor paralelismo, particiones grandes |

No fijar un número universal de particiones. Evalúa tamaño de datos, tareas, duración, memoria, spill y recursos. `coalesce(1)` puede convertirse en cuello de botella; no usar para exportar una tabla masiva como un único archivo. En Databricks, la escritura optimizada y AQE pueden cambiar el resultado físico observado.

### 12.3. `explain()` y diagnóstico (ampliación)

```python
consulta = df.filter(F.col("importe") >= 100).groupBy("segmento").agg(F.sum("importe").alias("total"))
consulta.explain(mode="formatted")
```

| Nodo / concepto | Interpretación |
|---|---|
| Scan | Lectura de datos |
| Filter | Aplicación de predicado |
| Project | Selección o cálculo de columnas |
| Exchange | Intercambio de datos; puede indicar shuffle o broadcast |
| HashAggregate | Agregación por hash, posiblemente parcial/final |
| Sort | Ordenación |
| BroadcastHashJoin | Distribución de una relación pequeña para join |
| SortMergeJoin | Join basado en ordenación |
| AdaptiveSparkPlan | Plan adaptable durante la ejecución |

`explain()` describe el plan, no es una medición de duración. `extended` muestra planes lógicos y físico; `cost` incluye estadísticas disponibles; `formatted` facilita lectura del físico. En Databricks puedes encontrar operadores Photon y perfiles de consulta distintos según el compute. El plan real puede cambiar mediante AQE.

**Buenas prácticas:** reducir columnas, aplicar predicados nativos, agrupar métricas, evitar ordenaciones innecesarias, vigilar claves sesgadas y no recopilar datos masivos. El shuffle no es un error: suele ser necesario para reunir las filas relacionadas. Si se soporta `cache`/`persist`, estudiar su utilidad solo cuando se reutiliza el mismo resultado costoso; liberar con `unpersist`. En Serverless existen restricciones específicas de caché.

## 13. Escritura y persistencia

### 13.1. `saveAsTextFile(path)` y `saveAsHadoopFile`

```python
# RDD: ejemplos originales de escritura; no ejecutar sin destino autorizado.
# rdd.saveAsTextFile("rdd.txt")
# rdd.saveAsHadoopFile("hdfs://namenodehost/parent/child", "org.apache.hadoop.mapred.TextOutputFormat")
```

`saveAsTextFile` escribe la representación textual de cada elemento, normalmente en un directorio con múltiples archivos de parte. `saveAsHadoopFile` utiliza formatos Hadoop de la API antigua y tiene interés principalmente para integraciones heredadas. No sustituye a la escritura transaccional Delta.

### 13.2. DataFrameWriter (ampliación Databricks)

| Operación | Uso |
|---|---|
| `.write.text(ruta)` | Una columna string; texto por registros |
| `.write.csv(ruta)` | Exportación tabular |
| `.write.json(ruta)` | Exportación JSON por registros |
| `.write.parquet(ruta)` | Archivos columnares |
| `.write.format("delta").save(ruta)` | Tabla Delta por ruta autorizada |
| `.write.format("delta").saveAsTable(nombre)` | Tabla registrada |
| `.write.insertInto(nombre)` | Inserción posicional en tabla existente |

Ejemplo opcional de escritura, únicamente tras sustituir el destino por un sandbox aprobado y validar permisos:

```python
# dest = "catalogo_autorizado.sandbox.estudio_resumen_ventas"
# resumen.write.format("delta").mode("errorifexists").saveAsTable(dest)
```

| Modo | Semántica |
|---|---|
| `errorifexists` / `error` | Error si existe el destino (opción prudente para crear) |
| `append` | Añade datos; puede generar duplicados si se repite el proceso |
| `overwrite` | Sustituye datos según la configuración y destino |
| `ignore` | No escribe si existe el destino |

`saveAsTable` en append resuelve columnas por nombre; `insertInto` por posición. Valida tipos y esquema antes de escribir. `append` no es upsert y `overwrite` no es sincronización automática. Para cargas incrementales con actualizaciones, considera `MERGE INTO` en Delta tras diseñar claves e idempotencia. No ejecutar escrituras en Silver/Gold corporativas sin autorización.

## 14. Spark Shell, ejecución y detención

| Comando de la hoja | Qué hace en Spark autónomo | Equivalente de trabajo Databricks |
|---|---|---|
| `./bin/spark-shell --master local[2]` | Consola Scala | Notebook Scala cuando compute lo admite |
| `./bin/pyspark --master local[4] --py-files code.py` | Consola Python con dependencias distribuidas | Notebook Python + dependencias gestionadas |
| `./bin/spark-submit examples/src/main/python/pi.py` | Envía una aplicación | Lakeflow Jobs: tareas notebook, Python, etc. |
| `sc.stop()` | Detiene SparkContext | No usar para detener un notebook gestionado |

`--py-files` distribuye archivos Python y determinados paquetes; no reemplaza en general a la instalación de todas las dependencias nativas. Databricks permite utilizar librerías de entorno/compute según políticas. No iniciar shells o contextos alternativos desde un notebook como práctica habitual.

Un Git Folder contiene código versionado; no ejecuta por sí mismo el ETL. Un notebook necesita compute para ejecutar; un Job automatiza tareas con parámetros, dependencias, recursos y programación. `spark.stop()` tampoco debe formar parte de un notebook gestionado normal.

## 15. Relación con Delta Lake, Unity Catalog y capas Bronze/Silver/Gold

Esta sección **amplía** la hoja original: no son comandos RDD ni estaban en el PDF.

### 15.1. Tres niveles que conviene separar

| Nivel | Ejemplo | Cómo inspeccionarlo |
|---|---|---|
| Lógico | Tabla, vista, columnas, tipos | `DESCRIBE TABLE`, `printSchema()` |
| Almacenamiento Delta | Archivos de datos y log de transacciones | `DESCRIBE DETAIL`, `DESCRIBE HISTORY` |
| Computacional | Particiones de ejecución, tareas, shuffle | `explain()`, perfil de consulta, Spark UI |

Una tabla Delta se compone de archivos de datos (habitualmente Parquet) y un log transaccional que permite determinar los archivos activos de cada versión. Una consulta puede leer un subconjunto de esos archivos, dividirlos o agruparlos en particiones de ejecución. `numFiles` no mide tareas ni versiones. La carpeta física puede contener archivos ya retirados del snapshot pero aún retenidos.

Bronze, Silver y Gold son responsabilidades arquitectónicas, no APIs distintas. Si una tabla Gold usa Delta Lake, los fundamentos de log, snapshot, versiones y escrituras transaccionales siguen aplicando. Una vista no tiene necesariamente almacenamiento Delta propio; inspecciona el objeto y sus fuentes.

### 15.2. Descubrimiento y metadatos de solo lectura

Sustituye los nombres de ejemplo por objetos autorizados. No es necesario ejecutar operaciones de escritura para investigar una tabla.

```sql
SHOW CATALOGS;
SHOW SCHEMAS IN catalogo;
SHOW TABLES IN catalogo.silver;
DESCRIBE TABLE EXTENDED catalogo.silver.clientes;
SHOW CREATE TABLE catalogo.silver.clientes;
SHOW GRANTS ON TABLE catalogo.silver.clientes;
```

```sql
-- Solo para un objeto Delta compatible, no para una vista ordinaria:
DESCRIBE DETAIL catalogo.silver.clientes;
DESCRIBE HISTORY catalogo.silver.clientes LIMIT 10;
SHOW TBLPROPERTIES catalogo.silver.clientes;
```

`DESCRIBE DETAIL` proporciona datos del snapshot actual, como `numFiles` y `sizeInBytes` (cuando están disponibles). `DESCRIBE HISTORY` muestra operaciones y versiones disponibles en el historial retenido; no necesariamente todas las versiones desde la creación. `SHOW GRANTS` refleja los privilegios que el usuario puede consultar. No asumir que poder ver una tabla implica tener permiso de lectura o escritura.

### 15.3. Time travel y comparación de snapshots

```sql
SELECT * FROM catalogo.silver.clientes VERSION AS OF 5 LIMIT 20;
SELECT * FROM catalogo.silver.clientes TIMESTAMP AS OF '2026-12-01 00:00:00' LIMIT 20;
```

```python
# Plantilla: sustituir nombre y versión y comprobar que la versión sigue disponible.
# anterior = spark.sql("SELECT * FROM catalogo.silver.clientes VERSION AS OF 5")
# actual = spark.table("catalogo.silver.clientes")
# altas = actual.join(anterior.select("id_cliente"), "id_cliente", "left_anti")
```

Time travel es lectura de un estado anterior, no rollback ni clonación. Requiere que tanto los metadatos como los archivos necesarios sigan retenidos. `VACUUM` puede eliminar archivos históricos; no ejecutar este comando como parte de un EDA. Un clone representa un estado del origen en el momento de la clonación; no es una réplica que reciba automáticamente cada cambio posterior.

### 15.4. SQL frente a PySpark en el EDA

| Necesidad | Elección inicial |
|---|---|
| Descubrir objetos, metadatos, historial | SQL / Catalog Explorer |
| Filtrar, agrupar, unir y calcular métricas | SQL o DataFrames según legibilidad |
| Transformaciones reutilizables y dinámicas | PySpark DataFrame |
| Función estadística personalizada | Funciones nativas primero; evaluar librerías/UDF después |
| Visualizaciones locales | Agregar o muestrear antes de `toPandas()` |
| Feature engineering temporal | Funciones de ventana SQL/PySpark |
| Persistir features o tablas de resultados | Delta en esquema autorizado |

## 16. Práctica integrada: primer EDA y preparación de features

El siguiente itinerario usa el dataset sintético del apartado 2. Puede ejecutarse por celdas sin crear tablas persistentes.

### Paso 1. Estructura y calidad

```python
df.printSchema()
print(df.dtypes)
print("Columnas:", len(df.columns))

calidad = df.agg(
    F.count("*").alias("filas"),
    F.countDistinct("id_cliente").alias("clientes_distintos"),
    *[F.count(F.when(F.col(c).isNull(), 1)).alias(f"nulos_{c}") for c in df.columns]
)
display(calidad)
```

Resultado esperado: 6 filas, 6 clientes distintos y un nulo en `importe`. `countDistinct` ignora nulos. Para columnas float/double comprobar también `F.isnan()` si procede. La falta de duplicados en la clave del ejemplo no establece que esa sea la granularidad correcta para una tabla real; hay que verificarla con el negocio.

### Paso 2. Perfil descriptivo y segmentos

```python
display(df.select("importe").summary())
display(df.groupBy("segmento", "canal").agg(F.count("*").alias("n"), F.sum("importe").alias("total")))
```

### Paso 3. Indicador de ausencia y feature matemática

```python
features = (df.withColumn("importe_ausente", F.col("importe").isNull().cast("int"))
              .withColumn("importe_log", F.when(F.col("importe") >= 0, F.log1p("importe"))))
display(features.select("id_cliente", "importe", "importe_ausente", "importe_log"))
```

No imputar valores sin justificar si son faltantes, ceros reales o errores. Para ML, calcular los parámetros de imputación/normalización únicamente en el conjunto de entrenamiento y reutilizarlos en validación/test.

### Paso 4. Agregación temporal y ventana

```python
diario = df.groupBy("fecha").agg(F.sum("importe").alias("ventas_dia"))
w = Window.orderBy("fecha")
serie = diario.withColumn("ventas_dia_anterior_observado", F.lag("ventas_dia").over(w))
display(serie.orderBy("fecha"))
```

Resultados diarios: 250, 200, 300, 100 para los días 1 a 4 de enero. El `lag` representa la fila anterior observada, no necesariamente el día natural anterior si faltan fechas. Para series reales, completar calendario y particionar la ventana por entidad cuando proceda. Una ventana global sobre grandes volúmenes puede ser costosa. Si hay predicción temporal, separar cronológicamente train/validación/test.

### Paso 5. Validación incremental y plan

```python
ids_cargados = spark.createDataFrame([(1,), (3,)], "id_cliente INT")
pendientes = df.join(ids_cargados, "id_cliente", "left_anti")
pendientes.explain(mode="formatted")
display(pendientes.orderBy("id_cliente"))
```

Resultados: IDs 2, 4, 5 y 6. Esta comprobación no distingue modificaciones de clientes existentes; para ello compara atributos en claves comunes.

### Paso 6. Guardar o documentar resultados

En un EDA inicial puede ser suficiente una vista temporal (`features.createOrReplaceTempView("estudio_features")`). Si se necesita persistencia, utilizar un esquema sandbox autorizado y documentar origen, fecha, filtros, granularidad, tratamiento de nulos y versión Delta cuando proceda. Evita escribir o exportar datos sensibles fuera de la infraestructura aprobada.

## 17. Ejercicios de autoevaluación

Intenta resolverlos antes de abrir las soluciones. Todos se pueden realizar con DataFrames sin necesidad de API RDD.

| Nº | Enunciado |
|---|---|
| 1 | Explica la diferencia entre Spark, PySpark, Databricks y Delta Lake. |
| 2 | ¿Por qué no debes crear un SparkContext local dentro de Databricks? |
| 3 | Cuenta filas y valores no nulos de importe en una única agregación. |
| 4 | Calcula suma, media y desviación poblacional por segmento. |
| 5 | Recupera clientes web con importe de al menos 100, ordenados por importe descendente. |
| 6 | Obtén frecuencias de las palabras del campo texto. |
| 7 | Detecta clientes de `df` no presentes en un dataset con IDs 1 y 5. |
| 8 | Explica la diferencia entre `subtract`, `exceptAll` y `left_anti`. |
| 9 | Obtén los dos clientes con mayor importe sin recopilar todo el dataset. |
| 10 | Genera un muestreo del 30% y explica por qué no siempre contiene exactamente ese porcentaje. |
| 11 | Compara `repartition(8)` y `coalesce(2)`. ¿Qué riesgos tienen? |
| 12 | Construye un resumen por segmento y canal; inspecciona el plan y busca agregaciones/intercambios. |
| 13 | Crea una feature que indique si el importe es nulo y otra que clasifique los importes válidos en bajo (<150) y alto. |
| 14 | Explica la diferencia entre `numFiles`, versión de Delta y particiones Spark. |
| 15 | Diseña un EDA de solo lectura sobre una tabla Silver sin conocer previamente su esquema. |

## 18. Soluciones y criterios de corrección

**1–2.** Spark es el motor; PySpark es su API Python; Databricks es la plataforma administrada; Delta Lake aporta almacenamiento transaccional y versiones. Databricks ya gestiona una sesión vinculada al compute: crear otro contexto local puede causar conflictos y no aprovecha la infraestructura asignada.

**3.** Resultado: 6 filas, 5 válidos.

```python
df.agg(F.count("*").alias("filas"), F.count("importe").alias("validos")).show()
```

**4.** A: total 400, media ≈133.33, desviación poblacional ≈47.14; B: total 150, media 150, desviación poblacional 0; C: total 300, media 300, desviación poblacional 0.

```python
df.groupBy("segmento").agg(F.sum("importe"), F.avg("importe"), F.stddev_pop("importe")).show()
```

**5.** IDs 3, 1 y 6, con desempate por ID.

```python
df.filter((F.col("canal") == "web") & (F.col("importe") >= 100)).orderBy(F.desc("importe"), "id_cliente").show()
```

**6.** spark=3, sql=2, python=2, delta=1, lake=1, datos=1.

```python
df.select(F.explode(F.split("texto", " ")).alias("palabra")).groupBy("palabra").count().orderBy(F.desc("count"), "palabra").show()
```

**7.** IDs 2, 3, 4 y 6.

```python
existentes = spark.createDataFrame([(1,), (5,)], "id_cliente INT")
df.join(existentes, "id_cliente", "left_anti").orderBy("id_cliente").show()
```

**8.** `subtract`: diferencia de filas distintas. `exceptAll`: descuenta ocurrencias. `left_anti`: conserva filas de izquierda sin correspondencia según clave/condición. Elegir según la semántica de comparación requerida.

**9–10.** Top: IDs 5 y 2. La fracción de `sample` es un valor esperado, no un número exacto de filas.

```python
df.orderBy(F.desc_nulls_last("importe"), "id_cliente").limit(2).show()
df.sample(False, 0.30, 42).show()
```

**11.** `repartition` puede aumentar/reducir con redistribución; `coalesce` normalmente reduce sin shuffle completo. Uno puede introducir intercambio innecesario y el otro perder paralelismo o conservar skew. No aplicarlos sin medir.

**12.** Los operadores exactos dependen del entorno. Buscar agregaciones parciales/finales y posibles nodos de intercambio.

```python
q = df.groupBy("segmento", "canal").agg(F.count("*").alias("n"), F.sum("importe").alias("total"))
q.explain(mode="formatted")
```

**13.** Conservar una categoría específica para los nulos, no tratarlos como importe alto por defecto.

```python
df.withColumn("ausente", F.col("importe").isNull().cast("int")).withColumn(
    "nivel", F.when(F.col("importe").isNull(), "sin_dato").when(F.col("importe") < 150, "bajo").otherwise("alto")
).show()
```

**14.** `numFiles` cuenta archivos activos del snapshot; versión identifica una transacción/estado Delta; particiones Spark son unidades lógicas de procesamiento. No existe correspondencia uno a uno.

**15.** Identificar compute y contexto, localizar objeto y tipo, inspeccionar definición y permisos, consultar metadatos Delta si corresponde, seleccionar pocas columnas y filas, medir granularidad y calidad, calcular agregados, revisar plan y documentar resultados. Sin modificar el origen.

## 19. Chuleta de consulta rápida y planificación de estudio

### 19.1. Equivalencias de la hoja original

| API RDD | PySpark DataFrame / Databricks | Prioridad |
|---|---|---|
| `SparkContext`, `SparkConf` | `spark`, `spark.conf`, Compute | Alta conceptual |
| `parallelize` | `createDataFrame`, `range` | Alta |
| `textFile`, `wholeTextFiles` | `spark.read.text`, `wholetext` | Media |
| `getNumPartitions` | Perfil de consulta / inspección compatible | Media |
| `count`, `isEmpty` | `count`, `isEmpty` | Alta |
| `countByKey`, `countByValue` | `groupBy().count()` | Alta |
| `collectAsMap` | `collect` acotado + diccionario | Media |
| `sum`, `min`, `max`, `mean` | `agg` con funciones nativas | Alta |
| `stdev`, `variance`, `stats` | `stddev_pop`, `var_pop`, `agg`, `describe` | Alta |
| `histogram` | `WIDTH_BUCKET` / intervalos explícitos | Alta |
| `map` | `select`, `withColumn` | Alta |
| `flatMap`, `flatMapValues` | `explode`, conservando claves | Alta |
| `collect`, `take`, `first`, `top` | `limit`, `take`, `first`, `orderBy().limit()` | Alta |
| `sample` | `sample`, `sampleBy` | Alta |
| `filter`, `distinct`, `keys` | `filter`, `distinct`, `select` | Alta |
| `foreach` | Escritura nativa / API compatible para efectos secundarios | Baja |
| `reduce`, `reduceByKey` | `agg`, `groupBy().agg()` | Alta |
| `groupBy`, `groupByKey`, `mapValues` | `groupBy().agg()`, expresiones de columna | Alta |
| `aggregate`, `aggregateByKey` | Agregaciones nativas o personalizadas compatibles | Media |
| `fold`, `foldByKey` | Reducciones nativas | Media conceptual |
| `keyBy` | `withColumn` | Media |
| `subtract`, `subtractByKey` | `subtract` / `exceptAll` (semántica distinta), `left_anti` | Alta |
| `cartesian` | `crossJoin` | Media; precaución |
| `sortBy`, `sortByKey` | `orderBy`, `sortWithinPartitions` | Alta |
| `repartition`, `coalesce` | Métodos homónimos | Alta conceptual |
| `saveAsTextFile`, `saveAsHadoopFile` | DataFrameWriter, preferencia Delta | Media |
| `spark-shell`, `pyspark`, `spark-submit`, `sc.stop` | Notebooks, Jobs, gestión de compute | Media conceptual |

### 19.2. Plan de estudio sugerido: cinco sesiones

| Sesión | Contenido | Práctica | Criterio de dominio |
|---|---|---|---|
| 1 (60–75 min) | Secciones 1–4 | Crear dataset y explorar compute | Distinguir API, plataforma y sesión |
| 2 (75–90 min) | Secciones 5–8 | EDA, nulos, frecuencias, transformaciones | Resolver ejercicios 3–6, 9–10 y 13 |
| 3 (75–90 min) | Secciones 9–11 | Agregaciones y comparaciones | Resolver ejercicios 7–8 y 12 |
| 4 (60–75 min) | Secciones 12–15 | Plan de ejecución y metadatos | Explicar ejercicios 11 y 14 |
| 5 (90 min) | Secciones 16–18 | Notebook EDA integrado | Resolver ejercicio 15 y documentar decisiones |

### 19.3. Reglas de trabajo cotidiano

- Usar `spark.table` y nombres de tres niveles para tablas registradas.
- Priorizar DataFrames y SQL sobre RDD para análisis estructurado.
- Mantener los datos distribuidos; recuperar al driver únicamente resultados pequeños.
- Emplear funciones nativas antes de UDF y bucles Python por fila.
- Comprobar nulos, granularidad, duplicados y tipos antes de transformar.
- No asumir orden implícito ni tamaño exacto del muestreo.
- Comprender el plan antes de forzar reparticiones o estrategias de join.
- Diferenciar transformación de un DataFrame y modificación persistente de una tabla.
- No modificar tablas corporativas durante el EDA inicial; trabajar con vistas temporales y sandbox autorizado.
- Registrar fuentes y versiones para experimentos reproducibles.

## 20. Referencias y alcance

**Fuente principal:** DataCamp, *Python for Data Science Cheat Sheet — PySpark RDD Basics*, PDF aportado por el usuario, una página. Se han cubierto sus bloques y operaciones; algunos ejemplos se han adaptado para facilitar el aprendizaje y corregir ambigüedades (como el orden de una concatenación distribuida). El PDF no trata Unity Catalog, SQL moderno, Photon o Delta Lake; esos contenidos son ampliaciones comparativas.

**Documentación oficial contrastada para la relación con Databricks y la API:**

1. [Apache Spark — RDD Programming Guide](https://spark.apache.org/docs/latest/rdd-programming-guide.html).
2. [Apache Spark — PySpark RDD API](https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.RDD.html).
3. [Azure Databricks — Standard compute requirements and limitations](https://learn.microsoft.com/en-us/azure/databricks/compute/standard-limitations).
4. [Azure Databricks — Serverless compute limitations](https://learn.microsoft.com/en-us/azure/databricks/compute/serverless/limitations).
5. [Azure Databricks — Standard compute overview](https://learn.microsoft.com/en-us/azure/databricks/compute/standard-overview).
6. [Azure Databricks — Conceptos básicos de PySpark](https://learn.microsoft.com/es-es/azure/databricks/pyspark/basics).
7. [Azure Databricks — Tutorial de carga y transformación de DataFrames](https://learn.microsoft.com/es-es/azure/databricks/getting-started/dataframes).
8. [Apache Spark — DataFrame API](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/dataframe.html).

**Para ampliar el bloque Delta y persistencia:**

9. [Azure Databricks — Historial de tablas Delta](https://learn.microsoft.com/en-us/azure/databricks/delta/history).
10. [Azure Databricks — DESCRIBE DETAIL](https://learn.microsoft.com/en-us/azure/databricks/delta/table-details).
11. [Apache Spark — DataFrameWriter.saveAsTable](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrameWriter.saveAsTable.html).
12. [Apache Spark — DataFrameWriter.insertInto](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrameWriter.insertInto.html).

Las referencias `latest` pueden corresponder a una versión de Spark distinta de la instalada en Databricks Runtime. Antes de ejecutar una API avanzada, verificar la versión y las limitaciones del compute. Los resultados pequeños indicados son cálculos esperados sobre datos sintéticos, no resultados obtenidos de una ejecución real en Databricks. Los bloques que requieren RDD o almacenamiento externo están identificados expresamente.

---

**Idea central:** aprender la API RDD para entender cómo funciona Spark; utilizar DataFrames y SQL para expresarlo de forma optimizable; utilizar Delta Lake y Unity Catalog para persistir, versionar y gobernar los resultados en Databricks.
