# Índice de comandos y operaciones

Busca una función con el buscador del editor. Cada enlace abre el notebook y la sección donde se explica, ejecuta y adapta. Los pasos con bandera opcional necesitan el entorno indicado en su notebook.

| Notebook / sección | Sintaxis y operaciones |
|---|---|
| [00 · Inspeccionar la sesión](Notebooks/00_inicio_entorno.ipynb) · paso 1 | `spark.version`, `sys.version`, `spark.sql(sql)` |
| [00 · Plan y acción](Notebooks/00_inicio_entorno.ipynb) · paso 2 | `spark.range(inicio, fin)`, `filter(condicion)`, `count()`, `explain(mode)` |
| [00 · Widgets y parámetros enlazados](Notebooks/00_inicio_entorno.ipynb) · paso 3 | `dbutils.widgets.text(nombre, valor)`, `.get(nombre)`, `spark.sql(sql, args={...})` |
| [01 · Crear e inspeccionar un esquema](Notebooks/01_esquemas_lectura_archivos.ipynb) · paso 1 | `spark.createDataFrame(filas, schema)`, `StructType`, `printSchema()`, `.columns`, `.dtypes` |
| [01 · Interpretar JSON y texto sin archivos](Notebooks/01_esquemas_lectura_archivos.ipynb) · paso 2 | `from_json(columna, esquema)`, `get_json_object`, `spark.read.text(ruta)` |
| [01 · CSV sintético en un volumen](Notebooks/01_esquemas_lectura_archivos.ipynb) · paso 3 | `dbutils.fs.ls/put/mkdirs/head`, `spark.read.schema(...).option(...).csv(ruta)` |
| [02 · Seleccionar, filtrar y renombrar](Notebooks/02_transformaciones_columnas.ipynb) · paso 1 | `select`, `filter/where`, `withColumn`, `withColumnRenamed`, `drop`, `alias`, `lit` |
| [02 · Tipos y reglas de transformación](Notebooks/02_transformaciones_columnas.ipynb) · paso 2 | `cast('decimal(p,s)')`, `try_cast`, `when(...).otherwise(...)`, `coalesce`, `round` |
| [02 · Fechas y cadenas](Notebooks/02_transformaciones_columnas.ipynb) · paso 3 | `to_date`, `date_add`, `datediff`, `trunc`, `date_format`, `trim`, `lower`, `regexp_replace` |
| [02 · Expandir arrays y texto](Notebooks/02_transformaciones_columnas.ipynb) · paso 4 | `split`, `explode`, `explode_outer`, `size`, `transform`, `array`, `struct` |
| [03 · Perfil de calidad](Notebooks/03_calidad_nulos_duplicados.ipynb) · paso 1 | `count`, `countDistinct`, `isNull`, `when`, `sum`, `groupBy().count()` |
| [03 · Separar aceptados y cuarentena](Notebooks/03_calidad_nulos_duplicados.ipynb) · paso 2 | `filter`, `coalesce(condicion, lit(False))`, `dropDuplicates()` |
| [03 · NULL frente a NaN e imputación](Notebooks/03_calidad_nulos_duplicados.ipynb) · paso 3 | `isnan`, `isNull`, `na.fill`, `dropna`, `eqNullSafe` |
| [03 · Deduplicación determinista de conflictos](Notebooks/03_calidad_nulos_duplicados.ipynb) · paso 4 | `Window.partitionBy`, `orderBy`, `row_number().over`, `dropDuplicates(claves)` |
| [04 · Filtros y orden](Notebooks/04_sql_exploracion.ipynb) · paso 1 | `SELECT ... FROM ... WHERE ... ORDER BY ... LIMIT` |
| [04 · Agregados, HAVING y divisiones](Notebooks/04_sql_exploracion.ipynb) · paso 2 | `COUNT(*)`, `COUNT(col)`, `COUNT(DISTINCT col)`, `SUM`, `AVG`, `TRY_DIVIDE`, `HAVING` |
| [04 · CTE y condiciones](Notebooks/04_sql_exploracion.ipynb) · paso 3 | `WITH`, `CASE WHEN`, `COALESCE`, `TRY_CAST`, `DATE_TRUNC` |
| [05 · Join con comprobación de cardinalidad](Notebooks/05_joins_conjuntos_reshape.ipynb) · paso 1 | `join(other, on, how='left')`, `left_anti`, `left_semi` |
| [05 · Alias y condiciones con columnas homónimas](Notebooks/05_joins_conjuntos_reshape.ipynb) · paso 2 | `alias`, `join(condicion)`, `select('a.*', ...)`, `broadcast` |
| [05 · Uniones y diferencias con duplicados](Notebooks/05_joins_conjuntos_reshape.ipynb) · paso 3 | `unionByName`, `allowMissingColumns`, `subtract`, `exceptAll`, `intersectAll` |
| [05 · Pivot y producto cartesiano acotado](Notebooks/05_joins_conjuntos_reshape.ipynb) · paso 4 | `groupBy().pivot(col, valores).sum`, `crossJoin` |
| [06 · Estadística y cuantiles](Notebooks/06_estadistica_ventanas_features.ipynb) · paso 1 | `groupBy().agg`, `avg`, `stddev_samp/pop`, `var_samp/pop`, `summary`, `approxQuantile` |
| [06 · Correlación y distribución](Notebooks/06_estadistica_ventanas_features.ipynb) · paso 2 | `stat.corr`, `stat.cov`, `when`, `groupBy` |
| [06 · Lag, acumulados y ventana histórica](Notebooks/06_estadistica_ventanas_features.ipynb) · paso 3 | `lag`, `row_number`, `Window.partitionBy().orderBy`, `rowsBetween` |
| [06 · SQL equivalente y corte temporal](Notebooks/06_estadistica_ventanas_features.ipynb) · paso 4 | `LAG(...) OVER (...)`, `ROWS BETWEEN`, filtros de train/test |
| [07 · Inspeccionar planes](Notebooks/07_rendimiento_particiones.ipynb) · paso 1 | `explain('formatted')`, `EXPLAIN FORMATTED` |
| [07 · Repartir y reducir particiones](Notebooks/07_rendimiento_particiones.ipynb) · paso 2 | `repartition(n, columnas)`, `coalesce(n)`, `sortWithinPartitions` |
| [07 · Persistir cálculo reutilizado](Notebooks/07_rendimiento_particiones.ipynb) · paso 3 | `cache`, `persist`, `unpersist`, `spark.conf.get` |
| [08 · Descubrir el contexto](Notebooks/08_catalogo_ddl_vistas.ipynb) · paso 1 | `SHOW CATALOGS`, `SHOW SCHEMAS`, `SHOW TABLES`, `DESCRIBE TABLE` |
| [08 · CREATE TABLE e INSERT con columnas](Notebooks/08_catalogo_ddl_vistas.ipynb) · paso 2 | `CREATE TABLE ... USING DELTA`, `INSERT INTO tabla (columnas) VALUES (...)` |
| [08 · CHECK y evolución explícita](Notebooks/08_catalogo_ddl_vistas.ipynb) · paso 3 | `ALTER TABLE ... ADD CONSTRAINT ... CHECK`, `ADD COLUMNS`, `NOT NULL` |
| [08 · CTAS y vista persistente](Notebooks/08_catalogo_ddl_vistas.ipynb) · paso 4 | `CREATE TABLE ... AS SELECT`, `CREATE VIEW ... AS SELECT`, `SHOW CREATE TABLE` |
| [09 · Crear Delta y activar CDF antes de cambios](Notebooks/09_delta_historial_dml_merge.ipynb) · paso 1 | `write.format('delta').mode('errorifexists').saveAsTable`, `ALTER TABLE SET TBLPROPERTIES` |
| [09 · Inspeccionar metadatos e historial](Notebooks/09_delta_historial_dml_merge.ipynb) · paso 2 | `DESCRIBE DETAIL`, `DESCRIBE HISTORY`, `SHOW TBLPROPERTIES` |
| [09 · UPDATE, INSERT y DELETE acotados](Notebooks/09_delta_historial_dml_merge.ipynb) · paso 3 | `UPDATE ... WHERE`, `INSERT INTO ... (columnas)`, `DELETE ... WHERE` |
| [09 · MERGE repetible por clave](Notebooks/09_delta_historial_dml_merge.ipynb) · paso 4 | `MERGE INTO ... USING ... ON ... WHEN MATCHED ... WHEN NOT MATCHED` |
| [09 · Time travel y Change Data Feed](Notebooks/09_delta_historial_dml_merge.ipynb) · paso 5 | `VERSION AS OF`, `read.option('versionAsOf', v).table`, `table_changes(tabla, version)` |
| [10 · Crear origen y registrar snapshot](Notebooks/10_delta_mantenimiento_clones.ipynb) · paso 1 | `DESCRIBE HISTORY`, `DESCRIBE DETAIL`, `UPDATE` |
| [10 · Deep clone de un snapshot](Notebooks/10_delta_mantenimiento_clones.ipynb) · paso 2 | `CREATE TABLE destino DEEP CLONE origen VERSION AS OF v` |
| [10 · Restaurar solo la tabla del ejercicio](Notebooks/10_delta_mantenimiento_clones.ipynb) · paso 3 | `RESTORE TABLE tabla TO VERSION AS OF v` |
| [10 · Compactar y revisar candidatos a VACUUM](Notebooks/10_delta_mantenimiento_clones.ipynb) · paso 4 | `OPTIMIZE tabla`, `VACUUM tabla DRY RUN` |
| [11 · Encapsular transformaciones](Notebooks/11_pipeline_medallion.ipynb) · paso 1 | `def transformar(df)`, `filter`, `dropDuplicates`, `groupBy().agg` |
| [11 · Validar antes de publicar](Notebooks/11_pipeline_medallion.ipynb) · paso 2 | `raise ValueError`, `agg`, `countDistinct` |
| [11 · Publicar tablas nuevas](Notebooks/11_pipeline_medallion.ipynb) · paso 3 | `saveAsTable`, modos `errorifexists/append/overwrite/ignore` |
| [11 · Comprobar que Gold requiere refresco](Notebooks/11_pipeline_medallion.ipynb) · paso 4 | Recalcular transformación; `INSERT OVERWRITE ... SELECT` como patrón de refresco |
| [12 · Crear una entrada propia de laboratorio](Notebooks/12_ingesta_streaming_pipelines.ipynb) · paso 1 | `dbutils.fs.mkdirs`, `put`, esquema explícito |
| [12 · Procesar backlog con Auto Loader](Notebooks/12_ingesta_streaming_pipelines.ipynb) · paso 2 | `readStream.format('cloudFiles')`, `schema`, `writeStream`, `trigger(availableNow=True)`, `awaitTermination` |
| [13 · Validar configuración y emitir manifiesto](Notebooks/13_jobs_git_observabilidad.ipynb) · paso 1 | `dataclass`, `date.fromisoformat`, `json.dumps`, `uuid4` |
| [13 · Inspección mediante SDK](Notebooks/13_jobs_git_observabilidad.ipynb) · paso 2 | `WorkspaceClient()`, `jobs.get(job_id=...)`, `jobs.list_runs` |
| [14 · Pasar un agregado acotado a pandas](Notebooks/14_pandas_udf.ipynb) · paso 1 | `toPandas`, `head`, `loc`, `groupby`, `merge` |
| [14 · Implementación nativa de log1p](Notebooks/14_pandas_udf.ipynb) · paso 2 | `F.log1p`, `F.when`, `withColumn` |
| [14 · Python UDF y pandas UDF comparables](Notebooks/14_pandas_udf.ipynb) · paso 3 | `@F.udf('double')`, `@F.pandas_udf('double')` |
| [15 · Validar arrays antes de operar](Notebooks/15_vectores_arrays_similitud.ipynb) · paso 1 | `size`, `exists`, `isnan`, `filter` |
| [15 · Métricas con funciones de orden superior](Notebooks/15_vectores_arrays_similitud.ipynb) · paso 2 | `aggregate(array, inicial, lambda)`, `zip_with`, `transform`, `sqrt` |
| [15 · Familia vector_* cuando esté disponible](Notebooks/15_vectores_arrays_similitud.ipynb) · paso 3 | `vector_inner_product`, `vector_cosine_similarity`, `vector_l2_distance`, `vector_norm`, `vector_normalize` |
| [15 · Ranking exacto con consulta pequeña](Notebooks/15_vectores_arrays_similitud.ipynb) · paso 4 | `orderBy(desc_nulls_last)`, `limit(k)` |
| [16 · Shape, norma, broadcasting y top-k](Notebooks/16_numpy_algebra_lineal.ipynb) · paso 1 | `np.asarray`, `.shape`, `@`, `np.linalg.norm(axis=...)`, `np.argsort` |
| [16 · Resolver sistemas y diagnosticar matrices](Notebooks/16_numpy_algebra_lineal.ipynb) · paso 2 | `solve`, `lstsq`, `pinv`, `matrix_rank`, `cond`, `cov`, `corrcoef` |
| [16 · Mahalanobis regularizada](Notebooks/16_numpy_algebra_lineal.ipynb) · paso 3 | `np.cov(rowvar=False)`, `np.linalg.solve`, `cholesky` |
| [16 · SVD y PCA sin leakage](Notebooks/16_numpy_algebra_lineal.ipynb) · paso 4 | `np.linalg.svd(full_matrices=False)`, `eigh`, `qr` |
| [17 · Dataset y split sintético](Notebooks/17_spark_ml_pipeline.ipynb) · paso 1 | `spark.range`, `withColumn`, `filter` |
| [17 · Ensamblar, escalar y reducir dimensión](Notebooks/17_spark_ml_pipeline.ipynb) · paso 2 | `VectorAssembler`, `StandardScaler`, `PCA`, `Pipeline.fit/transform`, `vector_to_array` |
| [18 · Modelo sintético local reproducible](Notebooks/18_mlflow_experimentos.ipynb) · paso 1 | `train_test_split`, `Pipeline`, `StandardScaler`, `Ridge`, `mean_squared_error` |
| [18 · Registrar parámetros, firma y modelo](Notebooks/18_mlflow_experimentos.ipynb) · paso 2 | `set_experiment`, `start_run`, `log_param`, `log_metric`, `sklearn.log_model`, `infer_signature` |
| [18 · Recargar y comprobar inferencia](Notebooks/18_mlflow_experimentos.ipynb) · paso 3 | `mlflow.pyfunc.load_model(uri)`, `.predict`, `search_runs` |
| [19 · Inicialización y acciones pequeñas](Notebooks/19_rdd_lectura_codigo_heredado.ipynb) · paso 1 | `spark.sparkContext`, `parallelize`, `getNumPartitions`, `count`, `take`, `first`, `isEmpty`, `collect` |
| [19 · Transformar, filtrar y seleccionar](Notebooks/19_rdd_lectura_codigo_heredado.ipynb) · paso 2 | `map`, `flatMap`, `flatMapValues`, `filter`, `distinct`, `keys`, `keyBy`, `sample`, `top`, `sortBy/Key` |
| [19 · Estadística y resultados por clave](Notebooks/19_rdd_lectura_codigo_heredado.ipynb) · paso 3 | `sum`, `mean`, `stdev`, `variance`, `sampleStdev`, `sampleVariance`, `stats`, `histogram`, `countByKey/Value`, `collectAsMap` |
| [19 · Reducciones y agregaciones](Notebooks/19_rdd_lectura_codigo_heredado.ipynb) · paso 4 | `reduce`, `reduceByKey`, `groupBy`, `groupByKey`, `aggregate`, `aggregateByKey`, `fold`, `foldByKey` |
| [19 · Conjuntos y particionado](Notebooks/19_rdd_lectura_codigo_heredado.ipynb) · paso 5 | `subtract`, `subtractByKey`, `cartesian`, `repartition`, `coalesce` |
| [20 · Validar coordenadas sintéticas](Notebooks/20_espacial_adaptacion.ipynb) · paso 1 | `between`, `isNotNull`, `filter`, `groupBy` |
| [20 · H3 nativo y agregado por celda](Notebooks/20_espacial_adaptacion.ipynb) · paso 2 | `h3_longlatash3(lon,lat,resolucion)`, `h3_h3tostring`, `groupBy` |
| [21 · Contrato de consumo para BI](Notebooks/21_integraciones_bi_features_ia.ipynb) · paso 1 | `groupBy().agg`, `createOrReplaceTempView`, `spark.sql` |
| [22 · Ficha de una fuente desconocida](Notebooks/22_exploracion_proyecto_referencia.ipynb) · paso 1 | `printSchema`, `agg`, `countDistinct`, `min/max`, `limit`, `take` |
| [22 · Muestras y recuperación controlada](Notebooks/22_exploracion_proyecto_referencia.ipynb) · paso 2 | `sample(withReplacement, fraction, seed)`, `sampleBy`, `take`, `first`, `isEmpty` |

## Plantillas y conceptos de consulta

Estos comandos aparecen en secciones Markdown con sus prerrequisitos; no se ejecutan automáticamente.

| Operación | Notebook |
|---|---|
| `%sql`, `%python`, `%scala`, `%r`, `%md`, `%run`, `%pip`, `%sh`, `%fs`, `display`, `dbutils.help` | [00 · Orientación, sesión y parámetros](Notebooks/00_inicio_entorno.ipynb) |
| `spark.table`, `read.parquet/json/text`, `wholetext`, `read.format('delta')`, `dbutils.fs.cp/mv/rm`, `dbutils.secrets.get` | [01 · Esquemas, lectura y volúmenes](Notebooks/01_esquemas_lectura_archivos.ipynb) |
| `CREATE SCHEMA/DATABASE`, `USE CATALOG/SCHEMA/DATABASE`, `SHOW VIEWS/VOLUMES/GRANTS`, `information_schema`, `CREATE GLOBAL TEMP VIEW`, `GRANT/REVOKE` | [08 · Unity Catalog, tablas, vistas y restricciones](Notebooks/08_catalogo_ddl_vistas.ipynb) |
| `SHALLOW CLONE`, `CREATE OR REPLACE ... DEEP CLONE`, `ZORDER BY`, `CLUSTER BY`, `PARTITIONED BY`, `VACUUM`, `DROP TABLE` | [10 · Time travel, clones y mantenimiento](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| `INSERT OVERWRITE ... SELECT`, `replaceWhere`, `mergeSchema`, `overwriteSchema` | [11 · ETL medallion y proyecto integrado](Notebooks/11_pipeline_medallion.ipynb) |
| `dp.materialized_view`, `dp.expect_or_drop`, `CREATE OR REFRESH MATERIALIZED VIEW`, `AUTO CDC` (concepto) | [12 · Auto Loader, streaming y pipelines declarativas](Notebooks/12_ingesta_streaming_pipelines.ipynb) |
| `dbutils.jobs.taskValues.set/get`, `dbutils.notebook.run/exit`, `git`, `databricks jobs/bundle`, `system.access.table_lineage` | [13 · Jobs, Git, parámetros y observabilidad](Notebooks/13_jobs_git_observabilidad.ipynb) |
| `Normalizer`, `array_to_vector`, `vector_to_array` | [17 · Spark ML: ensamblado, escalado y PCA](Notebooks/17_spark_ml_pipeline.ipynb) |
| `mlflow.register_model`, `set_registry_uri`, `set_registered_model_alias`, `models:/...@alias` | [18 · MLflow: entrenamiento, métricas y scoring](Notebooks/18_mlflow_experimentos.ipynb) |
| `textFile`, `wholeTextFiles`, `saveAsTextFile`, `saveAsHadoopFile`, `foreach`, `SparkConf`, `spark-submit`, `spark-shell` | [19 · RDD: referencia para código heredado](Notebooks/19_rdd_lectura_codigo_heredado.ipynb) |
| `FeatureEngineeringClient`, `FeatureLookup`, `create_table`, `create_training_set`, `VectorSearchClient`, `similarity_search`, `ai_query`, `mlflow.trace` | [21 · BI, Feature Engineering y búsqueda: plantillas](Notebooks/21_integraciones_bi_features_ia.ipynb) |
