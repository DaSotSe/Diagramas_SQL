# Cobertura de los documentos de partida

La tabla relaciona secciones reales de las tres guías con los módulos nuevos. Es una cobertura temática, no una conversión literal de todos los bloques. Cada notebook aporta sus propios ejemplos y ejercicios; los originales conservan las ampliaciones de consulta.

Los comandos de administración, permisos, terminal, servicios, limpieza destructiva y pipeline declarativa se explican con plantillas o conceptos cuando ejecutarlos exige recursos de un workspace concreto. No se afirma que todas las APIs de las guías estén probadas. Consulta el [índice de comandos](INDICE_COMANDOS.md) y el [informe de validación](VALIDACION.md).

## Guia_estudio_Spark_PySpark_Databricks.md

| Sección de origen (línea) | Destino |
|---|---|
| 0. Cómo utilizar esta guía · L9 | [00](Notebooks/00_inicio_entorno.ipynb), [22](Notebooks/22_exploracion_proyecto_referencia.ipynb) |
| 1. Spark, PySpark y Databricks: relación conceptual · L43 | [00](Notebooks/00_inicio_entorno.ipynb) |
| 2. Dataset común para los ejemplos · L116 | [01](Notebooks/01_esquemas_lectura_archivos.ipynb) |
| 3. Inicialización, inspección y configuración · L170 | [00](Notebooks/00_inicio_entorno.ipynb), [19](Notebooks/19_rdd_lectura_codigo_heredado.ipynb) |
| 4. Carga de datos y creación de colecciones · L238 | [01](Notebooks/01_esquemas_lectura_archivos.ipynb), [19](Notebooks/19_rdd_lectura_codigo_heredado.ipynb) |
| 5. Recuperación de información · L296 | [03](Notebooks/03_calidad_nulos_duplicados.ipynb), [22](Notebooks/22_exploracion_proyecto_referencia.ipynb), [19](Notebooks/19_rdd_lectura_codigo_heredado.ipynb) |
| 6. Estadística descriptiva y distribuciones · L343 | [06](Notebooks/06_estadistica_ventanas_features.ipynb), [19](Notebooks/19_rdd_lectura_codigo_heredado.ipynb) |
| 7. Aplicación de funciones: `map`, `flatMap` y `flatMapValues` · L417 | [02](Notebooks/02_transformaciones_columnas.ipynb), [19](Notebooks/19_rdd_lectura_codigo_heredado.ipynb) |
| 8. Selección de datos e iteración · L481 | [02](Notebooks/02_transformaciones_columnas.ipynb), [22](Notebooks/22_exploracion_proyecto_referencia.ipynb), [19](Notebooks/19_rdd_lectura_codigo_heredado.ipynb) |
| 9. Reshaping Data: reducir, agrupar y agregar · L582 | [06](Notebooks/06_estadistica_ventanas_features.ipynb), [19](Notebooks/19_rdd_lectura_codigo_heredado.ipynb) |
| 10. Operaciones entre datasets · L690 | [05](Notebooks/05_joins_conjuntos_reshape.ipynb), [19](Notebooks/19_rdd_lectura_codigo_heredado.ipynb) |
| 11. Ordenación · L743 | [02](Notebooks/02_transformaciones_columnas.ipynb), [07](Notebooks/07_rendimiento_particiones.ipynb), [19](Notebooks/19_rdd_lectura_codigo_heredado.ipynb) |
| 12. Reparticionamiento, shuffle y rendimiento · L756 | [07](Notebooks/07_rendimiento_particiones.ipynb) |
| 13. Escritura y persistencia · L810 | [01](Notebooks/01_esquemas_lectura_archivos.ipynb), [11](Notebooks/11_pipeline_medallion.ipynb), [19](Notebooks/19_rdd_lectura_codigo_heredado.ipynb) |
| 14. Spark Shell, ejecución y detención · L850 | [00](Notebooks/00_inicio_entorno.ipynb), [13](Notebooks/13_jobs_git_observabilidad.ipynb), [19](Notebooks/19_rdd_lectura_codigo_heredado.ipynb) |
| 15. Relación con Delta Lake, Unity Catalog y capas Bronze/Silver/Gold · L863 | [08](Notebooks/08_catalogo_ddl_vistas.ipynb), [09](Notebooks/09_delta_historial_dml_merge.ipynb), [11](Notebooks/11_pipeline_medallion.ipynb) |
| 16. Práctica integrada: primer EDA y preparación de features · L929 | [03](Notebooks/03_calidad_nulos_duplicados.ipynb), [06](Notebooks/06_estadistica_ventanas_features.ipynb), [11](Notebooks/11_pipeline_medallion.ipynb) |
| 17. Ejercicios de autoevaluación · L993 | [22](Notebooks/22_exploracion_proyecto_referencia.ipynb) |
| 18. Soluciones y criterios de corrección · L1015 | [22](Notebooks/22_exploracion_proyecto_referencia.ipynb) |
| 19. Chuleta de consulta rápida y planificación de estudio · L1080 | [22](Notebooks/22_exploracion_proyecto_referencia.ipynb), [19](Notebooks/19_rdd_lectura_codigo_heredado.ipynb) |
| 20. Referencias y alcance · L1137 | [22](Notebooks/22_exploracion_proyecto_referencia.ipynb) |

## Databricks_guia_estudio_practica.md

| Sección de origen (línea) | Destino |
|---|---|
| 01. Mapa funcional y lenguajes · L35 | [00](Notebooks/00_inicio_entorno.ipynb) |
| 02. Notebooks y compute · L91 | [00](Notebooks/00_inicio_entorno.ipynb) |
| 03. Workspace, Git y CLI · L148 | [13](Notebooks/13_jobs_git_observabilidad.ipynb) |
| 04. Unity Catalog, permisos y linaje · L198 | [08](Notebooks/08_catalogo_ddl_vistas.ipynb), [13](Notebooks/13_jobs_git_observabilidad.ipynb) |
| 05. Archivos, volúmenes y dbutils · L288 | [01](Notebooks/01_esquemas_lectura_archivos.ipynb) |
| 06. Laboratorio sintético · L331 | [01](Notebooks/01_esquemas_lectura_archivos.ipynb), [03](Notebooks/03_calidad_nulos_duplicados.ipynb), [11](Notebooks/11_pipeline_medallion.ipynb) |
| 07. SQL y EDA · L395 | [04](Notebooks/04_sql_exploracion.ipynb), [05](Notebooks/05_joins_conjuntos_reshape.ipynb), [06](Notebooks/06_estadistica_ventanas_features.ipynb) |
| 08. PySpark y preparación · L475 | [02](Notebooks/02_transformaciones_columnas.ipynb), [03](Notebooks/03_calidad_nulos_duplicados.ipynb), [05](Notebooks/05_joins_conjuntos_reshape.ipynb), [14](Notebooks/14_pandas_udf.ipynb) |
| 09. Delta Lake y transacciones · L585 | [09](Notebooks/09_delta_historial_dml_merge.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| 10. ETL y arquitectura medallion · L740 | [11](Notebooks/11_pipeline_medallion.ipynb), [12](Notebooks/12_ingesta_streaming_pipelines.ipynb) |
| 11. Rendimiento y diagnóstico · L826 | [07](Notebooks/07_rendimiento_particiones.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| 12. Jobs, pipelines y observabilidad · L876 | [13](Notebooks/13_jobs_git_observabilidad.ipynb) |
| 13. Databricks SQL, BI y dashboards · L958 | [21](Notebooks/21_integraciones_bi_features_ia.ipynb) |
| 14. Feature engineering y series temporales · L990 | [06](Notebooks/06_estadistica_ventanas_features.ipynb), [17](Notebooks/17_spark_ml_pipeline.ipynb), [21](Notebooks/21_integraciones_bi_features_ia.ipynb) |
| 15. MLflow, modelos y scoring · L1056 | [18](Notebooks/18_mlflow_experimentos.ipynb) |
| 16. IA generativa, búsqueda, agentes y Gateway · L1133 | [15](Notebooks/15_vectores_arrays_similitud.ipynb), [21](Notebooks/21_integraciones_bi_features_ia.ipynb) |
| 17. Marketplace, Discover y otras áreas · L1183 | [21](Notebooks/21_integraciones_bi_features_ia.ipynb) |
| 18. Aplicación a un repositorio existente · L1198 | [11](Notebooks/11_pipeline_medallion.ipynb), [13](Notebooks/13_jobs_git_observabilidad.ipynb), [22](Notebooks/22_exploracion_proyecto_referencia.ipynb) |
| 19. Ejercicios y soluciones orientativas · L1261 | [22](Notebooks/22_exploracion_proyecto_referencia.ipynb) |
| 20. Chuleta y diagnóstico de errores · L1314 | [22](Notebooks/22_exploracion_proyecto_referencia.ipynb) |
| 21. Documentación y límites de la guía · L1360 | [22](Notebooks/22_exploracion_proyecto_referencia.ipynb) |

## Databricks_manual_teorico_SQL_Delta_vectores.md

| Sección de origen (línea) | Destino |
|---|---|
| 0. Modelo mental y convenciones · L19 | [00](Notebooks/00_inicio_entorno.ipynb), [08](Notebooks/08_catalogo_ddl_vistas.ipynb) |
| A.1. Comandos mágicos de lenguaje: `%python`, `%sql`, `%scala`, `%r` · L94 | [00](Notebooks/00_inicio_entorno.ipynb), [01](Notebooks/01_esquemas_lectura_archivos.ipynb), [13](Notebooks/13_jobs_git_observabilidad.ipynb) |
| A.2. `%md`: documentación del notebook · L141 | [00](Notebooks/00_inicio_entorno.ipynb), [01](Notebooks/01_esquemas_lectura_archivos.ipynb), [13](Notebooks/13_jobs_git_observabilidad.ipynb) |
| A.3. `%run`: ejecución e inclusión de otro notebook · L153 | [00](Notebooks/00_inicio_entorno.ipynb), [01](Notebooks/01_esquemas_lectura_archivos.ipynb), [13](Notebooks/13_jobs_git_observabilidad.ipynb) |
| A.4. `%fs`: operaciones sobre el sistema de archivos · L188 | [00](Notebooks/00_inicio_entorno.ipynb), [01](Notebooks/01_esquemas_lectura_archivos.ipynb), [13](Notebooks/13_jobs_git_observabilidad.ipynb) |
| A.5. `dbutils.help()` y módulos de utilidades · L210 | [00](Notebooks/00_inicio_entorno.ipynb), [01](Notebooks/01_esquemas_lectura_archivos.ipynb), [13](Notebooks/13_jobs_git_observabilidad.ipynb) |
| A.6. Otros comandos mágicos y herramientas de celda · L258 | [00](Notebooks/00_inicio_entorno.ipynb), [01](Notebooks/01_esquemas_lectura_archivos.ipynb), [13](Notebooks/13_jobs_git_observabilidad.ipynb) |
| B.1. `CREATE TABLE`: definición del contrato de datos · L293 | [08](Notebooks/08_catalogo_ddl_vistas.ipynb), [11](Notebooks/11_pipeline_medallion.ipynb) |
| B.2. `INSERT INTO ... VALUES`: añadir registros · L381 | [08](Notebooks/08_catalogo_ddl_vistas.ipynb), [11](Notebooks/11_pipeline_medallion.ipynb) |
| C.0. Fundamento: archivos, transacciones y snapshots de Delta Lake · L462 | [09](Notebooks/09_delta_historial_dml_merge.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| C.1. Exploración de metadatos: `DESCRIBE DETAIL` · L487 | [09](Notebooks/09_delta_historial_dml_merge.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| C.2. Historial: `DESCRIBE HISTORY` y `%fs head` · L575 | [09](Notebooks/09_delta_historial_dml_merge.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| C.3. Revisión temporal: `VERSION AS OF` y `TIMESTAMP AS OF` · L662 | [09](Notebooks/09_delta_historial_dml_merge.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| C.4. Retroceder versiones: `RESTORE TABLE` · L713 | [09](Notebooks/09_delta_historial_dml_merge.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| C.5. Optimización: `OPTIMIZE` · L740 | [09](Notebooks/09_delta_historial_dml_merge.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| C.6. Reorganización: `ZORDER BY` y alternativas · L771 | [09](Notebooks/09_delta_historial_dml_merge.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| C.7. Limpieza: `VACUUM` · L823 | [09](Notebooks/09_delta_historial_dml_merge.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| C.8. Borrado de tablas: `DROP TABLE` · L864 | [09](Notebooks/09_delta_historial_dml_merge.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| C.9. Aplicabilidad a Bronze, Silver y Gold · L895 | [09](Notebooks/09_delta_historial_dml_merge.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| D.1. `CREATE DATABASE`, `CREATE SCHEMA` y localización · L911 | [08](Notebooks/08_catalogo_ddl_vistas.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| D.2. `USE DATABASE`, `USE SCHEMA` y tablas de esquema predefinido · L963 | [08](Notebooks/08_catalogo_ddl_vistas.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| D.3. Creación flexible: `CREATE TABLE AS SELECT` (CTAS) · L1013 | [08](Notebooks/08_catalogo_ddl_vistas.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| D.4. `PARTITIONED BY`: organización física estática · L1076 | [08](Notebooks/08_catalogo_ddl_vistas.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| D.5. Restricciones: `ALTER TABLE ... ADD CONSTRAINT` · L1134 | [08](Notebooks/08_catalogo_ddl_vistas.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| D.6. Clonación: `DEEP CLONE`, `SHALLOW CLONE` y `REPLACE TABLE` · L1263 | [08](Notebooks/08_catalogo_ddl_vistas.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| D.7. Vistas persistentes, temporales y globales · L1336 | [08](Notebooks/08_catalogo_ddl_vistas.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| D.1. `CREATE DATABASE`, `CREATE SCHEMA` y localización · L1476 | [08](Notebooks/08_catalogo_ddl_vistas.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| D.2. Contexto de sesión: `USE DATABASE`, `USE SCHEMA` y creación con esquema explícito · L1512 | [08](Notebooks/08_catalogo_ddl_vistas.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| D.3. Creación flexible: `CREATE TABLE AS SELECT` (CTAS) · L1556 | [08](Notebooks/08_catalogo_ddl_vistas.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| D.4. Particionar: `PARTITIONED BY` · L1603 | [08](Notebooks/08_catalogo_ddl_vistas.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| D.5. Restricciones: `ALTER TABLE` y `ADD CONSTRAINT` · L1631 | [08](Notebooks/08_catalogo_ddl_vistas.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| D.6. Clonación: DEEP CLONE, SHALLOW CLONE y REPLACE · L1713 | [08](Notebooks/08_catalogo_ddl_vistas.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| D.7. Vistas persistentes, temporales y globales · L1753 | [08](Notebooks/08_catalogo_ddl_vistas.ipynb), [10](Notebooks/10_delta_mantenimiento_clones.ipynb) |
| E.1. Conceptos: vector, espacio vectorial, embedding y representación en Databricks · L1833 | [15](Notebooks/15_vectores_arrays_similitud.ipynb) |
| E.2. Fundamentos matemáticos de las métricas · L1874 | [15](Notebooks/15_vectores_arrays_similitud.ipynb) |
| E.3. Funciones vectoriales nativas de Databricks SQL · L1902 | [15](Notebooks/15_vectores_arrays_similitud.ipynb) |
| E.4. Spark SQL compatible: funciones de orden superior y operaciones vectoriales · L1959 | [15](Notebooks/15_vectores_arrays_similitud.ipynb) |
| E.5. PySpark: operaciones distribuidas con arrays y Spark ML · L1987 | [15](Notebooks/15_vectores_arrays_similitud.ipynb), [17](Notebooks/17_spark_ml_pipeline.ipynb) |
| E.6. NumPy: sintaxis de álgebra lineal y operaciones habituales · L2039 | [16](Notebooks/16_numpy_algebra_lineal.ipynb) |
| E.7. Distancia de Mahalanobis: concepto, estimación y cálculo · L2103 | [16](Notebooks/16_numpy_algebra_lineal.ipynb) |
| E.8. Descomposiciones y reducción de dimensionalidad · L2144 | [16](Notebooks/16_numpy_algebra_lineal.ipynb) |
| E.9. Cuándo utilizar SQL, PySpark, NumPy o UDF · L2196 | [14](Notebooks/14_pandas_udf.ipynb), [21](Notebooks/21_integraciones_bi_features_ia.ipynb) |
| F.1. Elegir un comando según intención · L2215 | [22](Notebooks/22_exploracion_proyecto_referencia.ipynb) |
| F.2. Secuencia recomendada para analizar una tabla desconocida · L2245 | [22](Notebooks/22_exploracion_proyecto_referencia.ipynb) |
| F.3. Diagnóstico de incidencias frecuentes · L2259 | [22](Notebooks/22_exploracion_proyecto_referencia.ipynb) |

## Notebooks anteriores

Su aportación y su adaptación se detallan individualmente en [EVALUACION_FUENTES.md](EVALUACION_FUENTES.md). Los casos FIFA, países, Titanic y Netflix se conservan como material complementario; la colección nueva utiliza un caso sintético común, no replica sus datasets. Geohash/Folium permanecen en los originales y el módulo 20 añade validación y un ejemplo H3, sin afirmar equivalencia entre índices.

## Aspectos que permanecen como ampliación

No se entrega una implementación productiva universal de AUTO CDC, despliegues de bundles, serving, agents, conexiones BI, feature stores temporales o recuperación tras borrado. Se explica su papel y, cuando procede, se ofrece una plantilla con prerrequisitos. La configuración depende del workspace, las versiones y los contratos del proyecto. Las referencias a capturas y al PDF original presentes en las guías no se han podido contrastar porque esos archivos no están en esta carpeta.
