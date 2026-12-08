# Colección de notebooks para Spark y Databricks

Material didáctico y de consulta en español. Comienza por [00 · Inicio y entorno](Notebooks/00_inicio_entorno.ipynb). Los 23 notebooks incluyen conceptos, sintaxis, ejemplos, adaptación y ejercicios con solución. Los documentos y notebooks originales se conservan.

## Uso

Importa los `.ipynb` en tu workspace o abre la carpeta desde un Git folder. Conecta un notebook Python a compute de prácticas y ejecuta desde la primera celda. No crees una sesión Spark nueva: Databricks ya proporciona `spark`. Un SQL warehouse sirve para las consultas SQL, no para ejecutar todo el recorrido Python/PySpark.

Cada notebook es independiente: contiene datos sintéticos propios y no usa `%run` ni archivos auxiliares de otro módulo. Los ejemplos centrales usan DataFrames y vistas temporales. Las salidas se distribuyen vacías para que se calculen en tu entorno. No necesitan Google Drive, Kaggle ni datos corporativos.

Las vistas temporales `kb_bronze` y `kb_silver` se reemplazan en la sesión de prácticas. Usa esta colección en una sesión propia. Los enlaces a Markdown funcionan en lectores de repositorio/Jupyter; en Databricks puedes consultar esos documentos desde el Git folder.

## Ruta de consulta

| Notebook | Tema |
|---|---|
| [00](Notebooks/00_inicio_entorno.ipynb) | Orientación, sesión y parámetros |
| [01](Notebooks/01_esquemas_lectura_archivos.ipynb) | Esquemas, lectura y volúmenes |
| [02](Notebooks/02_transformaciones_columnas.ipynb) | Selección, tipos, fechas y arrays |
| [03](Notebooks/03_calidad_nulos_duplicados.ipynb) | Calidad, nulos y deduplicación |
| [04](Notebooks/04_sql_exploracion.ipynb) | SQL de exploración y equivalencias PySpark |
| [05](Notebooks/05_joins_conjuntos_reshape.ipynb) | Joins, conjuntos y cambio de forma |
| [06](Notebooks/06_estadistica_ventanas_features.ipynb) | Agregación, ventanas y features temporales |
| [07](Notebooks/07_rendimiento_particiones.ipynb) | Planes, shuffle y particiones |
| [08](Notebooks/08_catalogo_ddl_vistas.ipynb) | Unity Catalog, tablas, vistas y restricciones |
| [09](Notebooks/09_delta_historial_dml_merge.ipynb) | Delta Lake: historial, DML, MERGE y CDF |
| [10](Notebooks/10_delta_mantenimiento_clones.ipynb) | Time travel, clones y mantenimiento |
| [11](Notebooks/11_pipeline_medallion.ipynb) | ETL medallion y proyecto integrado |
| [12](Notebooks/12_ingesta_streaming_pipelines.ipynb) | Auto Loader, streaming y pipelines declarativas |
| [13](Notebooks/13_jobs_git_observabilidad.ipynb) | Jobs, Git, parámetros y observabilidad |
| [14](Notebooks/14_pandas_udf.ipynb) | pandas, NumPy y UDF |
| [15](Notebooks/15_vectores_arrays_similitud.ipynb) | Vectores y similitud con SQL/PySpark |
| [16](Notebooks/16_numpy_algebra_lineal.ipynb) | NumPy, Mahalanobis, SVD y PCA |
| [17](Notebooks/17_spark_ml_pipeline.ipynb) | Spark ML: ensamblado, escalado y PCA |
| [18](Notebooks/18_mlflow_experimentos.ipynb) | MLflow: entrenamiento, métricas y scoring |
| [19](Notebooks/19_rdd_lectura_codigo_heredado.ipynb) | RDD: referencia para código heredado |
| [20](Notebooks/20_espacial_adaptacion.ipynb) | Datos territoriales y adaptación de notebooks previos |
| [21](Notebooks/21_integraciones_bi_features_ia.ipynb) | BI, Feature Engineering y búsqueda: plantillas |
| [22](Notebooks/22_exploracion_proyecto_referencia.ipynb) | Explorar un proyecto y resolver incidencias |

## Ejecutabilidad y personalización

- 00–07, 11, 13–15, 20–22: recorrido base de DataFrame/SQL y Python; sin tablas persistentes. pandas/NumPy y scikit-learn se usan en los módulos indicados.
- 08–10: conceptos y ejemplos Delta sobre tablas nuevas con `ESCRIBIR_SANDBOX=True`, catálogo y esquema configurados. Sin activar esa bandera las operaciones persistentes se omiten.
- 12: Auto Loader exige volumen, destino y checkpoint exclusivos; `EJECUTAR_STREAMING=False` inicialmente. El estado del flujo debe persistir entre reintentos.
- 16: NumPy local, sin Spark. 17: Spark ML opcional con `EJECUTAR_SPARK_ML`; 18: entrenamiento sintético local y tracking MLflow opcional.
- 19: RDD opcional solo en Dedicated compatible. 20: H3 opcional. 21: plantillas de servicios externos y BI documentadas, sin ejecutar llamadas.

Para copiar un ejemplo: conserva imports, contrato de entrada y validaciones; cambia fuente, columnas, claves, corte y destino. No ejecutes una plantilla de referencia con nombres ficticios. Las celdas etiquetadas `opcional` tienen una bandera; los bloques de referencia Markdown no se ejecutan.

Los nombres de tablas Delta incluyen un prefijo único por laboratorio; se imprimen para poder revisarlos y retirarlos después con el propietario. Reiniciar la configuración crea nombres nuevos y puede dejar varios juegos de tablas. No se borran objetos automáticamente. Tampoco se despliega infraestructura desde estos cuadernos.

## Documentación y mantenimiento

- [Evaluación de los documentos y notebooks previos](EVALUACION_FUENTES.md).
- [Índice de comandos por intención](INDICE_COMANDOS.md).
- [Cobertura por sección de las guías](COBERTURA.md).
- [Referencias oficiales y compatibilidad](REFERENCIAS.md).
- [Informe de validación y límites de ejecución](VALIDACION.md).

La fuente editable de la colección es `herramientas/generar_notebooks.py`. Regenera los `.ipynb` con `python3 herramientas/generar_notebooks.py`; evita editar simultáneamente notebooks generados y generador. El regenerador reemplaza únicamente los nombres de archivo de esta colección. `herramientas/validar_notebooks.py` comprueba formato, sintaxis y, con `--ejecutar-local`, ejecuta los ejemplos compatibles sin activar escrituras o servicios.
