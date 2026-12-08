# Referencias oficiales y compatibilidad

Documentación consultada para esta edición: 8 de diciembre de 2026. Las páginas `latest` pueden describir un Spark distinto al de tu Runtime. Comprueba la versión instalada y la matriz de soporte antes de habilitar celdas opcionales. La prueba local de la colección usa una versión fijada; véase [VALIDACION.md](VALIDACION.md).

| Tema | Referencia primaria | Aplicación en la colección |
|---|---|---|
| API tabular | [PySpark DataFrame](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/dataframe.html) | Transformaciones, acciones y diferencias de conjuntos, módulos 01–07 |
| Formato de notebook | [Límites e importación de notebooks](https://docs.databricks.com/aws/en/notebooks/notebook-limitations) | Colección en `.ipynb`, metadatos de lenguaje Python y celda `%sql` |
| Standard | [Restricciones de Standard compute](https://docs.databricks.com/aws/en/compute/standard-limitations) | No usar RDD como requisito del recorrido principal |
| Serverless | [Restricciones de Serverless](https://learn.microsoft.com/en-us/azure/databricks/compute/serverless/limitations) | Revisar RDD, caché, configuraciones y streaming |
| Parámetros SQL | [Parameter markers](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-parameter-marker) | Enlazar valores en lugar de concatenar SQL |
| Identificadores | [IDENTIFIER](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-names-identifier-clause) | Parametrizar nombres cuando la versión lo admita |
| Widgets | [Widgets](https://docs.databricks.com/aws/en/notebooks/widgets) | Tipado y lectura desde SQL; sintaxis moderna depende del Runtime |
| MERGE | [Upsert en Delta](https://learn.microsoft.com/en-us/azure/databricks/delta/merge) | Fuente única por clave y coincidencias múltiples según versión |
| VACUUM | [Retirada de archivos obsoletos](https://docs.databricks.com/aws/en/delta/vacuum) | Diferenciar compactación, eliminación y retención; DRY RUN opcional |
| Clones UC | [Shallow clones en Unity Catalog](https://docs.databricks.com/aws/en/tables/operations/clone-unity-catalog) | Reglas de archivos compartidos distintas a tablas Hive/rutas |
| Auto Loader | [Funcionamiento de Auto Loader](https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/) | cloudFiles, progreso y volúmenes como entrada |
| Pipeline declarativa | [Expectations](https://docs.databricks.com/gcp/en/ldp/developer/ldp-python-ref-expectations) | Decoradores `pyspark.pipelines` y reglas de calidad |
| Vectores | [vector_cosine_similarity](https://docs.databricks.com/aws/en/sql/language-manual/functions/vector_cosine_similarity) | ARRAY de FLOAT, dimensiones y norma cero |
| Norma | [vector_norm](https://docs.databricks.com/gcp/en/sql/language-manual/functions/vector_norm) | Familia nativa documentada desde DBR 18.1; no implica que ese Runtime siga soportado |
| H3 | [h3_longlatash3](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/functions/h3_longlatash3) | Orden longitud-latitud WGS84 y resolución 0–15 |
| Modelos MLflow | [mlflow.sklearn](https://mlflow.org/docs/latest/api_reference/python_api/mlflow.sklearn.html) | Logging con firma y `name` en MLflow 3; `artifact_path` está deprecado en API reciente |
| Migración MLflow | [MLflow 3 migration](https://mlflow.org/docs/latest/genai/mlflow-3) | Diferenciar la API actual de ejemplos de instalaciones anteriores |
| Features | [Entrenar con feature tables](https://docs.databricks.com/gcp/en/machine-learning/feature-store/train-models-with-feature-store) | Claves, lookup y contrato temporal |
| Búsqueda | [Consulta vector_search](https://docs.databricks.com/aws/en/sql/language-manual/functions/vector_search) | Diferenciar texto, vector propio e índice |
| SDK de búsqueda actual | [Índice AI Search en una app](https://docs.databricks.com/gcp/en/dev-tools/databricks-apps/vector-search) | El SDK actual usa la denominación AI Search; la plantilla clásica requiere paquete compatible |

Las referencias cloud de AWS/GCP se usan para la semántica concreta documentada; no garantizan la disponibilidad de un servicio o característica en Azure o en tu región. Para capacidades de plataforma, confirma también la página y habilitación del cloud del proyecto. Las APIs de terminal, SDK, MLflow y servicios se deben fijar en el entorno del proyecto, no actualizar automáticamente desde un notebook de producción.
