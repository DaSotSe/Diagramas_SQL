# Base de conocimiento de Spark y Databricks

Recurso de estudio, consulta y práctica en español para adaptar comandos y patrones a exploración y desarrollo en Databricks.

Empieza por la **[colección de 23 notebooks](Databricks/README.md)** y el **[notebook 00: inicio y entorno](Databricks/Notebooks/00_inicio_entorno.ipynb)**. Cada módulo contiene conceptos, sintaxis, ejemplos con datos sintéticos, indicaciones de personalización y ejercicios con solución. Los ejemplos centrales no requieren descargas ni tablas corporativas.

- [Evaluación de los documentos y notebooks originales](Databricks/EVALUACION_FUENTES.md).
- [Índice de comandos](Databricks/INDICE_COMANDOS.md).
- [Cobertura por sección de las guías](Databricks/COBERTURA.md).
- [Validación realizada y límites](Databricks/VALIDACION.md).
- [Referencias oficiales](Databricks/REFERENCIAS.md).

Las tres guías Markdown de la raíz se conservan como manuales de consulta. Los nueve notebooks de `Spark/Notebooks` se mantienen como material complementario de pandas, Spark, SQL, EDA, datos territoriales y orquestación. Su configuración original puede necesitar adaptación antes de ejecutarlos en Databricks.

Para trabajar en un workspace, importa los `.ipynb` o abre el repositorio mediante un Git folder y conecta un notebook Python a compute de prácticas. Usa la sesión `spark` de Databricks. Los bloques que escriben tablas o llaman servicios requieren configurar sus variables; están desactivados inicialmente.
