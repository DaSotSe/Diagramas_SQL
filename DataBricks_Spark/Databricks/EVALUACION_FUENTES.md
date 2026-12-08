# Evaluación del material y criterio de transformación

Revisión: 8 de diciembre de 2026. Alcance: tres documentos Markdown y nueve notebooks existentes en esta carpeta. Se han revisado la estructura, explicaciones, ejemplos, dependencias, formas de entrada/salida y supuestos de ejecución. Los notebooks originales se han inspeccionado sin ejecutar sus descargas o modificar sus contenidos. Las salidas guardadas de un notebook no acreditan su ejecución en un workspace Databricks.

## Valoración general

El material permite construir una base de conocimiento útil: combina fundamentos de Spark, uso de DataFrames/SQL, transacciones Delta y prácticas de desarrollo. Ya contiene distinciones valiosas entre lectura, escritura, mantenimiento y capacidades dependientes del compute. Su principal limitación es la forma de uso: las guías son extensas, los fragmentos se apoyan a menudo en variables o tablas de capítulos anteriores y las mismas operaciones aparecen en varios documentos con distinto nivel de detalle.

La mejora prioritaria es convertir ese contenido en laboratorios que comiencen desde un estado conocido y expliquen cómo trasladar cada patrón. Por ello la colección nueva conserva los originales y crea un recorrido separado. No se ha realizado una sustitución automática de bloques Markdown por celdas ejecutables: eso activaría fragmentos de infraestructura, escrituras o código de pipeline fuera de su contexto.

## Documentos Markdown

| Documento | Extensión original | Aportación | Decisión |
|---|---:|---|---|
| [Guía Spark/PySpark](../Guia_estudio_Spark_PySpark_Databricks.md) | 1.163 líneas; 81 bloques de código | Arquitectura, API RDD, equivalencias DataFrame, estadística, costes, EDA y ejercicios | Base de los módulos 00–07, 19 y 22; DataFrame/SQL como ruta principal |
| [Guía práctica Databricks](../Databricks_guia_estudio_practica.md) | 1.393 líneas; 74 bloques | Vista amplia del workspace, UC, ETL, Jobs, features, MLflow e IA | Base del caso de ventas y módulos de plataforma, con servicios opcionales separados |
| [Manual SQL/Delta/vectores](../Databricks_manual_teorico_SQL_Delta_vectores.md) | 2.301 líneas; 165 bloques | Interpretación detallada de DDL, snapshots, mantenimiento, restricciones, métricas vectoriales y NumPy | Base de 08–10 y 15–17; consolidación temática del bloque D repetido |

Los 320 bloques incluyen SQL, Python, terminal, YAML y ejemplos de referencia; no deben interpretarse como 320 unidades ejecutables independientes.

### Guía de Spark y PySpark

Es el documento más apropiado para construir los fundamentos. Explica evaluación perezosa, acciones, limitaciones del driver y diferencias de semántica entre RDD y DataFrame. La equivalencia de `subtract` merece conservarse explícitamente: RDD, EXCEPT DISTINCT y EXCEPT ALL no tratan duplicados igual.

La API RDD ocupa una parte importante porque la guía desarrolla una hoja de referencia de esa API. Para desarrollo tabular en Databricks, conviene aprenderla como lectura de código heredado y utilizar DataFrames/SQL como itinerario principal. La colección sitúa RDD en el módulo 19 y lo desactiva inicialmente, coherente con las restricciones de [Standard](https://docs.databricks.com/aws/en/compute/standard-limitations) y [Serverless](https://learn.microsoft.com/en-us/azure/databricks/compute/serverless/limitations).

Su dataset de seis filas es útil para demostraciones, pero usa `id_cliente` como identificador de fila. Para practicar relaciones cliente-operación y ventanas se necesitan claves distintas. La colección nueva utiliza `id` para operación y `cliente_id` para cliente, tomando el caso de la guía práctica, para evitar ambigüedad de grano.

### Guía práctica de Databricks

Es la fuente más completa para ordenar tareas del trabajo diario y aporta el caso Bronze/Silver/Gold de nueve entradas. Sus totales iniciales son coherentes: Silver conserva seis operaciones, total 700, y Gold cinco grupos. Se reutilizan como comprobaciones ejecutables.

El documento mezcla capacidades de interfaz, terminal, Spark y servicios administrados. Mostrar todos sus bloques como celdas activas dificultaría entender qué parte depende de permisos, librerías, estado o identidad. Los módulos 12, 13, 18 y 21 distinguen ejecución de Spark, código fuente de pipeline, tracking y plantillas de integración. No se crean Jobs, endpoints, índices, permisos ni despliegues automáticamente.

El recorrido Delta original es secuencial: UPDATE, INSERT, DELETE y MERGE cambian el estado que esperan los ejemplos posteriores. La colección captura versiones reales, explica cuándo reiniciar el laboratorio y comprueba totales tras cada etapa. Una inserción no es idempotente por repetirse en un notebook; el MERGE del ejemplo sí conserva contenido al repetir la misma fuente única por clave. Las coincidencias múltiples requieren revisar la [semántica de MERGE por versión](https://learn.microsoft.com/en-us/azure/databricks/delta/merge).

### Manual SQL, Delta y vectores

Su punto fuerte es la interpretación de comandos: archivos activos frente a históricos, RESTORE como nuevo commit, CHECK frente a claves informativas y NumPy local frente a expresiones distribuidas. Esa explicación se mantiene en los módulos especializados.

El bloque **D. Bases de datos, esquemas, clonación y vistas** aparece dos veces: líneas 909 y 1474. No son copias idénticas: hay variaciones en títulos y desarrollo de D.1–D.7. Mantener ambas versiones como ruta didáctica duplicaría explicaciones y dificultaría saber cuál consultar. Los módulos 08 y 10 reúnen los conceptos; el manual original se conserva y la [matriz de cobertura](COBERTURA.md) muestra ambas apariciones.

Las funciones `vector_*` son dependientes del Runtime y sus argumentos son específicos. El módulo 15 ofrece primero una implementación con arrays y funciones de orden superior, y después la variante nativa opcional. Se explica ARRAY&lt;FLOAT&gt;, dimensión, valores no finitos y norma cero, conforme a la [referencia de coseno](https://docs.databricks.com/aws/en/sql/language-manual/functions/vector_cosine_similarity). Las funciones escalares no crean un índice de búsqueda.

## Notebooks anteriores

Los nueve notebooks reúnen 776 celdas, 570 de código. Este inventario describe su contenido y compatibilidad potencial; no los certifica para un Runtime concreto.

| Notebook original | Celdas / código | Valor reutilizable | Adaptación necesaria y destino nuevo |
|---|---:|---|---|
| `0-pandas.ipynb` | 180 / 154 | Selección, perfilado, agrupación y uso de pandas | Configuración COLAB, descargas y ficheros locales; módulo 14 explica alcance local y paso desde Spark |
| `1-pyspark.ipynb` | 90 / 58 | Primeros pasos sobre datos FIFA | Descarga externa, creación de sesión, RDD y `registerTempTable`; módulos 00–05 y 19 |
| `2-pyspark_sql_intro.ipynb` | 41 / 29 | Creación de DataFrames, esquemas y SQL | Rutas JSON/texto descargadas y configuración de sesión; módulos 01, 02 y 04 |
| `3-sql.ipynb` | 67 / 58 | Filtros y agregación sobre países | Descarga, inferencia de esquema y `registerTempTable`; módulo 04 usa `createOrReplaceTempView` |
| `4-pyspark_titanic.ipynb` | 170 / 142 | Preparación y modelado sobre Titanic | ZIP externo, rutas relativas y sesión propia; módulos 03, 17 y 18 separan contrato, ajuste y evaluación |
| `5-AED_con_pyspark.ipynb` | 74 / 53 | Secuencia de EDA y visualización | Spark local, descargas y dependencias de visualización/profiling; módulos 03–07, 14 y 22 |
| `C6_Bloque4_Indexación_Espacial.ipynb` | 77 / 38 | Validación de coordenadas, geohash, agregación y skew | Instalación, Spark local, ficheros descargados y rutas de salida; módulos 07 y 20 |
| `C6_Bloque5_Orquestación_Pipeline.ipynb`¹ | 57 / 26 | Separación de parámetros, contratos, funciones y publicación | Entradas descargadas y artefactos locales; módulos 11 y 13 trasladan el patrón a tablas/Jobs |
| `folium.ipynb` | 20 / 12 | Representación de mapas y capas | Dependencia Folium, datos y recursos de mapa remotos; referencia complementaria en 20 |

¹ El nombre real usa caracteres Unicode con acentos combinados; aquí se presenta normalizado para lectura.

Ocho notebooks contienen llamadas `!wget`; el de Folium utiliza otras referencias remotas. Instalar paquetes o descargar datos puede ser válido en un curso local, pero no es un prerrequisito apropiado para la ruta central de consulta Databricks. Tampoco se debe trasladar `master('local')` al entorno administrado. Los casos originales se conservan para ampliar práctica; no se ha intentado reproducir todos sus datasets en la colección nueva.

## Diseño aplicado a la colección

Cada notebook contiene objetivos, conceptos, requisitos, dataset de partida, pasos con sintaxis y resultados esperados, instrucciones de adaptación y un ejercicio con solución. El índice permite buscar por comando, y la matriz vincula secciones de origen con destinos nuevos.

El caso de ventas introduce de forma deliberada un nulo, un negativo y un duplicado exacto. Los ejemplos distinguen registro recibido de operación de negocio, rechazo de imputación y duplicado exacto de conflicto por clave. La regla de excluir negativos es pedagógica: una devolución real puede ser válida. Para dinero se recomienda modelar el contrato con DECIMAL y escala acordada, aunque el caso pequeño use DOUBLE.

Las vistas temporales permiten practicar sin crear tablas. Los módulos Delta generan nombres propios en un esquema existente; no usan destinos corporativos predeterminados ni eliminan objetos automáticamente. El flujo de Auto Loader mantiene ID, checkpoint y destino estables para que un reintento no empiece otro flujo. Su progreso de archivos no sustituye la deduplicación de negocio; véase [Auto Loader](https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/).

## Límites y prioridades de ampliación

No se han proporcionado el PDF `spark_cheat_sheet.pdf` ni las capturas citadas en las guías. No se atribuye al PDF la autoría de ejemplos que no se han contrastado con él. Los documentos se usan como fuentes del repositorio y las APIs delicadas se contrastan con documentación oficial.

No se conoce el cloud concreto de cada futuro workspace, Runtime, modo de acceso, políticas o privilegios. El material distingue compatibilidad de Spark local de validación real en Databricks. La evidencia disponible se recoge en [VALIDACION.md](VALIDACION.md).

Tras ejecutar la colección en tu workspace, las ampliaciones más útiles serían: un contrato con datos propios anonimizados, una práctica de MERGE con eventos fuera de orden, un pipeline incremental con calidad y reintentos, y un caso de features con unión temporal. AUTO CDC, serving, agentes y despliegues quedan como ampliaciones dependientes del entorno, no como implementaciones productivas universales.
