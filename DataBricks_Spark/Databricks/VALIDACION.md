# Validación de la colección

Revisión completada el 8 de diciembre de 2026. Resultado: **23 notebooks con formato válido y ejecución local correcta de su recorrido compatible**. Esto no equivale a certificar las funciones administradas de Databricks en tu workspace.

La evidencia por archivo, versiones y hashes SHA-256 está en [validacion_resultados.json](validacion_resultados.json). Los cuadernos entregados conservan salidas vacías y `execution_count=null`: no incluyen resultados de otro entorno como si fueran tuyos.

## Qué se ha comprobado

| Comprobación | Resultado |
|---|---|
| Estructura `.ipynb` con `nbformat.validate` | 23 de 23 correctos |
| Identificadores de celda únicos y ausencia de salidas pregrabadas | Correcto |
| Compilación de las 146 celdas de código | Correcta; incluye cuerpos de opcionales |
| Ejecución secuencial con namespace nuevo por notebook | 23 recorridos completados sin error |
| Total de celdas | 352: 206 Markdown y 146 código |
| Comprobaciones educativas `assert` | 69 definidas; 61 ejecutadas; 8 en prácticas de plataforma omitidas |
| Celdas opcionales | 30: 8 probadas con Spark local; 22 omitidas por requerir plataforma/servicios |
| SQL de la celda `%sql` | Consulta ejecutada con `spark.sql` en la prueba local |

La prueba adicional habilita únicamente caché, UDF Python/pandas, Spark ML y RDD en Spark autónomo. No activa escrituras en catálogos, recursos externos ni servicios. Las banderas distribuidas en los notebooks siguen en `False`.

Se han comprobado, entre otros resultados:

- Calidad: Bronze tiene 9 filas, 8 ID distintos, un importe ausente y un negativo; Silver conserva 6 operaciones y suma 700.
- Agregación: oficina suma 270 y web 430; Gold contiene 5 grupos diarios.
- Joins: la dimensión única conserva seis ventas; el cliente sin dimensión se identifica sin duplicar métricas.
- Diferencias de conjuntos: `subtract` y `exceptAll` producen resultados distintos cuando hay duplicados.
- Ventanas: para id 7, anterior=120, media previa=110 y acumulado=270.
- Vectorización: producto escalar=24, coseno=0,96 y control de norma cero.
- NumPy: resolución de sistema, equivalencia de Mahalanobis por dos métodos y reconstrucción por SVD.
- Spark ML: ajuste solo con train y transformación de 20 filas test.
- ML local: 60 predicciones sobre test y RMSE finito con pipeline scikit-learn.
- RDD: sumas, agregados por clave, estadísticas y operaciones de conjuntos sobre colecciones pequeñas.

## Entorno usado

| Componente | Versión |
|---|---|
| Python | 3.13.2 |
| Java | OpenJDK Corretto 18.0.2 |
| PySpark | 4.0.2, modo `local[2]` |
| nbformat | 5.11.1 |
| NumPy | 2.5.5 |
| pandas | 3.1.2 |
| scikit-learn | 1.9.1 |
| pyarrow | 26.0.1 |

Estos números describen el entorno de verificación, no una recomendación de reemplazar las librerías del Runtime de Databricks. El validador inicia su propia sesión Spark autónoma y usa almacenamiento temporal; los notebooks Databricks utilizan la sesión administrada que ya existe.

## Lo que requiere validación en Databricks

No se ha conectado este trabajo a un workspace ni se han ejecutado allí las operaciones siguientes:

- UC y volúmenes: permisos, creación de objetos persistentes, filesystem y widgets.
- Delta de plataforma: DDL/DML, MERGE, CDF, time travel, clones, RESTORE, OPTIMIZE y VACUUM DRY RUN.
- Auto Loader, recuperación de checkpoint y fuentes declarativas Lakeflow.
- Funciones `vector_*` y H3 propias del entorno.
- SDK de Jobs, system tables, Feature Engineering, búsqueda vectorial, AI Functions y tracking/registro MLflow.

Estas celdas tienen compilación Python correcta y una explicación de contexto, pero las cadenas SQL y las APIs de servicio necesitan un Runtime, recursos y privilegios compatibles. La compilación de Python no valida por sí sola el dialecto SQL de una celda omitida. Los ejemplos se han contrastado con [referencias oficiales](REFERENCIAS.md) y se mantienen opcionales. Los bloques de referencia en Markdown no se ejecutan como parte de la prueba.

Para verificar la parte específica en tu entorno: importa el notebook correspondiente, ejecuta su recorrido base, configura un esquema/volumen de prácticas y activa únicamente su bandera de ejercicio. Sigue las comprobaciones indicadas y conserva los nombres de recursos y versiones impresos. Delta 09 y mantenimiento 10 son laboratorios independientes y no necesitan compartir una tabla.

## Reproducir la prueba local

Solo en un entorno local separado; no ejecutar esta instalación sobre el Runtime administrado de Databricks:

```bash
python3 -m venv .venv-validacion
.venv-validacion/bin/python -m pip install -r herramientas/requirements-validacion.txt
.venv-validacion/bin/python herramientas/validar_notebooks.py --ejecutar-local --extras-local
```

Se necesita Java compatible con la versión de Spark y comunicación local entre Python y la JVM. Sin `--ejecutar-local`, el script valida estructura y sintaxis. `--extras-local` habilita los cuatro grupos de APIs locales descritos arriba; no cambia los archivos `.ipynb`.

Para regenerar la colección tras editar su fuente:

```bash
python3 herramientas/generar_notebooks.py
```

El generador produce notebooks, índice de comandos, ruta de estudio y matriz de cobertura. Los informes de evaluación y validación son documentación revisada por separado; actualízalos cuando cambie el alcance o la evidencia. La ejecución del validador reemplaza su JSON de resultados, por lo que un informe posterior de solo formato no acreditará ejecución local.
