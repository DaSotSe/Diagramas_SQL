"""Genera la colección didáctica sin dependencias externas.

Ejecutar desde cualquier directorio: python3 herramientas/generar_notebooks.py.
Los datos y las celdas fuente se mantienen aquí para facilitar las revisiones.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
from textwrap import dedent, indent

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "Databricks" / "Notebooks"
MODULES = []


def text(value):
    return dedent(value).strip() + "\n"


class Notebook:
    def __init__(self, slug, title, objectives, concepts, sources, *, data=True, requirements="Notebook Python con sesión Spark proporcionada por Databricks. Ruta principal con DataFrame/SQL; no necesita RDD."):
        self.slug, self.title, self.sources = slug, title, sources
        self.cells, self.commands = [], []
        self.md(f"# {slug[:2]}. {title}\n\n**Objetivo:** {objectives}\n\n**Requisitos:** {requirements}\n\n**Cómo trabajar:** ejecutar desde arriba. Las celdas opcionales están desactivadas mediante parámetros explícitos; el recorrido inicial solo usa datos sintéticos y vistas temporales de esta sesión.\n\n## Conceptos antes del código\n\n{concepts}\n\n**Procedencia:** {sources}. Desarrollo didáctico nuevo a partir de las guías del repositorio. Fecha de revisión: 8 de diciembre de 2026.")
        if data:
            self.md("## Datos reproducibles\n\nEl grano de Bronze es una fila recibida; `id` identifica una operación de negocio, `cliente_id` identifica al cliente. Bronze contiene nueve filas, incluido un duplicado exacto. Silver aplica una regla didáctica: fecha e ID presentes e importe no negativo y no nulo; elimina duplicados exactos. Resultado: seis operaciones, total 700. Para devoluciones reales, un importe negativo podría ser válido. DOUBLE facilita el ejemplo; para dinero usa DECIMAL con escala acordada.")
            self.code(BOOTSTRAP)
        MODULES.append(self)

    def md(self, source):
        self.cells.append({"cell_type": "markdown", "metadata": {}, "source": text(source)})

    def code(self, source, tag="local"):
        self.cells.append({"cell_type": "code", "execution_count": None, "metadata": {"tags": [tag]}, "outputs": [], "source": text(source)})

    def step(self, title, commands, explanation, code, adapt, expected, caution, *, optional=None):
        number = len(self.commands) + 1
        self.commands.append((title, commands, number))
        self.md(f"## {number}. {title}\n\n**Sintaxis de consulta:** {commands}\n\n{explanation}\n\n**Cómo adaptarlo:** {adapt}\n\n**Resultado / comprobación:** {expected}\n\n**Criterio de uso:** {caution}")
        if optional:
            self.code(f'if {optional}:\n' + indent(text(code), "    ") + f'else:\n    print("Omitido: {optional}=False")', "opcional")
        else:
            self.code(code)

    def exercise(self, prompt, solution, code=None):
        self.md("## Práctica de adaptación\n\n" + prompt + "\n\nEscribe tu solución en la siguiente celda antes de consultar la solución orientativa.")
        self.code("# Tu solución. Conserva los datos base y crea un DataFrame nuevo.")
        self.md("### Solución orientativa y criterio de corrección\n\n" + solution)
        if code:
            self.code(code)

    def sandbox(self):
        self.md("## Configuración de escrituras opcionales\n\nEl recorrido con `ESCRIBIR_SANDBOX=False` omite las operaciones persistentes. Para practicarlas, indica un catálogo y un esquema existentes de tu laboratorio, revisa los permisos y cambia la variable a `True`. Cada ejecución de esta celda genera nombres propios nuevos; conserva `TABLA` para consultar lo creado. Las celdas posteriores dependen de la creación inicial. Para repetir todo el laboratorio, vuelve a ejecutar esta configuración; no reutilices una tabla parcialmente modificada esperando los totales iniciales. No se crean catálogos ni se modifican permisos.")
        self.code(SANDBOX.replace("MODULO", self.slug[:2]))

    def finish(self):
        self.md("## Trasladar a un desarrollo\n\n1. Sustituye la fuente sintética por `spark.table(\"catalogo.esquema.tabla\")` o un lector con esquema explícito.\n2. Especifica el grano, las claves, las fechas de corte y las reglas de nulos de tu proyecto.\n3. Mantén las transformaciones separadas de las escrituras y comprueba los resultados antes de publicar.\n4. Revisa tipos, permisos y compatibilidad del compute. Las comprobaciones con `assert` son educativas; en un Job usa controles explícitos que lancen errores.\n\nConsulta [el índice de comandos](../INDICE_COMANDOS.md), [la evaluación de las fuentes](../EVALUACION_FUENTES.md) y [las referencias oficiales](../REFERENCIAS.md).")
        OUT.mkdir(parents=True, exist_ok=True)
        for i, cell in enumerate(self.cells):
            cell["id"] = hashlib.sha256(f"{self.slug}:{i}".encode()).hexdigest()[:12]
            cell["source"] = cell["source"].splitlines(keepends=True)
        notebook = {"nbformat": 4, "nbformat_minor": 5, "metadata": {"kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"}, "language_info": {"name": "python"}, "application/vnd.databricks.v1+notebook": {"language": "python", "notebookName": self.slug}, "coleccion": {"fuentes": self.sources, "version": "2026-12-08"}}, "cells": self.cells}
        (OUT / f"{self.slug}.ipynb").write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + "\n")


BOOTSTRAP = '''
from datetime import date
from pyspark.sql import functions as F
from pyspark.sql.window import Window

bronze = spark.createDataFrame([
    (1, 101, date(2025, 1, 1), 100.0, "web", 1.0),
    (2, 101, date(2025, 1, 2), 120.0, "oficina", 0.0),
    (3, 102, date(2025, 1, 2), 80.0, "web", 0.0),
    (4, 102, date(2025, 1, 3), None, "web", 1.0),
    (5, 103, date(2025, 1, 3), -10.0, "oficina", 0.0),
    (6, 103, date(2025, 1, 4), 200.0, "web", 1.0),
    (6, 103, date(2025, 1, 4), 200.0, "web", 1.0),
    (7, 101, date(2025, 1, 4), 50.0, "web", 0.0),
    (8, 104, date(2025, 1, 5), 150.0, "oficina", 1.0),
], "id LONG, cliente_id LONG, fecha DATE, importe DOUBLE, canal STRING, objetivo DOUBLE")
df = (bronze.filter(F.col("id").isNotNull() & F.col("fecha").isNotNull()
                   & (F.col("importe") >= 0)).dropDuplicates())
bronze.createOrReplaceTempView("kb_bronze")
df.createOrReplaceTempView("kb_silver")
df.orderBy("id").show()
'''

SANDBOX = '''
import re
from uuid import uuid4
ESCRIBIR_SANDBOX = False
CATALOGO = "TU_CATALOGO"
ESQUEMA = "TU_ESQUEMA"
PREFIJO = "kb_MODULO_" + uuid4().hex[:12]
if ESCRIBIR_SANDBOX:
    if CATALOGO == "TU_CATALOGO" or ESQUEMA == "TU_ESQUEMA":
        raise ValueError("Configura un catálogo y esquema de laboratorio existentes")
    for componente in (CATALOGO, ESQUEMA, PREFIJO):
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", componente):
            raise ValueError("Usa identificadores simples en esta plantilla")
BASE = f"`{CATALOGO}`.`{ESQUEMA}`"
TABLA = f"{BASE}.`{PREFIJO}_ventas`"
print("Escrituras:", ESCRIBIR_SANDBOX, "Destino:", TABLA)
'''


def build():
    n = Notebook("00_inicio_entorno", "Orientación, sesión y parámetros", "Entender qué ejecuta cada lenguaje y preparar un notebook que puedas parametrizar.", "Spark es el motor distribuido; PySpark expresa sus planes desde Python. Databricks administra el entorno. Delta añade transacciones al almacenamiento y Unity Catalog organiza y gobierna objetos. El driver coordina; los executors calculan tareas sobre particiones. Una transformación define un plan; una acción solicita su ejecución. Python ordinario sigue siendo local al proceso.", "Guía Spark §§1–3 y 14; guía práctica §§1–3; manual §A")
    n.step("Inspeccionar la sesión", "`spark.version`, `sys.version`, `spark.sql(sql)`", "La versión de Spark y la de Python describen componentes distintos. En Databricks utiliza el objeto `spark` ya disponible; el Runtime exacto y el modo de acceso se consultan en la configuración del compute.", '''
import sys
print("Spark:", spark.version, "Python:", sys.version.split()[0])
spark.sql("SELECT current_user() AS usuario, current_catalog() AS catalogo, current_schema() AS esquema").show(truncate=False)
''', "Añade este diagnóstico al inicio de tu notebook y registra también Runtime y tipo de compute en su documentación.", "Una fila con el contexto de la sesión.", "No crear `SparkContext`, forzar `master('local')` ni detener `spark` dentro de Databricks.")
    n.step("Plan y acción", "`spark.range(inicio, fin)`, `filter(condicion)`, `count()`, `explain(mode)`", "El límite superior de range es exclusivo. `filter` conserva filas que cumplen la condición y devuelve otro DataFrame. `count` devuelve un entero en Python y dispara trabajo.", '''
plan = spark.range(1000).filter(F.col("id") > 500)
plan.explain("formatted")
assert plan.count() == 499
''', "Cambia el filtro por una regla de negocio; consulta el plan antes de ejecutar sobre una fuente grande.", "499 filas; el plan contiene filtro y rango.", "Varias acciones sobre un plan pueden repetir cálculo; no añadas count a cada paso de un pipeline real.")
    n.code("USAR_WIDGETS = False")
    n.step("Widgets y parámetros enlazados", "`dbutils.widgets.text(nombre, valor)`, `.get(nombre)`, `spark.sql(sql, args={...})`", "Los widgets transportan texto. Convierte y valida tipos antes de usarlos. Los marcadores `:nombre` representan valores; los identificadores se tratan mediante `IDENTIFIER` cuando la versión lo admite.", '''
dbutils.widgets.text("fecha_inicio", "2025-01-03")
fecha_inicio = date.fromisoformat(dbutils.widgets.get("fecha_inicio"))
spark.sql("SELECT * FROM kb_silver WHERE fecha >= :fecha ORDER BY id",
          args={"fecha": fecha_inicio}).show()
# IDENTIFIER distingue el nombre de objeto de los valores de la consulta (DBR compatible).
spark.sql("SELECT id FROM IDENTIFIER(:tabla) WHERE fecha >= :fecha ORDER BY id",
          args={"tabla": "kb_silver", "fecha": fecha_inicio}).show()
''', "Usa widgets para entradas de Jobs: fechas, entorno o umbrales. No concatenes valores externos en una consulta.", "ID 6, 7 y 8 para la fecha predeterminada.", "Requiere dbutils y soporte de parámetros; widgets en SQL con `:nombre` requieren DBR compatible (15.2+ en la documentación consultada).", optional="USAR_WIDGETS")
    n.md('''## Magias y contexto de ejecución

| Sintaxis | Dónde y para qué | Qué personalizar |
|---|---|---|
| `%sql` seguido de una consulta | Primera línea de una celda Python de Databricks; selecciona SQL | Consulta y nombres de objetos |
| `%python`, `%scala`, `%r` | Seleccionan lenguaje si el compute lo admite | No asumir soporte de R/Scala en todo compute |
| `%md` | Celda de documentación; equivalente a una celda Markdown | Explicación, grano, supuestos |
| `%run ./utilidades` | Celda propia; ejecuta otro notebook en el contexto actual | Ruta relativa al notebook llamador |
| `%fs ls /Volumes/catalogo/esquema/volumen` | Utilidades de archivos, no shell | Volumen existente |
| `%pip install paquete==version` | Dependencia del notebook; según entorno puede requerir reinicio Python | Paquete y versión aprobados; configurar al principio |
| `%sh pwd` | Shell del entorno, cuando está disponible | No representa el shell de todos los workers |
| `display(df)` | Visualización propia de Databricks | Selección, límite y gráfico |

Estos ejemplos de magias son referencia: no se instalan dependencias ni se ejecutan otros notebooks al usar «Run all». Para ver ayuda interactiva usa `help(F.col)` o `dbutils.help()` en Databricks. En un programa Spark autónomo, `SparkSession.builder...getOrCreate()` inicializa la sesión y `spark.stop()` la cierra; esas instrucciones no forman parte del recorrido Databricks.
''')
    n.exercise("Filtra los ID pares de `spark.range(10)` y explica cuál es la acción.", "filter devuelve un plan; count calcula cinco filas.", 'pares = spark.range(10).filter((F.col("id") % 2) == 0)\nassert pares.count() == 5')

    n = Notebook("01_esquemas_lectura_archivos", "Esquemas, lectura y volúmenes", "Definir contratos de datos y leer CSV, JSON, Parquet, texto y tablas sin depender de descargas.", "Un esquema nombra columnas y fija tipos y nulabilidad. Inferirlo puede escanear datos y equivocarse con identificadores o fechas. Un volumen almacena archivos gobernados; una tabla registra datos tabulares. Una ruta de workspace no equivale a una ubicación de tabla.", "Guía Spark §§2–4 y 13; guía práctica §§5–6; manual §§A.4, B.1")
    n.step("Crear e inspeccionar un esquema", "`spark.createDataFrame(filas, schema)`, `StructType`, `printSchema()`, `.columns`, `.dtypes`", "El esquema explícito mantiene LONG aunque los valores sean pequeños y admite NULL donde se haya declarado. `schema` es una estructura, no una colección de filas.", '''
from pyspark.sql.types import StructType, StructField, LongType, StringType
esquema = StructType([StructField("id", LongType(), False), StructField("codigo", StringType(), True)])
codigos = spark.createDataFrame([(1, "001"), (2, None)], esquema)
codigos.printSchema()
print(codigos.columns, codigos.dtypes, codigos.schema.simpleString())
''', "Conserva códigos con ceros iniciales como STRING y fija DECIMAL para magnitudes monetarias.", "`codigo='001'` se conserva; id LONG no nulo.", "La nulabilidad declarada al leer una fuente no sustituye controles de calidad y restricciones de destino.")
    n.step("Interpretar JSON y texto sin archivos", "`from_json(columna, esquema)`, `get_json_object`, `spark.read.text(ruta)`", "Un JSON se convierte en STRUCT para consultar campos tipados. Las entradas malformadas en modo permisivo pueden producir campos nulos; conserva el texto de origen para diagnosticar.", '''
raw = spark.createDataFrame([('{"id":1,"importe":20.5}',), ('no-json',)], "raw STRING")
parseado = raw.withColumn("dato", F.from_json("raw", "id LONG, importe DOUBLE"))
parseado.select("raw", "dato.*").show(truncate=False)
''', "Cambia el contrato por el del evento de tu sistema y cuenta fallos de parseo antes de publicarlo.", "El JSON válido produce id=1; el inválido no produce un ID válido.", "JSON por línea y JSON multilínea necesitan opciones de lectura distintas.")
    n.code('USAR_VOLUMEN = False\nRUTA_VOLUMEN = "/Volumes/TU_CATALOGO/TU_ESQUEMA/TU_VOLUMEN"')
    n.step("CSV sintético en un volumen", "`dbutils.fs.ls/put/mkdirs/head`, `spark.read.schema(...).option(...).csv(ruta)`", "Cada ejecución crea un directorio nuevo. `put(..., False)` impide sobrescribir un fichero homónimo; el lector usa cabecera y un esquema conocido.", '''
from uuid import uuid4
ruta_demo = RUTA_VOLUMEN + "/kb_" + uuid4().hex[:12]
dbutils.fs.mkdirs(ruta_demo)
dbutils.fs.put(ruta_demo + "/demo.csv", "id,importe\\n1,20\\n2,30\\n", False)
print(dbutils.fs.ls(ruta_demo))
print(dbutils.fs.head(ruta_demo + "/demo.csv", 100))
csv = spark.read.schema("id LONG, importe DOUBLE").option("header", True).csv(ruta_demo + "/demo.csv")
assert csv.count() == 2
csv.show()
''', "Indica un volumen existente con READ VOLUME y WRITE VOLUME; ajusta separador, encoding, esquema y tratamiento de registros corruptos.", "Dos registros y suma 50.", "No crear un volumen ni modificar permisos para seguir el recorrido; usa uno de prácticas ya disponible.", optional="USAR_VOLUMEN")
    n.md('''## Lectores que copiar y adaptar

```python
# Plantillas: sustituir rutas o nombres antes de ejecutar.
tabla = spark.table("catalogo.esquema.tabla").select("id", "importe")
parquet = spark.read.parquet("/Volumes/catalogo/esquema/volumen/parquet")
json_df = spark.read.schema("id LONG, importe DOUBLE").json("/Volumes/catalogo/esquema/volumen/json")
texto = spark.read.text("/Volumes/catalogo/esquema/volumen/texto")  # una fila por línea
completo = spark.read.option("wholetext", True).text("/Volumes/catalogo/esquema/volumen/texto")  # por archivo
delta = spark.read.format("delta").load("abfss://contenedor@cuenta.dfs.core.windows.net/ruta_autorizada")
```

Usa `spark.table` para tablas de Unity Catalog, en vez de acceder a su ruta física. `.option("mode", "FAILFAST")` puede ser útil cuando un fichero inválido debe detener la ingesta. `PERMISSIVE` requiere recoger y revisar corruptos. `dbutils.fs.cp(origen,destino)` copia, `mv` mueve y `rm(ruta, recurse=True)` borra: solo archivos propios y nunca archivos internos de Delta. Para un secreto, `dbutils.secrets.get(scope="ambito", key="clave")` recupera el valor autorizado; pásalo directamente al cliente y no lo muestres ni guardes en el notebook.
''')
    n.exercise("Crea dos filas con código postal como texto y una fecha DATE. Comprueba los tipos.", "El código postal debe conservar ceros iniciales; usa date de Python y esquema explícito.", 'postal = spark.createDataFrame([("01001", date(2025, 1, 1)), ("08001", date(2025, 1, 2))], "cp STRING, fecha DATE")\nassert postal.schema["cp"].dataType.simpleString() == "string"')

    n = Notebook("02_transformaciones_columnas", "Selección, tipos, fechas y arrays", "Construir transformaciones reutilizables con funciones nativas.", "Un DataFrame es inmutable: asignar el resultado a un nombre nuevo conserva el original. Una Column es una expresión distribuida; no es un valor Python. `F.col` referencia una columna, `F.lit` crea un literal y `alias` nombra una expresión. Usa `&`, `|` y `~` con paréntesis para condiciones de Column.", "Guía Spark §§7–8; guía práctica §8; manual §E.4")
    n.step("Seleccionar, filtrar y renombrar", "`select`, `filter/where`, `withColumn`, `withColumnRenamed`, `drop`, `alias`, `lit`", "select proyecta columnas; filter conserva las condiciones TRUE (NULL se descarta). withColumn añade o reemplaza; drop elimina columnas del resultado.", '''
seleccion = (df.where((F.col("importe") >= 100) & F.col("canal").isin("web", "oficina"))
    .select("id", "importe", "canal")
    .withColumn("importe_iva", F.round(F.col("importe") * F.lit(1.21), 2))
    .withColumnRenamed("canal", "canal_origen").drop("importe_iva"))
seleccion.orderBy("id").show()
assert seleccion.count() == 4
''', "Sustituye columnas y condiciones. Añade alias a expresiones calculadas para estabilizar el contrato de salida.", "ID 1, 2, 6 y 8.", "No uses `and` de Python entre columnas Spark ni asumas un orden sin orderBy.")
    n.step("Tipos y reglas de transformación", "`cast('decimal(p,s)')`, `try_cast`, `when(...).otherwise(...)`, `coalesce`, `round`", "DECIMAL fija precisión total p y escala s. TRY_CAST devuelve NULL para entradas inválidas compatibles. when expresa decisiones por fila. Coalesce elige el primer valor no nulo, sin aprender parámetros de imputación.", '''
raw = spark.createDataFrame([("12.30",), ("incorrecto",), (None,)], "importe_raw STRING")
tipado = raw.withColumn("importe", F.expr("try_cast(importe_raw AS DECIMAL(12,2))"))
tipado.withColumn("estado", F.when(F.col("importe").isNull(), "revisar").otherwise("valido")).show()
assert tipado.filter("importe IS NULL").count() == 2
''', "Elige precisión con el máximo esperado y audita conversiones fallidas conservando el campo bruto.", "12.30 es decimal; texto inválido y NULL quedan nulos.", "No reemplazar errores por cero sin una decisión de negocio. Cast ordinario puede fallar en modo ANSI.")
    n.step("Fechas y cadenas", "`to_date`, `date_add`, `datediff`, `trunc`, `date_format`, `trim`, `lower`, `regexp_replace`", "DATE representa un día y TIMESTAMP un instante según semántica y zona horaria del entorno. trunc con month devuelve el primer día del mes. Normaliza texto antes de comparar categorías.", '''
fechas = (df.withColumn("mes", F.trunc("fecha", "month"))
    .withColumn("siguiente_semana", F.date_add("fecha", 7))
    .withColumn("dias_desde_inicio", F.datediff("fecha", F.lit(date(2025, 1, 1)))))
fechas.select("id", "fecha", "mes", "siguiente_semana", "dias_desde_inicio").show()
spark.createDataFrame([(" Web  ",)], "canal STRING").select(F.lower(F.trim("canal")).alias("canal")).show()
''', "Define zona horaria y formato de entrada del proyecto; separa fecha de negocio de timestamp de ingestión.", "Para 2025-01-01 la fecha semanal es 2025-01-08 y días desde inicio es 0.", "Cambiar zona horaria puede alterar el día derivado de un timestamp. Documenta cómo tratas entradas inválidas.")
    n.step("Expandir arrays y texto", "`split`, `explode`, `explode_outer`, `size`, `transform`, `array`, `struct`", "explode emite una fila por elemento y cambia el grano. explode_outer conserva una fila nula para arrays nulos o vacíos. transform cambia elementos sin expandir filas.", '''
documentos = spark.createDataFrame([(1, "spark sql"), (2, "delta lake")], "doc_id LONG, texto STRING")
tokens = documentos.withColumn("tokens", F.split("texto", " "))
palabras = tokens.select("doc_id", F.explode("tokens").alias("palabra"))
palabras.orderBy("doc_id", "palabra").show()
assert palabras.count() == 4
tokens.select("doc_id", F.transform("tokens", lambda x: F.upper(x)).alias("tokens_mayus")).show()
''', "Úsalo para líneas de pedido o etiquetas; conserva la clave de la fila padre y comprueba el aumento de filas.", "Cuatro palabras y dos arrays transformados.", "No sumar un importe del documento después de explode sin corregir la multiplicación de filas.")
    n.exercise("Crea una columna tramo: alto si importe >=150, bajo en otro caso. Cuenta altos.", "Dos filas cumplen el umbral: id 6 e id 8.", 'tramos = df.withColumn("tramo", F.when(F.col("importe") >= 150, "alto").otherwise("bajo"))\nassert tramos.filter("tramo = \'alto\'").count() == 2')

    n = Notebook("03_calidad_nulos_duplicados", "Calidad, nulos y deduplicación", "Medir problemas antes de limpiar y resolver conflictos con reglas explícitas.", "NULL significa ausencia y opera con lógica de tres valores. NaN es un valor flotante especial distinto de NULL. Un duplicado exacto repite todas las columnas; un conflicto repite la clave con valores distintos. La unicidad debe definirse sobre el grano de negocio.", "Guía Spark §§5–6 y 16; guía práctica §§6–8; manual §D.5")
    n.step("Perfil de calidad", "`count`, `countDistinct`, `isNull`, `when`, `sum`, `groupBy().count()`", "Agrupar los controles en una agregación reduce acciones redundantes. COUNT(col) omite NULL y COUNT(*) cuenta filas.", '''
perfil = bronze.agg(F.count("*").alias("filas"), F.count("importe").alias("con_importe"),
    F.countDistinct("id").alias("ids"),
    F.sum(F.when(F.col("importe").isNull(), 1).otherwise(0)).alias("nulos"),
    F.sum(F.when(F.col("importe") < 0, 1).otherwise(0)).alias("negativos"))
p = perfil.first()
assert (p.filas, p.con_importe, p.ids, p.nulos, p.negativos) == (9, 8, 8, 1, 1)
perfil.show()
bronze.groupBy("id").count().filter("count > 1").show()
''', "Añade controles por columna y umbrales de tolerancia; registra el recuento antes de filtrar.", "9 filas, 8 ID, un nulo, un negativo y duplicado de id 6.", "CountDistinct también omite NULL; comprueba claves nulas aparte.")
    n.step("Separar aceptados y cuarentena", "`filter`, `coalesce(condicion, lit(False))`, `dropDuplicates()`", "Una condición de validación puede ser NULL. Convertir NULL en FALSE permite separar aceptados y rechazados sin perder registros silenciosamente.", '''
regla = F.coalesce(F.col("id").isNotNull() & F.col("fecha").isNotNull() & (F.col("importe") >= 0), F.lit(False))
aceptados = bronze.filter(regla)
cuarentena = bronze.filter(~regla).withColumn("motivo", F.lit("id/fecha ausente o importe no permitido"))
silver = aceptados.dropDuplicates()
assert aceptados.count() + cuarentena.count() == bronze.count()
assert silver.count() == 6 and cuarentena.count() == 2
cuarentena.orderBy("id").show()
''', "Construye motivos separados por regla en producción y conserva los valores de entrada.", "Cuarentena: id 4 e id 5; Silver: seis filas.", "Eliminar negativos es una regla de este laboratorio; para devoluciones podría ser incorrecta.")
    n.step("NULL frente a NaN e imputación", "`isnan`, `isNull`, `na.fill`, `dropna`, `eqNullSafe`", "fillna en columnas numéricas puede reemplazar tanto NULL como NaN. eqNullSafe permite comparar dos NULL como iguales, cuando esa semántica es adecuada para tu clave.", '''
flotantes = spark.createDataFrame([(1, None), (2, float("nan")), (3, 5.0)], "id LONG, x DOUBLE")
flotantes.select("id", F.col("x").isNull().alias("es_null"), F.isnan("x").alias("es_nan")).show()
flotantes.na.fill({"x": 0.0}).show()
assert flotantes.dropna(subset=["x"]).count() == 1
''', "Imputa solo columnas con significado conocido; si aprendes una mediana, hazlo en train y reutilízala después.", "NULL y NaN tienen indicadores distintos; dropna deja únicamente 5.0.", "El cero puede confundir ausencia con un valor observado. Considera un indicador de ausencia.")
    n.step("Deduplicación determinista de conflictos", "`Window.partitionBy`, `orderBy`, `row_number().over`, `dropDuplicates(claves)`", "dropDuplicates(['id']) no especifica qué versión gana. Una ventana con timestamp de actualización y desempate único establece una regla reproducible.", '''
versiones = spark.createDataFrame([(1, "2025-01-01 10:00:00", 1, 10.0),
                                 (1, "2025-01-01 11:00:00", 2, 12.0)],
                                "id LONG, actualizado STRING, secuencia LONG, importe DOUBLE")
w = Window.partitionBy("id").orderBy(F.to_timestamp("actualizado").desc(), F.col("secuencia").desc())
ultima = versiones.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
assert ultima.first().importe == 12.0
ultima.show()
''', "Cambia id por la clave compuesta y utiliza un orden total estable que realmente exista en tu fuente.", "Se conserva el importe 12.", "Si timestamp y desempate también empatan y los valores difieren, falta una regla de negocio.")
    n.exercise("Calcula importe total de Silver y demuestra que un duplicado exacto no lo infla.", "Tras rechazar id 4 e id 5 y eliminar la repetición de id 6, el total es 700.", 'assert df.agg(F.sum("importe")).first()[0] == 700.0')

    n = Notebook("04_sql_exploracion", "SQL de exploración y equivalencias PySpark", "Consultar, perfilar y resumir los datos con sintaxis transferible al SQL Editor.", "SELECT proyecta, WHERE filtra filas, GROUP BY define grupos y HAVING filtra agregados. Una CTE (`WITH`) da nombre a una subconsulta y no persiste una tabla. Una vista temporal dura lo que la sesión; estas vistas no estarán disponibles en otra sesión de un warehouse.", "Guía práctica §7; guía Spark §§6, 15–16; notebook histórico 3-sql")
    n.step("Filtros y orden", "`SELECT ... FROM ... WHERE ... ORDER BY ... LIMIT`", "IN comprueba pertenencia; BETWEEN incluye extremos; LIKE usa % para cualquier secuencia y _ para un carácter. ORDER BY define un orden global.", '''
spark.sql("""SELECT id, cliente_id, importe FROM kb_silver
WHERE canal IN ('web', 'oficina') AND importe BETWEEN 80 AND 150
ORDER BY importe DESC, id LIMIT 10""").show()
equivalente = df.filter(F.col("importe").between(80, 150)).select("id", "cliente_id", "importe")
assert equivalente.count() == 4
''', "Pega el texto dentro de triple comilla en una celda SQL y sustituye kb_silver por una tabla cualificada.", "Cuatro filas: importes 150, 120, 100 y 80.", "LIMIT reduce el resultado devuelto; no promete un escaneo barato ni una muestra representativa.")
    n.step("Agregados, HAVING y divisiones", "`COUNT(*)`, `COUNT(col)`, `COUNT(DISTINCT col)`, `SUM`, `AVG`, `TRY_DIVIDE`, `HAVING`", "COUNT(*) incluye registros con columnas nulas. Las funciones de suma y promedio omiten NULL; un grupo sin valores válidos puede devolver NULL.", '''
spark.sql("""SELECT canal, COUNT(*) AS n, SUM(importe) AS total,
TRY_DIVIDE(SUM(importe), COUNT(DISTINCT cliente_id)) AS total_por_cliente
FROM kb_silver GROUP BY canal HAVING COUNT(*) >= 2 ORDER BY canal""").show()
spark.sql("SELECT COUNT(*) AS filas, COUNT(importe) AS validos FROM kb_bronze").show()
''', "Define si el denominador es clientes, operaciones o días; son métricas distintas.", "Oficina: 2 y 270; web: 4 y 430. Bronze: 9 filas y 8 importes no nulos.", "Los promedios de promedios no equivalen a una media global salvo ponderaciones apropiadas.")
    n.step("CTE y condiciones", "`WITH`, `CASE WHEN`, `COALESCE`, `TRY_CAST`, `DATE_TRUNC`", "La CTE organiza el cálculo y CASE etiqueta cada fila. TRY_CAST tolera entradas de texto inválidas sin eliminar la obligación de medirlas.", '''
spark.sql("""WITH preparada AS (
 SELECT id, fecha, importe, CASE WHEN importe >= 150 THEN 'alto' ELSE 'bajo' END AS tramo
 FROM kb_silver)
SELECT tramo, COUNT(*) AS n, SUM(importe) AS total
FROM preparada GROUP BY tramo ORDER BY tramo""").show()
''', "Usa CTE para separar tipado, validación y agregación; documenta el significado de cada etapa.", "Alto: 2 filas, 350; bajo: 4 filas, 350.", "La CTE no garantiza materialización ni evita por sí sola cálculos repetidos.")
    n.md("## Celda SQL nativa\n\nLa siguiente celda usa `%sql` en Databricks. También puedes ejecutar su consulta en el SQL Editor, siempre que reemplaces la vista temporal por una fuente disponible en esa sesión.")
    n.code("%sql\nSELECT canal, SUM(importe) AS total FROM kb_silver GROUP BY canal ORDER BY canal", "sql")
    n.exercise("Encuentra ID duplicados en Bronze usando GROUP BY y HAVING.", "Solo id 6 tiene dos registros.", 'duplicados_sql = spark.sql("SELECT id, COUNT(*) AS n FROM kb_bronze GROUP BY id HAVING COUNT(*) > 1")\nassert [(r.id, r.n) for r in duplicados_sql.collect()] == [(6, 2)]')

    n = Notebook("05_joins_conjuntos_reshape", "Joins, conjuntos y cambio de forma", "Combinar fuentes sin alterar inadvertidamente el grano ni las métricas.", "Un join puede multiplicar filas cuando una clave encuentra varias coincidencias. INNER conserva coincidencias, LEFT conserva izquierda, SEMI comprueba existencia y ANTI ausencia. UNION ALL apila; UNION SQL elimina duplicados. Las operaciones de conjuntos comparan filas completas.", "Guía Spark §10; guía práctica §§7.3 y 8.3")
    n.step("Join con comprobación de cardinalidad", "`join(other, on, how='left')`, `left_anti`, `left_semi`", "La dimensión del ejemplo tiene una fila por cliente. Una venta sin dimensión conserva NULL en un LEFT JOIN. La unicidad a la derecha determina si el grano se conserva.", '''
clientes = spark.createDataFrame([(101, "A"), (102, "B"), (103, "A")], "cliente_id LONG, segmento STRING")
assert clientes.groupBy("cliente_id").count().filter("count > 1").count() == 0
unido = df.join(clientes, "cliente_id", "left")
sin_dimension = df.join(clientes, "cliente_id", "left_anti")
assert unido.count() == 6 and sin_dimension.first().id == 8
unido.orderBy("id").show()
''', "Cambia la clave por todas las columnas de la relación. Para históricos, incorpora intervalos de vigencia.", "Seis filas; id 8 carece de segmento.", "Un LEFT JOIN seguido de WHERE sobre una columna derecha puede descartar las filas sin coincidencia.")
    n.step("Alias y condiciones con columnas homónimas", "`alias`, `join(condicion)`, `select('a.*', ...)`, `broadcast`", "Alias hace explícito el origen de cada columna y evita referencias ambiguas. broadcast es una sugerencia de plan para una dimensión realmente pequeña.", '''
a, b = df.alias("v"), clientes.alias("c")
resultado = a.join(F.broadcast(b), F.col("v.cliente_id") == F.col("c.cliente_id"), "left").select("v.*", "c.segmento")
resultado.explain("formatted")
assert resultado.count() == 6
''', "Úsalo cuando las claves se llaman distinto o hay varias condiciones.", "Plan con estrategia de join y seis filas.", "No fuerces broadcast de una fuente grande o sin estadísticas; puede agotar memoria.")
    n.step("Uniones y diferencias con duplicados", "`unionByName`, `allowMissingColumns`, `subtract`, `exceptAll`, `intersectAll`", "unionByName alinea nombres y conserva repeticiones. subtract elimina duplicados; exceptAll conserva multiplicidades. Estas diferencias resuelven columnas por posición, por lo que hay que alinearlas primero.", '''
izq = spark.createDataFrame([(1,), (1,), (2,)], "id LONG")
der = spark.createDataFrame([(1,)], "id LONG")
assert izq.subtract(der).count() == 1
assert izq.exceptAll(der).count() == 2
assert izq.unionByName(der).count() == 4
izq.exceptAll(der).orderBy("id").show()
''', "Selecciona el mismo orden y los mismos tipos de columnas al comparar snapshots.", "subtract deja [2]; exceptAll deja [1,2].",
"La resta de RDD no tiene exactamente la misma semántica de duplicados que DataFrame.subtract.")
    n.step("Pivot y producto cartesiano acotado", "`groupBy().pivot(col, valores).sum`, `crossJoin`", "pivot transforma categorías en columnas. Especificar valores evita descubrirlos con trabajo adicional y controla el ancho de salida. crossJoin genera n×m filas.", '''
df.groupBy("fecha").pivot("canal", ["web", "oficina"]).sum("importe").orderBy("fecha").show()
dos = spark.createDataFrame([(1,), (2,)], "a LONG")
tres = spark.createDataFrame([("x",), ("y",), ("z",)], "b STRING")
assert dos.crossJoin(tres).count() == 6
''', "Usa pivot para una lista finita conocida de categorías y crossJoin solo si esa combinación forma parte de la pregunta.", "Tabla diaria con dos columnas de canal; seis combinaciones pequeñas.", "Un crossJoin grande no se abarata por añadir LIMIT al resultado.")
    n.exercise("Obtén solo ventas con cliente en la dimensión, sin añadir columnas de clientes.", "LEFT SEMI conserva cinco ventas; id 8 queda fuera.", 'assert df.join(clientes, "cliente_id", "left_semi").count() == 5')

    n = Notebook("06_estadistica_ventanas_features", "Agregación, ventanas y features temporales", "Calcular estadísticos y variables históricas sin mezclar filas ni usar información futura.", "GROUP BY reduce filas por grupo. Una ventana conserva filas y calcula sobre una partición lógica. ROWS cuenta observaciones; no cuenta días. La fecha de corte indica qué información podía conocerse al predecir. Usar datos posteriores introduce leakage.", "Guía Spark §§6, 9 y 16; guía práctica §§7.4, 14")
    n.step("Estadística y cuantiles", "`groupBy().agg`, `avg`, `stddev_samp/pop`, `var_samp/pop`, `summary`, `approxQuantile`", "La desviación muestral divide por n-1; la poblacional por n. approxQuantile devuelve una lista local pequeña con cuantiles aproximados según error relativo.", '''
df.groupBy("canal").agg(F.count("*").alias("n"), F.sum("importe").alias("total"),
    F.avg("importe").alias("media"), F.stddev_samp("importe").alias("sd_muestral")).orderBy("canal").show()
df.select("importe").summary("count", "mean", "min", "50%", "max").show()
print("Cuantiles:", df.approxQuantile("importe", [0.25, 0.5, 0.75], 0.01))
assert df.agg(F.sum("importe")).first()[0] == 700.0
''', "Selecciona unidades y población de referencia; usa cuantiles aproximados para exploración grande.", "Web suma 430 y oficina 270; promedio global 116.666…",
"Cuantiles discretos y métodos de interpolación pueden diferir de pandas/NumPy; no compares medianas sin revisar definiciones.")
    n.step("Correlación y distribución", "`stat.corr`, `stat.cov`, `when`, `groupBy`", "La correlación mide asociación lineal, no causalidad. Un histograma agrupa valores en intervalos; los límites deben quedar documentados.", '''
print("Correlación:", df.stat.corr("importe", "objetivo"))
print("Covarianza muestral:", df.stat.cov("importe", "objetivo"))
binned = df.withColumn("intervalo", F.when(F.col("importe") < 100, "[0,100)")
    .when(F.col("importe") < 150, "[100,150)").otherwise("[150,+inf)"))
binned.groupBy("intervalo").count().orderBy("intervalo").show()
''', "Define bins útiles para tu variable y separa NULL/NaN antes de etiquetar.", "Dos registros por intervalo.", "Seis observaciones no proporcionan evidencia estadística sólida; sirven para aprender la sintaxis.")
    n.step("Lag, acumulados y ventana histórica", "`lag`, `row_number`, `Window.partitionBy().orderBy`, `rowsBetween`", "La ventana histórica excluye la fila actual con límite superior -1. El desempate por id fija un orden entre operaciones del mismo día, pero no demuestra que esa información estuviera disponible en producción.", '''
w = Window.partitionBy("cliente_id").orderBy("fecha", "id")
features = (df.withColumn("anterior", F.lag("importe").over(w))
    .withColumn("media_3_previas", F.avg("importe").over(w.rowsBetween(-3, -1)))
    .withColumn("acumulado", F.sum("importe").over(w.rowsBetween(Window.unboundedPreceding, Window.currentRow))))
features.orderBy("cliente_id", "fecha", "id").show()
r = features.filter("id = 7").first()
assert r.anterior == 120.0 and r.media_3_previas == 110.0 and r.acumulado == 270.0
''', "Sustituye el orden por timestamp de evento y desempate estable; si predices al inicio del día, agrega a día antes de calcular historia.", "Para id 7: anterior=120, media previa=110 y acumulado=270.", "No uses la feature acumulado con fila actual si incluye el objetivo o información aún desconocida.")
    n.step("SQL equivalente y corte temporal", "`LAG(...) OVER (...)`, `ROWS BETWEEN`, filtros de train/test", "SQL y DataFrame expresan el mismo cálculo. El split temporal conserva la dirección del tiempo; la transformación aprendida después debe ajustarse solo en train.", '''
spark.sql("""SELECT cliente_id, fecha, id, importe,
AVG(importe) OVER (PARTITION BY cliente_id ORDER BY fecha,id
ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING) AS media_previa
FROM kb_silver ORDER BY cliente_id,fecha,id""").show()
corte = date(2025, 1, 4)
train = df.filter(F.col("fecha") < F.lit(corte))
test = df.filter(F.col("fecha") >= F.lit(corte))
assert train.count() == 3 and test.count() == 3
''', "Elige cortes con periodos de validación y test separados; comprueba también el momento de disponibilidad de cada fuente.", "Tres filas en cada conjunto.", "El split del ejemplo es didáctico y no permite evaluar un modelo con fiabilidad.")
    n.exercise("Obtén la última operación por cliente usando row_number.", "Cuatro clientes: 101→7, 102→3, 103→6, 104→8.", 'w_ultima = Window.partitionBy("cliente_id").orderBy(F.col("fecha").desc(), F.col("id").desc())\nultimas = df.withColumn("rn", F.row_number().over(w_ultima)).filter("rn=1").drop("rn")\nassert {r.cliente_id: r.id for r in ultimas.collect()} == {101:7, 102:3, 103:6, 104:8}')

    n = Notebook("07_rendimiento_particiones", "Planes, shuffle y particiones", "Entender el coste antes de ajustar recursos o número de particiones.", "Una partición Spark es una unidad de ejecución. Una partición de tabla organiza almacenamiento por columnas. Un archivo es una unidad física de lectura. No hay relación fija 1:1 entre ellas. Shuffle redistribuye datos por red; agregaciones, joins y orden global pueden necesitarlo. AQE puede adaptar el plan usando estadísticas reales.", "Guía Spark §12; guía práctica §11; manual §D.4")
    n.step("Inspeccionar planes", "`explain('formatted')`, `EXPLAIN FORMATTED`", "Los planes muestran scans, filtros, proyecciones, Exchange y estrategias de join. Exchange suele indicar movimiento de datos entre particiones.", '''
consulta = df.filter(F.col("fecha") >= F.lit(date(2025, 1, 2))).select("canal", "importe").groupBy("canal").sum("importe")
consulta.explain("formatted")
spark.sql("EXPLAIN FORMATTED SELECT canal,SUM(importe) FROM kb_silver GROUP BY canal").show(truncate=False)
''', "Inspecciona la consulta real y contrasta duración, bytes y spill en Query Profile o Spark UI si existe.", "Plan de agregación con sus etapas; los nombres exactos varían por Runtime.", "Un plan con datos sintéticos no permite concluir que tu tabla real tendrá la misma estrategia.")
    n.step("Repartir y reducir particiones", "`repartition(n, columnas)`, `coalesce(n)`, `sortWithinPartitions`", "repartition redistribuye, normalmente con shuffle. coalesce suele reducir particiones sin un shuffle completo y puede concentrar demasiado trabajo. sortWithinPartitions no proporciona orden global.", '''
base = spark.range(1000).withColumn("clave", F.col("id") % 5)
repartido = base.repartition(4, "clave")
reducido = repartido.coalesce(2).sortWithinPartitions("id")
reducido.explain("formatted")
assert reducido.count() == 1000
''', "El 4 y el 2 sirven para observar el plan, no son valores recomendados. Ajusta con tamaño, skew y número de cores reales.", "Se conservan 1.000 filas.", "coalesce(1) puede convertir una escritura grande en un cuello de botella; no lo uses como receta de exportación.")
    n.code("USAR_CACHE = False")
    n.step("Persistir cálculo reutilizado", "`cache`, `persist`, `unpersist`, `spark.conf.get`", "La caché reutiliza un resultado calculado en el compute que la soporte. El primer count materializa el resultado. finally permite liberar el recurso incluso si falla un cálculo posterior.", '''
cached = df.groupBy("canal").sum("importe").cache()
try:
    cached.count()
    cached.show()
finally:
    cached.unpersist()
print(spark.conf.get("spark.sql.shuffle.partitions"))
''', "Úsalo cuando varias acciones reutilicen un intermedio costoso y hayas comprobado memoria y restricciones.", "Dos canales y liberación al terminar.", "Serverless restringe APIs de caché y configuraciones; omite esta celda donde no esté soportada.", optional="USAR_CACHE")
    n.exercise("Señala qué operaciones de este notebook pueden causar shuffle y por qué.", "groupBy redistribuye por clave, repartition cambia distribución y un orderBy global puede intercambiar datos. coalesce y ordenar dentro de particiones tienen otra función. Busca Exchange en el plan y verifica métricas reales.")

    n = Notebook("08_catalogo_ddl_vistas", "Unity Catalog, tablas, vistas y restricciones", "Descubrir objetos y crear contratos en un esquema de prácticas.", "El nombre de tabla es catálogo.esquema.tabla. Un esquema es un contenedor lógico; managed location y external location son conceptos de almacenamiento distintos. DDL define objetos, DML modifica filas. Una vista ordinaria guarda una consulta; CTAS materializa un resultado que no se refresca automáticamente.", "Manual §§B y D (bloque consolidado); guía práctica §4")
    n.step("Descubrir el contexto", "`SHOW CATALOGS`, `SHOW SCHEMAS`, `SHOW TABLES`, `DESCRIBE TABLE`", "Los objetos visibles dependen de permisos. En Spark local el catálogo es distinto de Unity Catalog; no interpretes esa salida como inventario de Databricks.", '''
spark.sql("SELECT current_catalog() AS catalogo, current_schema() AS esquema").show()
spark.sql("SHOW TABLES").show(truncate=False)
spark.sql("DESCRIBE TABLE kb_silver").show()
''', "En UC añade `SHOW SCHEMAS IN catalogo` y `SHOW TABLES IN catalogo.esquema` con nombres revisados.", "Aparecen las vistas temporales de esta sesión.", "BROWSE permite descubrir metadatos donde esté concedido; leer filas exige los privilegios de uso y SELECT.")
    n.sandbox()
    n.step("CREATE TABLE e INSERT con columnas", "`CREATE TABLE ... USING DELTA`, `INSERT INTO tabla (columnas) VALUES (...)`", "Crear una tabla vacía establece el contrato; INSERT añade filas. Especificar columnas evita depender del orden físico del esquema.", '''
spark.sql(f"CREATE TABLE {TABLA} (id BIGINT NOT NULL, importe DECIMAL(12,2)) USING DELTA")
spark.sql(f"INSERT INTO {TABLA} (id, importe) VALUES (1, 20.00), (2, 30.00)")
spark.sql(f"SELECT * FROM {TABLA} ORDER BY id").show()
''', "Configura catálogo/esquema. Para una tabla externa se añade LOCATION con una ruta autorizada; no copies ubicaciones de tablas managed.", "Dos filas, total 50.", "El nombre nuevo evita sobrescribir objetos. `CREATE OR REPLACE` e `IF NOT EXISTS` son alternativas distintas.", optional="ESCRIBIR_SANDBOX")
    n.step("CHECK y evolución explícita", "`ALTER TABLE ... ADD CONSTRAINT ... CHECK`, `ADD COLUMNS`, `NOT NULL`", "CHECK impone una condición de fila. Un CHECK puede admitir UNKNOWN para NULL; usa NOT NULL si la presencia es obligatoria. Las claves primarias y foráneas en UC son informativas y no aseguran unicidad por sí solas.", '''
spark.sql(f"ALTER TABLE {TABLA} ADD CONSTRAINT importe_no_negativo CHECK (importe >= 0)")
spark.sql(f"ALTER TABLE {TABLA} ADD COLUMNS (origen STRING)")
spark.sql(f"DESCRIBE TABLE {TABLA}").show()
''', "Valida datos existentes antes de añadir la regla; usa condiciones deterministas. Para fecha no futura realiza control ETL con current_date, no un CHECK dependiente del reloj.", "Columna origen añadida y restricción de importe.", "Evolucionar esquema o activar características puede modificar requisitos del protocolo; revisa lectores y writers.", optional="ESCRIBIR_SANDBOX")
    n.step("CTAS y vista persistente", "`CREATE TABLE ... AS SELECT`, `CREATE VIEW ... AS SELECT`, `SHOW CREATE TABLE`", "CTAS guarda filas calculadas; una vista vuelve a evaluar su consulta. Cambiar la fuente no actualiza la copia CTAS.", '''
COPIA = f"{BASE}.`{PREFIJO}_copia`"
VISTA = f"{BASE}.`{PREFIJO}_vista`"
spark.sql(f"CREATE TABLE {COPIA} USING DELTA AS SELECT id,importe FROM {TABLA}")
spark.sql(f"CREATE VIEW {VISTA} AS SELECT id,importe FROM {TABLA}")
spark.sql(f"SHOW CREATE TABLE {VISTA}").show(truncate=False)
''', "Usa vistas para contratos de consulta y tablas para resultados materializados con un proceso de refresco.", "Dos objetos nuevos con funciones diferentes.", "Una materialized view tiene su propio mantenimiento; no equivale a una vista SQL ordinaria.", optional="ESCRIBIR_SANDBOX")
    n.md('''## Plantillas de contexto, inventario y permisos

```sql
-- Referencia: sustituir los nombres de ejemplo.
USE CATALOG catalogo;
USE SCHEMA esquema; -- USE DATABASE es sinónimo
SHOW VIEWS IN catalogo.esquema;
SHOW VOLUMES IN catalogo.esquema;
SHOW GRANTS ON TABLE catalogo.esquema.tabla;
SELECT table_catalog, table_schema, table_name, table_type
FROM system.information_schema.tables WHERE table_schema = 'esquema';
CREATE SCHEMA catalogo.esquema_nuevo; -- requiere CREATE SCHEMA
CREATE TABLE catalogo.esquema.tabla_externa (id BIGINT) USING DELTA
LOCATION 'abfss://contenedor@cuenta.dfs.core.windows.net/ruta_autorizada';
```

`USE` cambia resolución de nombres, no permisos. Una external location gobierna acceso a una ruta mediante una credencial; no es una tabla. Una managed location define dónde gestionar objetos; no se usa como acceso directo a sus archivos. Las vistas temporales se crean con `createOrReplaceTempView`; `CREATE GLOBAL TEMP VIEW` / `global_temp.nombre` dependen de aplicación y compute, y no forman parte de la ruta portable. GRANT/REVOKE cambian permisos y deben tramitarse con el propietario del entorno, no son un requisito para seguir estos ejemplos.
''')
    n.exercise("Explica por qué una vista y una CTAS pueden mostrar totales distintos tras actualizar la fuente.", "La CTAS conserva el resultado del momento de creación; la vista ordinaria consulta el estado de la fuente al ejecutarse. Un refresco de ETL actualiza la tabla derivada.")

    n = Notebook("09_delta_historial_dml_merge", "Delta Lake: historial, DML, MERGE y CDF", "Modificar una tabla de laboratorio y comprobar versiones e idempotencia lógica.", "Delta registra commits que definen snapshots transaccionales. Un commit no equivale a un archivo Parquet ni a una sola fila. UPDATE/DELETE cambian filas lógicas; el trabajo físico depende del plan y de características como deletion vectors. MERGE combina coincidencias por clave; la fuente debe ser única por clave para evitar ambigüedad.", "Guía práctica §9; manual §§B, C.0–C.3")
    n.sandbox()
    n.step("Crear Delta y activar CDF antes de cambios", "`write.format('delta').mode('errorifexists').saveAsTable`, `ALTER TABLE SET TBLPROPERTIES`", "CDF expone cambios producidos después de activarse. Se registra la versión inicial real; no se adivina a partir del número de sentencias.", '''
df.write.format("delta").mode("errorifexists").saveAsTable(TABLA)
spark.sql(f"ALTER TABLE {TABLA} SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
V_INICIAL = int(spark.sql(f"DESCRIBE HISTORY {TABLA} LIMIT 1").first().version)
print("Versión de partida:", V_INICIAL)
''', "Cambia el contrato y usa un nombre nuevo por práctica. Para reutilización operativa define claves y estrategia incremental.", "Seis filas y suma 700 en la versión inicial capturada.", "Reejecutar la creación sobre el mismo nombre falla deliberadamente; reinicia configuración para una práctica nueva.", optional="ESCRIBIR_SANDBOX")
    n.step("Inspeccionar metadatos e historial", "`DESCRIBE DETAIL`, `DESCRIBE HISTORY`, `SHOW TBLPROPERTIES`", "DETAIL informa del snapshot actual: archivos activos, tamaño y propiedades. HISTORY informa de commits y métricas; las claves de operationMetrics varían por operación.", '''
spark.sql(f"DESCRIBE DETAIL {TABLA}").show(truncate=False)
spark.sql(f"DESCRIBE HISTORY {TABLA} LIMIT 10").select("version", "operation", "operationParameters", "operationMetrics").show(truncate=False)
spark.sql(f"SHOW TBLPROPERTIES {TABLA}").show(truncate=False)
''', "Usa nombre de tabla, incluso para managed UC, sin leer directamente _delta_log.", "Formato delta, propiedades CDF e historial con versión.", "numFiles cuenta archivos activos y no filas o versiones. No edites archivos de una tabla Delta manualmente.", optional="ESCRIBIR_SANDBOX")
    n.step("UPDATE, INSERT y DELETE acotados", "`UPDATE ... WHERE`, `INSERT INTO ... (columnas)`, `DELETE ... WHERE`", "El predicado define exactamente qué filas cambiar. El ejemplo aumenta id 2 a 130, añade id 9 por 90 y retira id 7 por 50.", '''
spark.sql(f"UPDATE {TABLA} SET importe=130.0 WHERE id=2")
spark.sql(f"INSERT INTO {TABLA} (id,cliente_id,fecha,importe,canal,objetivo) VALUES (9,104,DATE '2025-01-06',90.0,'web',0.0)")
spark.sql(f"DELETE FROM {TABLA} WHERE id=7")
estado = spark.sql(f"SELECT COUNT(*) AS n,SUM(importe) AS total FROM {TABLA}").first()
assert estado.n == 6 and estado.total == 750.0
''', "Comprueba las filas con SELECT usando el mismo predicado antes de ejecutar DML.", "6 filas; 700+10+90−50=750.", "Ejecutar de nuevo INSERT duplica esa fila. Estas tres sentencias forman un ejercicio secuencial, no una unidad transaccional entre sentencias.", optional="ESCRIBIR_SANDBOX")
    n.step("MERGE repetible por clave", "`MERGE INTO ... USING ... ON ... WHEN MATCHED ... WHEN NOT MATCHED`", "El MERGE fija valores para id 3 y crea id 10 si no existe. Repetir la misma fuente preserva el estado lógico, aunque pueda generar nuevos commits.", '''
fuente = spark.createDataFrame([(3, 102, date(2025,1,2), 85.0, "web", 0.0),
                                (10, 105, date(2025,1,7), 70.0, "oficina", 1.0)], df.schema)
if fuente.groupBy("id").count().filter("count>1").take(1):
    raise ValueError("Fuente con claves repetidas")
fuente.createOrReplaceTempView("kb_cambios")
merge_sql = f"""MERGE INTO {TABLA} t USING kb_cambios s ON t.id=s.id
WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"""
spark.sql(merge_sql)
spark.sql(merge_sql)
estado = spark.sql(f"SELECT COUNT(*) AS n,SUM(importe) AS total FROM {TABLA}").first()
assert estado.n == 7 and estado.total == 825.0
''', "Explicita columnas y añade condiciones de timestamp para evitar que un evento antiguo reemplace uno nuevo. El asterisco sirve aquí porque ambos esquemas coinciden.", "7 filas, suma 825 después de ambas ejecuciones.", "La detección de coincidencias múltiples depende de versión (DBR 16+ considera también WHEN MATCHED). Deduplica fuente y valida unicidad de destino.", optional="ESCRIBIR_SANDBOX")
    n.step("Time travel y Change Data Feed", "`VERSION AS OF`, `read.option('versionAsOf', v).table`, `table_changes(tabla, version)`", "El snapshot inicial permite comparar estados; CDF aporta eventos insert/delete/update_preimage/update_postimage con metadatos de commit. No sumes preimagen y postimagen como si fueran dos operaciones nuevas.", '''
inicial = spark.read.option("versionAsOf", V_INICIAL).table(TABLA)
assert inicial.count() == 6
print("Total inicial:", inicial.agg(F.sum("importe")).first()[0])
# TABLA se construye solo con identificadores validados, no con entrada SQL libre.
nombre_cdf = f"{CATALOGO}.{ESQUEMA}.{PREFIJO}_ventas"
spark.sql(f"SELECT id,_change_type,_commit_version FROM table_changes('{nombre_cdf}', {V_INICIAL + 1})").show()
''', "Guarda la versión de corte y el último progreso procesado. Para TIMESTAMP AS OF usa un instante de commit existente y zona horaria explícita.", "Snapshot inicial de total 700 y cambios posteriores.", "Historial y archivos tienen retención; CDF no sustituye un historial de negocio persistido a largo plazo.", optional="ESCRIBIR_SANDBOX")
    n.exercise("Describe cómo verificar idempotencia sin usar el número de commits como criterio.", "Compara claves, recuento y contenido antes/después de repetir el mismo lote; el estado lógico debe ser igual. El historial puede contener nuevos commits. Para tablas pequeñas puedes comparar exceptAll en ambos sentidos.")

    n = Notebook("10_delta_mantenimiento_clones", "Time travel, clones y mantenimiento", "Distinguir recuperación lógica, copias, compactación y eliminación física.", "Time travel lee sin modificar. RESTORE crea una nueva versión con estado previo. DEEP CLONE copia datos del snapshot; SHALLOW CLONE referencia datos y depende de las reglas del tipo de tabla. OPTIMIZE reorganiza archivos; VACUUM elimina archivos obsoletos fuera de retención. Una capa Bronze/Silver/Gold no altera estas semánticas.", "Manual §§C.3–C.9 y D.6; guía práctica §§9.5–9.7 y 11")
    n.sandbox()
    n.step("Crear origen y registrar snapshot", "`DESCRIBE HISTORY`, `DESCRIBE DETAIL`, `UPDATE`", "Este ejercicio crea su propia tabla, captura versión y realiza un cambio controlado. No depende del notebook anterior.", '''
df.write.format("delta").mode("errorifexists").saveAsTable(TABLA)
V_ANTES = int(spark.sql(f"DESCRIBE HISTORY {TABLA} LIMIT 1").first().version)
spark.sql(f"UPDATE {TABLA} SET importe=130 WHERE id=2")
spark.sql(f"SELECT SUM(importe) AS actual FROM {TABLA}").show()
spark.sql(f"SELECT SUM(importe) AS anterior FROM {TABLA} VERSION AS OF {V_ANTES}").show()
''', "Registra versiones reales en el manifiesto de tu trabajo, además de fecha de negocio.", "Actual=710, anterior=700.", "Un snapshot requiere log y archivos necesarios; no es una copia independiente.", optional="ESCRIBIR_SANDBOX")
    n.step("Deep clone de un snapshot", "`CREATE TABLE destino DEEP CLONE origen VERSION AS OF v`", "El destino tiene historial propio; no continúa sincronizándose con la fuente. Copiar un snapshot no equivale a copiar todos los commits de la fuente.", '''
CLON = f"{BASE}.`{PREFIJO}_deep`"
spark.sql(f"CREATE TABLE {CLON} DEEP CLONE {TABLA} VERSION AS OF {V_ANTES}")
assert spark.table(CLON).agg(F.sum("importe")).first()[0] == 700.0
spark.sql(f"DESCRIBE HISTORY {CLON} LIMIT 3").show()
''', "Usa nombres nuevos para comparar escenarios; estima coste de copia y permisos.", "Clon suma 700 aunque la fuente actual suma 710.", "El soporte de clonación depende del tipo de tabla y Runtime; comprueba las restricciones de UC.", optional="ESCRIBIR_SANDBOX")
    n.step("Restaurar solo la tabla del ejercicio", "`RESTORE TABLE tabla TO VERSION AS OF v`", "Restaurar es una escritura que crea un commit nuevo; no reduce el contador de versión ni elimina el historial intermedio.", '''
spark.sql(f"RESTORE TABLE {TABLA} TO VERSION AS OF {V_ANTES}")
assert spark.table(TABLA).agg(F.sum("importe")).first()[0] == 700.0
spark.sql(f"DESCRIBE HISTORY {TABLA} LIMIT 3").show()
''', "Planifica el efecto sobre consumidores incrementales y cambios que ocurrieron después del snapshot.", "Total 700 y nueva operación RESTORE.", "Puede reemitir cambios a consumidores; no es una reparación transparente de pipelines aguas abajo.", optional="ESCRIBIR_SANDBOX")
    n.code("EJECUTAR_COMPACTACION = False")
    n.step("Compactar y revisar candidatos a VACUUM", "`OPTIMIZE tabla`, `VACUUM tabla DRY RUN`", "OPTIMIZE busca mejorar el layout sin cambiar filas. DRY RUN muestra archivos candidatos a retirada bajo las políticas y permisos vigentes.", '''
if not ESCRIBIR_SANDBOX:
    raise ValueError("Crea primero la tabla de este ejercicio")
spark.sql(f"OPTIMIZE {TABLA}").show(truncate=False)
spark.sql(f"VACUUM {TABLA} DRY RUN").show(truncate=False)
''', "Usa métricas de archivos y consultas reales para decidir frecuencia; con seis filas no se espera una mejora medible.", "Métricas de compactación y candidatos, que pueden ser cero.", "DRY RUN no elimina. Este notebook no ejecuta VACUUM efectivo ni reduce retención.", optional="EJECUTAR_COMPACTACION")
    n.md('''## Otras variantes para consultar y adaptar

```sql
-- Plantillas, no ejecutar todas juntas: son decisiones de diseño alternativas.
CREATE TABLE catalogo.esquema.copia SHALLOW CLONE catalogo.esquema.origen;
CREATE OR REPLACE TABLE catalogo.esquema.copia DEEP CLONE catalogo.esquema.origen;
OPTIMIZE catalogo.esquema.tabla_sin_liquid ZORDER BY (cliente_id);
CREATE TABLE catalogo.esquema.tabla_liquid (id BIGINT, fecha DATE)
USING DELTA CLUSTER BY (fecha);
CREATE TABLE catalogo.esquema.tabla_particionada (id BIGINT, fecha DATE)
USING DELTA PARTITIONED BY (fecha);
-- VACUUM catalogo.esquema.tabla; -- eliminación física: revisar retención y lectores
-- DROP TABLE catalogo.esquema.tabla; -- revisar tipo de tabla y recuperación disponible
```

ZORDER y liquid clustering son alternativas incompatibles en la misma tabla. El particionado estático por alta cardinalidad puede crear muchísimos directorios pequeños. En shallow clones de tablas UC administradas existen protecciones de archivos compartidos distintas a las de Hive metastore/rutas: no generalices que VACUUM siempre rompe o siempre protege un clon. La retención del log y la de datos son políticas diferentes. DROP de tabla externa normalmente conserva archivos; DROP de managed sigue el ciclo de vida del servicio. No usar `dbutils.fs.rm` para gestionar ninguno de estos casos.
''')
    n.exercise("Asocia cada objetivo con el comando adecuado: consultar ayer, recuperar estado, compactar y eliminar obsoletos.", "VERSION/TIMESTAMP AS OF; RESTORE; OPTIMIZE; VACUUM. Para recuperar después de VACUUM puede faltar un archivo necesario, aunque aún exista historial.")

    n = Notebook("11_pipeline_medallion", "ETL medallion y proyecto integrado", "Transformar Bronze en Silver y Gold con validaciones y contrato reproducible.", "Bronze conserva entradas, Silver aplica calidad y conformidad y Gold expresa métricas de consumo. Son responsabilidades de arquitectura, no formatos distintos. Una ETL confiable separa funciones puras sobre DataFrames de sus efectos de escritura. No existe una transacción automática que abarque varias tablas escritas por celdas distintas.", "Guía práctica §§6, 10 y 18–19; guía Spark §16; notebook histórico de orquestación")
    n.step("Encapsular transformaciones", "`def transformar(df)`, `filter`, `dropDuplicates`, `groupBy().agg`", "Una función recibe un DataFrame y devuelve otro sin elegir una ubicación de escritura. Así se puede probar con una muestra y reutilizar en un Job.", '''
def a_silver(entrada):
    return (entrada.filter(F.col("id").isNotNull() & F.col("fecha").isNotNull()
                           & (F.col("importe") >= 0)).dropDuplicates())

def a_gold(silver):
    return silver.groupBy("fecha", "canal").agg(F.count("*").alias("n_operaciones"),
                                                F.sum("importe").alias("importe_total"))
silver = a_silver(bronze)
gold = a_gold(silver)
gold.orderBy("fecha", "canal").show()
''', "Sustituye las reglas por contratos documentados. Para eventos corregidos usa deduplicación por versión en vez de distinct.", "Silver 6 filas; Gold 5 grupos diarios; total 700.", "Gold mantiene el grano fecha-canal, no operación; no lo unas a operaciones para sumar sin controlar cardinalidad.")
    n.step("Validar antes de publicar", "`raise ValueError`, `agg`, `countDistinct`", "Un control bloqueante detiene el flujo cuando no se cumple el contrato. En un Job usa errores explícitos; assert puede desactivarse en ciertos modos de Python.", '''
def validar(silver, gold):
    control = silver.agg(F.count("*").alias("n"), F.countDistinct("id").alias("ids"),
                         F.sum("importe").alias("total")).first()
    if control.n != control.ids:
        raise ValueError("Silver no es única por id")
    total_gold = gold.agg(F.sum("importe_total")).first()[0]
    if control.total != total_gold:
        raise ValueError("Descuadre Silver/Gold")
    return {"filas_silver": control.n, "total": control.total}

metricas = validar(silver, gold)
assert metricas == {"filas_silver": 6, "total": 700.0}
print(metricas)
''', "Con DECIMAL puedes exigir igualdad monetaria exacta; con flotantes y muchos cálculos acuerda tolerancias.", "Validación superada con las métricas esperadas.", "Conteos y sumas no demuestran equivalencia completa; añade comprobaciones relevantes del negocio.")
    n.sandbox()
    n.step("Publicar tablas nuevas", "`saveAsTable`, modos `errorifexists/append/overwrite/ignore`", "errorifexists falla si el destino está ocupado, append añade, overwrite reemplaza según opciones e ignore omite sin actualizar. El laboratorio publica con errorifexists y nombres únicos.", '''
BRONZE_T = f"{BASE}.`{PREFIJO}_bronze`"
SILVER_T = f"{BASE}.`{PREFIJO}_silver`"
GOLD_T = f"{BASE}.`{PREFIJO}_gold`"
for destino, datos in [(BRONZE_T, bronze), (SILVER_T, silver), (GOLD_T, gold)]:
    datos.write.format("delta").mode("errorifexists").saveAsTable(destino)
print({"bronze": BRONZE_T, "silver": SILVER_T, "gold": GOLD_T})
''', "Configura destinos por entorno y un manifiesto de ejecución con versiones y estado. Un fallo intermedio puede dejar tablas publicadas parcialmente.", "Tres tablas nuevas, con 9/6/5 filas.", "Para cargas recurrentes decide MERGE, append con clave de lote o reemplazo controlado; no cambies a overwrite como solución genérica.", optional="ESCRIBIR_SANDBOX")
    n.step("Comprobar que Gold requiere refresco", "Recalcular transformación; `INSERT OVERWRITE ... SELECT` como patrón de refresco", "Cambiar Silver no modifica una tabla Gold que ya fue calculada. El código vuelve a ejecutar explícitamente a_gold sobre el nuevo estado.", '''
silver_nueva = silver.withColumn("importe", F.when(F.col("id") == 2, 130.0).otherwise(F.col("importe")))
gold_nueva = a_gold(silver_nueva)
assert gold.agg(F.sum("importe_total")).first()[0] == 700.0
assert gold_nueva.agg(F.sum("importe_total")).first()[0] == 710.0
validar(silver_nueva, gold_nueva)
''', "Programa la tarea Gold después de Silver. Un refresco SQL de tabla de laboratorio puede usar INSERT OVERWRITE con SELECT de la transformación revisada.", "Gold original 700; Gold recalculada 710.", "No confundas el refresco del dato con el refresco del modelo semántico de una herramienta BI.")
    n.md('''## Reemplazo acotado: plantilla adicional

```python
# Solo en una tabla Delta de laboratorio existente con columna fecha:
predicado = "fecha >= '2025-01-01' AND fecha < '2025-02-01'"
lote_mes = silver.filter(predicado)
# lote_mes.write.format("delta").mode("overwrite").option("replaceWhere", predicado).saveAsTable(SILVER_T)
```

`replaceWhere` reemplaza el alcance indicado por el predicado en el destino compatible. Verifica que el lote incluye el periodo completo que quieres sustituir, que las filas cumplen el predicado y qué ocurrirá si llega vacío. No desactives la validación del predicado para hacer pasar un lote defectuoso. `mergeSchema` permite ciertas evoluciones durante una escritura y `overwriteSchema` cambia el contrato al sobrescribir: ninguna opción sustituye una migración revisada ni corrige tipos incoherentes automáticamente. Este bloque es referencia, no se ejecuta con el recorrido base.
''')
    n.exercise("Añade una operación válida por 25 al caso, recalcula las capas y comprueba recuento y suma.", "Silver pasa a 7 filas y total 725; Gold depende del día y canal elegido.", '''
extra = spark.createDataFrame([(11, 105, date(2025,1,6),25.0,"web",0.0)], bronze.schema)
silver_extra = a_silver(bronze.unionByName(extra))
gold_extra = a_gold(silver_extra)
assert validar(silver_extra, gold_extra) == {"filas_silver":7, "total":725.0}
''')

    n = Notebook("12_ingesta_streaming_pipelines", "Auto Loader, streaming y pipelines declarativas", "Preparar una ingesta incremental finita con estado explícito.", "Structured Streaming trata una entrada incremental como tabla no acotada. Un checkpoint conserva progreso y estado; una ubicación de esquema guarda el contrato inferido de Auto Loader. No son intercambiables. availableNow procesa los datos disponibles y termina. Reprocesar un archivo y duplicar un evento de negocio son problemas distintos.", "Guía práctica §§10.3–10.4 y 12", requirements="Notebook Python con Spark. Auto Loader, volumen y destino Delta solo en las celdas opcionales; revisar soporte del compute y acceso a archivos.")
    n.sandbox()
    n.code('EJECUTAR_STREAMING = False\nVOLUMEN = "/Volumes/TU_CATALOGO/TU_ESQUEMA/TU_VOLUMEN"\n# Debe conservarse entre reintentos del mismo flujo; no usar un UUID nuevo por ejecución.\nID_FLUJO = "ventas_demo_v1"')
    n.step("Crear una entrada propia de laboratorio", "`dbutils.fs.mkdirs`, `put`, esquema explícito", "Se usa una carpeta estable por flujo. El destino y el checkpoint también deben ser estables entre reintentos; aquí se fija tabla por ID_FLUJO en vez del nombre aleatorio del resto de laboratorios.", '''
if not ESCRIBIR_SANDBOX:
    raise ValueError("Configura también ESCRIBIR_SANDBOX")
if not re.fullmatch(r"[a-z][a-z0-9_]*", ID_FLUJO):
    raise ValueError("ID_FLUJO debe ser un identificador simple")
RAIZ_FLUJO = f"{VOLUMEN}/kb_streaming/{ID_FLUJO}"
DESTINO_FLUJO = f"{BASE}.`kb_ingesta_{ID_FLUJO}`"
dbutils.fs.mkdirs(f"{RAIZ_FLUJO}/entrada")
# En la segunda ejecución el fichero ya existe: no se vuelve a crear.
existentes = {f.name for f in dbutils.fs.ls(f"{RAIZ_FLUJO}/entrada")}
if "lote_001.csv" not in existentes:
    dbutils.fs.put(f"{RAIZ_FLUJO}/entrada/lote_001.csv", "id,importe\\n1,20\\n2,30\\n", False)
''', "Elige un ID exclusivo del flujo y mantenlo fijo para recuperarlo. Separa entrada, checkpoint y esquema.", "Archivo inicial de dos filas, creado una vez.", "No compartas checkpoint entre flujos ni generes uno nuevo para cada reintento.", optional="EJECUTAR_STREAMING")
    n.step("Procesar backlog con Auto Loader", "`readStream.format('cloudFiles')`, `schema`, `writeStream`, `trigger(availableNow=True)`, `awaitTermination`", "El esquema está fijado y se mantiene schemaLocation para un futuro patrón de evolución. outputMode append escribe filas nuevas procesadas desde la entrada.", '''
entrada = (spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv").option("header", True)
    .option("cloudFiles.schemaLocation", f"{RAIZ_FLUJO}/schema")
    .schema("id LONG, importe DOUBLE").load(f"{RAIZ_FLUJO}/entrada"))
q = (entrada.writeStream.format("delta").outputMode("append")
    .option("checkpointLocation", f"{RAIZ_FLUJO}/checkpoint")
    .trigger(availableNow=True).toTable(DESTINO_FLUJO))
q.awaitTermination()
print(q.lastProgress)
spark.table(DESTINO_FLUJO).show()
''', "Ajusta formato, contrato y ruta. Añade otro fichero con nombre nuevo para probar un segundo lote sin borrar el checkpoint.", "En el flujo nuevo: dos filas. Reejecutar con el mismo estado no añade otra copia del archivo ya procesado.", "Eso no elimina duplicados de negocio entre archivos; usa claves y MERGE/deduplicación con política explícita.", optional="EJECUTAR_STREAMING")
    n.md('''## Lakeflow Spark Declarative Pipelines: plantilla fuera del notebook

El siguiente código es un archivo fuente de una pipeline configurada con destino de laboratorio y una tabla Bronze existente. No se ejecuta en una sesión interactiva genérica.

```python
from pyspark import pipelines as dp

@dp.materialized_view(name="silver_ventas")
@dp.expect_or_drop("importe_valido", "importe >= 0")
def silver_ventas():
    return spark.read.table("catalogo.esquema.bronze").dropDuplicates()
```

```sql
-- Alternativa SQL en la pipeline, no duplicar el mismo dataset con ambos lenguajes.
CREATE OR REFRESH MATERIALIZED VIEW silver_ventas AS
SELECT DISTINCT * FROM catalogo.esquema.bronze WHERE importe >= 0;
```

Personaliza catálogo/esquema, clave y expectativas. Una materialized view expresa un resultado mantenido; una streaming table expresa procesamiento incremental. Para una fuente CDC con claves y secuencia evalúa AUTO CDC y sus requisitos. Las funciones declarativas deben devolver DataFrames sin escrituras arbitrarias: la plataforma controla el grafo y su ejecución. Un full refresh puede reprocesar todo el origen; no equivale a un reintento incremental.
''')
    n.exercise("Explica cómo probar recuperación y cómo detectar duplicados de negocio.", "Ejecuta dos veces con el mismo checkpoint y archivo: no debe aumentar el contenido. Añade un segundo archivo que repita una clave: el procesamiento de archivos puede ser correcto y aun así requerir deduplicación de negocio. No borres el checkpoint para simular una recuperación.")

    n = Notebook("13_jobs_git_observabilidad", "Jobs, Git, parámetros y observabilidad", "Convertir un notebook exploratorio en una tarea parametrizada y revisable.", "Git versiona código; Delta versiona tablas; MLflow registra experimentos. Ninguno sustituye a los demás. Un Job define tareas, dependencias, identidad Run as y compute. Una rama no aísla los destinos de datos. Una ejecución necesita trazabilidad del código, parámetros, versiones de entrada y métricas.", "Guía práctica §§3, 12 y 18; notebook histórico C6 Bloque5")
    n.step("Validar configuración y emitir manifiesto", "`dataclass`, `date.fromisoformat`, `json.dumps`, `uuid4`", "La configuración se valida antes de transformar. El manifiesto de ejemplo es pequeño y no contiene datos de negocio ni secretos.", '''
from dataclasses import dataclass, asdict
from uuid import uuid4
import json
@dataclass(frozen=True)
class Config:
    fecha_inicio: str = "2025-01-01"
    fecha_fin: str = "2025-01-31"
    entorno: str = "dev"
    def validar(self):
        if date.fromisoformat(self.fecha_inicio) > date.fromisoformat(self.fecha_fin):
            raise ValueError("Rango temporal invertido")
        if self.entorno not in {"dev", "test"}:
            raise ValueError("Esta plantilla solo configura laboratorios")
config = Config()
config.validar()
manifiesto = {"run_id": uuid4().hex, "config": asdict(config), "spark": spark.version,
              "filas": df.count(), "estado": "validado"}
print(json.dumps(manifiesto, ensure_ascii=False, indent=2))
''', "Añade commit Git, versiones Delta de entrada y destinos; guarda el manifiesto en una ubicación propia si tu pipeline lo requiere.", "JSON con configuración, run_id y seis filas.", "No captures configuraciones completas ni registros con credenciales en logs.")
    n.code('CONSULTAR_JOB = False\nJOB_ID = 0')
    n.step("Inspección mediante SDK", "`WorkspaceClient()`, `jobs.get(job_id=...)`, `jobs.list_runs`", "El SDK usa autenticación unificada en un contexto autorizado. Inspeccionar la definición no ejecuta el Job.", '''
from databricks.sdk import WorkspaceClient
if JOB_ID <= 0:
    raise ValueError("Indica un JOB_ID visible")
w = WorkspaceClient()
job = w.jobs.get(job_id=JOB_ID)
print("Job:", job.job_id, job.settings.name)
for run in w.jobs.list_runs(job_id=JOB_ID, limit=3):
    print(run.run_id, run.state)
''', "Indica un Job de prácticas y comprueba también Run as, origen de código y dependencias.", "Nombre y últimas ejecuciones visibles.", "Consultar no implica tener permiso de ejecución; no se invoca run_now en esta plantilla.", optional="CONSULTAR_JOB")
    n.md('''## Compartir parámetros entre tareas

```python
# Dentro de la tarea validar de un Job, no en Run all de esta colección:
dbutils.jobs.taskValues.set(key="filas", value=6)
# Dentro de una tarea dependiente del mismo Job:
filas = dbutils.jobs.taskValues.get(taskKey="validar", key="filas", debugValue=0)
```

Se transmiten valores de control pequeños, no DataFrames. Para datasets comparte nombres de tablas/versiones. `dbutils.notebook.run(ruta, timeout_seconds, arguments)` ejecuta un notebook aparte y devuelve una cadena; `dbutils.notebook.exit("OK")` finaliza el notebook hijo. `%run` ejecuta definiciones en el contexto actual: es una herramienta distinta. Una DAG de tareas de un Job suele dar mejor seguimiento y control de reintentos que encadenar notebooks manualmente.

## Git, CLI y bundle: referencia para terminal

```bash
git status
git switch -c codex/practica-databricks
git diff
databricks --version
databricks current-user me --profile dev
databricks jobs list --profile dev
databricks jobs get 123 --profile dev
databricks bundle validate -t dev
# Tras revisar recursos y entorno: databricks bundle deploy -t dev
# Job de prácticas revisado: databricks jobs run-now 123 --profile dev
```

Configura autenticación corporativa por OAuth o el mecanismo previsto, sin tokens en celdas. Un bundle declara recursos; validate revisa configuración, deploy crea/actualiza recursos y run ejecuta. Son efectos diferentes. Para una plantilla de bundle usa la CLI compatible (`databricks bundle init`) y sustituye nombre, ruta notebook y compute en el archivo generado; no se entrega aquí un despliegue universal porque depende de la política del workspace.

## Linaje y métricas de plataforma

```sql
SELECT event_time, source_table_full_name, target_table_full_name
FROM system.access.table_lineage
WHERE target_table_full_name = 'catalogo.esquema.tabla'
ORDER BY event_time DESC LIMIT 20;
```

Requiere system tables habilitadas y permisos. Lineage no sustituye HISTORY de Delta: uno relaciona objetos, el otro muestra commits de una tabla. Consulta Query History y el esquema de system tables de tu workspace antes de usar columnas de coste/duración que pueden variar.
''')
    n.exercise("Define tres tareas para el caso medallion y qué pasa si falla la calidad.", "Ingesta → validar/transformar Silver → publicar Gold. Gold depende del éxito de Silver; el control bloqueante lanza un error y evita publicar métricas incoherentes. Los reintentos requieren escrituras idempotentes o destinos por ejecución.")

    n = Notebook("14_pandas_udf", "pandas, NumPy y UDF", "Elegir entre funciones nativas, procesamiento local y lógica Python distribuida.", "toPandas reúne datos en memoria del driver. Una pandas UDF trabaja por lotes Arrow en workers y no convierte el dataset completo a pandas local. Una Python UDF ejecuta lógica Python por filas y limita optimizaciones. Primero busca una expresión nativa equivalente.", "Guía práctica §8.4–8.5; manual §E.9; notebook histórico 0-pandas")
    n.step("Pasar un agregado acotado a pandas", "`toPandas`, `head`, `loc`, `groupby`, `merge`", "Agrega en Spark antes de pasar a pandas y limita el tamaño. loc selecciona por etiquetas/condiciones; iloc por posición. En pandas un índice no es una clave de negocio automáticamente.", '''
resumen = df.groupBy("canal").agg(F.sum("importe").alias("total"))
pdf = resumen.orderBy("canal").limit(100).toPandas()
print(pdf.head())
print(pdf.loc[pdf["total"] >= 300, ["canal", "total"]])
assert float(pdf["total"].sum()) == 700.0
''', "Selecciona una salida cuya anchura y número de filas quepan en RAM; para arrays o textos muy anchos estima también bytes por fila.", "Dos filas locales; web supera 300.", "LIMIT no es un muestreo estadístico y una sola fila puede ser enorme si contiene arrays/textos.")
    n.step("Implementación nativa de log1p", "`F.log1p`, `F.when`, `withColumn`", "Una expresión nativa permanece en el plan del motor. El ejemplo controla dominio y nulos explícitamente.", '''
nativo = bronze.withColumn("importe_log", F.when(F.col("importe") >= 0, F.log1p("importe")))
nativo.select("id", "importe", "importe_log").orderBy("id").show()
assert nativo.filter("importe_log IS NULL").count() == 2
''', "Usa una expresión de negocio con funciones de Spark siempre que exista.", "NULL para el importe ausente y para −10; otros valores con log(1+x).",
"No se justifica una UDF solo para calcular log1p; las siguientes variantes sirven para comparar mecanismos.")
    n.code("EJECUTAR_UDF = False")
    n.step("Python UDF y pandas UDF comparables", "`@F.udf('double')`, `@F.pandas_udf('double')`", "Ambas versiones respetan NULL, valores no finitos y el dominio elegido. La pandas UDF recibe una Serie y devuelve una Serie de igual longitud.", '''
import math
import pandas as pd
import numpy as np
@F.udf("double")
def log_python(x):
    return math.log1p(x) if x is not None and math.isfinite(x) and x >= 0 else None

@F.pandas_udf("double")
def log_lotes(s: pd.Series) -> pd.Series:
    return np.log1p(s.where(np.isfinite(s) & (s >= 0)))

comparado = (bronze.withColumn("nativo", F.when(F.col("importe") >= 0, F.log1p("importe")))
    .withColumn("python", log_python("importe"))
    .withColumn("pandas", log_lotes("importe")))
comparado.select("id", "nativo", "python", "pandas").show()
''', "Usa UDF solo si la lógica no puede expresarse adecuadamente con operadores nativos y revisa paquetes en workers.", "Resultados equivalentes en los datos sintéticos.", "Requiere soporte de UDF/Arrow y versiones compatibles de pandas/pyarrow. Una UDF no debe llamar servicios externos por fila sin diseño específico.", optional="EJECUTAR_UDF")
    n.exercise("Indica dónde ejecutarías: suma por cliente, álgebra de una matriz 3×3 y función de negocio sin operador nativo.", "Suma por cliente: Spark SQL/DataFrame. Matriz pequeña: NumPy local. Función sin equivalente: evaluar UDF y medir coste, serialización y dependencias.")

    n = Notebook("15_vectores_arrays_similitud", "Vectores y similitud con SQL/PySpark", "Calcular métricas y rankings exactos con validación de entradas.", "Un vector es una secuencia ordenada; un embedding es una representación aprendida. Dos embeddings solo son comparables si modelo/versionado y preprocesamiento son compatibles. Producto escalar mide alineación y magnitud, coseno mide dirección y L2 mide separación. Norma cero hace indefinido el coseno. Normalizar filas no es estandarizar columnas.", "Manual §§E.1–E.5; guía práctica §16.2")
    n.step("Validar arrays antes de operar", "`size`, `exists`, `isnan`, `filter`", "zip_with puede rellenar con NULL si las dimensiones difieren. Se validan dimensiones positivas, componentes finitas y ausencia de nulos antes del cálculo.", '''
pares = spark.createDataFrame([("ok", [3.0,4.0], [4.0,3.0]),
    ("cero", [0.0,0.0], [4.0,3.0]), ("dim", [3.0], [4.0,3.0]),
    ("inf", [float("inf"),4.0], [4.0,3.0])], "id STRING, a ARRAY<DOUBLE>, b ARRAY<DOUBLE>")
validos = pares.filter("""a IS NOT NULL AND b IS NOT NULL AND size(a)>0 AND size(a)=size(b)
AND NOT exists(a, x -> x IS NULL OR isnan(x) OR abs(x)=CAST('Infinity' AS DOUBLE))
AND NOT exists(b, x -> x IS NULL OR isnan(x) OR abs(x)=CAST('Infinity' AS DOUBLE))""")
assert validos.count() == 2
''', "Añade validación de modelo/versionado; registra por separado el motivo de los descartes.", "Quedan ok y cero; cero se gestiona al calcular coseno.", "Coincidir en dimensión no garantiza que dos embeddings usen el mismo espacio semántico.")
    n.step("Métricas con funciones de orden superior", "`aggregate(array, inicial, lambda)`, `zip_with`, `transform`, `sqrt`", "aggregate reduce componentes dentro de una fila; no es groupBy entre filas. El acumulador 0.0D fuerza DOUBLE para mantener tipos consistentes.", '''
metricas = (validos
    .withColumn("dot", F.expr("aggregate(zip_with(a,b,(x,y)->x*y),0.0D,(s,x)->s+x)"))
    .withColumn("na", F.expr("sqrt(aggregate(a,0.0D,(s,x)->s+x*x))"))
    .withColumn("nb", F.expr("sqrt(aggregate(b,0.0D,(s,x)->s+x*x))"))
    .withColumn("l2", F.expr("sqrt(aggregate(zip_with(a,b,(x,y)->(x-y)*(x-y)),0.0D,(s,x)->s+x))"))
    .withColumn("l1", F.expr("aggregate(zip_with(a,b,(x,y)->abs(x-y)),0.0D,(s,x)->s+x)"))
    .withColumn("coseno", F.when((F.col("na")>0) & (F.col("nb")>0), F.col("dot")/(F.col("na")*F.col("nb"))))
    .withColumn("a_unitario", F.when(F.col("na")>0, F.expr("transform(a,x->x/na)"))))
metricas.select("id", "dot", "na", "l2", "l1", "coseno", "a_unitario").show()
r = metricas.filter("id='ok'").first()
assert abs(r.coseno-0.96) < 1e-12 and r.dot == 24.0 and r.l1 == 2.0
assert metricas.filter("id='cero'").first().coseno is None
''', "Aplica a columnas de arrays de una misma fila o a una consulta contra candidatos filtrados.", "ok: dot=24, norma=5, coseno=0.96, L2=√2; cero: coseno NULL.", "Estas funciones no crean un índice. Para muchas consultas sobre millones de vectores evalúa un servicio de búsqueda y sus filtros.")
    n.code("USAR_VECTOR_NATIVO = False")
    n.step("Familia vector_* cuando esté disponible", "`vector_inner_product`, `vector_cosine_similarity`, `vector_l2_distance`, `vector_norm`, `vector_normalize`", "Las funciones documentadas requieren ARRAY<FLOAT> y Runtime/SQL compatible (introducidas en DBR 18.1). Se comprueba disponibilidad antes de invocar.", '''
spark.sql("SHOW FUNCTIONS LIKE 'vector_*'").show(truncate=False)
spark.sql("DESCRIBE FUNCTION EXTENDED vector_cosine_similarity").show(truncate=False)
spark.sql("""WITH v AS (SELECT array(3.0F,4.0F) a,array(4.0F,3.0F) b)
SELECT vector_inner_product(a,b) dot, vector_cosine_similarity(a,b) coseno,
vector_l2_distance(a,b) l2, vector_norm(a,2.0F) norma,
vector_normalize(a,2.0F) unitario FROM v""").show()
''', "Comprueba funciones en el compute elegido; no selecciones un Runtime fuera de soporte solo por el número del ejemplo.", "Los mismos resultados geométricos, con precisión FLOAT.", "Convertir DOUBLE a FLOAT reduce precisión. La ruta anterior funciona sin esta familia reciente.", optional="USAR_VECTOR_NATIVO")
    n.step("Ranking exacto con consulta pequeña", "`orderBy(desc_nulls_last)`, `limit(k)`", "Se calculan similitudes para candidatos válidos. El id actúa como desempate estable. Para una consulta contra n vectores de d componentes, el trabajo es O(n·d).",
'''metricas.filter(F.col("coseno").isNotNull()).orderBy(F.col("coseno").desc_nulls_last(), "id").limit(5).show()''', "Filtra primero por permisos, modelo y ámbito; limita el top-k después de puntuar.", "Solo ok tiene un coseno válido en estos pares.", "Un crossJoin entre n y m candidatos cuesta O(n·m·d); LIMIT no evita calcular puntuaciones.")
    n.exercise("Comprueba la relación entre coseno y distancia L2 al normalizar dos vectores.", "Para vectores unitarios, L2²=2−2·coseno. Con coseno 0.96, L2²=0.08 y L2≈0.282843. No se cumple con magnitudes arbitrarias.")

    n = Notebook("16_numpy_algebra_lineal", "NumPy, Mahalanobis, SVD y PCA", "Entender operaciones matriciales y reutilizar parámetros aprendidos en train.", "NumPy calcula en memoria local: un clúster Spark no distribuye una expresión NumPy. Una matriz (n,d) contiene observaciones por fila y features por columna. axis=0 reduce observaciones, axis=1 reduce features. `*` multiplica elemento a elemento y `@` hace producto matricial. PCA centra datos y aprende direcciones; Mahalanobis usa una covarianza de referencia.", "Manual §§E.6–E.8", data=False, requirements="Python con NumPy. No necesita sesión Spark, tablas ni Databricks.")
    n.step("Shape, norma, broadcasting y top-k", "`np.asarray`, `.shape`, `@`, `np.linalg.norm(axis=...)`, `np.argsort`", "Una consulta se normaliza contra cada candidato. Broadcasting evita replicar manualmente el vector, pero no elimina el coste de matrices intermedias grandes.", '''
import numpy as np
X = np.array([[3.,4.], [4.,3.], [-3.,-4.]])
q = np.array([3.,4.])
if X.ndim != 2 or q.shape != (X.shape[1],) or not np.isfinite(X).all() or not np.isfinite(q).all():
    raise ValueError("Dimensiones o componentes inválidos")
normas = np.linalg.norm(X, axis=1, keepdims=True)
if np.linalg.norm(q) == 0 or np.any(normas == 0):
    raise ValueError("Vectores de norma cero")
scores = (X/normas) @ (q/np.linalg.norm(q))
orden = np.argsort(-scores, kind="stable")
assert np.allclose(scores, [1.,0.96,-1.])
print("Posiciones top-2:", orden[:2], "scores:", scores[orden[:2]])
''', "Mantén un array de IDs alineado con las filas y selecciona sus IDs por posición del ranking.", "Posiciones 0 y 1 con scores 1 y 0.96.", "Un millón de vectores de 768 FLOAT32 ocupa ~3.07 GB solo en componentes, sin copias ni overhead.")
    n.step("Resolver sistemas y diagnosticar matrices", "`solve`, `lstsq`, `pinv`, `matrix_rank`, `cond`, `cov`, `corrcoef`", "solve(A,b) resuelve Ax=b sin formar la inversa explícita. lstsq trata sistemas sobredeterminados y pinv usa pseudoinversa con criterio numérico.", '''
A = np.array([[3.,1.],[1.,2.]])
b = np.array([9.,8.])
sol = np.linalg.solve(A,b)
assert np.allclose(A @ sol,b)
print("Solución:", sol, "rango:", np.linalg.matrix_rank(A), "condición:", np.linalg.cond(A))
print("Mínimos cuadrados:", np.linalg.lstsq(A,b,rcond=None)[0])
''', "Comprueba dimensiones, rango y condición antes de interpretar una solución como estable.", "Solución [2,3], rango 2.", "No usar inv(A)@b como patrón por defecto ni asumir que pinv corrige un problema de modelado.")
    n.step("Mahalanobis regularizada", "`np.cov(rowvar=False)`, `np.linalg.solve`, `cholesky`", "La covarianza se estima solo con la población de referencia. Se regulariza para mejorar condición. Cholesky transforma diferencias a un espacio donde norma L2 equivale a Mahalanobis.", '''
X_train = np.array([[1.,2.],[2.,1.],[3.,5.],[4.,3.],[5.,7.]])
mu = X_train.mean(axis=0)
S = np.atleast_2d(np.cov(X_train, rowvar=False, ddof=1))
lam = 1e-6 * max(np.trace(S)/S.shape[0],1.0)
S_reg = S + lam*np.eye(S.shape[0])
x = np.array([6.,8.])
delta = x-mu
d2 = float(delta @ np.linalg.solve(S_reg,delta))
L = np.linalg.cholesky(S_reg)
mahal = np.linalg.norm(np.linalg.solve(L,delta))
assert np.isclose(mahal**2,d2)
print("Mahalanobis:", mahal)
''', "Versiona mu, covarianza y regularización; ajusta lambda en validación y aplica idénticos parámetros a nuevos lotes.", "Dos métodos coinciden para distancia y distancia cuadrática.", "No es automáticamente una buena métrica semántica de embeddings. No elijas umbrales estadísticos sin revisar supuestos.")
    n.step("SVD y PCA sin leakage", "`np.linalg.svd(full_matrices=False)`, `eigh`, `qr`", "SVD factoriza X=U diag(s) Vh. PCA aplica SVD sobre train centrado. Las filas de Vh son direcciones y los scores son la proyección; no son el mismo objeto.", '''
X_train = np.array([[1.,2.,3.],[2.,3.,5.],[3.,5.,8.],[4.,6.,10.]])
mu = X_train.mean(axis=0)
Xc = X_train-mu
U,s,Vh = np.linalg.svd(Xc,full_matrices=False)
assert np.allclose((U*s)@Vh,Xc)
k = 2
componentes = Vh[:k,:]
Z_train = Xc @ componentes.T
X_test = np.array([[5.,8.,13.]])
Z_test = (X_test-mu) @ componentes.T
varianzas = s**2/(len(X_train)-1)
print("Varianza acumulada:", (varianzas/varianzas.sum())[:k].sum())
assert Z_train.shape == (4,2) and Z_test.shape == (1,2)
''', "Si las escalas difieren, aprende estandarización en train antes de PCA. Elige k por validación y varianza explicada.", "Reconstrucción completa por SVD y proyecciones a dos componentes.", "El signo de una componente puede invertirse entre implementaciones sin cambiar el subespacio; no compares signos como prueba de equivalencia.")
    n.exercise("Calcula normas L1, L2 y L∞ de (3,4) y distingue normalizar de estandarizar.", "Normas 7,5,4. Normalizar divide cada fila por su longitud; estandarizar usa media y desviación por columna estimadas en train.", 'a = np.array([3.,4.])\nassert np.allclose([np.linalg.norm(a,1),np.linalg.norm(a,2),np.linalg.norm(a,np.inf)],[7,5,4])')

    n = Notebook("17_spark_ml_pipeline", "Spark ML: ensamblado, escalado y PCA", "Aprender transformadores solo con train y aplicar el mismo pipeline al test.", "Estimator.fit aprende parámetros y devuelve un Model/Transformer. transform aplica una regla existente. VectorAssembler produce el VectorUDT que esperan muchos algoritmos de Spark ML; no es ARRAY. StandardScaler trabaja por columna y Normalizer por fila. Una Pipeline encadena etapas y conserva el flujo de ajuste.", "Manual §E.5; guía práctica §14; notebook histórico Titanic", requirements="Spark para datos base. API pyspark.ml solo si el Runtime y modo de compute la admiten; paso opcional desactivado por defecto.")
    n.code("EJECUTAR_SPARK_ML = False")
    n.step("Dataset y split sintético", "`spark.range`, `withColumn`, `filter`", "Se genera otro dataset porque las seis ventas no permiten una práctica de ML mínimamente ilustrativa. El split por ID es únicamente pedagógico; no afirma representar un problema temporal real.", '''
ml_datos = (spark.range(100)
    .withColumn("f1", F.col("id").cast("double"))
    .withColumn("f2", (F.col("id") % 7).cast("double"))
    .withColumn("f3", F.sin(F.col("id").cast("double"))))
ml_train, ml_test = ml_datos.filter("id<80"), ml_datos.filter("id>=80")
assert ml_train.count() == 80 and ml_test.count() == 20
''', "Sustituye por un dataset con contrato de features, cortes y tratamiento de nulos documentados.", "80 filas train y 20 test.", "Para series temporales usa fechas y disponibilidad real de fuentes, no un split aleatorio.")
    n.step("Ensamblar, escalar y reducir dimensión", "`VectorAssembler`, `StandardScaler`, `PCA`, `Pipeline.fit/transform`, `vector_to_array`", "Se ajusta el pipeline completo con train; test solo pasa por transform. VectorAssembler con handleInvalid='error' hace explícito el rechazo de entradas no válidas.", '''
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler, PCA
from pyspark.ml.functions import vector_to_array
pipeline = Pipeline(stages=[
    VectorAssembler(inputCols=["f1","f2","f3"], outputCol="features", handleInvalid="error"),
    StandardScaler(inputCol="features", outputCol="scaled", withMean=True, withStd=True),
    PCA(k=2, inputCol="scaled", outputCol="pca")])
modelo_pipeline = pipeline.fit(ml_train)
proyeccion = modelo_pipeline.transform(ml_test)
proyeccion.select("id", vector_to_array("pca").alias("pca_array")).show(5)
print(modelo_pipeline.stages[-1].explainedVariance)
assert proyeccion.count() == 20
''', "Cambia inputCols y k. Para modelos predictivos añade estimador y evaluación apropiada a tu tarea.", "20 proyecciones test de dos componentes.", "withMean=True puede densificar sparse vectors; PCA también depende del número de features y no solo del número de filas.", optional="EJECUTAR_SPARK_ML")
    n.md('''## Normalización y conversiones

```python
# Variantes de referencia sobre un DataFrame con columna features:
from pyspark.ml.feature import Normalizer
from pyspark.ml.functions import array_to_vector, vector_to_array
normalizado = Normalizer(inputCol="features", outputCol="unitario", p=2.0).transform(train_v)
```

`train_v` sería el resultado de VectorAssembler sobre train; no es una variable oculta necesaria para ejecutar las celdas anteriores. array_to_vector transforma un ARRAY numérico a vector ML y vector_to_array hace la conversión inversa. Si el vector es muy disperso, convertirlo a array puede consumir mucha memoria.
''')
    n.exercise("Localiza dónde ocurre el aprendizaje y qué error produciría ajustar otro scaler en test.", "fit(train) aprende escalas y componentes. Ajustar en test filtra información y cambia el sistema de coordenadas, por lo que las salidas ya no son comparables con las de train.")

    n = Notebook("18_mlflow_experimentos", "MLflow: entrenamiento, métricas y scoring", "Registrar un experimento reproducible con firma del modelo y evaluar datos separados.", "Un run registra parámetros, métricas y artefactos. Un experimento agrupa runs. El registro de modelos gestiona versiones y aliases; no es el tracking de entrenamiento. La firma describe entradas/salidas del modelo. El split y la población de evaluación deben corresponder al problema.", "Guía práctica §15", data=False, requirements="Python con NumPy, scikit-learn y MLflow para el paso opcional. Tracking de Databricks o servidor autorizado para registrar runs; no necesita Spark.")
    n.step("Modelo sintético local reproducible", "`train_test_split`, `Pipeline`, `StandardScaler`, `Ridge`, `mean_squared_error`", "El generador produce observaciones i.i.d.; por eso el split aleatorio es coherente aquí. El escalado aprende únicamente al ajustar train dentro del pipeline.", '''
import numpy as np
from sklearn.model_selection import train_test_split
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_squared_error
rng = np.random.default_rng(42)
X = rng.normal(size=(300,3))
y = X @ np.array([2.,-1.,0.5]) + rng.normal(0,0.1,300)
X_train,X_test,y_train,y_test = train_test_split(X,y,test_size=0.2,random_state=42)
modelo = make_pipeline(StandardScaler(),Ridge(alpha=1.0)).fit(X_train,y_train)
pred = modelo.predict(X_test)
rmse = float(np.sqrt(mean_squared_error(y_test,pred)))
assert len(pred) == 60 and np.isfinite(rmse)
print("RMSE:",rmse)
''', "Sustituye por features y etiqueta válidas del proyecto; para datos temporales usa corte temporal y métricas apropiadas.", "60 predicciones y RMSE finito sobre datos separados.", "Este dataset no acredita capacidad predictiva en un caso real ni proporciona umbrales de negocio.")
    n.code('REGISTRAR_MLFLOW = False\nEXPERIMENTO = "/Users/TU_USUARIO/kb_practica_mlflow"')
    n.step("Registrar parámetros, firma y modelo", "`set_experiment`, `start_run`, `log_param`, `log_metric`, `sklearn.log_model`, `infer_signature`", "El run registra el pipeline completo para que inferencia incluya exactamente el escalado aprendido. Se usa `name` de MLflow 3. En instalaciones antiguas de MLflow 2, consulta la API instalada y sustituye ese argumento por `artifact_path`; no combines ambos.", '''
import mlflow
import mlflow.sklearn
from mlflow.models import infer_signature
if "TU_USUARIO" in EXPERIMENTO:
    raise ValueError("Configura una ruta de experimento propia")
mlflow.set_experiment(EXPERIMENTO)
with mlflow.start_run(run_name="ridge_sintetico") as run:
    mlflow.log_param("alpha",1.0)
    mlflow.log_param("seed",42)
    mlflow.log_metric("rmse",rmse)
    info = mlflow.sklearn.log_model(modelo,name="modelo",
        signature=infer_signature(X_train,modelo.predict(X_train)),input_example=X_train[:3])
    RUN_ID = run.info.run_id
    MODEL_URI = info.model_uri
print("Run:",RUN_ID,"Modelo:",MODEL_URI)
''', "Indica un experimento autorizado. Añade commit y versiones de entrada, sin registrar filas reales como ejemplos si no procede.", "Run con alpha, seed, RMSE, firma y artefacto del pipeline.", "El tracking crea objetos en el servicio configurado; no se ejecuta por defecto. Las dependencias se gestionan con el entorno del proyecto.", optional="REGISTRAR_MLFLOW")
    n.step("Recargar y comprobar inferencia", "`mlflow.pyfunc.load_model(uri)`, `.predict`, `search_runs`", "Recargar desde el artefacto comprueba que la serialización conserva el comportamiento y no depende de variables del notebook.", '''
cargado = mlflow.pyfunc.load_model(MODEL_URI)
assert np.allclose(cargado.predict(X_test[:5]),pred[:5])
exp = mlflow.get_experiment_by_name(EXPERIMENTO)
print(mlflow.search_runs(experiment_ids=[exp.experiment_id],max_results=5)[["run_id","metrics.rmse"]])
''', "Valida contrato, orden de features y dependencias en un entorno limpio antes de desplegar.", "Las primeras cinco predicciones coinciden.", "Batch masivo requiere estrategia distribuida, por ejemplo spark_udf en compute compatible; no collect de toda una tabla.", optional="REGISTRAR_MLFLOW")
    n.md('''## Registro en Unity Catalog: referencia opcional

```python
# Requiere un modelo ya registrado en tracking, permisos y nombre UC configurado.
mlflow.set_registry_uri("databricks-uc")
version = mlflow.register_model(MODEL_URI, "catalogo.esquema.modelo_practica")
client = mlflow.MlflowClient()
client.set_registered_model_alias("catalogo.esquema.modelo_practica", "Candidate", version.version)
modelo_alias = mlflow.pyfunc.load_model("models:/catalogo.esquema.modelo_practica@Candidate")
```

Un alias es una referencia mutable a una versión; no mueve datos ni implica un despliegue a serving. Cambia nombre y alias por la convención del proyecto y revisa calidad antes de promover. Para reproducibilidad conserva también el número de versión utilizado. Monitorea esquema, nulos, distribución y métricas de negocio cuando existan etiquetas; una métrica de train no sustituye seguimiento de producción.
''')
    n.exercise("Enumera qué necesitarías guardar para repetir una predicción meses después.", "Código/commit, versión del pipeline, dependencias, esquema y orden de features, parámetros aprendidos, versión o snapshot de datos, fecha de corte y la versión de modelo resuelta por el alias en ese instante.")

    n = Notebook("19_rdd_lectura_codigo_heredado", "RDD: referencia para código heredado", "Reconocer la API de bajo nivel y traducirla a DataFrames cuando corresponda.", "Un RDD es una colección distribuida sin contrato tabular obligatorio. map devuelve un elemento por entrada; flatMap expande secuencias. reduceByKey combina por clave; groupByKey reúne todos los valores y puede consumir mucha memoria. Las reducciones paralelas requieren funciones asociativas y, en general, conmutativas para no depender del orden.", "Guía Spark §§3–14 y 19", data=False, requirements="Dedicated clásico con RDD habilitado para ejemplos opcionales. No ejecutar RDD en Standard o Serverless. La ruta principal de la colección usa DataFrames.")
    n.code("EJECUTAR_RDD = False")
    n.step("Inicialización y acciones pequeñas", "`spark.sparkContext`, `parallelize`, `getNumPartitions`, `count`, `take`, `first`, `isEmpty`, `collect`", "Usa el contexto existente solo en compute compatible. collect reúne todo en el driver; aquí la colección tiene tres registros.", '''
sc = spark.sparkContext
rdd = sc.parallelize([("a",7),("a",2),("b",2)],2)
rdd2 = sc.parallelize([("a",2),("d",1),("b",1)],2)
numeros = sc.parallelize(range(100),2)
assert rdd.count() == 3 and not rdd.isEmpty()
print(rdd.getNumPartitions(),rdd.take(2),rdd.first())
''', "Para datos tabulares usa createDataFrame y para secuencias grandes spark.range sin lista local.", "3 registros y 2 particiones en esta creación.", "La presencia de spark no garantiza que SparkContext/RDD esté disponible.", optional="EJECUTAR_RDD")
    n.step("Transformar, filtrar y seleccionar", "`map`, `flatMap`, `flatMapValues`, `filter`, `distinct`, `keys`, `keyBy`, `sample`, `top`, `sortBy/Key`", "Estas funciones manipulan objetos Python. El orden de salida de collect no debe usarse como regla de negocio después de operaciones distribuidas.", '''
print(rdd.map(lambda kv:(kv[1],kv[0])).collect())
print(sc.parallelize(["spark sql","delta lake"]).flatMap(lambda s:s.split()).collect())
print(sc.parallelize([("a",["x","y"])]).flatMapValues(lambda xs:xs).collect())
assert rdd.filter(lambda kv:kv[1]>2).count() == 1
print(rdd.keys().distinct().collect(),numeros.keyBy(lambda n:n%2).take(2))
print(numeros.sample(False,0.1,42).take(10),numeros.top(3))
print(rdd.sortBy(lambda kv:kv[1]).collect(),rdd.sortByKey().collect())
''', "map→select/withColumn, flatMap→explode, filter→where y sortBy→orderBy en DataFrames.", "Palabras expandidas, claves únicas a/b y top numérico [99,98,97].", "sample usa fracción esperada y no garantiza tamaño exacto; top de tuplas sigue su comparación, no una métrica implícita.", optional="EJECUTAR_RDD")
    n.step("Estadística y resultados por clave", "`sum`, `mean`, `stdev`, `variance`, `sampleStdev`, `sampleVariance`, `stats`, `histogram`, `countByKey/Value`, `collectAsMap`", "La estadística RDD diferencia población y muestra. Los métodos countByKey/countByValue/collectAsMap traen diccionarios al driver.", '''
assert numeros.sum() == 4950 and numeros.mean() == 49.5
print(numeros.min(),numeros.max(),numeros.stdev(),numeros.variance())
print(numeros.sampleStdev(),numeros.sampleVariance(),numeros.stats())
print(numeros.histogram([0,25,50,75,100]))
print(rdd.countByKey(),rdd.values().countByValue())
print(rdd.reduceByKey(lambda a,b:a+b).collectAsMap())
''', "Traduce a groupBy().agg con stddev_pop/samp y var_pop/samp explícitos. Usa diccionarios solo si la cardinalidad es pequeña.", "Suma 4950, media 49.5; agregación a→9 y b→2.", "collectAsMap sobre claves repetidas conserva un único valor sin ser una agregación; agrupa primero.", optional="EJECUTAR_RDD")
    n.step("Reducciones y agregaciones", "`reduce`, `reduceByKey`, `groupBy`, `groupByKey`, `aggregate`, `aggregateByKey`, `fold`, `foldByKey`", "aggregate separa acumulación dentro de partición y combinación de acumuladores. El cero debe ser neutro. Con (suma,conteo) puede calcularse media sin promediar medias parciales.", '''
assert numeros.reduce(lambda a,b:a+b) == 4950
assert numeros.fold(0,lambda a,b:a+b) == 4950
sum_n = numeros.aggregate((0,0),lambda acc,x:(acc[0]+x,acc[1]+1),
                          lambda a,b:(a[0]+b[0],a[1]+b[1]))
assert sum_n == (4950,100)
por_clave = rdd.aggregateByKey((0,0),lambda acc,x:(acc[0]+x,acc[1]+1),
                               lambda a,b:(a[0]+b[0],a[1]+b[1]))
print(por_clave.collect(),rdd.foldByKey(0,lambda a,b:a+b).collect())
print(rdd.groupByKey().mapValues(list).collect())
print(numeros.groupBy(lambda x:x%2).mapValues(lambda xs:sum(1 for _ in xs)).collect())
''', "Para tablas usa groupBy().agg(sum,count,avg). groupByKey solo si necesitas todos los elementos y has dimensionado cada grupo.", "Suma/conteo global=(4950,100), por clave a=(9,2), b=(2,1).", "reduce falla en RDD vacío. No concatenes secuencias esperando un orden global estable.", optional="EJECUTAR_RDD")
    n.step("Conjuntos y particionado", "`subtract`, `subtractByKey`, `cartesian`, `repartition`, `coalesce`", "subtract elimina elementos presentes en el otro RDD; subtractByKey compara solo claves. cartesian combina todas las parejas. El número de particiones no expresa archivos Delta.", '''
print(rdd.subtract(rdd2).collect(),rdd.subtractByKey(rdd2).collect())
assert rdd.cartesian(rdd2).count() == 9
assert rdd.repartition(4).coalesce(2).count() == 3
''', "Usa exceptAll/subtract según duplicados, LEFT ANTI JOIN para claves y crossJoin solo para combinaciones pequeñas.", "subtract conserva ('a',7), ('b',2); subtractByKey no deja registros porque todas las claves del primero aparecen en el segundo.", "No todas las equivalencias preservan duplicados; verifica la semántica que necesitas.", optional="EJECUTAR_RDD")
    n.md('''## Archivos, efectos externos y ciclo de vida: referencia

```python
# Solo en Dedicated compatible y con rutas de laboratorio configuradas:
lineas = sc.textFile("/Volumes/catalogo/esquema/volumen/entrada.txt")
archivos = sc.wholeTextFiles("/Volumes/catalogo/esquema/volumen/textos")
# rdd.saveAsTextFile("/Volumes/catalogo/esquema/volumen/salida_nueva")
# rdd.saveAsHadoopFile(ruta_nueva, "org.apache.hadoop.mapred.TextOutputFormat")
```

`saveAsTextFile` crea un directorio con partes, no un único fichero. `saveAsHadoopFile` corresponde a integraciones heredadas; no genera una tabla Delta. `foreach(func)` ejecuta efectos en workers y puede reintentarse; no lo uses para enviar una operación externa una vez por fila sin idempotencia. Para salidas tabulares, usa DataFrameWriter.

`spark-submit`, `pyspark` y `spark-shell` son comandos de terminal para Spark autónomo. `SparkConf().setMaster(...).setAppName(...)` configura una aplicación antes de arrancarla, no cambia los recursos de un notebook Databricks en ejecución. `sc.version`, `applicationId` y `defaultParallelism` son diagnósticos de contexto, no sustituyen métricas de cada consulta. No invoques `sc.stop()` ni `spark.stop()` sobre la sesión administrada de Databricks.
''')
    n.exercise("Reescribe reduceByKey de importes como DataFrame y razona sobre la media.", "Crea columnas clave/importe y usa groupBy('clave').agg(sum('importe'),avg('importe')). Para a la suma es 9 y la media 4.5; para b ambas son 2. La media global requiere ponderar por conteos.")

    n = Notebook("20_espacial_adaptacion", "Datos territoriales y adaptación de notebooks previos", "Trasladar indexación y agregación espacial a Databricks sin descargas ni Spark local.", "Coordenadas geográficas requieren convención y CRS conocido. Validar rangos no confirma que el CRS sea correcto. Geohash y H3 son índices espaciales diferentes; agrupan lugares en celdas y no sustituyen distancias exactas ni polígonos administrativos. Un índice espacial lógico no es una partición física de tabla.", "Notebooks históricos C6 Bloque4, C6 Bloque5 y folium; guía Spark §12")
    n.step("Validar coordenadas sintéticas", "`between`, `isNotNull`, `filter`, `groupBy`", "El ejemplo usa longitud/latitud WGS84 y separa coordenadas inválidas antes de indexar. NaN queda fuera con comparación de rango y deben revisarse valores no finitos explícitamente en entradas reales.", '''
eventos = spark.createDataFrame([(1,-3.70,40.42,"2025-01-01"), (2,-3.71,40.43,"2025-01-01"),
                                (3,2.17,41.39,"2025-01-02"), (4,200.0,40.0,"2025-01-02")],
                               "id LONG, lon DOUBLE, lat DOUBLE, fecha STRING")
geo_validos = eventos.filter(F.col("lon").between(-180,180) & F.col("lat").between(-90,90))
assert geo_validos.count() == 3
geo_validos.show()
''', "Confirma orden lon/lat y CRS de origen; si está proyectado en metros, transforma a WGS84 con una librería espacial apropiada antes de indexar.", "Se rechaza longitud 200.", "(0,0) es un punto válido matemáticamente aunque pueda indicar un problema de origen en tu contexto.")
    n.code("EJECUTAR_H3 = False")
    n.step("H3 nativo y agregado por celda", "`h3_longlatash3(lon,lat,resolucion)`, `h3_h3tostring`, `groupBy`", "Las funciones H3 dependen del Runtime/SQL y representan un sistema distinto al geohash de los notebooks históricos. La resolución controla tamaño de celdas y cardinalidad.", '''
indexados = geo_validos.withColumn("h3",F.expr("h3_longlatash3(lon,lat,7)"))
agregado = indexados.groupBy("fecha","h3").count()
agregado.select("fecha",F.expr("h3_h3tostring(h3)").alias("celda"),"count").show()
assert agregado.agg(F.sum("count")).first()[0] == 3
''', "Prueba resoluciones y distribución de registros por celda antes de definir layout; cambia resolución según escala de análisis.", "El conteo agregado conserva los tres eventos válidos.", "Una celda no equivale a un barrio ni hace exacta una consulta por distancia; evalúa candidatos y geometría real.", optional="EJECUTAR_H3")
    n.md("## Adaptación de los originales\n\nLos notebooks C6 usan geohash, descargas y rutas relativas. Para llevarlos a Databricks conserva sus funciones de transformación, usa el `spark` existente y sustituye entradas por tablas UC o `/Volumes/...`. Mueve instalación de librerías al entorno del proyecto y separa escrituras de validación. Evita particionar físicamente por un geohash muy preciso: puede producir archivos diminutos y muchas particiones. Los mapas Folium suelen necesitar recursos externos para teselas y JavaScript; revisa conectividad y no exportes coordenadas sensibles a un mapa público. Este laboratorio no afirma equivalencia entre H3 y geohash.")
    n.exercise("Qué comprobarías antes de escribir Gold por fecha y celda.", "Validez de CRS y coordenadas, precisión/resolución, unicidad de evento, distribución/skew por celda, número de archivos esperado y consistencia del total. Decide un layout físico independiente del índice lógico.")

    n = Notebook("21_integraciones_bi_features_ia", "BI, Feature Engineering y búsqueda: plantillas", "Reconocer cuándo un desarrollo necesita un servicio adicional y preparar sus entradas.", "Un warehouse ejecuta consultas para BI. Una feature table reutiliza variables con claves y gobierno; no garantiza por sí sola ausencia de leakage. Una búsqueda vectorial usa un índice y una métrica; no es lo mismo que calcular cosenos sobre todos los candidatos. Un endpoint generativo es un servicio cuyo consumo y versiones deben gestionarse.", "Guía práctica §§13–17; manual §§E.3 y F")
    n.step("Contrato de consumo para BI", "`groupBy().agg`, `createOrReplaceTempView`, `spark.sql`", "Un contrato de salida fija grano, nombres, tipos y significado de las métricas. Para conectar BI se necesita una tabla o vista persistente visible desde el warehouse, no esta vista temporal de sesión.", '''
consumo = df.groupBy("fecha","canal").agg(F.count("*").alias("operaciones"),F.sum("importe").alias("importe_total"))
consumo.createOrReplaceTempView("kb_bi")
spark.sql("SELECT * FROM kb_bi ORDER BY fecha,canal").show()
assert consumo.count() == 5
''', "Publica el contrato en una vista/tabla de laboratorio y configura Power BI mediante el conector y autenticación del entorno.", "Cinco filas fecha-canal.", "Import necesita refresco del modelo semántico; DirectQuery emite consultas y tiene costes/permisos propios.")
    n.md('''## Feature Engineering: plantilla con prerrequisitos

Requiere paquete Feature Engineering compatible, una tabla destino UC nueva y permisos. La plantilla calcula sus entradas desde `df` de este mismo notebook; debe haber una fila por clave y valores calculados con fecha de corte conocida. Para historia real suele necesitarse una clave temporal además de entidad.

```python
from databricks.feature_engineering import FeatureEngineeringClient, FeatureLookup
w = Window.partitionBy("cliente_id").orderBy("fecha", "id")
features = df.withColumn("media_3_previas", F.avg("importe").over(w.rowsBetween(-3,-1)))
base_etiquetada = df.select("id", "objetivo")
fe = FeatureEngineeringClient()
# Adaptar esquema, clave y contrato; crea un recurso nuevo:
fe.create_table(name="catalogo.esquema.features_operacion",
                primary_keys=["id"], df=features.select("id","media_3_previas"),
                description="Features sintéticas con corte por operación")
lookups = [FeatureLookup(table_name="catalogo.esquema.features_operacion",
                         lookup_key="id", feature_names=["media_3_previas"])]
training_set = fe.create_training_set(df=base_etiquetada, feature_lookups=lookups,
                                     label="objetivo", exclude_columns=["id"])
```

`base_etiquetada` aporta id y objetivo. Para datos temporales revisa timestamp_lookup_key y point-in-time correctness en la versión del SDK disponible. No unas la última feature de cada cliente a todas sus etiquetas históricas.

## Búsqueda vectorial: plantilla de consulta a índice existente

```python
from databricks.vector_search.client import VectorSearchClient
cliente = VectorSearchClient()
indice = cliente.get_index(endpoint_name="endpoint_autorizado",
                           index_name="catalogo.esquema.indice_existente")
resultado = indice.similarity_search(query_text="consulta sintética",
                                    columns=["id","texto"], num_results=5)
```

Este patrón requiere el paquete compatible y un índice que admita query_text con embeddings gestionados. Con embeddings propios debe enviarse query_vector del mismo modelo y dimensión. No crea endpoint ni índice. El nombre comercial y SDK pueden evolucionar; contrasta la API instalada. Mide recall@k, latencia, cobertura de filtros y actualización antes de confiar en ANN. La columna ARRAY por sí sola no crea un índice.

## AI Functions, agentes y trazas

```sql
-- Consulta de referencia: consume un endpoint real al habilitarla.
SELECT ai_query('endpoint_autorizado', 'Resume este texto sintético');
```

Requiere función, endpoint y permisos disponibles; no es una celda activa de esta colección. Para un agente define herramientas, datos accesibles, evaluación y costes antes de desplegar. MLflow ofrece trazas en versiones compatibles con `@mlflow.trace`; una traza ayuda a inspeccionar llamadas pero no demuestra calidad. Playground, Marketplace, Catalog Explorer y herramientas visuales son capacidades de interfaz: no existe un comando universal que las reproduzca. No se crean servicios, modelos de serving ni recursos externos como parte de «Run all».
''')
    n.exercise("Diseña un contrato mínimo de features reutilizable sin leakage.", "Incluye entidad/clave de evento, timestamp de corte, versión de cálculo, features disponibles hasta ese instante y calidad. Une etiquetas mediante una consulta temporal coherente y aprende imputación/escalado únicamente con train.")

    n = Notebook("22_exploracion_proyecto_referencia", "Explorar un proyecto y resolver incidencias", "Aplicar una secuencia de trabajo a fuentes reales conservando alcance y reproducibilidad.", "Explorar empieza por descubrir el contrato y el grano antes de hacer joins o modelar. Debe separarse fecha del dato, fecha de ingestión y versión de tabla. Un error de permisos, uno de esquema y uno de disponibilidad de API requieren soluciones diferentes. Muestrear no demuestra ausencia de errores en el conjunto completo.", "Guía práctica §§18–21; guía Spark §§17–20; manual §F")
    n.step("Ficha de una fuente desconocida", "`printSchema`, `agg`, `countDistinct`, `min/max`, `limit`, `take`", "La ficha combina estructura, volumen, rango temporal, claves y nulos antes de interpretar valores. La muestra sirve para observar el contenido; los controles agregados verifican el conjunto de este laboratorio.", '''
bronze.printSchema()
ficha = bronze.agg(F.count("*").alias("filas"),F.countDistinct("id").alias("ids"),
    F.min("fecha").alias("desde"),F.max("fecha").alias("hasta"),
    F.sum(F.when(F.col("importe").isNull(),1).otherwise(0)).alias("nulos_importe"))
ficha.show()
bronze.orderBy("id").limit(5).show()
''', "Sustituye bronze por una tabla autorizada y proyecta solo columnas necesarias; documenta clasificación y propietario de cada fuente.", "9 filas, 8 ID, del 1 al 5 de enero y un nulo de importe.", "No imprimir datasets completos ni usar collect para inventariar datos grandes.")
    n.step("Muestras y recuperación controlada", "`sample(withReplacement, fraction, seed)`, `sampleBy`, `take`, `first`, `isEmpty`", "sample selecciona con una probabilidad, no con un número exacto. sampleBy permite fracciones distintas por categoría. take y first traen pocos registros al driver; para elegir cuáles necesitas orderBy. first de DataFrame vacío devuelve None, mientras que RDD.first falla.", '''
muestra = df.sample(withReplacement=False, fraction=0.5, seed=42)
estratificada = df.sampleBy("canal", fractions={"web":0.5, "oficina":1.0}, seed=42)
print("Muestra:", muestra.orderBy("id").take(10))
print("Estratificada:", estratificada.orderBy("id").take(10))
assert not df.isEmpty()
assert df.orderBy(F.col("importe").desc(), "id").first().id == 6
assert df.filter("id<0").first() is None
''', "Define si buscas inspección, una muestra estadística o un top-k; no uses LIMIT para representar una población.", "Máximo importe: id 6. El tamaño de la muestra no se fija en tres aunque la fracción sea 0.5.", "La semilla favorece reproducibilidad con el mismo plan y distribución; no es una asignación estable de entidades si cambian particiones o fuente. Para split estable define una regla de hash por entidad.")
    n.md('''## Secuencia de exploración que reutilizar

1. Identifica notebook/Job de entrada, rama o commit, parámetros y destinos. Busca en el repositorio con `rg 'spark.table|saveAsTable|MERGE|readStream'`.
2. Descubre metadatos con DESCRIBE TABLE, SHOW CREATE TABLE y, si es Delta, DETAIL/HISTORY.
3. Anota grano y claves; mide nulos, duplicados, rangos y distribución temporal.
4. Comprueba cardinalidad y cobertura antes/después de cada join.
5. Separa rechazo, limpieza y transformación. Construye un agregado pequeño que responda una pregunta concreta.
6. Lee el plan, ejecuta sobre un alcance razonado y registra resultados/limitaciones.
7. Persiste solo en un destino definido y añade controles bloqueantes antes de incorporarlo a una tarea recurrente.

## Diagnóstico por síntoma

| Síntoma | Qué comprobar | Acción |
|---|---|---|
| TABLE_OR_VIEW_NOT_FOUND | Nombre completo, catálogo/esquema y sesión de vista temporal | Revisar contexto; no crear una tabla vacía para ocultar el error |
| PERMISSION_DENIED | Identidad, Run as, USE CATALOG/SCHEMA y privilegios sobre objeto | Solicitar al propietario el acceso requerido por la tarea |
| RDD/API no soportada | Standard/Serverless y Runtime | Usar DataFrames o compute compatible de prácticas |
| Función vector_* no resuelta | SHOW FUNCTIONS y versión soportada | Ruta de arrays nativa del notebook 15 |
| CAST inválido | Tipo de origen, formato y modo ANSI | TRY_CAST y cuantificar/quarantinar fallos |
| Join multiplica importes | Unicidad derecha y rango temporal | Corregir claves o deduplicar con regla determinista |
| Columna ambigua | Nombres homónimos tras join | Alias y select explícito |
| Driver sin memoria | collect/toPandas, anchura, arrays o grupos gigantes | Agregar en Spark y acotar; revisar skew |
| Small files / spill / skew | Plan, archivos activos y distribución por clave | Medir layout, estrategia de join y particiones |
| Versión Delta no recuperable | Retención de datos/log y VACUUM | Usar un snapshot disponible o copia de respaldo prevista |
| Streaming duplica negocio | Claves y archivos repetidos con distintos nombres | Deduplicación/MERGE con checkpoint estable |
| Run all depende del orden pasado | Variables ocultas y vistas de otra sesión | Reiniciar y ejecutar desde configuración |

## Ruta sugerida de repaso

Primero 00–06 para consultas y preparación. Continúa 07–11 para planes, gobierno y Delta. Usa 12–14 al operacionalizar. Vectores: 15–16. ML: 17–18. El 19 sirve para leer código RDD heredado, el 20 para territorial y el 21 para integraciones. Puedes abrir cualquier módulo de forma independiente: cada uno vuelve a crear sus datos base.
''')
    n.exercise("Caso completo: pregunta cuánto vende cada canal y qué filas no usarías. Explica las reglas y verifica total y cobertura de cliente.", "Bronze tiene un nulo, un negativo bajo la regla didáctica y un duplicado exacto. Silver conserva seis operaciones y total 700. Oficina=270 y web=430. Si la dimensión contiene clientes 101/102/103, id 8 carece de segmento. La decisión de excluir negativos debe revisarse con negocio.", '''
resumen = df.groupBy("canal").agg(F.sum("importe").alias("total"))
assert {r.canal:r.total for r in resumen.collect()} == {"web":430.0,"oficina":270.0}
assert df.count() == 6
''')


def write_indexes():
    lines = ["# Índice de comandos y operaciones", "", "Busca una función con el buscador del editor. Cada enlace abre el notebook y la sección donde se explica, ejecuta y adapta. Los pasos con bandera opcional necesitan el entorno indicado en su notebook.", "", "| Notebook / sección | Sintaxis y operaciones |", "|---|---|"]
    for n in MODULES:
        for title, commands, number in n.commands:
            lines.append(f"| [{n.slug[:2]} · {title}](Notebooks/{n.slug}.ipynb) · paso {number} | {commands.replace('|','&#124;')} |")
    lines += ["", "## Plantillas y conceptos de consulta", "", "Estos comandos aparecen en secciones Markdown con sus prerrequisitos; no se ejecutan automáticamente.", "", "| Operación | Notebook |", "|---|---|"]
    for module, commands in [
        (0, "`%sql`, `%python`, `%scala`, `%r`, `%md`, `%run`, `%pip`, `%sh`, `%fs`, `display`, `dbutils.help`"),
        (1, "`spark.table`, `read.parquet/json/text`, `wholetext`, `read.format('delta')`, `dbutils.fs.cp/mv/rm`, `dbutils.secrets.get`"),
        (8, "`CREATE SCHEMA/DATABASE`, `USE CATALOG/SCHEMA/DATABASE`, `SHOW VIEWS/VOLUMES/GRANTS`, `information_schema`, `CREATE GLOBAL TEMP VIEW`, `GRANT/REVOKE`"),
        (10, "`SHALLOW CLONE`, `CREATE OR REPLACE ... DEEP CLONE`, `ZORDER BY`, `CLUSTER BY`, `PARTITIONED BY`, `VACUUM`, `DROP TABLE`"),
        (11, "`INSERT OVERWRITE ... SELECT`, `replaceWhere`, `mergeSchema`, `overwriteSchema`"),
        (12, "`dp.materialized_view`, `dp.expect_or_drop`, `CREATE OR REFRESH MATERIALIZED VIEW`, `AUTO CDC` (concepto)"),
        (13, "`dbutils.jobs.taskValues.set/get`, `dbutils.notebook.run/exit`, `git`, `databricks jobs/bundle`, `system.access.table_lineage`"),
        (17, "`Normalizer`, `array_to_vector`, `vector_to_array`"),
        (18, "`mlflow.register_model`, `set_registry_uri`, `set_registered_model_alias`, `models:/...@alias`"),
        (19, "`textFile`, `wholeTextFiles`, `saveAsTextFile`, `saveAsHadoopFile`, `foreach`, `SparkConf`, `spark-submit`, `spark-shell`"),
        (21, "`FeatureEngineeringClient`, `FeatureLookup`, `create_table`, `create_training_set`, `VectorSearchClient`, `similarity_search`, `ai_query`, `mlflow.trace`"),
    ]:
        target = MODULES[module]
        lines.append(f"| {commands} | [{target.slug[:2]} · {target.title}](Notebooks/{target.slug}.ipynb) |")
    (OUT.parent / "INDICE_COMANDOS.md").write_text("\n".join(lines) + "\n")
    route = ["# Colección de notebooks para Spark y Databricks", "", "Material didáctico y de consulta en español. Comienza por [00 · Inicio y entorno](Notebooks/00_inicio_entorno.ipynb). Los 23 notebooks incluyen conceptos, sintaxis, ejemplos, adaptación y ejercicios con solución. Los documentos y notebooks originales se conservan.", "", "## Uso", "", "Importa los `.ipynb` en tu workspace o abre la carpeta desde un Git folder. Conecta un notebook Python a compute de prácticas y ejecuta desde la primera celda. No crees una sesión Spark nueva: Databricks ya proporciona `spark`. Un SQL warehouse sirve para las consultas SQL, no para ejecutar todo el recorrido Python/PySpark.", "", "Cada notebook es independiente: contiene datos sintéticos propios y no usa `%run` ni archivos auxiliares de otro módulo. Los ejemplos centrales usan DataFrames y vistas temporales. Las salidas se distribuyen vacías para que se calculen en tu entorno. No necesitan Google Drive, Kaggle ni datos corporativos.", "", "Las vistas temporales `kb_bronze` y `kb_silver` se reemplazan en la sesión de prácticas. Usa esta colección en una sesión propia. Los enlaces a Markdown funcionan en lectores de repositorio/Jupyter; en Databricks puedes consultar esos documentos desde el Git folder.", "", "## Ruta de consulta", "", "| Notebook | Tema |", "|---|---|"]
    for n in MODULES:
        route.append(f"| [{n.slug[:2]}](Notebooks/{n.slug}.ipynb) | {n.title} |")
    route += ["", "## Ejecutabilidad y personalización", "", "- 00–07, 11, 13–15, 20–22: recorrido base de DataFrame/SQL y Python; sin tablas persistentes. pandas/NumPy y scikit-learn se usan en los módulos indicados.", "- 08–10: conceptos y ejemplos Delta sobre tablas nuevas con `ESCRIBIR_SANDBOX=True`, catálogo y esquema configurados. Sin activar esa bandera las operaciones persistentes se omiten.", "- 12: Auto Loader exige volumen, destino y checkpoint exclusivos; `EJECUTAR_STREAMING=False` inicialmente. El estado del flujo debe persistir entre reintentos.", "- 16: NumPy local, sin Spark. 17: Spark ML opcional con `EJECUTAR_SPARK_ML`; 18: entrenamiento sintético local y tracking MLflow opcional.", "- 19: RDD opcional solo en Dedicated compatible. 20: H3 opcional. 21: plantillas de servicios externos y BI documentadas, sin ejecutar llamadas.", "", "Para copiar un ejemplo: conserva imports, contrato de entrada y validaciones; cambia fuente, columnas, claves, corte y destino. No ejecutes una plantilla de referencia con nombres ficticios. Las celdas etiquetadas `opcional` tienen una bandera; los bloques de referencia Markdown no se ejecutan.", "", "Los nombres de tablas Delta incluyen un prefijo único por laboratorio; se imprimen para poder revisarlos y retirarlos después con el propietario. Reiniciar la configuración crea nombres nuevos y puede dejar varios juegos de tablas. No se borran objetos automáticamente. Tampoco se despliega infraestructura desde estos cuadernos.", "", "## Documentación y mantenimiento", "", "- [Evaluación de los documentos y notebooks previos](EVALUACION_FUENTES.md).", "- [Índice de comandos por intención](INDICE_COMANDOS.md).", "- [Cobertura por sección de las guías](COBERTURA.md).", "- [Referencias oficiales y compatibilidad](REFERENCIAS.md).", "- [Informe de validación y límites de ejecución](VALIDACION.md).", "", "La fuente editable de la colección es `herramientas/generar_notebooks.py`. Regenera los `.ipynb` con `python3 herramientas/generar_notebooks.py`; evita editar simultáneamente notebooks generados y generador. El regenerador reemplaza únicamente los nombres de archivo de esta colección. `herramientas/validar_notebooks.py` comprueba formato, sintaxis y, con `--ejecutar-local`, ejecuta los ejemplos compatibles sin activar escrituras o servicios."]
    (OUT.parent / "README.md").write_text("\n".join(route) + "\n")


def write_coverage():
    spark_map = {0:[0,22],1:[0],2:[1],3:[0,19],4:[1,19],5:[3,22,19],6:[6,19],
                 7:[2,19],8:[2,22,19],9:[6,19],10:[5,19],11:[2,7,19],12:[7],
                 13:[1,11,19],14:[0,13,19],15:[8,9,11],16:[3,6,11],17:[22],18:[22],19:[22,19],20:[22]}
    practice_map = {1:[0],2:[0],3:[13],4:[8,13],5:[1],6:[1,3,11],7:[4,5,6],8:[2,3,5,14],
                    9:[9,10],10:[11,12],11:[7,10],12:[13],13:[21],14:[6,17,21],15:[18],
                    16:[15,21],17:[21],18:[11,13,22],19:[22],20:[22],21:[22]}
    lines = ["# Cobertura de los documentos de partida", "", "La tabla relaciona secciones reales de las tres guías con los módulos nuevos. Es una cobertura temática, no una conversión literal de todos los bloques. Cada notebook aporta sus propios ejemplos y ejercicios; los originales conservan las ampliaciones de consulta.", "", "Los comandos de administración, permisos, terminal, servicios, limpieza destructiva y pipeline declarativa se explican con plantillas o conceptos cuando ejecutarlos exige recursos de un workspace concreto. No se afirma que todas las APIs de las guías estén probadas. Consulta el [índice de comandos](INDICE_COMANDOS.md) y el [informe de validación](VALIDACION.md)."]
    for filename, mapping in [("Guia_estudio_Spark_PySpark_Databricks.md",spark_map),
                              ("Databricks_guia_estudio_practica.md",practice_map),
                              ("Databricks_manual_teorico_SQL_Delta_vectores.md",None)]:
        lines += ["", f"## {filename}", "", "| Sección de origen (línea) | Destino |", "|---|---|"]
        inside = False
        for line_num, line in enumerate((ROOT/filename).read_text().splitlines(),1):
            if line.startswith("```"):
                inside = not inside
                continue
            if inside or not line.startswith("## "):
                continue
            heading = line[3:]
            if mapping is not None:
                match = re.match(r"(\d+)\.",heading)
                if not match:
                    continue
                destinations = mapping[int(match[1])]
            else:
                match = re.match(r"([A-F])\.(\d+)",heading)
                if heading.startswith("0."):
                    destinations = [0,8]
                elif not match:
                    continue
                else:
                    letter, number = match[1],int(match[2])
                    destinations = {"A":[0,1,13],"B":[8,11],"C":[9,10],"D":[8,10],
                                    "E":[15,16,17],"F":[22]}[letter]
                    if letter == "E":
                        destinations = [15] if number <= 4 else [15,17] if number == 5 else [16] if number <= 8 else [14,21]
            targets = ", ".join(f"[{i:02}](Notebooks/{MODULES[i].slug}.ipynb)" for i in destinations)
            lines.append(f"| {heading.replace('|','&#124;')} · L{line_num} | {targets} |")
    lines += ["", "## Notebooks anteriores", "", "Su aportación y su adaptación se detallan individualmente en [EVALUACION_FUENTES.md](EVALUACION_FUENTES.md). Los casos FIFA, países, Titanic y Netflix se conservan como material complementario; la colección nueva utiliza un caso sintético común, no replica sus datasets. Geohash/Folium permanecen en los originales y el módulo 20 añade validación y un ejemplo H3, sin afirmar equivalencia entre índices.", "", "## Aspectos que permanecen como ampliación", "", "No se entrega una implementación productiva universal de AUTO CDC, despliegues de bundles, serving, agents, conexiones BI, feature stores temporales o recuperación tras borrado. Se explica su papel y, cuando procede, se ofrece una plantilla con prerrequisitos. La configuración depende del workspace, las versiones y los contratos del proyecto. Las referencias a capturas y al PDF original presentes en las guías no se han podido contrastar porque esos archivos no están en esta carpeta."]
    (OUT.parent / "COBERTURA.md").write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    build()
    for notebook in MODULES:
        notebook.finish()
    write_indexes()
    write_coverage()
    print(f"Generados {len(MODULES)} notebooks en {OUT}")
