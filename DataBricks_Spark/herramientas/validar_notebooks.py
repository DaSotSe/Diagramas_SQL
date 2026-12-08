"""Valida la colección; --ejecutar-local ejecuta sin servicios de Databricks.

Dependencias de formato: nbformat. Para ejecución: pyspark, numpy, pandas,
scikit-learn y pyarrow. --extras-local prueba además RDD, Spark ML, UDF y caché
en Spark local; no habilita escrituras, widgets, H3 ni servicios remotos.
"""
from __future__ import annotations

import argparse
import ast
import hashlib
from contextlib import redirect_stdout
from importlib.metadata import version
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import time
import traceback

ROOT = Path(__file__).resolve().parents[1]
NOTEBOOKS = ROOT / "Databricks" / "Notebooks"
EXTRAS = {"EJECUTAR_RDD", "EJECUTAR_SPARK_ML", "EJECUTAR_UDF", "USAR_CACHE"}


def python_source(source):
    if source.startswith("%sql\n"):
        return f"spark.sql({source[5:]!r}).show()"
    return source


def validate_format():
    import nbformat
    result = []
    for path in sorted(NOTEBOOKS.glob("*.ipynb")):
        notebook = nbformat.read(path, as_version=4)
        nbformat.validate(notebook)
        ids = [cell.id for cell in notebook.cells]
        if len(set(ids)) != len(ids):
            raise ValueError(f"ID de celda repetido en {path.name}")
        stats = {"notebook": path.name, "celdas": len(notebook.cells), "codigo": 0,
                 "opcional": 0, "asserts": 0, "formato": "correcto",
                 "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
        for i, cell in enumerate(notebook.cells, 1):
            if cell.cell_type != "code":
                continue
            if cell.outputs or cell.execution_count is not None:
                raise ValueError(f"Salida pregrabada en {path.name}:{i}")
            tree = ast.parse(python_source(cell.source), filename=f"{path.name}:celda-{i}")
            compile(tree, f"{path.name}:celda-{i}", "exec")
            stats["codigo"] += 1
            stats["asserts"] += sum(isinstance(node, ast.Assert) for node in ast.walk(tree))
            if "opcional" in cell.metadata.get("tags", []):
                stats["opcional"] += 1
                if not tree.body or not isinstance(tree.body[0], ast.If):
                    raise ValueError(f"Celda opcional sin guardia en {path.name}:{i}")
        result.append((path, notebook, stats))
    if len(result) != 23:
        raise ValueError(f"Se esperaban 23 notebooks, encontrados {len(result)}")
    return result


def execute_local(items, extras):
    from pyspark.sql import SparkSession
    # Solo el validador inicia Spark autónomo; en Databricks se usa su sesión.
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    with tempfile.TemporaryDirectory(prefix="kb-spark-") as temp:
        spark = (SparkSession.builder.master("local[2]").appName("validacion-kb-databricks")
                 .config("spark.ui.enabled", "false")
                 .config("spark.driver.host", "127.0.0.1")
                 .config("spark.sql.shuffle.partitions", "4")
                 .config("spark.sql.warehouse.dir", str(Path(temp) / "warehouse"))
                 .getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        try:
            for path, notebook, stats in items:
                start = time.monotonic()
                namespace = {"spark": spark, "__name__": "__main__"}
                captured = io.StringIO()
                stats.update({"ejecucion": "correcta", "opcionales_probadas": 0, "opcionales_omitidas": 0})
                try:
                    for i, cell in enumerate(notebook.cells, 1):
                        if cell.cell_type != "code":
                            continue
                        if "opcional" in cell.metadata.get("tags", []):
                            flag = cell.source.splitlines()[0].removeprefix("if ").removesuffix(":")
                            stats["opcionales_probadas" if namespace.get(flag) else "opcionales_omitidas"] += 1
                        with redirect_stdout(captured):
                            exec(compile(python_source(cell.source), f"{path.name}:celda-{i}", "exec"), namespace)
                        if extras:
                            for flag in EXTRAS & namespace.keys():
                                namespace[flag] = True
                except Exception:
                    stats["ejecucion"] = "fallo"
                    stats["error"] = traceback.format_exc()
                    print(stats["error"], file=sys.stderr)
                    # Interrumpir: no multiplicar fallos tras perder una JVM.
                    return False
                finally:
                    stats["segundos"] = round(time.monotonic() - start, 2)
                    print(f"{stats['ejecucion'].upper()} {path.name} ({stats['segundos']}s)", flush=True)
        finally:
            spark.stop()
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ejecutar-local", action="store_true")
    parser.add_argument("--extras-local", action="store_true")
    args = parser.parse_args()
    items = validate_format()
    print(f"Formato y sintaxis correctos: {len(items)} notebooks", flush=True)
    success = True
    if args.ejecutar_local:
        success = execute_local(items, args.extras_local)
    dependencies = {}
    for package in ["nbformat", "pyspark", "numpy", "pandas", "scikit-learn", "pyarrow"]:
        try:
            dependencies[package] = version(package)
        except Exception:
            pass
    result = {"fecha_revision": "2026-12-08", "python": sys.version.split()[0],
              "dependencias": dependencies, "spark_local": args.ejecutar_local,
              "extras_local": args.extras_local, "correcto": success,
              "resultados": [stats for _, _, stats in items]}
    target = ROOT / "Databricks" / "validacion_resultados.json"
    target.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(f"Informe: {target}")
    return 0 if success else 1


if __name__ == "__main__":
    raise SystemExit(main())
