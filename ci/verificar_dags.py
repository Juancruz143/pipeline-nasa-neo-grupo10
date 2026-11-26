"""
Verifica que los DAGs se importan sin errores, como lo hace el scheduler de Airflow.
Falla (código de salida 1) si hay errores de importación o si falta el DAG del grupo.
"""
import os
import sys

from airflow.models import DagBag

dags = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "dags")
bolsa = DagBag(dags, include_examples=False)
if bolsa.import_errors:
    for archivo, error in bolsa.import_errors.items():
        print(f"ERROR al importar {archivo}:\n{error}")
    sys.exit(1)
dag = bolsa.dags.get("pipeline_grupo10")   # sin consultar la base interna de Airflow
if dag is None:
    print("No se encontró el DAG pipeline_grupo10"); sys.exit(1)
tareas = [t.task_id for t in dag.topological_sort()]
print("✔ DAGs importados sin errores:", list(bolsa.dags))
print("  Tareas de pipeline_grupo10:", " -> ".join(tareas))
assert dag.default_args.get("retries"), "faltan reintentos en default_args"
