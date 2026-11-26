"""
Pipeline NASA NeoWs · Grupo 10 · Ingeniería de Datos LCD UCA 2026

    preparar_entorno -> extraer_api_a_bronze -> dbt_bronze_silver -> dbt_gold -> publicar_gold_en_postgres

Cada tarea hace UNA cosa, así si algo falla se ve dónde y se reintenta solo eso:
  0. preparar_entorno           crea el entorno de Python con dbt y deltalake (si ya existe, no hace nada).
  1. extraer_api_a_bronze       API NASA -> tabla Delta bronze (MERGE idempotente).
  2. dbt_bronze_silver          limpia y tipa (silver) + corre sus tests.
  3. dbt_gold                   agrega por semana (gold) + corre sus tests.
  4. publicar_gold_en_postgres  copia la gold a PostgreSQL para Metabase (TRUNCATE+INSERT).

Cómo está armado el servidor de la cátedra (y por qué el DAG es así):
  - Airflow solo ve la carpeta work/dags del grupo (adentro de Airflow: /opt/airflow/dags/grupo10).
    Por eso dbt/ y los módulos viven adentro de dags/.
  - Airflow no tiene dbt ni deltalake: la tarea 0 arma un entorno propio en /tmp/venv_grupo10.
  - Airflow no recibe las credenciales del grupo: las lee de dags/.env (que se arma desde
    Jupyter, sin tipear claves). Nunca se escriben en este archivo ni se muestran en los logs.
  - Airflow es otro usuario y no puede escribir en carpetas creadas desde Jupyter:
    dbt escribe su base, target y logs en /tmp/dbt_grupo10.

Backfill: la extracción procesa el intervalo que le asigna Airflow a la corrida
(data_interval_start / data_interval_end), o el período {"inicio","fin"} de una corrida
manual con configuración. Nunca mira el reloj.

Nada pesado en el nivel superior del archivo: Airflow lo relee cada pocos segundos.
"""
from __future__ import annotations

import os

import pendulum
from airflow.models.dag import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# ---------------------------------------------------------------------------
# Rutas: se sacan del propio archivo, no se escriben a mano
# ---------------------------------------------------------------------------
GRUPO = "grupo10"
DAGS_DIR = os.path.dirname(os.path.realpath(__file__))      # /opt/airflow/dags/grupo10
DBT_DIR = os.path.join(DAGS_DIR, "dbt")
ENV_FILE = os.path.join(DAGS_DIR, ".env")
VENV = f"/tmp/venv_{GRUPO}"                                   # entorno con dbt + deltalake
TMP = f"/tmp/dbt_{GRUPO}"                                     # donde dbt puede escribir
PYTHON = f"{VENV}/bin/python"

default_args = {
    "owner": GRUPO,
    # 2 reintentos, 10 minutos entre cada uno. La ingesta ya reintenta sola los cortes
    # de segundos (3 intentos con backoff). Estos reintentos cubren lo que dura más:
    # una caída de la API de varios minutos o el cupo de pedidos (429) agotado.
    # Los errores permanentes (key inválida, pedido mal armado) NO se reintentan:
    # la tarea los marca con AirflowFailException.
    "retries": 2,
    "retry_delay": pendulum.duration(minutes=10),
    "execution_timeout": pendulum.duration(minutes=30),
}


def _leer_env() -> dict:
    """Variables del grupo (bucket, credenciales, API key) leídas de dags/.env. No se imprimen."""
    import shlex

    env = dict(os.environ)
    with open(ENV_FILE, encoding="utf-8") as f:
        for linea in f:
            linea = linea.strip()
            if linea and not linea.startswith("#") and "=" in linea:
                k, v = linea.split("=", 1)
                env[k.strip()] = shlex.split(v)[0] if v.strip() else ""   # mismas comillas que entiende bash
    env.update(DUCKDB_PATH=f"{TMP}/warehouse.duckdb")
    return env


def _correr(cmd: list[str]) -> str:
    """Corre un script con el python del venv y traduce su código de salida para Airflow."""
    import subprocess

    from airflow.exceptions import AirflowFailException

    r = subprocess.run(cmd, cwd=DAGS_DIR, env=_leer_env(), capture_output=True, text=True)
    print(r.stdout[-8000:])
    if r.stderr.strip():
        print(r.stderr[-8000:])
    if r.returncode == 3:      # ErrorPermanente en la ingesta: reintentar no sirve
        raise AirflowFailException("Error permanente (ver log arriba): no se reintenta.")
    if r.returncode != 0:      # transitorio o inesperado: que Airflow reintente
        raise RuntimeError(f"El script terminó con código {r.returncode} (ver log arriba).")
    return r.stdout


def _extraer(data_interval_start, data_interval_end, dag_run=None, **_):
    """Decide el período de esta corrida (del contexto, nunca del reloj) y lo ingiere."""
    import sys

    from airflow.exceptions import AirflowFailException

    sys.path.insert(0, DAGS_DIR)
    import ingesta_neo as ing   # se puede importar sin pandas: solo usamos rango_desde_contexto

    # Solo cuenta como reproceso manual si se completaron las fechas del formulario
    conf = {k: v for k, v in (dag_run.conf or {}).items() if v} if dag_run else {}
    try:
        inicio, fin = ing.rango_desde_contexto(data_interval_start, data_interval_end, conf)
    except ing.ErrorPermanente as e:   # configuración manual mal escrita o período demasiado largo
        raise AirflowFailException(str(e)) from e
    print(f"Período a procesar: {inicio} → {fin}  "
          f"(origen: {'configuración manual' if conf else 'intervalo de Airflow'})")
    # La ingesta en sí corre con el python del venv (ahí están deltalake y pandas)
    cmd = [PYTHON, "ingesta_neo.py", "--inicio", str(inicio), "--fin", str(fin)]
    if conf.get("archivo"):   # modo demo / defensa: lee dags/demo/<archivo> en vez de la API
        cmd += ["--archivo", str(conf["archivo"])]
        print(f"MODO DEMO: los datos salen de demo/{conf['archivo']}, no de la API.")
    salida = _correr(cmd)
    # El resumen (extraidas, insertadas, actualizadas) queda en XCom, visible en la UI
    import json
    return next((json.loads(l[len("RESULTADO "):]) for l in salida.splitlines()
                 if l.startswith("RESULTADO ")), None)


def _publicar(**_):
    _correr([PYTHON, "publicar_gold_neo.py"])


# Para las tareas de dbt: cargar el .env sin mostrarlo, y escribir todo en /tmp.
DBT = (
    f'cd "{DAGS_DIR}" && set -a && . ./.env && set +a'
    f" && export DUCKDB_PATH={TMP}/warehouse.duckdb DBT_TARGET_PATH={TMP}/target DBT_LOG_PATH={TMP}/logs"
    f' && cd dbt && "{VENV}/bin/dbt" build --profiles-dir .'
)

with DAG(
    dag_id="pipeline_grupo10",
    description="NASA NeoWs: API -> bronze (Delta) -> silver/gold (dbt) -> PostgreSQL",
    # La carga histórica empieza el 01/09/2026. Diario: la NASA publica datos todos los días.
    start_date=pendulum.datetime(2026, 9, 1, tz="America/Argentina/Cordoba"),
    schedule="@daily",
    # catchup=False: al activar el DAG no se disparan solas ~50 corridas atrasadas
    # (cada una gasta pedidos a la API). El pasado se reprocesa con backfill, a demanda.
    catchup=False,
    # Una corrida a la vez: dbt escribe un único archivo DuckDB y no admite dos escrituras juntas.
    max_active_runs=1,
    default_args=default_args,
    tags=["proyecto-integrador", "nasa-neo", GRUPO],
    doc_md=__doc__,
    # Formulario que aparece al apretar ▶ (Trigger DAG). Vacío = corrida normal (el día anterior).
    # Con fechas = reprocesa ese período (backfill a demanda, máximo 31 días).
    params={
        "inicio": Param(None, type=["null", "string"], format="date", title="Desde (opcional)",
                        description="Para reprocesar un período pasado. Dejar vacío para una corrida normal."),
        "fin": Param(None, type=["null", "string"], format="date", title="Hasta (opcional)",
                     description="Último día del período a reprocesar (inclusive)."),
        "archivo": Param(None, type=["null", "string"], title="Archivo de demo (opcional)",
                         description="Nombre de un .json en dags/demo/ con el formato de la API. "
                                     "Si se completa, se lee ese archivo en vez de la API "
                                     "(hay que completar Desde y Hasta)."),
    },
) as dag:

    preparar = BashOperator(
        task_id="preparar_entorno",
        # Si el venv ya tiene dbt, no hace nada. Termina en "echo listo" para que
        # Airflow no confunda el comando con un archivo de plantilla.
        bash_command=(
            f'test -x "{VENV}/bin/dbt" || (python3 -m venv "{VENV}"'
            f' && "{VENV}/bin/pip" install -q -r "{DAGS_DIR}/requirements.txt")'
            f' && mkdir -p "{TMP}" && echo listo'
        ),
        retries=1,
        retry_delay=pendulum.duration(minutes=2),
    )

    extraer = PythonOperator(task_id="extraer_api_a_bronze", python_callable=_extraer)

    dbt_silver = BashOperator(
        task_id="dbt_bronze_silver",
        # cautious: corre solo los tests cuyos modelos están TODOS en esta selección
        # (el test que concilia gold con silver espera a la tarea de gold).
        bash_command=f"{DBT} --select path:models/bronze path:models/silver --indirect-selection cautious",
        # 1 reintento rápido: cubre un corte momentáneo con MinIO. Si falló un TEST,
        # reintentar da lo mismo: hay que mirar el dato.
        retries=1,
        retry_delay=pendulum.duration(minutes=2),
    )

    dbt_gold = BashOperator(
        task_id="dbt_gold",
        bash_command=f"{DBT} --select path:models/gold",
        retries=1,
        retry_delay=pendulum.duration(minutes=2),
    )

    publicar_gold = PythonOperator(task_id="publicar_gold_en_postgres", python_callable=_publicar)

    preparar >> extraer >> dbt_silver >> dbt_gold >> publicar_gold
