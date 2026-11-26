# Entrega 3 · Orquestación con Airflow e integración continua

DAG: [`dags/pipeline_grupo10.py`](../dags/pipeline_grupo10.py) · CI: [`.github/workflows/ci.yml`](../.github/workflows/ci.yml)

## 1. Cómo levantar Airflow y dónde ver el DAG

En el servidor de la cátedra Airflow ya está corriendo: **https://airflow.nexoacademia.org** → DAG **`pipeline_grupo10`**.

El Airflow del servidor solo ve la carpeta `work/dags` de cada grupo (adentro de Airflow: `/opt/airflow/dags/grupo10`). Por eso todo lo que usa el DAG vive ahí. Para dejarlo listo, desde cero:

1. Clonar el repositorio en `work/` y crear `work/.env` con la API key (ver E1).
2. Correr una vez `NB05b_preparar_airflow_servidor.ipynb`: deja `dbt/` adentro de `dags/` (con un acceso directo en `work/`), genera `dags/.env` con las credenciales del grupo (copiadas de Jupyter, sin tipearlas) y ajusta permisos de lectura.
3. Si la cátedra lo pide para que Airflow tome cambios: entrar a jupyter.nexoacademia.org → *Start My Server*.
4. En Airflow: activar el interruptor de `pipeline_grupo10` y disparar con ▶.

## 2. Qué hace cada tarea y por qué está separada

```
preparar_entorno ─▶ extraer_api_a_bronze ─▶ dbt_bronze_silver ─▶ dbt_gold ─▶ publicar_gold_en_postgres
```

| Tarea | Qué hace | Por qué separada |
|---|---|---|
| `preparar_entorno` | El Airflow del servidor no tiene dbt ni deltalake: crea `/tmp/venv_grupo10` con `dags/requirements.txt` (si ya existe, no hace nada) | Una falla de instalación no se confunde con una falla de datos |
| `extraer_api_a_bronze` | Trae de la API el período de la corrida y lo escribe en bronze (`MERGE`) | Si falla la API, se reintenta solo esto, sin rehacer dbt |
| `dbt_bronze_silver` | Construye silver y corre **sus** tests | Un dato malo frena acá: gold y el tablero siguen mostrando lo último bueno |
| `dbt_gold` | Construye gold y features, y corre sus tests (incluida la conciliación con silver) | Un problema de agregación se distingue de uno del dato crudo |
| `publicar_gold_en_postgres` | Copia gold a PostgreSQL (vaciar y llenar en una transacción) | Si falla la conexión a PostgreSQL, se reintenta sin volver a llamar a la API |

Decisiones: `schedule="@daily"` (la NASA publica todos los días), `start_date` 01/09/2026 (inicio del histórico), `catchup=False` (al activarlo no dispara ~50 corridas que agotarían el cupo de la API), `max_active_runs=1` (dbt escribe un único archivo DuckDB). Nada pesado en el nivel superior del archivo: pandas, deltalake y dbt corren en el entorno propio, solo cuando la tarea se ejecuta. Credenciales en `dags/.env`, nunca en el DAG ni en los logs.

**Reintentos:**

| Dónde | Cuántos | Para qué falla |
|---|---|---|
| Adentro de la ingesta | 3 intentos (2 s, 4 s) | Cortes de segundos: *timeout*, 5xx |
| `default_args` | 2 reintentos cada 10 min | Caídas largas de la API o cupo (429) agotado |
| Tareas dbt y `preparar_entorno` | 1 reintento a los 2 min | Corte momentáneo con MinIO o con el repositorio de paquetes |

Los errores **permanentes** (API key inválida, pedido mal armado, formato de la API cambiado, período de backfill inválido) **no se reintentan**: la tarea termina con `AirflowFailException`. Reintentar es seguro porque **cada tarea es idempotente**: `MERGE` en bronze, dbt reconstruye, la publicación reemplaza el contenido en una transacción.

## 3. Cómo disparar un backfill

Las tareas **reciben su intervalo del contexto de la corrida** (`data_interval_start` / `data_interval_end`), nunca del reloj: la corrida "del 10/09" procesa el 10/09 aunque se ejecute hoy.

**Desde la interfaz:** ▶ (*Trigger DAG*) abre un formulario con **Desde** y **Hasta**. Por ejemplo, 2026-10-15 y 2026-10-23 → *Trigger*. Vacío = corrida normal.

**Resultado real** de ese backfill (XCom de `extraer_api_a_bronze`):

```
{'inicio': '2026-10-15', 'fin': '2026-10-23', 'extraidas': 60, 'descartadas': 0, 'insertadas': 25, 'actualizadas': 35}
```

Procesó exactamente ese período. Las 25 insertadas son los días que faltaban (las corridas del 22 y 23 habían fallado por un corte de internet del servidor); las 35 actualizadas son días que ya estaban y **no se duplicaron**.

**Desde la terminal del scheduler** (si se tiene acceso), el backfill estándar:
```bash
airflow dags backfill pipeline_grupo10 -s "2026-09-10T00:00:00-03:00" -e "2026-09-12T00:00:00-03:00"
```
(las fechas con hora y zona, porque el DAG está en hora de Córdoba).

**¿Y backfillear 2 años?** Serían ~730 corridas diarias: 730 pedidos a la API y 730 `dbt build`. Con `DEMO_KEY` se cortaría enseguida por el cupo (429); con key propia el límite es más alto pero finito. Por eso el formulario acepta **hasta 31 días por corrida**: se reprocesa en tramos (~5 pedidos y un solo `dbt build` por tramo), y `max_active_runs=1` evita que se pisen.

## 4. Qué verifica el CI y qué pasa si falla

GitHub Actions corre en cada push y cada pull request a `main`, con tres jobs en paralelo:

| Job | Qué verifica |
|---|---|
| `dags` | Instala Airflow 2.9.3 (la versión del servidor) e importa los DAGs como el scheduler (`ci/verificar_dags.py`) |
| `ingesta` | `pytest tests/`: incremental, idempotencia, reproceso sin duplicados, transitorios vs. permanentes, intervalo del contexto. Sin red ni lake |
| `dbt` | `dbt compile` (el SQL es válido) y `dbt build` con **todos los tests**, sobre una muestra sintética de bronze con el mismo esquema (`ci/generar_bronze_muestra.py`) |

**Si falla, bloquea:** la rama `main` tiene protección (*Settings → Branches → Require status checks to pass before merging*, con los tres jobs marcados). Un pull request con el CI en rojo no se puede mergear. Lo probamos: un error de sintaxis en el DAG hace fallar el job `dags`.
