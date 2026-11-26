# Asteroides cerca de la Tierra · Pipeline de datos

**Ingeniería de Datos · LCD · UCA Rosario · 2026 · Grupo 10**

Pipeline completo sobre la API **NASA NeoWs** (*Near Earth Object Web Service*): todos los días trae los acercamientos de asteroides a la Tierra, los guarda en un lake, los limpia y agrega con dbt, y los publica en PostgreSQL para un tablero en Metabase.

```
API NASA NeoWs ─▶ bronze (Delta en MinIO) ─▶ silver (dbt) ─▶ gold (dbt) ─▶ PostgreSQL ─▶ Metabase
                  ingesta incremental         limpieza        agregado y    serving
                  e idempotente                               features
            └──────────────────── orquestado por Airflow (DAG pipeline_grupo10) ───────────────────┘
```

**Pregunta que responde:** *¿Cuántos asteroides pasan cerca de la Tierra cada semana, cuántos tienen órbita potencialmente peligrosa y qué tan cerca pasó el más cercano?*

## Estructura

| Carpeta / archivo | Qué es |
|---|---|
| `dags/pipeline_grupo10.py` | El DAG de Airflow (5 tareas) |
| `dags/ingesta_neo.py` | Ingesta: API → bronze. La usan el NB02 y el DAG |
| `dags/publicar_gold_neo.py` | Publicación: gold → PostgreSQL |
| `dags/dbt/` | Proyecto dbt: bronze, silver, gold, features y tests (`dbt/` en la raíz es un acceso directo) |
| `dags/requirements.txt` | Versiones exactas de las librerías (las usan Airflow y el CI) |
| `NB02` … `NB06` | Notebooks de cada etapa, con la explicación de cada decisión |
| `entorno.py` | Configuración del entorno (servidor de la cátedra o Docker local) |
| `tests/`, `ci/`, `.github/workflows/ci.yml` | Integración continua |
| `entregas/` | El README de cada entrega (E1 a E4) y la documentación de governance |

## Las entregas

| Entrega | Tema | Documento |
|---|---|---|
| E1 | Ingesta incremental e idempotente a bronze | [`entregas/E1_ingesta.md`](entregas/E1_ingesta.md) |
| E2 | Transformación con dbt y calidad | [`entregas/E2_dbt.md`](entregas/E2_dbt.md) |
| E3 | Orquestación con Airflow y CI | [`entregas/E3_airflow_ci.md`](entregas/E3_airflow_ci.md) |
| E4 | Serving, tablero, features y governance | [`entregas/E4_serving.md`](entregas/E4_serving.md) · [`entregas/governance.md`](entregas/governance.md) |

## Credenciales

No hay ninguna clave en este repositorio. Se leen de variables de entorno o de archivos `.env`, que están en el `.gitignore`:

- `.env` (junto a `entorno.py`): la API key de la NASA para los notebooks (`NASA_API_KEY=...`).
- `dags/.env`: credenciales del grupo para Airflow. Lo genera el notebook `NB05b` copiándolas desde Jupyter, sin tipearlas.
