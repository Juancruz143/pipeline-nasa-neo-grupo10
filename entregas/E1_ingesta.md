# Entrega 1 · Ingesta idempotente hacia bronze

Fuente: **NASA NeoWs, endpoint `/feed`** (`https://api.nasa.gov/neo/rest/v1/feed`). Cada registro es un **acercamiento** de un asteroide a la Tierra en una fecha. Destino: tabla Delta `s3://grupo10/bronze/neo_feed` en MinIO. Clave natural: `(id, fecha)`.

Código: [`dags/ingesta_neo.py`](../dags/ingesta_neo.py) (explicado paso a paso en `NB02_semana04_bronze_NASA_neo.ipynb`).

## 1. Cómo correrlo

En el Jupyter del servidor (`jupyter.nexoacademia.org`), desde cero:

1. Clonar este repositorio en `work/`.
2. Cargar la API key de la NASA (gratis en https://api.nasa.gov) en `work/.env`, una línea: `NASA_API_KEY=la_clave`. No se escribe en ningún notebook.
3. Abrir `NB02_semana04_bronze_NASA_neo.ipynb` → *Kernel → Restart Kernel and Run All Cells*.

La sección 5 corre la ingesta y la sección 6 la corre **otra vez** para mostrar que no agrega nada (demo de idempotencia). En producción la misma función la corre el DAG de Airflow todos los días.

## 2. Watermark: qué campo y por qué

**Watermark = la máxima `fecha` presente en bronze.** La próxima corrida le pide a la API desde el día siguiente hasta **ayer** (`start_date` y `end_date` son parámetros del pedido: la API nunca nos manda lo que ya tenemos).

- Se **deriva de los datos** ya escritos, no de un archivo aparte que podría desincronizarse.
- Primera corrida (tabla inexistente): arranca en `2026-09-01`.
- Solo se piden **días cerrados** (hasta ayer): el feed también devuelve días futuros, que la NASA todavía recalcula.
- El endpoint acepta hasta 7 días por pedido: se pide en ventanas de 7 días y **cada ventana se escribe antes de pedir la siguiente**. Si la ventana 3 falla, las 1 y 2 ya quedaron guardadas y la próxima corrida retoma desde la 3. Nunca se saltea una ventana.

**Idempotencia.** En la corrida normal la da el watermark: la segunda corrida no le pide nada a la API. Además, la escritura es un `MERGE` por `(id, fecha)` (inserta lo que falta, actualiza lo que ya estaba), así que reprocesar a propósito un período —un backfill, un reintento a mitad de camino— **no duplica**. No se usa `overwrite`: pisaría toda la tabla.

## 3. Manejo de errores

Se mira el **código de estado antes de parsear** y la **forma del JSON** después. Las fallas se clasifican en dos tipos:

| Situación | Tipo | Qué hace |
|---|---|---|
| No responde / más de 30 s (*timeout*) / error de conexión | Transitoria | Reintenta: 3 intentos en total, esperando 2 s y 4 s |
| Error 5xx de la NASA | Transitoria | Reintenta igual |
| 429 (límite de pedidos) | Transitoria | Reintenta; si sigue, corta con error. En Airflow, el reintento de la tarea (10 min después) es el que lo resuelve |
| 401 / 403 (API key inválida) | **Permanente** | Corta en el primer intento con un mensaje claro |
| Otro 4xx | **Permanente** | Corta en el primer intento |
| 200 pero no es JSON, o falta `near_earth_objects` | **Permanente** | Corta: cambió el formato de la API |
| Fila sin `id` o sin `fecha` | Dato raro | Se descarta esa fila (queda en el log); el resto entra |
| Distancia/velocidad ≤ 0 | Dato raro de negocio | Entra a bronze tal cual; lo filtra silver (E2) |

Los reintentos son pocos y con espera creciente: infinitos esconderían un problema real. La sección 7 del NB02 y los tests de `tests/test_ingesta.py` prueban cada caso con una API simulada.

## Limitaciones conocidas

- **Altas tardías:** si la NASA agrega un asteroide en una fecha ya cargada, la corrida normal no lo ve. Se incorpora reprocesando el período (backfill); el `MERGE` lo suma sin duplicar.
- **Límite de pedidos:** con `DEMO_KEY` el cupo es muy bajo (del orden de 30 por hora y 50 por día; conviene verificarlo en api.nasa.gov). Con key propia es mucho más alto.
