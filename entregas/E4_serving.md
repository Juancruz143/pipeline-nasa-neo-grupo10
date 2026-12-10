# Entrega 4 · Serving, features y governance

Notebook: `NB06_semana14_serving_metabase_NASA_neo.ipynb` · Governance: [`governance.md`](governance.md)

## 1. Gold en PostgreSQL

La gold se publica en PostgreSQL **como tarea del DAG** (`publicar_gold_en_postgres`, la última), todos los días después de dbt. Nadie tiene que apretar un botón.

- Tabla: `grupo10.fct_neo_semanal` (base `warehouse`).
- **Repetible:** no agrega filas: vacía la tabla y la vuelve a llenar **en una sola transacción**. Correrla dos veces deja exactamente lo mismo (NB06, sección 2), y si algo falla a mitad de camino se deshace todo.
- **Por qué del lakehouse al warehouse:** DuckDB guarda la gold en un archivo que escribe un proceso por vez y no es un servidor. Metabase necesita una base siempre prendida, con usuarios y permisos, que responda rápido a muchas consultas. El lakehouse es la fábrica; el warehouse, la vidriera.

Consulta desde afuera de Python (Metabase → *SQL query*):
```sql
SELECT semana, acercamientos, pct_peligrosos, distancia_min_lunar
FROM grupo10.fct_neo_semanal ORDER BY semana DESC LIMIT 5;
```

## 2. Tablero en Metabase

Dashboard **"Asteroides cerca de la Tierra · NASA NeoWs"** en Metabase (colección **Grupo 10 NasaAsteroides**). Responde tres preguntas de negocio; todos los gráficos usan solo semanas completas (`semana_completa = true`), para no comparar semanas con días de menos:

| # | Pregunta | Dónde se responde | Decisión que ayuda a tomar |
|---|---|---|---|
| 1 | ¿Cuántos asteroides pasan cerca de la Tierra cada semana? ¿Está cambiando? | Línea de acercamientos por semana y barras de variación semanal (verde si subió, rojo si bajó) | Dimensionar el seguimiento: si sube la cantidad, hace falta más tiempo de observación |
| 2 | ¿Qué parte son de asteroides con órbita potencialmente peligrosa? | Barras apiladas por semana (peligrosa / no peligrosa) | Priorizar las semanas con más peligrosos |
| 3 | ¿Qué tan cerca pasó el más cercano de cada semana? | Barras en distancias lunares, con línea punteada en 1 (= la Luna) | Detectar semanas con acercamientos inusualmente cercanos |

Arriba, cuatro indicadores resumen el período: acercamientos registrados, promedio por semana, % con órbita peligrosa y el acercamiento más cercano (en distancias lunares). Abajo, una tarjeta de texto explica cómo leer el tablero (fuente y frecuencia de carga, por qué solo semanas completas, qué significa "órbita peligrosa" y qué es una distancia lunar).

Las consultas salen de la sección 3 del NB06 y están guardadas como preguntas en Metabase (base `warehouse`, tabla `grupo10.fct_neo_semanal` en PostgreSQL). Los indicadores y gráficos se recalculan cada vez que el DAG publica gold. El tablero no se versiona en el repositorio: estos gráficos reproducen lo que devuelven esas preguntas al 10/12/2026 (13 semanas completas, del 07/09 al 30/11).

![Acercamientos por semana](tablero/1_acercamientos_por_semana.png)

![Acercamientos por semana según su órbita](tablero/4_acercamientos_segun_orbita.png)

![Variación semanal de acercamientos](tablero/5_variacion_semanal.png)

![Acercamiento más cercano de cada semana](tablero/3_acercamiento_mas_cercano.png)

Lectura: 510 acercamientos en 13 semanas (39,2 por semana), entre 31 y 50 por semana y sin una tendencia clara: la variación alterna subas y bajas de hasta ±39 %. El 12 % son de asteroides con órbita peligrosa; la semana del 12/10 tuvo más (11 de 41). El acercamiento más cercano del período fue en la semana del 30/11, a 3,1 distancias lunares: ninguno pasó más cerca que la Luna.

## 3. Features

Modelo dbt **`fct_neo_features_diarias`** (gold, una fila por día), definido una sola vez, versionado y con tests. El DAG lo recalcula todos los días en `dbt_gold`.

| Feature | Qué es |
|---|---|
| `acercamientos_prom_7d` | Promedio de acercamientos por día en los últimos 7 días (incluido el día) |
| `variacion_vs_dia_anterior` | Acercamientos de hoy menos los de ayer |
| `peligrosos_ultimos_30d` | Acercamientos de asteroides con órbita peligrosa en los últimos 30 días |
| `distancia_min_lunar_7d` | El acercamiento más cercano de los últimos 7 días |
| `dias_en_ventana_7d` | Cuántos de esos 7 días tienen datos (avisa si la ventana está incompleta) |

**Sin fuga temporal:** el feature de un día usa solo ese día y los anteriores. Todas las ventanas son `RANGE BETWEEN ... PRECEDING AND CURRENT ROW`, por días de calendario. Un "promedio de la semana" para un miércoles usaría jueves a domingo, que todavía no ocurrieron: eso sería fuga. El test propio `assert_features_sin_fuga_temporal` recalcula el promedio usando solo días anteriores o iguales y lo compara con el modelo; lo probamos metiendo una fuga a propósito y falló.

**Reproducibles:** dependen solo de silver, que depende solo de bronze: recalcularlos da lo mismo.

## 4. Governance

Ver [`governance.md`](governance.md): identificación, origen y linaje, diccionario de datos, clasificación de sensibilidad, calidad y garantías, licencia y uso.
