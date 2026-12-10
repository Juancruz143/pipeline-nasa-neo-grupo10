# Governance del dataset · Acercamientos de asteroides (NASA NeoWs)

**Grupo 10 · Ingeniería de Datos · LCD · UCA Rosario · 2026**

> Los puntos marcados con ⚠️ no los pudimos confirmar en una fuente primaria y conviene verificarlos antes de la entrega.

## 1. Identificación

| | |
|---|---|
| Nombre | Acercamientos de asteroides a la Tierra (NASA NeoWs) |
| Descripción | Cada día, los asteroides que pasan cerca de la Tierra: cuándo, a qué distancia y velocidad, su tamaño estimado y si su órbita es potencialmente peligrosa |
| Responsable | **Lucía Formenti** (Grupo 10), responde las consultas sobre el dataset. Equipo: Franco Do Brito y Juan Cruz Montero |
| Para qué se usa | Tablero semanal de acercamientos y features para modelos de pronóstico (proyecto académico) |
| Frecuencia de actualización | Diaria (DAG `pipeline_grupo10`, `@daily`) |
| Período cubierto | Desde el 01/09/2026 en adelante |
| Ubicación | Bronze: `s3://grupo10/bronze/neo_feed` (Delta, MinIO) · Silver y gold: DuckDB (dbt) · Serving: PostgreSQL `warehouse`, esquema `grupo10` |

## 2. Origen y linaje

**Origen:** API pública NASA NeoWs, endpoint `/feed` (`https://api.nasa.gov/neo/rest/v1/feed`), con API key gratuita. Los datos de NeoWs provienen de las bases de cuerpos menores del JPL / CNEOS de la NASA ⚠️.

```
API NeoWs /feed ─▶ ingesta_neo.py ─▶ brz_neo_feed ─▶ stg_neo_acercamientos ─┬─▶ fct_neo_semanal ─▶ PostgreSQL ─▶ Metabase
   (diario)        MERGE (id,fecha)   bronze Delta   stg_neo_asteroides ─────┴─▶ fct_neo_features_diarias
```

- **Ingesta:** incremental por fecha (watermark = máxima `fecha` en bronze), solo días cerrados, en ventanas de 7 días. Detalle en `entregas/E1_ingesta.md`.
- **Transformación:** dbt. Silver limpia y tipa; gold agrega por semana y calcula features. El linaje completo se genera con `dbt docs generate` (grafo de linaje).
- **Trazabilidad:** bronze guarda el JSON original de cada objeto (`raw`) y el momento de ingesta (`ingestado_en`); Delta guarda el historial de versiones (*time travel*).

## 3. Diccionario de datos

### `stg_neo_acercamientos` — un acercamiento de un asteroide a la Tierra en un día

| Campo | Tipo | Significado |
|---|---|---|
| `acercamiento_sk` | texto | Identificador único del acercamiento: id del asteroide + fecha |
| `id_asteroide` | texto | Identificador del asteroide en la base de la NASA |
| `fecha` | fecha | Día del acercamiento |
| `velocidad_km_s` | número | Velocidad del asteroide relativa a la Tierra, en km/s |
| `distancia_km` | número | Distancia mínima a la Tierra en ese acercamiento, en km |
| `distancia_lunar` | número | La misma distancia en distancias Tierra-Luna (1 = 384.400 km) |
| `cuerpo_orbitado` | texto | Cuerpo al que se acerca (siempre `Earth` en este dataset) |
| `ingestado_en` | fecha y hora | Cuándo se ingirió esa versión del dato (UTC) |

### `stg_neo_asteroides` — un asteroide

| Campo | Tipo | Significado |
|---|---|---|
| `id_asteroide` | texto | Identificador del asteroide en la base de la NASA |
| `nombre` | texto | Designación limpia, por ejemplo `2001 UP` |
| `nombre_original` | texto | Designación tal como la manda la API, `(2001 UP)` |
| `es_peligroso` | sí/no | Si la NASA clasifica su **órbita** como potencialmente peligrosa. No describe un acercamiento puntual |
| `en_lista_sentry` | sí/no | Si está en Sentry, el seguimiento de la NASA de objetos con probabilidad de impacto no nula |
| `magnitud_absoluta_h` | número | Brillo intrínseco; cuanto menor, más grande el objeto |
| `diametro_estimado_min_m` / `_max_m` / `_medio_m` | número | Diámetro **estimado** a partir del brillo (no medido), en metros |
| `url_jpl` | texto | Ficha del asteroide en el sitio del JPL |

### `fct_neo_semanal` — una semana (lunes a domingo)

| Campo | Significado |
|---|---|
| `semana` | Lunes de la semana |
| `dias_con_datos` / `semana_completa` | Días cargados (1 a 7) y si están los 7. Solo las semanas completas son comparables |
| `acercamientos` | Acercamientos de asteroides en la semana |
| `acercamientos_previo` / `var_pct_semanal` | Los de la semana anterior y la variación porcentual |
| `asteroides_distintos` | Asteroides distintos que se acercaron |
| `acercamientos_de_peligrosos` / `pct_peligrosos` | Cuántos y qué porcentaje fueron de asteroides con órbita peligrosa |
| `distancia_min_lunar` / `distancia_prom_lunar` | El más cercano y el promedio, en distancias lunares |
| `velocidad_prom_km_s` | Velocidad relativa promedio |

### `fct_neo_features_diarias` — un día

Ver la tabla de features en `entregas/E4_serving.md`. Todas se calculan con ese día y los anteriores (sin fuga temporal).

## 4. Clasificación de sensibilidad

**Pública / sin datos personales.**

- No contiene información de personas: solo objetos astronómicos (identificadores, órbitas, distancias, tamaños).
- La fuente es pública y abierta.
- Lo único sensible del proyecto **no es el dato sino el acceso**: la API key de la NASA y las credenciales de MinIO y PostgreSQL del grupo. Están en archivos `.env` excluidos del repositorio (`.gitignore`), nunca en el código ni en los logs.
- Riesgo de interpretación: `es_peligroso` puede leerse como "este acercamiento fue peligroso". Está documentado en el diccionario y en el tablero como propiedad de la órbita.

## 5. Calidad y garantías

**Lo que se verifica automáticamente** (tests de dbt, en cada corrida del DAG y en el CI):
- Claves únicas y no nulas; cada acercamiento tiene su asteroide en el catálogo.
- Rangos físicos: velocidad 0,1–100 km/s, distancia hasta ~0,5 UA, brillo H 5–40, diámetro mínimo ≤ máximo.
- Gold concilia con silver (no pierde ni inventa acercamientos); las partes no superan al todo; la marca de semana completa es coherente.
- Features sin fuga temporal.

**Huecos y limitaciones conocidas:**
- **Días faltantes:** si una corrida falla (por ejemplo, el corte de internet del servidor el 22 y 23/10/2026), esos días faltan hasta que se reprocesan con un backfill. Gold marca las semanas incompletas y los features informan `dias_en_ventana_7d`.
- **Altas tardías:** la NASA puede agregar asteroides en fechas ya cargadas; se incorporan solo al reprocesar el período.
- **Recalculos:** la NASA ajusta órbitas; los acercamientos futuros no se cargan, y silver se queda con la versión más reciente de cada dato.
- **Diámetro estimado:** no es una medición; el rango máx/mín es fijo (cociente 2,236).
- **Cobertura:** el feed lista acercamientos de hasta ~0,5 UA ⚠️; los más lejanos no están.
- **Cupo de la API:** con `DEMO_KEY` el límite es muy bajo; con key propia, del orden de 1.000 pedidos por hora ⚠️.

## 6. Licencia y uso

- Los datos de la NASA en general no tienen derechos de autor en EE. UU. y pueden usarse libremente, citando la fuente ⚠️ (verificar los términos de uso de api.nasa.gov).
- **Cita sugerida:** *"Datos: NASA NeoWs (Near Earth Object Web Service), api.nasa.gov"*.
- **Uso de este dataset derivado:** académico. No es una fuente oficial de alertas de impacto; para eso están los servicios de la NASA (CNEOS / Sentry).
- **Cómo usarlo otro grupo:** leer `grupo10.fct_neo_semanal` en PostgreSQL (o las tablas de dbt) con este diccionario; ante dudas, consultar al responsable.
