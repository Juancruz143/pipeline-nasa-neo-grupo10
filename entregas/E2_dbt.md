# Entrega 2 · Transformación con dbt y calidad de datos

Proyecto dbt en [`dags/dbt/`](../dags/dbt) (en la raíz, `dbt/` es un acceso directo). Corre sobre DuckDB y **lee directamente la tabla Delta de bronze** de la E1 (`delta_scan` sobre MinIO), no un CSV ni un seed.

```
bronze                silver                                   gold
brz_neo_feed  ──┬──▶  stg_neo_acercamientos  (hechos)   ──┬──▶  fct_neo_semanal          (una fila por semana)
 (tabla Delta)  └──▶  stg_neo_asteroides     (catálogo)  ──┴──▶  fct_neo_features_diarias (una fila por día, E4)
```

## 1. Cómo correr el build

En Jupyter: `NB04_semana08_dbt_silver_gold_NASA_neo.ipynb` → *Restart Kernel and Run All Cells*. O desde una terminal:

```bash
cd dbt && dbt build --profiles-dir .
```

`dbt build` construye en orden de dependencias y corre los tests. Si falla un test de silver, gold no se construye. La documentación y el linaje: `dbt docs generate --static` → `target/static_index.html`.

## 2. Qué limpia silver

Cada regla sale de algo que encontramos explorando el dato (NB03, sección 3):

| Hallazgo en el dato crudo (datos al 19/10) | Decisión en silver |
|---|---|
| `fecha` e `ingestado_en` llegan como texto (`str`) | Se castean a `date` y `timestamptz` |
| Ningún día sin datos ni nulos, pero puede pasar | No se inventan datos; gold marca las semanas incompletas (`semana_completa`) |
| 0 duplicados `(id, fecha)`, pero un backfill vuelve a escribir días | Dedup por `(id, fecha)` quedándose con el `ingestado_en` más reciente (en los datos se ve: el 20/10 se reingirieron días desde el 05/09) |
| 0 distancias/velocidades ≤ 0 (velocidad 1,36–40,46 km/s; distancia 4,7–194,1 distancias lunares) | Se descartan las imposibles y tests de rango lo vigilan |
| El cociente diámetro máx/mín es **siempre 2,2361**: el diámetro es una estimación a partir del brillo, no una medición | Se expone como rango y punto medio, en metros, con nombre `diametro_estimado_*` |
| `es_peligroso` describe la **órbita**, no el acercamiento (31 de 256 acercamientos; los peligrosos pasaron más lejos que el más cercano de los no peligrosos) | Pasa al catálogo `stg_neo_asteroides` y se documenta como propiedad de la órbita |
| Campos útiles solo en el JSON: siempre `Earth`, 1 acercamiento por objeto, 13 en la lista Sentry, brillo H 17,4–29,6 | Silver extrae `magnitud_absoluta_h`, `en_lista_sentry`, `cuerpo_orbitado` y la URL del JPL |
| 234 nombres entre paréntesis, `(2014 DV110)`, y 22 numerados, `186822 (2004 FE31)` | Se limpian solo los envueltos en paréntesis (`nombre`); se conserva `nombre_original` |

Grano: `stg_neo_acercamientos` = un acercamiento `(id_asteroide, fecha)`; `stg_neo_asteroides` = un asteroide.

## 3. Qué pregunta responde gold

> **¿Cuántos asteroides pasan cerca de la Tierra cada semana, cuántos tienen órbita potencialmente peligrosa y qué tan cerca pasó el más cercano?**

`fct_neo_semanal` tiene una fila por semana (8 filas contra 256 de silver al 19/10: está agregada).

## 4. Tests propios

Además de `unique` / `not_null` en las claves, `relationships` entre hechos y catálogo, y `accepted_values` (warn) para el cuerpo orbitado:

| Test | Qué problema real detecta |
|---|---|
| `en_rango` (test **genérico propio**, `tests/generic/en_rango.sql`) en velocidad 0,1–100 km/s | Velocidades positivas pero absurdas: el filtro de silver no las saca, el test sí |
| `en_rango` en distancia hasta ~0,5 UA (74,8 M km) | Valores fuera del alcance del feed (cambio en la API o error de unidades). Con datos reales el máximo fue 194,1 distancias lunares, justo debajo |
| `en_rango` en brillo H 5–40 | Magnitudes imposibles (error de parseo) |
| `assert_diametro_minimo_no_supera_maximo` | Rango de tamaño invertido |
| `assert_gold_concilia_con_silver` | Que la agregación semanal pierda o invente acercamientos |
| `assert_peligrosos_no_superan_total` | Las partes no pueden superar al todo |
| `assert_semana_completa_coherente` | Que la marca de semana completa no coincida con los días cargados |

**Demo de un test fallando:** `dbt build --vars '{inyectar_dato_malo: true}'` agrega un acercamiento a 500 km/s; falla `en_rango` de velocidad y gold no se construye (NB04, sección 6).
