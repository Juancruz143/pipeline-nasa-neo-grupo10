-- Silver · HECHOS: un acercamiento de un asteroide a la Tierra en una fecha.
-- Grano: (id_asteroide, fecha).
--
-- Problemas del dato crudo que resuelve (ver exploración en el NB03):
--   1. Tipos: fecha e ingestado_en llegan como texto -> date y timestamptz.
--   2. Valores imposibles: distancia o velocidad nulas o <= 0 -> se descarta la fila.
--   3. Re-ingestas: si un (id, fecha) se escribió más de una vez (backfill),
--      se queda la versión con ingestado_en más reciente (la última estimación de la NASA).
--   4. Campos que solo estaban en el JSON crudo: cuerpo orbitado.
-- Los atributos del ASTEROIDE (nombre, órbita peligrosa, tamaño) no van acá:
-- viven en stg_neo_asteroides, porque no cambian de un acercamiento a otro.
with base as (
    select
        cast(id as varchar)                 as id_asteroide,
        cast(fecha as date)                 as fecha,
        cast(velocidad_km_s as double)      as velocidad_km_s,
        cast(distancia_km as double)        as distancia_km,
        json_extract_string(raw, '$.close_approach_data[0].orbiting_body') as cuerpo_orbitado,
        -- Columnas de CONTROL: la API manda la misma medida en otras unidades.
        -- No se usan en gold; sirven para los tests de coherencia (ver _silver.yml).
        cast(json_extract_string(raw, '$.close_approach_data[0].miss_distance.lunar') as double)
                                            as distancia_lunar_api,
        cast(json_extract_string(raw, '$.close_approach_data[0].relative_velocity.kilometers_per_hour') as double)
                                            as velocidad_km_h_api,
        cast(make_timestamp(cast(json_extract_string(raw, '$.close_approach_data[0].epoch_date_close_approach') as bigint) * 1000) as date)
                                            as fecha_instante_api,
        cast(ingestado_en as timestamptz)   as ingestado_en
    from {{ ref('brz_neo_feed') }}
    where id is not null
      and fecha is not null
      and distancia_km > 0      -- también descarta nulos (null > 0 no es verdadero)
      and velocidad_km_s > 0
),

dedup as (
    select *,
        row_number() over (partition by id_asteroide, fecha order by ingestado_en desc) as rn
    from base
)

select
    id_asteroide || '-' || cast(fecha as varchar)   as acercamiento_sk,
    id_asteroide,
    fecha,
    velocidad_km_s,
    distancia_km,
    distancia_km / 384400.0                         as distancia_lunar,   -- 1 distancia Tierra-Luna ≈ 384.400 km
    cuerpo_orbitado,
    distancia_lunar_api,
    velocidad_km_h_api,
    fecha_instante_api,
    ingestado_en
from dedup
where rn = 1
