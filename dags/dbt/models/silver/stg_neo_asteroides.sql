-- Silver · CATÁLOGO: un asteroide.
-- Grano: id_asteroide.
--
-- Por qué un modelo aparte: nombre, órbita peligrosa, brillo y tamaño estimado son
-- propiedades del asteroide, no del acercamiento. Si quedaran en la tabla de hechos
-- se repetirían en cada acercamiento y podrían contradecirse entre filas.
--
-- Decisiones (ver NB03):
--   * Se toma la versión más reciente de cada asteroide (ingestado_en más nuevo).
--   * El nombre llega entre paréntesis, "(2001 UP)": se limpia y se guarda el original.
--   * El diámetro NO es una medición: la NASA lo estima a partir del brillo
--     (absolute_magnitude_h) con un rango de reflectividades. Se expone como rango
--     (mín-máx) y como punto medio, siempre aclarado como "estimado".
--   * is_sentry_object y absolute_magnitude_h solo existían dentro del JSON crudo.
with base as (
    select
        cast(id as varchar)                                                     as id_asteroide,
        cast(nombre as varchar)                                                 as nombre_original,
        cast(es_peligroso as boolean)                                           as es_peligroso,
        cast(json_extract_string(raw, '$.is_sentry_object') as boolean)         as en_lista_sentry,
        cast(json_extract_string(raw, '$.absolute_magnitude_h') as double)      as magnitud_absoluta_h,
        cast(diametro_min_km as double)                                         as diametro_min_km,
        cast(diametro_max_km as double)                                         as diametro_max_km,
        json_extract_string(raw, '$.nasa_jpl_url')                              as url_jpl,
        cast(ingestado_en as timestamptz)                                       as ingestado_en
    from {{ ref('brz_neo_feed') }}
    where id is not null
),

ultima_version as (
    select *,
        row_number() over (partition by id_asteroide order by ingestado_en desc) as rn
    from base
)

select
    id_asteroide,
    trim(regexp_replace(nombre_original, '^\((.*)\)$', '\1'))  as nombre,
    nombre_original,
    es_peligroso,
    en_lista_sentry,
    magnitud_absoluta_h,
    diametro_min_km * 1000                                    as diametro_estimado_min_m,
    diametro_max_km * 1000                                    as diametro_estimado_max_m,
    (diametro_min_km + diametro_max_km) / 2 * 1000            as diametro_estimado_medio_m,
    url_jpl,
    ingestado_en                                              as actualizado_en
from ultima_version
where rn = 1
