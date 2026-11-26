-- Gold: tabla lista para el tablero (Metabase).
-- Pregunta que responde: "¿Cuántos asteroides pasan cerca de la Tierra cada semana,
-- cuántos de ellos tienen órbita potencialmente peligrosa, y qué tan cerca pasó el más cercano?"
-- Grano: una fila por semana (lunes a domingo). Silver tiene una fila por acercamiento,
-- así que gold tiene muchas menos filas: está agregada.
--
-- 'semana_completa' marca si la semana tiene los 7 días cargados: la primera y la última
-- semana suelen estar incompletas y comparar contra ellas distorsiona la variación.
with acercamientos as (
    select
        cast(date_trunc('week', a.fecha) as date)  as semana,
        a.fecha,
        a.id_asteroide,
        a.distancia_lunar,
        a.velocidad_km_s,
        d.es_peligroso
    from {{ ref('stg_neo_acercamientos') }} a
    left join {{ ref('stg_neo_asteroides') }} d using (id_asteroide)
),

semanal as (
    select
        semana,
        extract(year from semana)                       as anio,
        extract(week from semana)                       as semana_del_anio,
        count(distinct fecha)                           as dias_con_datos,
        count(distinct fecha) = 7                       as semana_completa,
        count(*)                                        as acercamientos,
        count(distinct id_asteroide)                    as asteroides_distintos,
        count(*) filter (where es_peligroso)            as acercamientos_de_peligrosos,
        round(min(distancia_lunar), 2)                  as distancia_min_lunar,
        round(avg(distancia_lunar), 2)                  as distancia_prom_lunar,
        round(avg(velocidad_km_s), 2)                   as velocidad_prom_km_s
    from acercamientos
    group by semana
),

con_previo as (
    select *,
        lag(acercamientos) over (order by semana)       as acercamientos_previo
    from semanal
)

select
    semana,
    anio,
    semana_del_anio,
    dias_con_datos,
    semana_completa,
    acercamientos,
    acercamientos_previo,
    case when acercamientos_previo is null or acercamientos_previo = 0 then null
         else round((acercamientos - acercamientos_previo) * 100.0 / acercamientos_previo, 2)
    end                                                 as var_pct_semanal,
    asteroides_distintos,
    acercamientos_de_peligrosos,
    round(acercamientos_de_peligrosos * 100.0 / acercamientos, 1) as pct_peligrosos,
    distancia_min_lunar,
    distancia_prom_lunar,
    velocidad_prom_km_s
from con_previo
