-- Gold · FEATURES: variables derivadas por día, que un modelo podría usar para predecir.
-- Grano: una fila por día con datos (fecha).
--
-- Regla de oro (sin fuga temporal): el feature de un día usa SOLO información de ese día
-- o de días anteriores. Nunca del futuro. Por eso todas las ventanas son
-- "desde N días antes HASTA el día actual" (PRECEDING ... CURRENT ROW), jamás FOLLOWING.
--
-- Ventanas por CALENDARIO (RANGE ... INTERVAL), no por cantidad de filas: si falta un día
-- en bronze, la ventana de 7 días sigue siendo de 7 días de calendario, y la columna
-- dias_en_ventana_7d avisa cuántos de esos días tienen datos.
with diario as (
    select
        a.fecha,
        count(*)                                    as acercamientos,
        count(*) filter (where d.es_peligroso)      as acercamientos_peligrosos,
        min(a.distancia_lunar)                      as distancia_min_lunar,
        avg(a.velocidad_km_s)                       as velocidad_prom_km_s
    from {{ ref('stg_neo_acercamientos') }} a
    left join {{ ref('stg_neo_asteroides') }} d using (id_asteroide)
    group by a.fecha
),

ventanas as (
    select
        *,
        count(*)                    over w7  as dias_en_ventana_7d,
        avg(acercamientos)          over w7  as acercamientos_prom_7d,
        sum(acercamientos_peligrosos) over w30 as peligrosos_ultimos_30d,
        min(distancia_min_lunar)    over w7  as distancia_min_lunar_7d
    from diario
    window
        w7  as (order by fecha range between interval 6 days preceding and current row),
        w30 as (order by fecha range between interval 29 days preceding and current row)
),

ayer as (
    select fecha + interval 1 day as fecha, acercamientos as acercamientos_dia_anterior
    from diario
)

select
    v.fecha,
    v.acercamientos,
    v.acercamientos_peligrosos,
    v.dias_en_ventana_7d,
    round(v.acercamientos_prom_7d, 2)                          as acercamientos_prom_7d,
    y.acercamientos_dia_anterior,
    v.acercamientos - y.acercamientos_dia_anterior             as variacion_vs_dia_anterior,
    v.peligrosos_ultimos_30d,
    round(v.distancia_min_lunar_7d, 2)                         as distancia_min_lunar_7d,
    round(v.velocidad_prom_km_s, 2)                            as velocidad_prom_km_s
from ventanas v
left join ayer y on y.fecha = v.fecha
