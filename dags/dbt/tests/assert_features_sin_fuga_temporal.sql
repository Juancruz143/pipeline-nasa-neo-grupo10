-- Test propio: el promedio móvil de 7 días NO usa información del futuro.
-- Se recalcula cada valor desde silver, usando a propósito SOLO días <= la fecha del feature,
-- y se compara con lo que guardó el modelo. Si el modelo hubiera mirado días posteriores,
-- los números no coincidirían y el test fallaría.
with diario as (
    select fecha, count(*) as acercamientos
    from {{ ref('stg_neo_acercamientos') }}
    group by fecha
),
recalculado as (
    select f.fecha,
           f.acercamientos_prom_7d                              as en_modelo,
           (select round(avg(d.acercamientos), 2)
            from diario d
            where d.fecha between f.fecha - interval 6 days and f.fecha)  as solo_pasado
    from {{ ref('fct_neo_features_diarias') }} f
)
select * from recalculado
where abs(en_modelo - solo_pasado) > 0.001
