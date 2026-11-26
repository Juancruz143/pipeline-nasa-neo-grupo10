-- Test propio: gold no puede perder ni inventar acercamientos.
-- La suma semanal de gold tiene que dar exactamente la cantidad de filas de silver.
-- (Que los tests de columnas pasen no garantiza que el group by no haya perdido filas.)
with g as (select sum(acercamientos) as total from {{ ref('fct_neo_semanal') }}),
     s as (select count(*)           as total from {{ ref('stg_neo_acercamientos') }})
select g.total as en_gold, s.total as en_silver
from g, s
where g.total <> s.total
