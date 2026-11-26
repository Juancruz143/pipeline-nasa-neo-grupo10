-- Test propio: en una semana no puede haber más acercamientos de asteroides
-- peligrosos que acercamientos en total (las partes no pueden superar al todo).
select semana, acercamientos, acercamientos_de_peligrosos
from {{ ref('fct_neo_semanal') }}
where acercamientos_de_peligrosos > acercamientos
