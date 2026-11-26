-- Test propio: una semana tiene entre 1 y 7 días con datos, y está "completa"
-- si y solo si tiene los 7. Si esto falla, la variación semanal del tablero miente.
select semana, dias_con_datos, semana_completa
from {{ ref('fct_neo_semanal') }}
where dias_con_datos not between 1 and 7
   or semana_completa <> (dias_con_datos = 7)
