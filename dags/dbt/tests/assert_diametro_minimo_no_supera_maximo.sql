-- Test propio del dominio: el diámetro estimado es un RANGO (mínimo-máximo).
-- Si el mínimo supera al máximo, el rango está invertido y el tamaño mostrado es basura.
-- Devuelve las filas que rompen la regla: el test pasa si no devuelve ninguna.
select id_asteroide, diametro_estimado_min_m, diametro_estimado_max_m
from {{ ref('stg_neo_asteroides') }}
where diametro_estimado_min_m > diametro_estimado_max_m
