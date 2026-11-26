-- Coherencia ARITMÉTICA: la NASA estima el diámetro con dos albedos (0,25 y 0,05),
-- así que máximo / mínimo = raíz(0,25 / 0,05) = 2,2360680 en TODOS los asteroides
-- (verificado en los datos reales). Tolerancia 2 %.
select id_asteroide, diametro_estimado_min_m, diametro_estimado_max_m
from {{ ref('stg_neo_asteroides') }}
where diametro_estimado_min_m > 0
  and abs(diametro_estimado_max_m - diametro_estimado_min_m * 2.2360680)
      > 0.02 * diametro_estimado_min_m * 2.2360680
