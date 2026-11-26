-- Coherencia ARITMÉTICA: el diámetro sale del brillo (magnitud absoluta H):
--   D_max (km) = 1329 / raíz(0,05) × 10^(-H/5)
-- Si se invierten H y otra columna numérica, la cuenta deja de cerrar. Tolerancia 2 %.
with c as (
    select id_asteroide, magnitud_absoluta_h, diametro_estimado_max_m,
           1329000 / sqrt(0.05) * power(10, -magnitud_absoluta_h / 5) as esperado_m
    from {{ ref('stg_neo_asteroides') }}
    where magnitud_absoluta_h is not null and diametro_estimado_max_m is not null
)
select * from c
where abs(diametro_estimado_max_m - esperado_m) > 0.02 * esperado_m
