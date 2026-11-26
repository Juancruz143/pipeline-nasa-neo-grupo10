-- FORMATO del texto: el nombre de la NASA tiene una de estas formas
--   (2024 AB1)                 designación provisional
--   433 (2000 XY)              numerado
--   433 Eros (A898 PA)         numerado con nombre propio
-- Si llega otra cosa (un número, una fecha, un booleano), las columnas se invirtieron.
select id_asteroide, nombre_original
from {{ ref('stg_neo_asteroides') }}
where not regexp_full_match(nombre_original, '\(\d{4} [A-Z]{1,2}\d*\)')
  and not regexp_full_match(nombre_original, '\d+ \(\d{4} [A-Z]{1,2}\d*\)')
  and not regexp_full_match(nombre_original, '\d+ [A-Za-z].*')
