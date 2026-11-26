{{ config(severity='warn') }}
-- Coherencia de NEGOCIO: la NASA llama "potencialmente peligroso" a un asteroide con
-- H <= 22 (unos 140 m o más). Uno peligroso con H > 22 es raro.
-- WARN y no ERROR: en los datos reales ya hay 1 caso. Avisa, pero no frena la publicación.
select id_asteroide, nombre, es_peligroso, magnitud_absoluta_h
from {{ ref('stg_neo_asteroides') }}
where es_peligroso and magnitud_absoluta_h > 22
