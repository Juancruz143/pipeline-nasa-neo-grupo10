-- Capa bronze: lectura directa de la tabla Delta que escribe la ingesta (NB02 / DAG).
-- No transforma nada: expone el dato crudo tal como está en el lake.
-- delta_scan lee la versión ACTUAL de la tabla (respeta el log de Delta).
--
-- En el CI (GitHub Actions) no hay lake: se lee una muestra en Parquet con el mismo
-- esquema, que arma ci/generar_bronze_muestra.py.  dbt build --vars '{ci: true}'
{% if var('ci', false) %}
select * from read_parquet('{{ var("bronze_muestra_ci", "../../ci/bronze_muestra.parquet") }}')
{% else %}
select *
from delta_scan('{{ var("bronze_neo_path") }}')
{% endif %}

{% if var('inyectar_dato_malo', false) %}
-- DEMO E2 (apagado por defecto): un acercamiento a 500 km/s. Es positivo, así que
-- pasa el filtro de silver, pero es físicamente absurdo: el test de rango lo detecta.
union all
select '2026-09-02', '9999999', '(DEMO dato malo)', false, 0.1, 0.2,
       500.0, 1000000.0, '{}', '2099-01-01T00:00:00+00:00'
{% endif %}
