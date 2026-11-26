-- Orden / coherencia de FECHAS: la fecha del acercamiento tiene que ser el día del
-- instante exacto que informa la API (epoch_date_close_approach, UTC).
-- Si no coinciden, la fecha se cargó en otra columna o se corrió de día.
select acercamiento_sk, fecha, fecha_instante_api
from {{ ref('stg_neo_acercamientos') }}
where fecha_instante_api is not null
  and fecha <> fecha_instante_api
