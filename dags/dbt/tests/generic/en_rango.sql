{#
  Test genérico propio: falla si algún valor de la columna queda fuera de [minimo, maximo].
  Los nulos no se evalúan (para eso está not_null).
  Uso en el .yml:
      tests:
        - en_rango: {minimo: 0, maximo: 100}
#}
{% test en_rango(model, column_name, minimo, maximo) %}
select {{ column_name }} as valor_fuera_de_rango
from {{ model }}
where {{ column_name }} is not null
  and ({{ column_name }} < {{ minimo }} or {{ column_name }} > {{ maximo }})
{% endtest %}
