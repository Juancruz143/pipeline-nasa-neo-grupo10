{#
  Test genérico propio: coherencia ARITMÉTICA entre columnas.
  Falla si la columna se aleja más de tolerancia (relativa) del valor de expresion.
  Sirve para detectar columnas del MISMO TIPO invertidas: cada valor es un número
  válido, la ingesta no lo ve, pero la cuenta entre columnas deja de cerrar.
  Uso en el .yml:
      - coherente_con: {expresion: "velocidad_km_s * 3600", tolerancia: 0.02}
#}
{% test coherente_con(model, column_name, expresion, tolerancia=0.02) %}
select {{ column_name }} as valor, {{ expresion }} as esperado
from {{ model }}
where {{ column_name }} is not null
  and ({{ expresion }}) is not null
  and abs({{ column_name }} - ({{ expresion }})) > {{ tolerancia }} * abs({{ expresion }})
{% endtest %}
