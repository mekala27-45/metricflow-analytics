{#
  The date the models treat as today. The synthetic data stops at
  metricflow_end_date, so using current_date would mark every user as churned
  once that date is in the past. Override with --vars '{as_of_date: ...}'.
#}
{% macro as_of_date() -%}
    cast('{{ var("as_of_date", var("metricflow_end_date")) }}' as date)
{%- endmacro %}
