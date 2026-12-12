{#
  Use the schema set in dbt_project.yml as is (staging, intermediate, marts,
  advanced, seeds). By default dbt prefixes it with the target schema, which
  gives main_marts and so on. The ML pipeline and the dashboards query the
  plain names.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
