{#
  Por defecto dbt arma el nombre del esquema como "<esquema del perfil>_<esquema del modelo>",
  por ejemplo default_silver. Con esta macro se usa tal cual: silver, gold, ref.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
