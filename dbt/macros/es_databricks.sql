{#
  Verdadero cuando dbt corre con el target aws (Databricks).
  Va en un macro para que sqlfluff, que no conoce `target`, pueda simularlo
  (ver [sqlfluff:templater:jinja:macros] en .sqlfluff).
#}

{% macro es_databricks() %}
    {{ return(target.type == 'databricks') }}
{% endmacro %}
