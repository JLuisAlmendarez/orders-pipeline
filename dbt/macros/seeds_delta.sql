{#
  Recarga de seeds para tablas Delta sin DROP TABLE.

  Por defecto, dbt-spark recarga un seed con DROP TABLE + CREATE TABLE.
  Con SeaweedFS eso falla: al borrar la tabla queda una carpeta _delta_log vacía
  que SeaweedFS limpia hasta 2 minutos después, y Delta se niega a crear la tabla
  sobre una carpeta que no está vacía (DELTA_CREATE_TABLE_WITH_NON_EMPTY_LOCATION).

  Delta permite CREATE OR REPLACE TABLE, que reemplaza la tabla en su lugar,
  sin borrar la carpeta. Estas dos macros reemplazan a las de dbt-spark solo para tablas Delta.
#}

{% macro spark__reset_csv_table(model, full_refresh, old_relation, agate_table) %}
    {% if old_relation and config.get('file_format', 'parquet') != 'delta' %}
        {{ adapter.drop_relation(old_relation) }}
    {% endif %}
    {% set sql = create_csv_table(model, agate_table) %}
    {{ return(sql) }}
{% endmacro %}


{% macro spark__create_csv_table(model, agate_table) %}
  {%- set column_override = model['config'].get('column_types', {}) -%}
  {%- set quote_seed_column = model['config'].get('quote_columns', None) -%}
  {%- set create_verb = 'create or replace table' if config.get('file_format', 'parquet') == 'delta' else 'create table' -%}

  {% set sql %}
    {{ create_verb }} {{ this.render() }} (
        {%- for col_name in agate_table.column_names -%}
            {%- set inferred_type = adapter.convert_type(agate_table, loop.index0) -%}
            {%- set type = column_override.get(col_name, inferred_type) -%}
            {%- set column_name = (col_name | string) -%}
            {{ adapter.quote_seed_column(column_name, quote_seed_column) }} {{ type }} {%- if not loop.last -%}, {%- endif -%}
        {%- endfor -%}
    )
    {{ file_format_clause() }}
    {{ partition_cols(label="partitioned by") }}
    {{ clustered_cols(label="clustered by") }}
    {{ location_clause() }}
    {{ comment_clause() }}
  {% endset %}

  {% call statement('_') -%}
    {{ sql }}
  {%- endcall %}

  {{ return(sql) }}
{% endmacro %}
