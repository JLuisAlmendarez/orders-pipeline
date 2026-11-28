{#
  Mantenimiento de las tablas Delta del lake: OPTIMIZE + VACUUM.

  Por qué: cada corrida de orders_hourly crea archivos nuevos y pequeños (bronze recibe una hora
  de pedidos; el merge de silver reescribe archivos; gold se recrea completa). Con el tiempo:
    - muchos archivos chicos  -> Spark tarda más en leer (abrir cada archivo cuesta)
    - versiones viejas        -> ocupan disco en SeaweedFS aunque ninguna consulta las use

  OPTIMIZE junta los archivos pequeños de la versión actual en archivos grandes.
  VACUUM borra los archivos que ya no usa ninguna versión dentro del periodo de retención.

  Qué tablas: todos los modelos y seeds Delta del proyecto, más los sources (bronze.orders_raw).
  Las saca del grafo de dbt, así que un modelo nuevo entra solo, sin tocar esta macro.

  Uso:
    dbt run-operation maintain_delta_tables                          # OPTIMIZE + VACUUM 7 días
    dbt run-operation maintain_delta_tables --args '{dry_run: true}' # solo muestra los archivos

  retain_hours: 168 (7 días) es el mínimo que Delta acepta sin desactivar su seguro
  (retentionDurationCheck). Menos podría borrar archivos que una consulta en curso está leyendo,
  y te deja sin time travel hacia esos días. No lo bajes.
#}

{% macro maintain_delta_tables(retain_hours=168, dry_run=false) %}
    {% if not execute %}
        {{ return(none) }}
    {% endif %}

    {% set tablas = [] %}
    {% for node in graph.nodes.values()
        if node.resource_type in ['model', 'seed']
        and node.config.get('file_format') == 'delta'
        and node.config.get('materialized') != 'ephemeral' %}
        {% do tablas.append(node.schema ~ '.' ~ node.alias) %}
    {% endfor %}
    {% for source in graph.sources.values() %}
        {% do tablas.append(source.schema ~ '.' ~ source.identifier) %}
    {% endfor %}

    {% do log('Mantenimiento de ' ~ tablas | length ~ ' tablas Delta'
              ~ (' (solo lectura)' if dry_run else ', retención ' ~ retain_hours ~ ' h'), info=true) %}

    {% for tabla in tablas | sort %}
        {% set antes = _delta_num_files(tabla) %}
        {% if not dry_run %}
            {% do run_query('optimize ' ~ tabla) %}
            {% do run_query('vacuum ' ~ tabla ~ ' retain ' ~ retain_hours ~ ' hours') %}
            {% set despues = _delta_num_files(tabla) %}
            {% do log('  ' ~ tabla ~ ': ' ~ antes ~ ' -> ' ~ despues ~ ' archivos', info=true) %}
        {% else %}
            {% do log('  ' ~ tabla ~ ': ' ~ antes ~ ' archivos', info=true) %}
        {% endif %}
    {% endfor %}
{% endmacro %}


{# numFiles de la versión actual, según DESCRIBE DETAIL (busca la columna por nombre, sin importar mayúsculas). #}
{% macro _delta_num_files(tabla) %}
    {% set detalle = run_query('describe detail ' ~ tabla) %}
    {% set columnas = detalle.column_names | map('lower') | list %}
    {{ return(detalle.rows[0][columnas.index('numfiles')]) }}
{% endmacro %}
