{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='order_id'
  )
}}

-- Silver: pedidos limpios, uno por order_id.
-- Toma de bronze solo lo nuevo, abre el JSON, tipa las columnas,
-- descarta montos inválidos y quita duplicados.
--
-- Bronze trae metadatos distintos según dónde corre:
--   local (Spark + Kafka): kafka_timestamp, partition y offset.
--   aws (Databricks + Auto Loader sobre archivos de Firehose): source_file.
-- Con el target aws no hay columnas de Kafka; el desempate usa el archivo y created_at.

{% set en_databricks = es_databricks() %}

with nuevos as (

    select b.*
    from {{ source('bronze', 'orders_raw') }} as b
    {% if is_incremental() %}
        -- En corridas incrementales, solo lo que llegó después de la última carga a silver.
        where
            b.ingested_at > (
                select coalesce(max(s.ingested_at), timestamp '1900-01-01')
                from {{ this }} as s
            )
    {% endif %}

),

parseados as (

    select
        from_json(
            raw_json,
            'order_id STRING, customer_id STRING, customer_name STRING, product_id STRING,
             product STRING, quantity INT, amount DOUBLE, city STRING, created_at STRING'
        ) as o,
        {% if en_databricks %}
            source_file,
        {% else %}
            kafka_timestamp,
            `partition` as kafka_partition,
            `offset` as kafka_offset,
        {% endif %}
        ingested_at
    from nuevos

),

tipados as (

    select
        o.order_id,
        o.customer_id,
        o.customer_name,
        o.product_id,
        o.product,
        o.quantity,
        cast(o.amount as decimal(12, 2)) as amount,
        o.city,
        cast(o.created_at as timestamp) as created_at,
        {% if en_databricks %}
            source_file,
        {% else %}
            kafka_partition,
            kafka_offset,
            kafka_timestamp,
        {% endif %}
        ingested_at
    from parseados

),

validos as (

    -- Fuera: mensajes que no se pudieron leer y montos negativos o en cero.
    select *
    from tipados
    where
        order_id is not null
        and amount > 0

),

sin_duplicados as (

    -- Si el mismo order_id llegó más de una vez, se queda el primero que llegó.
    select
        *,
        row_number() over (
            partition by order_id
            {% if en_databricks %}
                order by ingested_at, source_file, created_at
            {% else %}
                order by kafka_timestamp, kafka_partition, kafka_offset
            {% endif %}
        ) as n
    from validos

)

select
    order_id,
    customer_id,
    customer_name,
    product_id,
    product,
    quantity,
    amount,
    city,
    created_at,
    {% if not en_databricks %}
        kafka_partition,
        kafka_offset,
    {% endif %}
    ingested_at
from sin_duplicados
where n = 1
