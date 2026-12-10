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
-- Bronze lo escribe Auto Loader desde los archivos de Firehose: no hay metadatos de Kafka,
-- así que el desempate de duplicados usa la hora de ingesta, el archivo y created_at.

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
        source_file,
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
        source_file,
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
            order by ingested_at, source_file, created_at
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
    ingested_at
from sin_duplicados
where n = 1
