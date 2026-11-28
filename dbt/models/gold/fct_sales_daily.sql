-- Gold: ventas por día.
-- El día se corta en hora de México: created_at está en UTC y, sin convertirlo,
-- los pedidos de las 18:00 a las 23:59 de México caerían en el día siguiente.
with pedidos as (

    select
        *,
        to_date(from_utc_timestamp(created_at, 'America/Mexico_City')) as sale_date
    from {{ ref('stg_orders') }}

)

select
    sale_date,
    count(*) as orders,
    sum(quantity) as units,
    sum(amount) as revenue,
    count(distinct customer_id) as customers,
    round(sum(amount) / count(*), 2) as avg_ticket
from pedidos
group by sale_date
