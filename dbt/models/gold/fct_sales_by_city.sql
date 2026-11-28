-- Gold: ventas por día y ciudad.
-- El día se corta en hora de México (ver fct_sales_daily).
with pedidos as (

    select
        *,
        to_date(from_utc_timestamp(created_at, 'America/Mexico_City')) as sale_date
    from {{ ref('stg_orders') }}

)

select
    sale_date,
    city,
    count(*) as orders,
    sum(amount) as revenue
from pedidos
group by sale_date, city
