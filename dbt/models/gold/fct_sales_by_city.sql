-- Gold: ventas por día y ciudad.
select
    to_date(created_at) as sale_date,
    city,
    count(*) as orders,
    sum(amount) as revenue
from {{ ref('stg_orders') }}
group by to_date(created_at), city
