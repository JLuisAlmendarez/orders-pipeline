-- Gold: ventas por día.
select
    to_date(created_at) as sale_date,
    count(*) as orders,
    sum(quantity) as units,
    sum(amount) as revenue,
    count(distinct customer_id) as customers,
    round(sum(amount) / count(*), 2) as avg_ticket
from {{ ref('stg_orders') }}
group by to_date(created_at)
