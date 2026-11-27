-- Test propio: silver no debe tener montos en cero o negativos.
-- dbt marca el test como fallido si esta consulta devuelve alguna fila.
select
    order_id,
    amount
from {{ ref('stg_orders') }}
where amount <= 0
