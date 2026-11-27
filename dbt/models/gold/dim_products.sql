-- Gold: dimensión de productos, a partir del catálogo cargado con dbt seed.
select
    product_id,
    product,
    unit_price
from {{ ref('products') }}
