-- Test propio: gold debe tener datos.
-- Con HAVING, la consulta devuelve una fila solo si la tabla está vacía, y dbt marca el test como fallido.
-- Protege contra el caso más engañoso: que todo "pase" porque no hubo filas que revisar.
select count(*) as filas
from {{ ref('fct_sales_daily') }}
having count(*) = 0
