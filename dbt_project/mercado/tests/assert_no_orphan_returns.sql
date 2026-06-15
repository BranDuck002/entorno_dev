-- Toda devolución debe emparejar con una orden existente.
-- Si devuelve filas, hay devoluciones huérfanas (order_id sin orden).

select
    r.return_id,
    r.order_id
from {{ ref('int_returns_matched') }} r
where r.customer_id is null
