-- Devoluciones enriquecidas con el contexto de su orden (fecha, monto, canal,
-- categoría de producto). days_to_return se recalcula desde las fechas
-- (order_date vs request_date) para el flag de plazo; la devolución sin orden
-- (customer_id null) queda como huérfana y la detecta un test singular.

{{ config(materialized='view') }}

{% set plazo_dias = var('plazo_devolucion_dias', 30) %}

with returns as (
    select * from {{ source('staging', 'stg_devoluciones') }}
),

orders as (
    select * from {{ ref('int_orders_enriched') }}
)

select
    r.return_id,
    r.order_id,
    r.request_date,
    r.return_category,
    r.return_reason_original,
    r.return_status,
    r.refund_amount,

    o.customer_id,
    o.order_date,
    o.amount as order_amount,
    o.sales_channel,
    o.category as product_category,

    -- Días entre compra y solicitud de devolución
    datediff('day', o.order_date, r.request_date) as days_to_return,

    -- ¿Cae dentro del plazo de invalidación? (Regla 1)
    case
        when datediff('day', o.order_date, r.request_date) <= {{ plazo_dias }}
        then true else false
    end as is_early_return

from returns r
left join orders o
    on r.order_id = o.order_id
