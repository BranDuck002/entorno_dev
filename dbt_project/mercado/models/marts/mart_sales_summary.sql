-- Mart de resumen de ventas: agregación por año, mes, canal y categoría.
-- Incluye tasa de devolución. BI conecta directo para dashboards.

{{ config(materialized='table') }}

with valid_orders as (
    select * from {{ ref('int_orders_enriched') }}
    where is_valid_order = true
),

returns as (
    select * from {{ ref('int_returns_matched') }}
)

select
    extract(year  from vo.order_date) as year,
    extract(month from vo.order_date) as month,
    vo.sales_channel,
    vo.category,

    -- Métricas de ventas
    count(distinct vo.order_id)     as total_orders,
    count(distinct vo.customer_id)  as unique_customers,
    sum(vo.net_amount)              as total_net_revenue,
    avg(vo.net_amount)              as avg_ticket,
    sum(vo.discount)                as total_discounts,

    -- Métricas de devoluciones
    count(distinct r.return_id)     as total_returns,
    round(
        count(distinct r.return_id)::float
        / nullif(count(distinct vo.order_id), 0) * 100,
        2
    ) as return_rate_pct

from valid_orders vo
left join returns r
    on vo.order_id = r.order_id
group by 1, 2, 3, 4
