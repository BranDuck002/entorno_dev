-- Métricas de órdenes por cliente para alimentar Reglas 4, 5 y 7.
-- Solo considera órdenes válidas (Regla 1).

{{ config(materialized='view') }}

{% set ventana_meses    = var('ventana_cliente_activo_meses', 12) %}
{% set min_dias_recompra = var('umbral_recompra_dias', 7) %}
{% set min_ordenes      = var('min_ordenes_recurrencia', 2) %}

with orders as (
    select * from {{ ref('int_orders_enriched') }}
    where is_valid_order = true
),

-- Categoría dominante por cliente (la que más compra)
customer_top_category as (
    select
        customer_id,
        category,
        count(*) as order_count,
        row_number() over (
            partition by customer_id
            order by count(*) desc
        ) as rn
    from orders
    group by customer_id, category
),

-- Métricas agregadas por cliente
customer_metrics as (
    select
        customer_id,
        count(*)            as total_valid_orders,
        sum(net_amount)     as total_spent,
        avg(net_amount)     as avg_ticket,
        min(order_date)     as first_order_date,
        max(order_date)     as last_order_date,

        -- Regla 4: ¿orden válida en los últimos N meses? (ventana default)
        case
            when max(order_date) >= current_date - interval '{{ ventana_meses }}' month
            then true else false
        end as is_active_default

    from orders
    group by customer_id
),

-- Regla 7: separación entre órdenes consecutivas
order_gaps as (
    select
        customer_id,
        order_date,
        datediff('day',
            lag(order_date) over (partition by customer_id order by order_date),
            order_date
        ) as days_since_prev
    from orders
),

recurrence as (
    select
        customer_id,
        count(*) as qualifying_gaps
    from order_gaps
    where days_since_prev >= {{ min_dias_recompra }}
    group by customer_id
)

select
    cm.customer_id,
    cm.total_valid_orders,
    cm.total_spent,
    cm.avg_ticket,
    cm.first_order_date,
    cm.last_order_date,
    cm.is_active_default,
    ctc.category as dominant_category,

    -- Regla 7: recurrente si >= N órdenes válidas separadas por >= M días
    case
        when cm.total_valid_orders >= {{ min_ordenes }}
            and coalesce(rec.qualifying_gaps, 0) >= ({{ min_ordenes }} - 1)
        then true else false
    end as is_recurring

from customer_metrics cm
left join customer_top_category ctc
    on cm.customer_id = ctc.customer_id and ctc.rn = 1
left join recurrence rec
    on cm.customer_id = rec.customer_id
