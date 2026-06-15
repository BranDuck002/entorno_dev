-- Mart de clientes: una fila por cliente con segmentación completa.
-- Reglas 4 (activo, ventana por origin desde seed), 5 (valor, umbrales desde
-- seed) y 7 (recurrente).

{{ config(materialized='table') }}

{% set ventana_default = var('ventana_cliente_activo_meses', 12) %}

with customers as (
    select * from {{ source('staging', 'stg_clientes') }}
),

customer_orders as (
    select * from {{ ref('int_customers_orders') }}
),

-- Regla 5: umbrales por categoría (seed)
thresholds as (
    select * from {{ ref('seed_value_thresholds') }}
),

-- Regla 4: ventana de actividad por origin (seed)
active_windows as (
    select * from {{ ref('seed_active_window') }}
)

select
    c.customer_id,
    c.complete_name,
    c.email,
    c.gender,
    c.phone,
    c.phone_extension,
    c.state,
    c.municipality,
    c.zip_code,
    c.registration_date,
    c.is_active as is_active_source,
    c.origin,

    -- Métricas de órdenes
    coalesce(co.total_valid_orders, 0) as total_valid_orders,
    coalesce(co.total_spent, 0)        as total_spent,
    co.avg_ticket,
    co.first_order_date,
    co.last_order_date,
    co.dominant_category,

    -- Regla 4: cliente activo (ventana por origin desde seed, default var)
    case
        when co.last_order_date >= current_date -
            (coalesce(aw.active_window_months, {{ ventana_default }})
             * interval '1' month)
        then true
        else false
    end as is_active,

    -- Regla 5: segmentación de valor (umbrales desde seed, macro reutilizable)
    {{ classify_value('co.avg_ticket', 't.low_to_mid_threshold', 't.mid_to_high_threshold') }} as value_segment,

    -- Regla 7: recurrencia
    coalesce(co.is_recurring, false) as is_recurring

from customers c
left join customer_orders co
    on c.customer_id = co.customer_id
left join thresholds t
    on co.dominant_category = t.category
left join active_windows aw
    on c.origin = aw.origin
