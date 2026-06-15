-- Regla 2: normalización de canal vía seed_channel_mapping (default OTRO).
-- Enriquecimiento con datos de producto (join sku_product = sku).
-- Conserva TODAS las órdenes canónicas (válidas e inválidas) con su flag,
-- para que devoluciones puedan emparejarse con cualquier orden.

{{ config(materialized='view') }}

with valid_orders as (
    select * from {{ ref('int_orders_valid') }}
),

channel_map as (
    select * from {{ ref('seed_channel_mapping') }}
),

products as (
    select * from {{ source('staging', 'stg_productos') }}
)

select
    vo.order_id,
    vo.customer_id,
    vo.sku_product,
    vo.order_date,
    vo.updated_at,
    vo.amount,
    vo.discount,
    vo.amount - coalesce(vo.discount, 0) as net_amount,
    vo.payment_status_raw,
    vo.is_confirmed,
    vo.is_valid_order,
    vo.source_file,

    -- Canal normalizado (Regla 2): match por patrón, default OTRO
    coalesce(cm.channel_normalized, 'OTRO') as sales_channel,

    -- Datos de producto
    p.product_name,
    p.category,
    p.subcategory,
    p.price as catalog_price

from valid_orders vo
left join channel_map cm
    on lower(trim(vo.channel_raw)) = lower(cm.channel_raw_pattern)
left join products p
    on vo.sku_product = p.sku
