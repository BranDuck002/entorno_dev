-- Regla 6: para cada order_id conservar un único registro canónico.
-- Prioridad encapsulada en el macro canonical_order_ranking() (1: pago
-- confirmado, 2: actualización más reciente, 3: monto más alto).

{{ config(materialized='view') }}

with ordered as (
    select
        order_id,
        customer_id,
        sku_product,
        order_date,
        amount,
        discount,
        channel_raw,
        payment_status_raw,
        updated_at,
        source_file,
        {{ is_payment_confirmed('payment_status_raw') }} as is_confirmed,
        {{ canonical_order_ranking() }}                  as row_priority
    from {{ source('staging', 'stg_ordenes') }}
)

select
    order_id,
    customer_id,
    sku_product,
    order_date,
    amount,
    discount,
    channel_raw,
    payment_status_raw,
    updated_at,
    source_file,
    is_confirmed
from ordered
where row_priority = 1
