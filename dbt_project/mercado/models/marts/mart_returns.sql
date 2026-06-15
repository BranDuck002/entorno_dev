-- Mart de devoluciones: una fila por devolución con contexto completo.

{{ config(materialized='table') }}

select
    return_id,
    order_id,
    customer_id,
    request_date,
    return_category,
    return_reason_original,
    return_status,
    refund_amount,
    order_date,
    order_amount,
    sales_channel,
    product_category,
    days_to_return,
    is_early_return,

    -- Dimensiones temporales
    extract(year  from request_date) as return_year,
    extract(month from request_date) as return_month

from {{ ref('int_returns_matched') }}
