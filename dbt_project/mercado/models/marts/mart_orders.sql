-- Mart de órdenes: una fila por orden canónica, enriquecida, BI-ready.

{{ config(materialized='table') }}

select
    order_id,
    customer_id,
    sku_product,
    order_date,
    amount as gross_amount,
    discount,
    net_amount,
    sales_channel,
    payment_status_raw as payment_status,
    is_valid_order,
    product_name,
    category,
    subcategory,
    catalog_price,

    -- Dimensiones temporales
    extract(year    from order_date) as order_year,
    extract(month   from order_date) as order_month,
    extract(quarter from order_date) as order_quarter,
    dayofweek(order_date)            as order_day_of_week

from {{ ref('int_orders_enriched') }}
