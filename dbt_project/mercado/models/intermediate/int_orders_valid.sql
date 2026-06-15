-- Regla 1: una orden es válida si
--   1. pago confirmado (is_confirmed, ya resuelto en canonical), y
--   2. no tiene devolución dentro de los primeros N días (plazo_devolucion_dias).
-- El registro ya es canónico (Regla 6) por venir de int_orders_canonical.
-- En staging las devoluciones traen request_date (fecha de solicitud).

{{ config(materialized='view') }}

{% set plazo_dias = var('plazo_devolucion_dias', 30) %}

with canonical_orders as (
    select * from {{ ref('int_orders_canonical') }}
),

early_returns as (
    -- order_id con devolución dentro del plazo de invalidación
    select distinct r.order_id
    from {{ source('staging', 'stg_devoluciones') }} r
    inner join canonical_orders o
        on r.order_id = o.order_id
    where r.request_date <= o.order_date + interval '{{ plazo_dias }}' day
)

select
    o.*,
    case
        when o.is_confirmed = false then false
        when er.order_id is not null then false
        else true
    end as is_valid_order
from canonical_orders o
left join early_returns er
    on o.order_id = er.order_id
