-- Toda orden marcada como válida debe tener pago confirmado.
-- Si devuelve filas, la lógica de validez es inconsistente con Regla 1.

{%- set estatus_confirmado = var('estatus_pago_confirmado', ['confirmado', 'confirmed', 'pagado', 'paid']) -%}

select
    order_id,
    payment_status_raw,
    is_valid_order
from {{ ref('int_orders_valid') }}
where is_valid_order = true
  and lower(trim(payment_status_raw)) not in (
    {%- for status in estatus_confirmado -%}
        '{{ status | lower }}'{% if not loop.last %}, {% endif %}
    {%- endfor -%}
  )
