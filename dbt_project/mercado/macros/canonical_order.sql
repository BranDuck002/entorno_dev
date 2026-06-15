-- =============================================================================
-- Macros de órdenes — Reglas 1 y 6
--
-- Encapsulan la lógica que depende de qué estatus se consideran "confirmado"
-- y el criterio de desempate canónico. Si el negocio cambia el criterio,
-- solo se toca aquí (no se reescriben los modelos).
-- =============================================================================

-- Regla 1/6: expresión booleana "el pago está confirmado".
-- Recibe la columna de estatus crudo y la compara (lower+trim) contra la
-- variable estatus_pago_confirmado.
{%- macro is_payment_confirmed(status_col) -%}
    {%- set estatus_confirmado = var('estatus_pago_confirmado', ['confirmado', 'confirmed', 'pagado', 'paid']) -%}
    case
        when lower(trim({{ status_col }})) in (
            {%- for status in estatus_confirmado -%}
                '{{ status | lower }}'{% if not loop.last %}, {% endif %}
            {%- endfor -%}
        )
        then true
        else false
    end
{%- endmacro -%}


-- Regla 6: ranking canónico por order_id.
-- Prioridad: 1) pago confirmado, 2) fecha de actualización más reciente,
-- 3) monto más alto. row_priority = 1 es el registro canónico.
-- Cambio futuro esperado (ej. priorizar canal propio): se ajusta solo este ORDER BY.
{%- macro canonical_order_ranking() -%}
    {%- set estatus_confirmado = var('estatus_pago_confirmado', ['confirmado', 'confirmed', 'pagado', 'paid']) -%}
    row_number() over (
        partition by order_id
        order by
            -- Prioridad 1: confirmado primero
            case
                when lower(trim(payment_status_raw)) in (
                    {%- for status in estatus_confirmado -%}
                        '{{ status | lower }}'{% if not loop.last %}, {% endif %}
                    {%- endfor -%}
                )
                then 0 else 1
            end asc,
            -- Prioridad 2: actualización más reciente (fallback a order_date)
            coalesce(updated_at, order_date) desc,
            -- Prioridad 3: monto más alto
            amount desc
    )
{%- endmacro -%}
