-- =============================================================================
-- Macro classify_value — Regla 5
--
-- Segmentación de valor configurable. Recibe el ticket promedio y los umbrales
-- (que vienen del seed seed_value_thresholds.csv, no hardcodeados) y devuelve
-- el segmento. Agregar una categoría nueva = agregar una fila al seed, sin tocar
-- esta lógica.
-- =============================================================================

{% macro classify_value(avg_ticket, low_threshold, high_threshold) %}
    case
        when {{ avg_ticket }} is null then 'SIN_COMPRAS'
        when {{ avg_ticket }} < {{ low_threshold }} then 'BAJO'
        when {{ avg_ticket }} > {{ high_threshold }} then 'ALTO'
        else 'MEDIO'
    end
{% endmacro %}
