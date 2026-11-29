{% macro demo_scale() %}
    {% set scale = var('demo_scale', 1) %}
    {% if scale not in [1, 10, 100] or scale is boolean or scale is not integer %}
        {{ exceptions.raise_compiler_error("demo_scale must be the integer 1, 10, or 100") }}
    {% endif %}
    {{ return(scale) }}
{% endmacro %}
