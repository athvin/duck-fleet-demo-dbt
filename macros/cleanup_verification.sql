{% macro cleanup_verification(schema) %}
  {% if not modules.re.fullmatch('demo_verify_[0-9a-f]{32}', schema) or schema != target.schema %}
    {{ exceptions.raise_compiler_error('Cleanup requires the generated verification schema') }}
  {% endif %}
  {% do run_query('drop schema if exists ' ~ adapter.quote(target.database) ~ '.' ~ adapter.quote(schema) ~ ' cascade') %}
{% endmacro %}
