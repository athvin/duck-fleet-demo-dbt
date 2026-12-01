{% macro fill_capacity_keys(first_chunk, end_chunk) %}
  {% if not modules.re.fullmatch('demo_verify_[0-9a-f]{32}', target.schema) or first_chunk < 0 or end_chunk > 100 or first_chunk >= end_chunk %}
    {{ exceptions.raise_compiler_error('Expected a generated trial schema and bounded 30M-row chunks') }}
  {% endif %}
  {% set schema = adapter.quote(target.database) ~ '.' ~ adapter.quote(target.schema) %}
  {% set table = schema ~ '.' ~ adapter.quote('raw_events') %}
  {% if first_chunk == 0 %}
    {% do run_query('create schema if not exists ' ~ schema) %}
    {% do run_query('create table ' ~ table ~ ' (event_id bigint)') %}
  {% endif %}
  {% for chunk in range(first_chunk, end_chunk) %}
    {% do run_query('insert into ' ~ table ~ ' select i from range(' ~ (chunk * 30000000) ~ ', ' ~ ((chunk + 1) * 30000000) ~ ') r(i)') %}
    {% if (chunk + 1) % 10 == 0 %}{{ log('Stored ' ~ ((chunk + 1) * 30000000) ~ ' event IDs', info=true) }}{% endif %}
  {% endfor %}
{% endmacro %}
