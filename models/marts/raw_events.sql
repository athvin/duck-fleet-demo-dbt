{% set scale = demo_scale() %}
{#- The generator is one single-threaded pipeline: on er-dev (2026-12-04) the 3-billion-row
    statement used one CPU for its whole run, whether the pod had 12 or 16, and took
    571-600 s against the gateway's 600 s statement cap. More CPUs cannot help, so at 100
    the model writes the rows in parts. Its own statement builds the first 500 million;
    post-hooks in the same session append the rest, one statement per part. Scales 1 and
    10 stay a single statement. -#}
{% set shape = {1: [3, '8Gi', '2Gi'], 10: [4, '16Gi', '8Gi'], 100: [2, '8Gi', '16Gi']}[scale] %}
{% set total = 30000000 * scale %}
{% set parts = {1: 1, 10: 1, 100: 6}[scale] %}
{% set step = total // parts %}
{% set hooks = namespace(sql=[]) %}
{% for k in range(1, parts) %}
    {% set hooks.sql = hooks.sql + ["insert into {{ this }} " ~ raw_events_rows(k * step, (k + 1) * step)] %}
{% endfor %}
{{ config(meta={'platform': {'cpu': var('raw_events_cpu', shape[0]), 'memory': shape[1], 'disk': shape[2],
                             'tags': {'team': 'demo', 'tier': 'transform'}}},
          post_hook=hooks.sql) }}
{{ raw_events_rows(0, step) }}
