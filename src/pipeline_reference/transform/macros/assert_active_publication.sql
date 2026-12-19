{% macro assert_active_publication() %}
  {% if execute %}
    {% set expected = var('publication_id', '') %}
    {% if not expected %}
      {{ exceptions.raise_compiler_error("publication_id var is required") }}
    {% endif %}
    {% set query %}
      select event_id from control.active_publication where dataset_group = 'shop'
    {% endset %}
    {% set result = run_query(query) %}
    {% set rows = result.columns[0].values() if result is not none else [] %}
    {% if rows | length != 1 or rows[0] != expected %}
      {% set actual = rows[0] if rows | length == 1 else 'none' %}
      {{ exceptions.raise_compiler_error(
        "active publication mismatch for shop: expected " ~ expected ~ ", active is " ~ actual
      ) }}
    {% endif %}
  {% endif %}
  select 1
{% endmacro %}
