{% macro paid(minimum) -%}
status = 'paid' AND cents >= {{ minimum }}
{%- endmacro %}
