{% macro hash_key(columns) -%}
    {#- Stable non-negative 63-bit BIGINT surrogate key via DuckDB hash(); -1 stays reserved for UNKNOWN. -#}
    cast(hash(
        {%- for column in columns %}
        coalesce(cast({{ column }} as varchar), '<null>'){% if not loop.last %} || '|' ||{% endif %}
        {%- endfor %}
    ) >> 1 as bigint)
{%- endmacro %}


{% macro date_key(column) -%}
    {#- yyyyMMdd INTEGER key into dim_date (NULL when the timestamp is NULL) -#}
    cast(year({{ column }}) * 10000 + month({{ column }}) * 100 + day({{ column }}) as integer)
{%- endmacro %}


{% macro gold_properties() -%}
    {#- Iceberg table properties of every gold model. Polaris places the table under the
        catalog's base location (s3://lakehouse/gold/...); spec v2 keeps it readable by every engine. -#}
    {{ return({"format_version": "2"}) }}
{%- endmacro %}
