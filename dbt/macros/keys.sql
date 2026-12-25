{% macro hash_key(columns) -%}
    {#- Deterministic non-negative 60-bit BIGINT surrogate key (first 15 hex chars of MD5)
        identical across Spark and DuckDB; -1 stays reserved for UNKNOWN. -#}
    {%- set concat_expr -%}
        concat(
        {%- for column in columns %}
            coalesce(cast({{ column }} as {{ dbt.type_string() }}), '<null>'){% if not loop.last %}, '|', {% endif %}
        {%- endfor %}
        )
    {%- endset -%}
    {%- if target.type == 'spark' -%}
    cast(conv(substr(md5({{ concat_expr }}), 1, 15), 16, 10) as bigint)
    {%- else -%}
    cast(concat('0x', substr(md5({{ concat_expr }}), 1, 15)) as bigint)
    {%- endif -%}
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
