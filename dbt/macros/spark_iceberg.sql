{#- Spark 4.0 + Iceberg v2 adapter overrides for dbt-spark.
    1. Spark 4.0 rejects `SHOW TABLE EXTENDED` on DataSource V2 catalogs with
       `UNSUPPORTED_FEATURE.CATALOG_OPERATION` ("Catalog ... does not support SHOW TABLE EXTENDED"),
       which dbt-spark 1.11's Spark 3.x string fallback does not catch. Override
       `spark__list_relations_without_caching` to use V2-safe `SHOW TABLES` directly.
    2. Merge `config.get('properties')` (used by `gold_properties()`) with `config.get('tblproperties')`
       and normalize `format_version` -> `format-version` for Spark Iceberg DDL. -#}

{% macro spark__list_relations_without_caching(relation) %}
  {% call statement('show_tables_v2', fetch_result=True) -%}
    show tables in {{ relation.schema }}
  {% endcall %}
  {% set rows = load_result('show_tables_v2').table.rows %}
  {% call statement('list_relations_without_caching', fetch_result=True) -%}
    {% if rows | length == 0 %}
      select
        cast(null as string) as namespace,
        cast(null as string) as tableName,
        false as isTemporary,
        cast(null as string) as information
      where 1 = 0
    {% else %}
      select * from values
      {% for r in rows %}
        ('{{ r[0] | replace("'", "''") }}', '{{ r[1] | replace("'", "''") }}', {{ 'true' if r[2] else 'false' }}, 'Provider: iceberg'){{ ',' if not loop.last else '' }}
      {% endfor %}
      as t(namespace, tableName, isTemporary, information)
    {% endif %}
  {% endcall %}
  {% do return(load_result('list_relations_without_caching').table) %}
{% endmacro %}


{% macro spark__tblproperties_clause() -%}
  {%- set merged = {} -%}
  {%- set raw_props = config.get('properties') or {} -%}
  {%- for k, v in raw_props.items() -%}
    {%- set norm_k = 'format-version' if k == 'format_version' else (k | string) -%}
    {%- do merged.update({norm_k: v | string}) -%}
  {%- endfor -%}
  {%- set tblproperties = config.get('tblproperties') or {} -%}
  {%- for k, v in tblproperties.items() -%}
    {%- set norm_k = 'format-version' if k == 'format_version' else (k | string) -%}
    {%- do merged.update({norm_k: v | string}) -%}
  {%- endfor -%}
  {%- if merged %}
    tblproperties (
      {%- for prop, val in merged.items() %}
      '{{ prop }}' = '{{ val }}'{% if not loop.last %}, {% endif %}
      {%- endfor %}
    )
  {%- endif %}
{%- endmacro -%}
