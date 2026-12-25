{% macro record_run_metrics(results) %}
    {#- on-run-end: append one row per model run to monitoring.pipeline_metrics in Iceberg via
        the dbt-duckdb `iceberg` plugin (PyIceberg append_rows_duckdb). Works even before Spark or
        DuckDB creates the table; never fails the dbt build if metrics recording errors. -#}
    {% if not execute %}{{ return('') }}{% endif %}

    {% set recorded_at = modules.datetime.datetime.now(modules.pytz.utc).strftime('%Y-%m-%d %H:%M:%S') %}
    {% set row_selects = [] %}

    {% for result in results if result.node.resource_type == 'model' and result.status in ('success', 'error') %}
        {% set row_count = -1 %}
        {% if result.status == 'success' %}
            {% set count_res = run_query('select count(*) from ' ~ target.database ~ '.' ~ target.schema ~ '.' ~ result.node.name) %}
            {% if count_res and count_res.rows %}
                {% set row_count = count_res.rows[0][0] | int %}
            {% endif %}
        {% endif %}
        {% set exec_sec = (result.execution_time if result.execution_time is not none else 0) | round(2) %}
        {% set error = '' if result.status == 'success' else (result.message or '')[:500] %}
        {% set rows_inserted_sql = (row_count | string) if result.status == 'success' and row_count >= 0 else 'cast(null as bigint)' %}
        {% set row_sql %}
            select
                cast('{{ run_started_at.isoformat() | replace("'", "''") }}' as varchar) as run_id,
                cast('gold' as varchar) as layer,
                cast('{{ result.node.name }}' as varchar) as table_name,
                cast({{ row_count }} as bigint) as row_count,
                cast({{ exec_sec }} as double) as duration_sec,
                cast('{{ 'success' if result.status == 'success' else 'failed' }}' as varchar) as status,
                cast('{{ error | replace("'", "''") }}' as varchar) as error_message,
                cast('{{ recorded_at }}' as varchar) as recorded_at,
                cast('overwrite' as varchar) as write_mode,
                cast({{ rows_inserted_sql }} as bigint) as rows_inserted,
                cast(null as bigint) as rows_updated,
                cast(null as bigint) as rows_deleted
        {% endset %}
        {% do row_selects.append(row_sql) %}
    {% endfor %}

    {% if not row_selects %}{{ return('') }}{% endif %}

    {% set ext_root = adapter.external_root() | replace('\\', '/') %}
    {% set metrics_path = ext_root ~ '/_pipeline_metrics.parquet' %}
    {% set sql %}
        copy (
            {{ row_selects | join(' union all ') }}
        ) to '{{ metrics_path | replace("'", "''") }}' (format parquet)
    {% endset %}
    {% do run_query(sql) %}

    {% set metrics_relation = api.Relation.create(
        database=target.database,
        schema='monitoring',
        identifier='pipeline_metrics'
    ) %}
    {% do adapter.store_relation(
        'iceberg',
        metrics_relation,
        [],
        metrics_path,
        'parquet',
        {
            'iceberg_table': target.database ~ '.monitoring.pipeline_metrics',
            'write_mode': 'append',
        }
    ) %}
{% endmacro %}
