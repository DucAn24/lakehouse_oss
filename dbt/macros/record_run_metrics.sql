{% macro record_run_metrics(results) %}
    {#- on-run-end: append one row per model run to monitoring.pipeline_metrics, the Iceberg table the
        Spark jobs record into (common/metrics.py) and the Grafana Pipeline Monitoring dashboard reads.
        Skipped cleanly until a Spark job has created the table or when required columns are missing;
        guards null execution timings and adapter responses. -#}
    {% if not execute %}{{ return('') }}{% endif %}

    {% set metrics = adapter.get_relation(database=target.database, schema='monitoring', identifier='pipeline_metrics') %}
    {% if metrics is none %}
        {{ log('monitoring.pipeline_metrics does not exist yet -- gold run metrics skipped', info=true) }}
        {{ return('') }}
    {% endif %}

    {% set columns = ['run_id', 'layer', 'table_name', 'row_count', 'duration_sec', 'status', 'error_message', 'recorded_at', 'write_mode'] %}
    {% set existing = adapter.get_columns_in_relation(metrics) | map(attribute='name') | list %}
    {% for column in columns if column not in existing %}
        {{ log('monitoring.pipeline_metrics has no column ' ~ column ~ ' -- gold run metrics skipped', info=true) }}
        {{ return('') }}
    {% endfor %}

    {% set has_rows_inserted = 'rows_inserted' in existing %}
    {% set insert_columns = columns + (['rows_inserted'] if has_rows_inserted else []) %}

    {% set recorded_at = modules.datetime.datetime.now(modules.pytz.utc).strftime('%Y-%m-%d %H:%M:%S') %}
    {% set rows = [] %}
    {% for result in results if result.node.resource_type == 'model' and result.status in ('success', 'error') %}
        {% set adapter_resp = result.adapter_response or {} %}
        {% set row_count = adapter_resp.get('rows_affected') %}
        {% set exec_sec = (result.execution_time if result.execution_time is not none else 0) | round(2) %}
        {% set error = '' if result.status == 'success' else (result.message or '')[:500] %}
        {% set vals = [
            "'" ~ run_started_at.isoformat() ~ "'",
            "'gold'",
            "'" ~ result.node.name ~ "'",
            (row_count if row_count is not none else -1) | string,
            exec_sec | string ~ 'e0',
            "'" ~ ('success' if result.status == 'success' else 'failed') ~ "'",
            "'" ~ (error | replace("'", "''")) ~ "'",
            "'" ~ recorded_at ~ "'",
            "'overwrite'"
        ] %}
        {% if has_rows_inserted %}
            {% do vals.append((row_count if result.status == 'success' and row_count is not none else 'null') | string) %}
        {% endif %}
        {% do rows.append('(' ~ (vals | join(', ')) ~ ')') %}
    {% endfor %}

    {% if rows %}
        insert into {{ metrics }} ({{ insert_columns | join(', ') }})
        values {{ rows | join(', ') }}
    {% endif %}
{% endmacro %}
