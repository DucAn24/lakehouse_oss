FROM apache/spark:4.0.4 AS spark-base

FROM apache/airflow:3.2.1-python3.11
USER root

# Install JDK, wget, curl
RUN apt-get update && \
    apt-get install -y --no-install-recommends default-jdk wget curl procps && \
    apt-get clean

ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${PATH}"

# Copy Spark from the official image (same version as the spark-master/worker image)
COPY --from=spark-base /opt/spark /opt/spark

# dbt (gold layer: dbt-spark + dbt-duckdb) in its own venv: dbt-core's pins clash with Airflow's constraints.
# Expose /opt/spark's bundled pyspark + py4j via a .pth file so dbt-spark session mode matches SPARK_HOME 4.0.4.
COPY dbt/requirements.txt /tmp/dbt-requirements.txt
RUN python -m venv /opt/dbt-venv && \
    /opt/dbt-venv/bin/pip install --no-cache-dir -r /tmp/dbt-requirements.txt && \
    printf "/opt/spark/python\n%s\n" "$(ls /opt/spark/python/lib/py4j-*-src.zip)" \
      > "$(/opt/dbt-venv/bin/python -c 'import site; print(site.getsitepackages()[0])')/spark.pth" && \
    rm /tmp/dbt-requirements.txt

# DuckDB + PyIceberg (optional low-cost silver/DQ engine) in its own venv
COPY spark/requirements-duckdb.txt /tmp/duckdb-requirements.txt
RUN python -m venv /opt/duckdb-venv && \
    /opt/duckdb-venv/bin/pip install --no-cache-dir -r /tmp/duckdb-requirements.txt && \
    rm /tmp/duckdb-requirements.txt
USER airflow
RUN pip install --no-cache-dir apache-airflow-providers-apache-spark

# Resolve and download the --packages jars at build time into the image's Ivy cache
# (~/.ivy2.5.2), so tasks start without hitting Maven Central. `--version` exits before
# resolving, so run a no-op script instead. Keep this list in sync with spark_submit_defaults.py.
# Retry on transient Maven Central / Ivy resolution errors.
RUN echo pass > /tmp/noop.py && \
    for attempt in 1 2 3; do \
      spark-submit --master local[1] \
        --packages org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.11.0,org.apache.iceberg:iceberg-aws-bundle:1.11.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.4,org.postgresql:postgresql:42.7.4,org.apache.hadoop:hadoop-aws:3.4.1 \
        /tmp/noop.py && break; \
      if [ "$attempt" -eq 3 ]; then rm -f /tmp/noop.py; exit 1; fi; \
      echo "Maven resolve failed (attempt $attempt/3), clearing Ivy cache and retrying in 10s..." >&2; \
      rm -rf ~/.ivy2.5.2/cache ~/.ivy2.5.2/jars; \
      sleep 10; \
    done && \
    rm -f /tmp/noop.py

# Copy Airflow dags (configuration is supplied via AIRFLOW__* env vars in docker-compose.yml)
COPY airflow/dags /opt/airflow/dags

# Copy Spark app code so spark-submit can find the python scripts locally before submitting
COPY spark/app /opt/spark/app

# dbt project for the gold layer (bind-mounted over in docker-compose.yml)
COPY dbt /opt/airflow/dbt
