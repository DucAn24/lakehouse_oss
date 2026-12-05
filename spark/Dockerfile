FROM apache/spark:4.0.4 AS spark-base

FROM python:3.11-slim-bookworm

# Install default-jre-headless, procps (needed for Spark), curl, and PyYAML (metadata configs)
RUN apt-get update && \
    apt-get install -y --no-install-recommends default-jre-headless procps curl && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/* && \
    pip install --no-cache-dir "pyyaml>=6"

# Set environment variables
ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV SPARK_HOME=/opt/spark
ENV PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin

# Copy Spark from the official image
COPY --from=spark-base /opt/spark /opt/spark

# Create spark user and group (using original UID/GID 185)
RUN groupadd -g 185 spark && \
    useradd -u 185 -g spark -d /opt/spark/work-dir -s /bin/bash spark && \
    chown -R spark:spark /opt/spark

WORKDIR /opt/spark/work-dir
USER spark

# Pre-download and cache Spark Maven packages during build time to avoid runtime network download failures.
# `--version` exits before resolving, so run a no-op script. Keep in sync with airflow/dags/spark_submit_defaults.py.
# Run before `COPY app` so app code edits reuse the cached Maven layer; retry on transient Maven Central errors.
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

COPY --chown=spark:spark app /opt/spark/app
