FROM apache/airflow:2.10.5

USER airflow

COPY --chown=airflow:root pyproject.toml README.md ./
COPY --chown=airflow:root src ./src
RUN pip install --no-cache-dir . && rm -rf /tmp/*

RUN mkdir -p /opt/airflow/data
