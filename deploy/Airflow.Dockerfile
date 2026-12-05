FROM apache/airflow:2.10.4
USER root
RUN install -d -o airflow -g root /opt/airflow/data && touch /opt/airflow/data/.initialized
USER airflow
RUN pip install --no-cache-dir "apache-airflow==2.10.4" "duckdb==1.5.2" "sqlglot==30.35.0" "psycopg[binary]==3.3.9"
RUN python -m venv /home/airflow/retail-dbt \
    && /home/airflow/retail-dbt/bin/pip install --no-cache-dir "dbt-core==1.10.23" "dbt-duckdb==1.10.0" "duckdb==1.5.2"
