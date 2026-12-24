FROM apache/airflow:3.4.1-python3.12
USER root
RUN mkdir /opt/etl && chown airflow /opt/etl
USER airflow
WORKDIR /opt/etl
COPY requirements.txt .
RUN python -m venv .venv && .venv/bin/pip install --no-cache-dir -r requirements.txt
COPY metrics_service ./metrics_service
COPY scripts ./scripts
ENV PYTHONPATH=/opt/etl
COPY airflow/dags /opt/airflow/dags
WORKDIR /opt/airflow
