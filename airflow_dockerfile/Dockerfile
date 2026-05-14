FROM apache/airflow:2.10.5

COPY airflow_dockerfile/requirements.txt /opt/airflow/requirements.txt

RUN pip install --no-cache-dir -r /opt/airflow/requirements.txt
