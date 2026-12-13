FROM apache/airflow:slim-3.2.2-python3.12
COPY requirements.txt /tmp/retail-requirements.txt
RUN pip install --no-cache-dir -r /tmp/retail-requirements.txt && pip check
ENV PYTHONPATH=/opt/retail
WORKDIR /opt/retail
COPY --chown=airflow:root . /opt/retail/
ENV AIRFLOW__CORE__DAGS_FOLDER=/opt/retail/dags
