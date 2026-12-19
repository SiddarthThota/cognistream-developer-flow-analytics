FROM apache/airflow:3.4.1-python3.12

USER airflow

COPY requirements-airflow.txt /tmp/requirements-airflow.txt

# Install only CogniStream runtime dependencies using the official Airflow 3.4.1
# Python 3.12 constraints file. Fail visibly if any constraint conflicts; do not
# fall back to an unconstrained install or reinstall apache-airflow.
RUN pip install --no-cache-dir \
    -r /tmp/requirements-airflow.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt"

ENV PYTHONPATH="/opt/airflow/cognistream"
