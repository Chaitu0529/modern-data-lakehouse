FROM apache/airflow:2.9.2-python3.11

USER root

# Build tools for pyarrow, cryptography, psycopg2
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc g++ libffi-dev libssl-dev curl \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Install pipeline dependencies
COPY requirements.txt /opt/airflow/requirements.txt
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r /opt/airflow/requirements.txt

# Project code is volume-mounted at runtime; set PYTHONPATH so DAGs
# can import from config/, scripts/, spark/, snowflake/
ENV PYTHONPATH="/opt/airflow/project:${PYTHONPATH:-}"
ENV AIRFLOW__CORE__DAGS_FOLDER="/opt/airflow/project/airflow/dags"
