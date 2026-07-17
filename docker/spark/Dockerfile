FROM bitnami/spark:3.5.1

USER root

RUN apt-get update && apt-get install -y --no-install-recommends \
    python3-pip python3-dev \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies for the Spark workers
COPY requirements.txt /opt/spark/requirements.txt
RUN pip3 install --no-cache-dir --upgrade pip \
    && pip3 install --no-cache-dir \
    pyarrow==14.0.2 \
    pandas==2.1.4 \
    python-dotenv==1.0.1 \
    azure-storage-blob==12.19.1

ENV PYSPARK_PYTHON=/usr/bin/python3
ENV PYTHONPATH="/opt/spark/work-dir:${PYTHONPATH:-}"
