FROM apache/airflow:2.9.3-python3.11

USER root

# JVM required for PySpark / SparkSubmitOperator in DAGs
RUN apt-get update && apt-get install -y --no-install-recommends \
      default-jdk-headless \
      procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
