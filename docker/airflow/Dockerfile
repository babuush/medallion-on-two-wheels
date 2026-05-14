# syntax=docker/dockerfile:1.6
FROM apache/airflow:2.9.3-python3.11

USER root

# JVM required for PySpark / SparkSubmitOperator in DAGs
RUN apt-get update && apt-get install -y --no-install-recommends \
      default-jdk-headless \
      procps \
      curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Spark driver runs in this container under client deploy mode, so it needs
# the same Iceberg + Hadoop AWS + AWS SDK jars the spark cluster image has.
# Versions must match docker/spark/Dockerfile exactly.
ARG ICEBERG_VERSION=1.6.0
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_VERSION=1.12.262
ARG MAVEN_BASE=https://repo1.maven.org/maven2

RUN mkdir -p /opt/spark_jars && \
    curl -fSL \
      "${MAVEN_BASE}/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar" \
      -o /opt/spark_jars/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar && \
    curl -fSL \
      "${MAVEN_BASE}/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
      -o /opt/spark_jars/iceberg-aws-bundle-${ICEBERG_VERSION}.jar && \
    curl -fSL \
      "${MAVEN_BASE}/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
      -o /opt/spark_jars/hadoop-aws-${HADOOP_AWS_VERSION}.jar && \
    curl -fSL \
      "${MAVEN_BASE}/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar" \
      -o /opt/spark_jars/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar && \
    chown -R airflow:root /opt/spark_jars

USER airflow

COPY requirements.txt /requirements.txt
# BuildKit cache mount: pip wheels persist across rebuilds in a host-side cache,
# so a touched requirements.txt only re-downloads what actually changed.
# uid/gid 50000 = airflow user inside the apache/airflow base image.
RUN --mount=type=cache,target=/home/airflow/.cache/pip,uid=50000,gid=0 \
    pip install -r /requirements.txt
