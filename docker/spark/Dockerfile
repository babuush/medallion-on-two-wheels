FROM apache/spark:3.5.4

USER root

# Version alignment:
#   hadoop-aws MUST match Spark 3.5's bundled Hadoop 3.3.4
#   aws-java-sdk-bundle 1.12.262 is what hadoop-aws 3.3.4 was compiled against
ARG ICEBERG_VERSION=1.6.0
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_VERSION=1.12.262
ARG MAVEN_BASE=https://repo1.maven.org/maven2

RUN curl -fSL \
      "${MAVEN_BASE}/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar" \
      -o /opt/spark/jars/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar && \
    curl -fSL \
      "${MAVEN_BASE}/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
      -o /opt/spark/jars/iceberg-aws-bundle-${ICEBERG_VERSION}.jar && \
    curl -fSL \
      "${MAVEN_BASE}/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
      -o /opt/spark/jars/hadoop-aws-${HADOOP_AWS_VERSION}.jar && \
    curl -fSL \
      "${MAVEN_BASE}/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar" \
      -o /opt/spark/jars/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

# numpy needed by assign_riders_job (power-law sampling tables).
RUN pip install --no-cache-dir numpy==1.24.4

USER spark
