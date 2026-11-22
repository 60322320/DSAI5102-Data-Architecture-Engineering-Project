# Airflow + Java + PySpark (local mode) + S3A/JDBC jars baked in.
# Spark runs inside the Airflow worker, so no separate Spark cluster is needed.
ARG AIRFLOW_VERSION=2.10.5
FROM apache/airflow:${AIRFLOW_VERSION}-python3.11

USER root
# default-jre-headless = OpenJDK 17 on Debian bookworm; JAVA_HOME is arch-independent this way
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless curl \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java

# Jars for Spark: S3A (MinIO) + PostgreSQL JDBC. hadoop-aws must match the Hadoop
# version bundled with PySpark 3.5.x (3.3.4); aws-java-sdk-bundle 1.12.262 pairs with it.
RUN mkdir -p /opt/spark-jars \
 && curl -fsSL -o /opt/spark-jars/hadoop-aws-3.3.4.jar \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
 && curl -fsSL -o /opt/spark-jars/aws-java-sdk-bundle-1.12.262.jar \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
 && curl -fsSL -o /opt/spark-jars/postgresql-42.7.4.jar \
      https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar \
 && chmod -R a+r /opt/spark-jars

USER airflow
ARG AIRFLOW_VERSION=2.10.5
COPY requirements.txt /tmp/requirements.txt
# Airflow's official constraints keep provider/library versions compatible.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.11.txt"
