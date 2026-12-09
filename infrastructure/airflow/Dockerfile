ARG AIRFLOW_IMAGE=apache/airflow:2.9.3
FROM ${AIRFLOW_IMAGE}

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

ARG MAVEN=https://repo1.maven.org/maven2
RUN mkdir -p /opt/spark-jars && cd /opt/spark-jars \
    && curl -fsSLO "$MAVEN/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.6.1/iceberg-spark-runtime-3.5_2.12-1.6.1.jar" \
    && curl -fsSLO "$MAVEN/org/apache/iceberg/iceberg-aws-bundle/1.6.1/iceberg-aws-bundle-1.6.1.jar" \
    && curl -fsSLO "$MAVEN/com/oracle/database/jdbc/ojdbc11/23.4.0.24.05/ojdbc11-23.4.0.24.05.jar" \
    && printf '%s\n' \
       "87e7184f31ef0caac415bbdfcf1bc4943346a58b98d747dc83434f7139e12acb  iceberg-spark-runtime-3.5_2.12-1.6.1.jar" \
       "d14a49ced66a20cbd30f73ebb379646248d784fc5cd49d7295d36524380330e3  iceberg-aws-bundle-1.6.1.jar" \
       "87fb13d9cdbfee487bc38142d8ac531dc235ba3abe5d9c46369496883b2eb5b3  ojdbc11-23.4.0.24.05.jar" \
       | sha256sum -c - \
    && chmod 644 /opt/spark-jars/*.jar

USER airflow

RUN pip install --no-cache-dir \
    "apache-airflow==2.9.3" \
    "apache-airflow-providers-apache-spark==5.2.1" \
    "pyspark==3.5.5" \
    "trino==0.328.0"

RUN mkdir -p /opt/airflow/.ivy2
