# Bien the Java 17 / Ubuntu 22.04 cua Spark 3.5.5: cung phien ban Spark voi pyspark==3.5.5 trong image Airflow
# (driver), cung Java 17 voi driver. Ban cu (apache/spark:3.5.5) chay Ubuntu 20.04 + Java 11.
# Rollback: docker compose build --build-arg SPARK_IMAGE=apache/spark:3.5.5 spark-master spark-worker
ARG SPARK_IMAGE=apache/spark:3.5.5-scala2.12-java17-python3-ubuntu
FROM ${SPARK_IMAGE}

# Image goc co Python 3.10, trong khi driver (Airflow, deploy-mode client) dung Python 3.12 -> PySpark bat buoc
# driver/executor khop minor version Python nen can cai them Python 3.12 cho worker.
# Build tu source python.org (khong dung PPA: tung cai nham goi khi PPA khong co python3.12).
#
# SHA-256 duoi day lay tu file da kiem chu ky GPG cua release manager Python 3.12
# (Thomas Wouters, fingerprint 7169 605F 62C7 5135 6D05 4A26 A821 E680 E5FA 6305) ngay 05/12/2026.
# Doi phien ban Python: tai .tgz + .tgz.asc, gpg --verify, roi cap nhat ca PYTHON_VERSION lan PYTHON_SHA256.
ARG PYTHON_VERSION=3.12.4
ARG PYTHON_SHA256=01b3c1c082196f3b33168d344a9c85fb07bfe0e7ecfe77fee4443420d1ce2ad9
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       build-essential zlib1g-dev libssl-dev libffi-dev libbz2-dev \
       libreadline-dev libsqlite3-dev liblzma-dev wget ca-certificates \
    && wget -q "https://www.python.org/ftp/python/${PYTHON_VERSION}/Python-${PYTHON_VERSION}.tgz" \
    && echo "${PYTHON_SHA256}  Python-${PYTHON_VERSION}.tgz" | sha256sum -c - \
    && tar xf "Python-${PYTHON_VERSION}.tgz" \
    && cd "Python-${PYTHON_VERSION}" \
    && ./configure --prefix=/usr/local --enable-optimizations --with-ensurepip=no \
    && make -j"$(nproc)" \
    && make altinstall \
    && cd .. \
    && rm -rf "Python-${PYTHON_VERSION}" "Python-${PYTHON_VERSION}.tgz" \
    && apt-get purge -y build-essential wget \
    && apt-get autoremove -y \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV PYSPARK_PYTHON=/usr/local/bin/python3.12

USER spark
