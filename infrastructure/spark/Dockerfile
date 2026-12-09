ARG SPARK_IMAGE=apache/spark:3.5.5-scala2.12-java17-python3-ubuntu
FROM ${SPARK_IMAGE}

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
