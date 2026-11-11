
FROM apache/spark:3.5.3

USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    build-essential wget ca-certificates \
    libssl-dev zlib1g-dev libbz2-dev \
    libreadline-dev libsqlite3-dev \
    libffi-dev liblzma-dev && \
    wget -q https://www.python.org/ftp/python/3.11.10/Python-3.11.10.tgz && \
    tar -xzf Python-3.11.10.tgz && \
    cd Python-3.11.10 && \
    ./configure --prefix=/opt/python311 && \
    make -j2 && \
    make install && \
    cd / && \
    rm -rf Python-3.11.10 Python-3.11.10.tgz && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV PYSPARK_PYTHON=/opt/python311/bin/python3.11

USER spark
