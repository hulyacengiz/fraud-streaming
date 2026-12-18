# Spark + PySpark environment (shared by training and streaming)
# Spark runs inside a container to avoid local PySpark/Hadoop (winutils) setup issues on Windows.
# Works on both x86-64 (Intel/AMD) and arm64 (Apple Silicon) machines.
FROM python:3.12-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/* \
 # the JVM folder name depends on the CPU architecture (…-amd64 / …-arm64): give it a fixed alias
 && ln -sfn "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /usr/lib/jvm/default-java \
 && /usr/lib/jvm/default-java/bin/java -version

ENV JAVA_HOME=/usr/lib/jvm/default-java \
    PYTHONUNBUFFERED=1

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# The project code is NOT copied into the image: docker-compose mounts the project folder at /app
WORKDIR /app
