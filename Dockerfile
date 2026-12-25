FROM apache/airflow:2.9.1-python3.11

USER root

# Java é necessário para o PySpark
RUN apt-get update && apt-get install -y \
    openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt