FROM python:3.12-slim-bookworm

# Spark runs on the JVM -> Java 17
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# download the Spark-Kafka connector once at build time (faster, offline-safe start)
RUN python -c "from pyspark.sql import SparkSession; \
SparkSession.builder.master('local[1]').config('spark.jars.packages', \
'org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1').getOrCreate().stop()"

COPY stream_job.py .
CMD ["python", "-u", "stream_job.py"]
