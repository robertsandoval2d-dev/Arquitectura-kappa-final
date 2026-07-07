#!/bin/bash
echo "Esperando a que Kafka y MongoDB estén listos..."
sleep 15 

echo "Iniciando PySpark Structured Streaming Job..."
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.mongodb.spark:mongo-spark-connector_2.12:10.4.0 \
  /app/spark_job.py