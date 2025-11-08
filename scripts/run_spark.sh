#!/bin/bash

echo "========================================"
echo "  SPARK → CASSANDRA STREAMING"
echo "========================================"
echo ""

/opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,com.datastax.spark:spark-cassandra-connector_2.12:3.4.0 \
  --conf spark.cassandra.connection.host=cassandra \
  --conf spark.cassandra.connection.port=9042 \
  /opt/spark-data/spark_to_cassandra.py