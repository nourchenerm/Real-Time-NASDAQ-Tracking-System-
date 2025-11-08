@echo off
echo ========================================
echo  SPARK CONSUMER - VERSION AVANCEE
echo ========================================
echo.
docker exec spark /opt/spark/bin/spark-submit --jars /tmp/jars/spark-sql-kafka-0-10_2.12-3.4.1.jar,/tmp/jars/kafka-clients-3.4.1.jar,/tmp/jars/commons-pool2-2.11.1.jar,/tmp/jars/spark-token-provider-kafka-0-10_2.12-3.4.1.jar /opt/spark-data/spark_consumer.py
pause