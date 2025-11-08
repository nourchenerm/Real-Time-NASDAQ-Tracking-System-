@echo off
echo ========================================
echo  DEMARRAGE SPARK -> HDFS
echo ========================================
echo.

docker exec -d spark /opt/spark/bin/spark-submit ^
    --jars /tmp/jars/spark-sql-kafka-0-10_2.12-3.4.1.jar ^
    /opt/spark-data/scripts/spark_to_hdfs.py

echo ✅ Spark HDFS démarré en arrière-plan
echo 📊 HDFS Interface: http://localhost:9870
pause