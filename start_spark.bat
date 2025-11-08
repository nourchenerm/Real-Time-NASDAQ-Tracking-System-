@echo off
echo ========================================
echo  DEMARRAGE DE SPARK CONSUMER
echo ========================================
echo.
docker exec spark bash /opt/spark-data/run_spark.sh
pause