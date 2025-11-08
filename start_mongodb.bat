@echo off
echo ========================================
echo  DEMARRAGE SPARK -> MONGODB
echo ========================================
echo.

docker-compose up -d mongodb mongo-express
timeout 10

docker exec -d spark /opt/spark/bin/spark-submit ^
    --jars /tmp/jars/spark-sql-kafka-0-10_2.12-3.4.1.jar ^
    /opt/spark-data/scripts/spark_to_mongodb.py

echo ✅ MongoDB et Spark-MongoDB démarrés
echo 🌐 Mongo Express: http://localhost:8081
pause