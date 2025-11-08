@echo off
echo ========================================
echo  DEMARRAGE DE L'INFRASTRUCTURE BIG DATA
echo ========================================
echo.

echo [1/3] Demarrage des services Docker...
docker-compose up -d

echo.
echo [2/3] Attente du demarrage (30 secondes)...
timeout /t 30 /nobreak

echo.
echo [3/3] Verification de l'etat des services...
docker-compose ps

echo.
echo ========================================
echo  SERVICES DISPONIBLES
echo ========================================
echo  - Kafka:          localhost:9092
echo  - Zookeeper:      localhost:2181
echo  - Hadoop:         http://localhost:9870
echo  - Spark UI:       http://localhost:4040
echo ========================================
echo.

pausedocker