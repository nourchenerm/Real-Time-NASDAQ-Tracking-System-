@echo off
echo ========================================
echo  DEMARRAGE DU PRODUCER NASDAQ
echo ========================================
echo.

echo Verification que Kafka est pret...
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092 2>nul
if errorlevel 1 (
    echo ERREUR: Kafka n'est pas pret. Lancez d'abord start_all.bat
    pause
    exit /b 1
)

echo.
echo Creation du topic nasdaq-stocks...
docker exec kafka kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --topic nasdaq-stocks --partitions 3 --replication-factor 1

echo.
echo Demarrage du producer...
docker-compose up -d producer

echo.
echo Affichage des logs (Ctrl+C pour quitter)...
docker logs -f producer

pause