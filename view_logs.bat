@echo off
echo ========================================
echo  AFFICHAGE DES LOGS
echo ========================================
echo.
echo 1. Producer
echo 2. Spark
echo 3. Kafka
echo 4. Tous les services
echo.

set /p choice="Choisissez (1-4): "

if "%choice%"=="1" docker logs -f producer
if "%choice%"=="2" docker logs -f spark
if "%choice%"=="3" docker logs -f kafka
if "%choice%"=="4" docker-compose logs -f

pause