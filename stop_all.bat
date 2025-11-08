@echo off
echo ========================================
echo  ARRET DE L'INFRASTRUCTURE
echo ========================================
echo.

echo Arret de tous les services...
docker-compose down

echo.
echo Services arretes avec succes !
echo.

pause