@echo off
setlocal
cd /d "%~dp0"
docker desktop start
docker compose --profile shop --profile ui --profile firebase up -d
if errorlevel 1 goto error
echo Paperlane will check for Firebase orders every 30 seconds.
echo Airflow can take a few minutes to start at http://localhost:8081
echo The public site stays available even when Docker is off.
pause
exit /b 0
:error
echo Unable to start. Check Docker Desktop and try again.
pause
exit /b 1
