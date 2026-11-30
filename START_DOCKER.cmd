@echo off
setlocal
cd /d "%~dp0"
if not defined DASHBOARD_PORT set "DASHBOARD_PORT=8081"
docker info >nul 2>&1
if errorlevel 1 (
    echo Docker Engine is not accessible. Start Docker Desktop and try again.
    pause
    exit /b 1
)
docker compose up --build --wait --wait-timeout 180
if errorlevel 1 (
    echo ChronosFlow did not start successfully. Recent logs follow.
    docker compose logs --tail 40
    pause
    exit /b 1
)
start "" "http://localhost:%DASHBOARD_PORT%"
echo ChronosFlow is running at http://localhost:%DASHBOARD_PORT%
echo Containers keep running after this window closes.
echo To stop them without deleting data, run: docker compose down
pause
