@echo off
title Fraud Detection - Real-Time Demo
cd /d "%~dp0"
echo ============================================================
echo   Real-Time Banking Fraud Detection - starting the demo
echo ============================================================
echo.

REM ---- 1. make sure Docker Desktop is running ----
docker info >nul 2>&1
if not errorlevel 1 goto docker_ready
echo [1/4] Docker Desktop is not running - starting it...
if exist "C:\Program Files\Docker\Docker\Docker Desktop.exe" start "" "C:\Program Files\Docker\Docker\Docker Desktop.exe"
:wait_docker
timeout /t 5 /nobreak >nul
docker info >nul 2>&1
if errorlevel 1 (
    echo       still waiting for Docker...
    goto wait_docker
)
:docker_ready
echo [1/4] Docker is running.

REM ---- 2. build and start all containers ----
echo [2/4] Starting Kafka, Spark, MongoDB, producer and dashboard
echo       (the first time takes 5-10 minutes to download and build)...
docker compose up --build -d
if errorlevel 1 (
    echo.
    echo ERROR: docker compose failed. Scroll up to see the reason.
    pause
    exit /b 1
)

REM ---- 3. wait for the dashboard ----
echo [3/4] Waiting for the dashboard to come online...
:wait_dash
timeout /t 3 /nobreak >nul
curl -s -o nul http://localhost:8501
if errorlevel 1 goto wait_dash
echo       Dashboard is up. Predictions start appearing in about 30-60 seconds.

REM ---- 4. open the browser tabs ----
echo [4/4] Opening the dashboard, Kafka UI and MongoDB UI...
start "" http://localhost:8501
start "" http://localhost:8080
start "" http://localhost:8081

echo.
echo ============================================================
echo   Demo is running!
echo     Dashboard ......... http://localhost:8501
echo     Kafka UI .......... http://localhost:8080
echo     MongoDB UI ........ http://localhost:8081
echo     Spark UI .......... http://localhost:4040
echo.
echo   Live Spark micro-batches are shown below (Ctrl+C to stop
echo   watching - the demo keeps running).
echo   To stop everything: double-click stop_demo.bat
echo ============================================================
echo.
docker compose logs -f --tail 5 spark-streaming
