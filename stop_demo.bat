@echo off
title Fraud Detection - Stop demo
cd /d "%~dp0"
echo Stopping all demo containers...
docker compose down
echo Done. (Stored predictions are kept; run "docker compose down -v" to delete them.)
pause
