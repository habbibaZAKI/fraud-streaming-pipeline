#!/usr/bin/env bash
# Mac / Linux: ./start_demo.sh
set -e
cd "$(dirname "$0")"
echo "== Real-Time Banking Fraud Detection - starting the demo =="
until docker info >/dev/null 2>&1; do echo "waiting for Docker to be running..."; sleep 5; done
echo "[1/3] Starting containers (first time: 5-10 min)..."
docker compose up --build -d
echo "[2/3] Waiting for the dashboard..."
until curl -s -o /dev/null http://localhost:8501; do sleep 3; done
echo "[3/3] Opening the dashboard..."
for url in http://localhost:8501 http://localhost:8080 http://localhost:8081; do
  (xdg-open "$url" || open "$url") >/dev/null 2>&1 || true
done
echo "Dashboard: http://localhost:8501 | Kafka UI: :8080 | MongoDB UI: :8081 | Spark UI: :4040"
echo "Stop with: docker compose down"
docker compose logs -f --tail 5 spark-streaming
