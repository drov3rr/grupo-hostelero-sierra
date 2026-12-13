#!/usr/bin/env bash
# Live demo: start the job on the 2-worker cluster, stop one worker in the middle, compare the checksum.
set -euo pipefail
cd "$(dirname "$0")"
docker compose up -d --build spark-master spark-worker-1 spark-worker-2
sleep 10
echo ">>> submitting the job (watch http://localhost:8080)"
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /app/docker/cluster_job.py &
JOB=$!
sleep 25
echo ">>> stopping spark-worker-2 while its tasks are running"
docker stop spark-worker-2
wait $JOB
echo ">>> starting spark-worker-2 again"
docker start spark-worker-2
