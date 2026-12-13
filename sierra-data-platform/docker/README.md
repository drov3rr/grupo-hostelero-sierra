# Real cluster and Kafka (Docker)

> Prepared for your Macs. It could NOT be executed in the environment where the project was built
> (no Docker there), so run it once before the presentation. Everything else in the project was run and tested.

Needs Docker Desktop (give it 6 GB of memory) and the data from `python run_all.py`.

## 1. Kill a Spark worker during a job

```bash
./docker/kill_worker_demo.sh
```
Open http://localhost:8080 while it runs: two workers, then one goes DEAD. Spark re-runs the lost
tasks on the surviving worker. The last line prints the checksum: it must equal the local baseline
(`identical: True`), the same total as the chaos test.

## 2. Kafka in front of the stream

```bash
cd docker && docker compose up -d --build     # cluster + Kafka
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 /app/docker/kafka_stream.py
# in another terminal, on the Mac:
pip install confluent-kafka
python docker/kafka_producer.py --speed 600
```
The console shows each micro-batch: 15-minute windows per venue filling up as Friday's events arrive.

## Stop everything
```bash
cd docker && docker compose down
```
