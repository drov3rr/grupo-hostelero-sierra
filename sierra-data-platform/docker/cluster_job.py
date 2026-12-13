"""Daily sales per venue on the real cluster, slowed down on purpose so a worker can be stopped mid-job.
Prints a checksum that must equal the local baseline in data/chaos/chaos_report.json."""
import hashlib
import json
import time

from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("sierra-cluster-chaos").config("spark.sql.shuffle.partitions", "16").getOrCreate()
lines = spark.read.parquet("/app/data/clean/pos_sales_lines").select("venue_id", "business_date", "ticket_id", "net_sales")
lines = lines.repartition(32)


def slow(batches):          # ~2 s per task: long enough to stop a worker while tasks are running
    time.sleep(2)
    for b in batches:
        yield b


lines = lines.mapInArrow(slow, lines.schema)
agg = lines.groupBy("venue_id", "business_date").agg(F.sum("net_sales").alias("net_sales"),
                                                     F.countDistinct("ticket_id").alias("tickets"))
t = time.time()
rows = sorted((r.venue_id, str(r.business_date), str(r.net_sales), r.tickets) for r in agg.collect())
cs = hashlib.sha256(repr(rows).encode()).hexdigest()[:16]
base = json.load(open("/app/data/chaos/chaos_report.json"))["runs"][0]["checksum"]
print(f"\n=== cluster checksum {cs} | local baseline {base} | identical: {cs == base} | {time.time() - t:.0f}s ===\n")
spark.stop()
