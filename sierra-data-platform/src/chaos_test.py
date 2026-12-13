"""Idea 3 - Chaos test: break Spark on purpose and prove the numbers do not change.

Module 06: a shuffle separates stages; if an executor fails, Spark re-runs the lost tasks.
We run the daily-sales job (read -> shuffle by venue/day -> aggregate) several times:
  1. baseline
  2. a Python worker is KILLED (os._exit) in 3 map tasks before the shuffle, on their first attempt
  3. 2 reduce tasks AFTER the shuffle raise an error on their first attempt
  4. both at once
  5. "retry storm": every POS file is sent twice; MD5 de-duplication must give the same files
Every run must produce the same checksum, to the cent. Spark's physical plan is saved too,
so you can point at the Exchange (= shuffle) that separates the two stages.

Run:  python src/chaos_test.py
"""
import contextlib
import hashlib
import io
import json
import os
import shutil
import time
from pathlib import Path

import pyarrow as pa
from pyspark import TaskContext
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

import config as C

OUT = C.DATA / "chaos"
LOG = OUT / "task_log"


def spark_session():
    return (SparkSession.builder.master("local[2,4]")      # 2 cores, up to 4 attempts per task
            .appName("sierra-chaos").config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false").config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.adaptive.enabled", "false")   # keep the plan readable: 8 reduce partitions
            .config("spark.sql.session.timeZone", "UTC").config("spark.sql.timestampType", "TIMESTAMP_NTZ")
            .config("spark.python.worker.reuse", "false").getOrCreate())


def make_probe(run, phase, kill_partitions, mode, log_dir):
    """Returns a mapInArrow function that logs each task attempt and fails on purpose."""
    def probe(batches):
        ctx = TaskContext.get()
        p, attempt = ctx.partitionId(), ctx.attemptNumber()
        fail = p in kill_partitions and attempt == 0
        rec = dict(run=run, phase=phase, partition=p, attempt=attempt, stage=ctx.stageId(),
                   outcome=("killed" if mode == "kill" else "error") if fail else "ok", ts=time.time())
        Path(log_dir, f"{run}_{phase}_{p}_{attempt}_{time.time_ns()}.json").write_text(json.dumps(rec))
        if fail and mode == "kill":
            os._exit(1)                         # the Python worker process dies, like a crashed executor
        if fail:
            raise RuntimeError(f"chaos: injected failure in partition {p}")
        for b in batches:
            yield b
    return probe


def daily_sales(spark, run, map_kill=(), reduce_fail=()):
    lines = spark.read.parquet(str(C.CLEAN / "pos_sales_lines")).select("venue_id", "business_date", "ticket_id", "net_sales")
    lines = lines.repartition(6)                         # 6 map tasks
    lines = lines.mapInArrow(make_probe(run, "map", set(map_kill), "kill", str(LOG)), lines.schema)
    agg = (lines.groupBy("venue_id", "business_date")    # <- shuffle (Exchange hashpartitioning)
           .agg(F.sum("net_sales").alias("net_sales"), F.countDistinct("ticket_id").alias("tickets")))
    agg = agg.mapInArrow(make_probe(run, "reduce", set(reduce_fail), "error", str(LOG)), agg.schema)
    return agg


def checksum(df):
    rows = sorted((r.venue_id, str(r.business_date), str(r.net_sales), r.tickets) for r in df.collect())
    return hashlib.sha256(repr(rows).encode()).hexdigest()[:16], len(rows), float(sum(float(r[2]) for r in rows))


def retry_storm(spark):
    reg = spark.read.parquet(str(C.RAW / "file_registry")).select("file_name", "pos_store_code", "business_date",
                                                                  "received_at", "md5")
    storm = reg.unionByName(reg.withColumn("file_name", F.concat("file_name", F.lit("_resent")))
                               .withColumn("received_at", F.col("received_at") + F.expr("INTERVAL 1 HOUR")))
    w = Window.partitionBy("pos_store_code", "business_date", "md5").orderBy("received_at")
    kept = lambda df: {r.md5 for r in df.withColumn("rk", F.row_number().over(w)).filter("rk = 1").select("md5").collect()}
    return dict(files_before=reg.count(), files_after_storm=storm.count(),
                unique_contents_before=len(kept(reg)), unique_contents_after=len(kept(storm)),
                identical=kept(reg) == kept(storm))


def main():
    if OUT.exists():
        shutil.rmtree(OUT)
    LOG.mkdir(parents=True)
    spark = spark_session()
    spark.sparkContext.setLogLevel("OFF")
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        daily_sales(spark, "plan").explain(mode="formatted")
    plan = buf.getvalue()
    (OUT / "spark_plan.txt").write_text(plan)
    shutil.rmtree(LOG); LOG.mkdir()

    scenarios = [("1_baseline", (), ()), ("2_kill_3_map_workers", (0, 2, 4), ()),
                 ("3_fail_2_reduce_tasks", (), (1, 5)), ("4_both", (1, 3, 5), (0, 2, 7)), ("5_baseline_again", (), ())]
    runs = []
    for name, mk, rf in scenarios:
        t = time.time()
        cs, n, total = checksum(daily_sales(spark, name, mk, rf))
        runs.append(dict(run=name, checksum=cs, venue_days=n, total_net_sales=round(total, 2),
                         seconds=round(time.time() - t, 1), killed_map_tasks=len(mk), failed_reduce_tasks=len(rf)))
        print(runs[-1])
    storm = retry_storm(spark)
    print(storm)
    spark.stop()

    attempts = [json.loads(p.read_text()) for p in LOG.glob("*.json")]
    pa.Table.from_pylist(attempts).to_pandas().to_parquet(OUT / "task_attempts.parquet")
    report = dict(runs=runs, all_checksums_identical=len({r["checksum"] for r in runs}) == 1,
                  retry_storm=storm, shuffles_in_plan=sum(1 for ln in plan.split("\n\n")[0].splitlines() if "Exchange (" in ln),
                  task_attempts=len(attempts), retried_tasks=sum(1 for a in attempts if a["attempt"] > 0))
    (OUT / "chaos_report.json").write_text(json.dumps(report, indent=2, default=str))
    print(json.dumps({k: v for k, v in report.items() if k != "runs"}, indent=2, default=str))


if __name__ == "__main__":
    main()
