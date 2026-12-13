"""Idea 4 - Kappa architecture live: one day of tickets replayed as a stream.

Module 03 (Lambda vs Kappa): Kappa keeps ONE processing path and re-runs it over the
immutable event log when logic changes. Module 06 mentions Kafka + Spark.

* Event log: every ticket line of Friday 13 Nov 2026 becomes an event with its EVENT time
  (when the ticket was rung up) and an ARRIVAL time (when it reached head office).
  Delivery-platform orders often arrive in late batches, up to 2.5 h after the sale.
* Spark Structured Streaming reads the log file by file (each file = 20 min of arrivals),
  keeps 15-minute sales windows per venue, and uses a 30-minute WATERMARK: events older
  than the watermark are dropped, so state stays small.
* Run A (30-min watermark) loses some late delivery orders -> the totals do not match the batch.
* Run B = Kappa replay: same code, same log, watermark changed to 4 h -> matches the batch
  to the cent. Run C replays A again: identical result (the log is immutable).

Run:  python src/streaming_kappa.py
"""
import json
import shutil
import time
from datetime import date

import duckdb
import numpy as np
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config as C

DAY = date(2026, 11, 13)
OUT = C.DATA / "streaming"
LOG_DIR = OUT / "event_log"


def build_event_log():
    """Turn the official POS lines of DAY into an append-only event log (JSON lines)."""
    if OUT.exists():
        shutil.rmtree(OUT)
    LOG_DIR.mkdir(parents=True)
    con = duckdb.connect()
    off = con.sql(f"""SELECT venue_id, replace(official_file, '#released', '') AS file_name
                      FROM read_parquet('{(C.CLEAN / 'venue_day_report_log').as_posix()}/*.parquet')
                      WHERE business_date = DATE '{DAY}'""").df()
    con.register("off", off)
    ev = con.sql(f"""
        SELECT o.venue_id, TICKET AS ticket_id, strptime(FECHA || ' ' || HORA, '%d/%m/%Y %H:%M') AS sold_at,
               CAST(round(replace(IMPORTE, ',', '.')::DOUBLE / 1.1 * 100) AS BIGINT) AS net_cents,
               CASE CANAL WHEN 'SALA' THEN 'dine_in' ELSE 'takeaway' END AS channel
        FROM read_parquet('{(C.RAW / 'pos_cajafacil').as_posix()}/*.parquet') r JOIN off o USING (file_name)
        UNION ALL
        SELECT o.venue_id, order_id, order_ts::TIMESTAMP,
               CAST(round((gross_amount::DOUBLE - tip_amount::DOUBLE) / 1.1 * 100) AS BIGINT), channel
        FROM read_parquet('{(C.RAW / 'pos_restopos').as_posix()}/*.parquet') r JOIN off o USING (file_name)""").df()
    ev = ev.sort_values(["venue_id", "ticket_id", "sold_at", "net_cents", "channel"], kind="stable").reset_index(drop=True)
    rng = np.random.default_rng(7)   # rows are sorted first, so the same seed gives the same log every time
    n = len(ev)
    # event time: the minute on the ticket plus random seconds
    ev["event_ts"] = ev.sold_at + pd.to_timedelta(rng.integers(0, 60, n), unit="s")
    delay = rng.uniform(5, 90, n)                                      # normal: seconds
    slow = rng.random(n) < 0.07
    delay[slow] = rng.uniform(120, 900, slow.sum())                   # network hiccups: minutes
    batch = (ev.channel.values == "delivery_platform") & (rng.random(n) < 0.25)
    delay[batch] = rng.uniform(35 * 60, 150 * 60, batch.sum())         # platform sends orders in late batches
    ev["arrival_ts"] = ev.event_ts + pd.to_timedelta(delay, unit="s")
    ev["event_id"] = [f"E{i:07d}" for i in range(n)]
    ev = ev.sort_values("arrival_ts")
    ev["arrival_file"] = ev.arrival_ts.dt.floor("20min")
    for t, g in ev.groupby("arrival_file"):
        g[["event_id", "venue_id", "ticket_id", "event_ts", "arrival_ts", "net_cents", "channel"]].assign(
            event_ts=lambda x: x.event_ts.dt.strftime("%Y-%m-%d %H:%M:%S"),
            arrival_ts=lambda x: x.arrival_ts.dt.strftime("%Y-%m-%d %H:%M:%S"),
        ).to_json(LOG_DIR / f"arrivals_{t:%Y%m%d_%H%M}.json", orient="records", lines=True)
    meta = dict(day=str(DAY), events=int(n), files=int(ev.arrival_file.nunique()),
                batch_total_cents=int(ev.net_cents.sum()),
                late_over_30min=int(((ev.arrival_ts - ev.event_ts) > pd.Timedelta(minutes=30)).sum()))
    return meta


def spark_session():
    return (SparkSession.builder.master("local[2]").appName("sierra-kappa")
            .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
            .config("spark.sql.shuffle.partitions", "4").config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.streaming.numRecentProgressUpdates", "500").getOrCreate())


def run_stream(spark, name, watermark):
    out = OUT / f"run_{name}"
    schema = "event_id string, venue_id string, ticket_id string, event_ts timestamp, arrival_ts timestamp, " \
             "net_cents long, channel string"
    events = (spark.readStream.schema(schema).option("maxFilesPerTrigger", 1).json(str(LOG_DIR)))
    sales = (events.withWatermark("event_ts", watermark)
             .groupBy(F.window("event_ts", "15 minutes").alias("w"), "venue_id")
             .agg(F.sum("net_cents").alias("net_cents"), F.count("*").alias("events")))

    def sink(df, batch_id):
        (df.select(F.col("w.start").alias("window_start"), "venue_id", "net_cents", "events")
         .withColumn("batch_id", F.lit(batch_id)).write.mode("append").parquet(str(out / "updates")))

    t = time.time()
    q = (sales.writeStream.outputMode("update").foreachBatch(sink)
         .option("checkpointLocation", str(out / "checkpoint")).trigger(availableNow=True).start())
    q.awaitTermination()
    prog = []
    for p in q.recentProgress:
        ops = p.get("stateOperators") or [{}]
        prog.append(dict(run=name, batch_id=p["batchId"], input_rows=p["numInputRows"],
                         watermark=p.get("eventTime", {}).get("watermark"),
                         max_event_time=p.get("eventTime", {}).get("max"),
                         dropped_by_watermark=ops[0].get("numRowsDroppedByWatermark", 0),
                         state_rows=ops[0].get("numRowsTotal", 0), duration_ms=p["durationMs"].get("triggerExecution")))
    prog = pd.DataFrame(prog)
    prog.to_parquet(out / "progress.parquet")
    upd = pd.read_parquet(out / "updates")
    final = upd.sort_values("batch_id").groupby(["window_start", "venue_id"]).tail(1)
    return dict(run=name, watermark=watermark, micro_batches=int(prog.batch_id.nunique()),
                seconds=round(time.time() - t, 1), streamed_total_cents=int(final.net_cents.sum()),
                streamed_events=int(final.events.sum()), dropped_by_watermark=int(prog.dropped_by_watermark.sum()),
                max_state_rows=int(prog.state_rows.max()))


def main():
    meta = build_event_log()
    print(meta)
    spark = spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    runs = [run_stream(spark, "A_watermark_30min", "30 minutes"),
            run_stream(spark, "B_replay_watermark_4h", "4 hours"),
            run_stream(spark, "C_replay_of_A", "30 minutes")]
    spark.stop()
    for r in runs:
        r["matches_batch"] = r["streamed_total_cents"] == meta["batch_total_cents"]
        r["missing_eur"] = round((meta["batch_total_cents"] - r["streamed_total_cents"]) / 100, 2)
        print(r)
    (OUT / "summary.json").write_text(json.dumps(dict(meta=meta, runs=runs), indent=2))


if __name__ == "__main__":
    main()
