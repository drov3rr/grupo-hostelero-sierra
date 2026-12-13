"""Spark Structured Streaming from Kafka: 15-minute sales windows per venue with a 30-minute watermark.
Run inside the cluster (see docker/README.md). Prints each micro-batch and writes Parquet to data/streaming/kafka_run."""
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("sierra-kafka-stream").config("spark.sql.shuffle.partitions", "6").getOrCreate()
schema = "event_id string, venue_id string, ticket_id string, event_ts timestamp, arrival_ts timestamp, net_cents long, channel string"
raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "pos-events").option("startingOffsets", "earliest").load())
events = raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e")).select("e.*")
sales = (events.withWatermark("event_ts", "30 minutes")
         .groupBy(F.window("event_ts", "15 minutes").alias("w"), "venue_id")
         .agg((F.sum("net_cents") / 100).alias("net_sales_eur"), F.count("*").alias("events")))
q1 = (sales.writeStream.outputMode("update").format("console").option("truncate", False).option("numRows", 8).start())
q2 = (sales.select(F.col("w.start").alias("window_start"), "venue_id", "net_sales_eur", "events")
      .writeStream.outputMode("append").format("parquet").option("path", "/app/data/streaming/kafka_run")
      .option("checkpointLocation", "/app/data/streaming/kafka_checkpoint").start())
spark.streams.awaitAnyTermination()
