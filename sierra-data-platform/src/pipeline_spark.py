"""Step 2 - PySpark pipeline: landing -> raw -> clean -> curated (the Data Lake zones).

1. File registry   : list every POS file that arrived, with its MD5 hash, venue, business
                     date and arrival time. Exact re-sends get the same hash and are ignored
                     (idempotency: a retry must never count sales twice).
2. Raw zone        : every file version stored as Parquet exactly as received, never overwritten.
3. Clean zone      : both POS formats unified into ONE definition of a sale
                     (net sales = amount after discount, without tip, without VAT).
4. Version rules   : which figure is official for each venue-day, what the 07:00 report
                     showed, whether it was revised later and by how much.
5. Curated zone    : daily KPIs per venue (net sales, theoretical food cost at the latest
                     invoice price, recorded waste cost, food cost %).

Run:  python src/pipeline_spark.py
"""
import hashlib
import re
import time
from datetime import datetime

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

import config as C
import contracts

FILE_RE = re.compile(r"(?P<store>[A-Z]+-?\d+)_(?P<bdate>\d{8})_(?P<recv>\d{12})\.csv$")


def spark_session():
    return (SparkSession.builder.master("local[2]").appName("sierra-pipeline")
            .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.driver.memory", "3g")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.timestampType", "TIMESTAMP_NTZ")   # wall-clock times, no time-zone shifts
            .getOrCreate())


def build_file_registry(spark):
    """Scan the landing folder. The MD5 hash identifies exact duplicates."""
    rows = []
    for vendor_dir in sorted((C.LANDING / "pos").iterdir()):
        for f in sorted(vendor_dir.glob("*.csv")):
            m = FILE_RE.search(f.name)
            rows.append((f.name, vendor_dir.name.upper(), m["store"],
                         datetime.strptime(m["bdate"], "%Y%m%d").date(),
                         datetime.strptime(m["recv"], "%Y%m%d%H%M"),
                         hashlib.md5(f.read_bytes()).hexdigest(), str(f)))
    checks = {c["file_name"]: c for c in contracts.run([(__import__("pathlib").Path(r[6]), r[1], r[4]) for r in rows])}
    rows = [r + (checks[r[0]]["contract_version"], checks[r[0]]["contract_status"], checks[r[0]]["available_at"],
                 checks[r[0]]["violations_at_arrival"], checks[r[0]]["quarantine_hours"]) for r in rows]
    reg = spark.createDataFrame(rows, "file_name string, pos_vendor string, pos_store_code string, "
                                      "business_date date, received_at timestamp_ntz, md5 string, path string, "
                                      "contract_version int, contract_status string, available_at timestamp_ntz, "
                                      "violations_at_arrival string, quarantine_hours double")
    first = Window.partitionBy("pos_store_code", "business_date", "md5").orderBy("received_at")
    reg = reg.withColumn("is_duplicate", F.row_number().over(first) > 1)
    return reg


def ingest_raw(spark, reg):
    """Raw zone: one Parquet dataset per vendor, every version kept, plus lineage columns."""
    meta = reg.select("file_name", "received_at", "available_at", "md5", "is_duplicate", "contract_version")
    paths = lambda v, ver: [r.path for r in reg.filter((F.col("pos_vendor") == v) & (F.col("contract_version") == ver))
                            .select("path").collect()]
    read_a = lambda files: (spark.read.option("header", True).option("sep", ";").option("inferSchema", False).csv(files)
                            .withColumn("file_name", F.regexp_extract(F.input_file_name(), r"([^/]+\.csv)$", 1))
                            .join(meta, "file_name"))
    a = read_a(paths("CAJAFACIL", 1))
    read_a(paths("CAJAFACIL", 2)).write.mode("overwrite").parquet(str(C.RAW / "pos_cajafacil_v2"))
    b = (spark.read.option("header", True).option("inferSchema", False)
         .csv(str(C.LANDING / "pos" / "restopos" / "*.csv"))
         .withColumn("file_name", F.regexp_extract(F.input_file_name(), r"([^/]+\.csv)$", 1))
         .join(meta, "file_name"))
    a.write.mode("overwrite").parquet(str(C.RAW / "pos_cajafacil"))
    b.write.mode("overwrite").parquet(str(C.RAW / "pos_restopos"))
    reg.drop("path").write.mode("overwrite").parquet(str(C.RAW / "file_registry"))


def to_clean(spark):
    """Unify both vendors into one schema and one definition of a sale."""
    num = lambda c: F.regexp_replace(F.col(c), ",", ".").cast("double")
    venues = spark.read.option("header", True).csv(str(C.REFERENCE / "venues.csv"))
    pmap = spark.read.option("header", True).csv(str(C.REFERENCE / "product_map.csv"))

    a = (spark.read.parquet(str(C.RAW / "pos_cajafacil"))
         .select(F.lit("CAJAFACIL").alias("pos_vendor"),
                 F.to_date("FECHA", "dd/MM/yyyy").alias("business_date"),
                 F.col("LOCAL").alias("pos_store_code"), F.col("TICKET").alias("ticket_id"),
                 F.col("ARTICULO").alias("vendor_sku"), F.col("UDS").cast("int").alias("qty"),
                 num("IMPORTE").alias("amount_incl_vat"),          # after discount, tip NOT included
                 num("DTO_EUR").alias("discount"), num("PROPINA").alias("tip"),
                 F.when(F.col("CANAL") == "SALA", "dine_in").when(F.col("CANAL") == "LLEVAR", "takeaway")
                  .otherwise(F.lower("CANAL")).alias("channel"),
                 "file_name", "received_at", "available_at", "md5", "is_duplicate"))
    a2 = (spark.read.parquet(str(C.RAW / "pos_cajafacil_v2"))       # contract v2: same meaning, new names/formats
          .select(F.lit("CAJAFACIL").alias("pos_vendor"), F.to_date("FECHA", "yyyy-MM-dd").alias("business_date"),
                  F.col("LOCAL").alias("pos_store_code"), F.col("TICKET").alias("ticket_id"),
                  F.col("ARTICULO").alias("vendor_sku"), F.col("UDS").cast("int").alias("qty"),
                  F.col("IMPORTE_NETO").cast("double").alias("amount_incl_vat"),
                  F.col("DTO_EUR").cast("double").alias("discount"), F.col("PROPINA").cast("double").alias("tip"),
                  F.when(F.col("CANAL") == "SALA", "dine_in").when(F.col("CANAL") == "LLEVAR", "takeaway")
                   .otherwise(F.lower("CANAL")).alias("channel"),
                  "file_name", "received_at", "available_at", "md5", "is_duplicate"))
    b = (spark.read.parquet(str(C.RAW / "pos_restopos"))
         .select(F.lit("RESTOPOS").alias("pos_vendor"), F.to_date("business_date").alias("business_date"),
                 F.col("store_code").alias("pos_store_code"), F.col("order_id").alias("ticket_id"),
                 F.col("sku").alias("vendor_sku"), F.col("qty").cast("int").alias("qty"),
                 (F.col("gross_amount").cast("double") - F.col("tip_amount").cast("double")).alias("amount_incl_vat"),  # remove tip
                 F.col("discount_amount").cast("double").alias("discount"), F.col("tip_amount").cast("double").alias("tip"),
                 F.col("channel"), "file_name", "received_at", "available_at", "md5", "is_duplicate"))

    pmap = pmap.withColumn("added_on", F.to_timestamp("added_on", "yyyy-MM-dd HH:mm"))
    lines = (a.unionByName(a2).unionByName(b)
             .filter(~F.col("is_duplicate") & F.col("available_at").isNotNull())
             .join(F.broadcast(venues.select("venue_id", "pos_store_code")), "pos_store_code")
             .join(F.broadcast(pmap), ["pos_vendor", "vendor_sku"], "left")
             .withColumn("net_sales", F.round(F.col("amount_incl_vat") / (1 + C.VAT), 4).cast("decimal(14,4)"))  # exact sums
             # row-level contract: a product the master data does not know yet is quarantined
             .withColumn("unknown_product", F.col("product_id").isNull() | (F.col("added_on") > F.col("available_at"))))
    lines.filter("unknown_product").groupBy("venue_id", "business_date", "file_name", "vendor_sku", "added_on") \
        .agg(F.count("*").alias("lines"), F.round(F.sum("net_sales"), 2).cast("double").alias("net_sales")) \
        .write.mode("overwrite").parquet(str(C.CLEAN / "quarantined_lines"))
    # each file gives one version without unknown rows (at availability) and, if it had any,
    # a released version with every row once the product is added to the master data
    release = (lines.filter("unknown_product").groupBy("file_name")
               .agg(F.max(F.greatest("added_on", "available_at")).alias("released_at")))
    base = lines.filter(~F.col("unknown_product")).withColumn("version_key", F.col("file_name"))
    released = (lines.join(release, "file_name").filter(F.col("product_id").isNotNull())
                .withColumn("available_at", F.col("released_at")).drop("released_at")
                .withColumn("version_key", F.concat("file_name", F.lit("#released"))))
    out = base.unionByName(released).drop("added_on", "unknown_product")
    unmapped = lines.filter("unknown_product").count()
    out.write.mode("overwrite").partitionBy("business_date").parquet(str(C.CLEAN / "_all_versions_lines"))
    return unmapped


def resolve_versions(spark):
    """Decide the official figure per venue-day, and what the 07:00 report showed."""
    lines = spark.read.parquet(str(C.CLEAN / "_all_versions_lines"))
    pay = (spark.read.option("header", True).csv(str(C.LANDING / "payments" / "*.csv"))
           .select("venue_id", F.to_date("business_date").alias("business_date"),
                   F.col("total_collected").cast("double")))
    versions = (lines.groupBy("venue_id", "business_date", "version_key", "file_name", "received_at", "available_at")
                .agg(F.round(F.sum("net_sales"), 2).cast("double").alias("net_sales"),
                     F.round(F.sum(F.col("amount_incl_vat") + F.col("tip")), 2).alias("collected_per_pos"),
                     F.countDistinct("ticket_id").alias("tickets"), F.count("*").alias("lines"))
                .join(pay, ["venue_id", "business_date"], "left")
                .withColumn("reconciliation_gap_pct",
                            F.round(100 * (F.col("collected_per_pos") - F.col("total_collected")) / F.col("total_collected"), 2))
                .withColumn("reconciles", F.abs("reconciliation_gap_pct") <= 1.0))
    w = Window.partitionBy("venue_id", "business_date").orderBy("available_at")
    versions = versions.withColumn("version_no", F.row_number().over(w))
    versions.write.mode("overwrite").parquet(str(C.CLEAN / "pos_file_versions"))

    report_ts = F.to_timestamp(F.concat(F.date_add("business_date", 1).cast("string"), F.lit(f" {C.REPORT_HOUR:02d}:00:00")))
    v = (versions.withColumn("report_at", report_ts)
         .withColumn("close_at", F.col("report_at") + F.expr(f"INTERVAL {C.CLOSE_AFTER_HOURS} HOURS")))
    latest = Window.partitionBy("venue_id", "business_date").orderBy(F.col("available_at").desc())
    # official = latest version that reconciles; if none reconciles, the latest version (flagged)
    ranked = v.withColumn("pref", F.row_number().over(
        Window.partitionBy("venue_id", "business_date").orderBy(F.col("reconciles").desc(), F.col("available_at").desc())))
    official = ranked.filter("pref = 1").select(
        "venue_id", "business_date", F.col("version_key").alias("official_file"),
        F.col("available_at").alias("official_received_at"), F.col("version_no").alias("official_version"),
        F.col("net_sales").alias("official_net_sales"), F.col("reconciles").alias("official_reconciles"),
        "report_at", "close_at")
    at_report = (v.filter(F.col("available_at") <= F.col("report_at"))
                 .withColumn("rk", F.row_number().over(latest)).filter("rk = 1")
                 .select("venue_id", "business_date", F.col("net_sales").alias("net_sales_at_report"),
                         F.col("reconciles").alias("reconciles_at_report")))
    n_versions = v.groupBy("venue_id", "business_date").agg(
        F.countDistinct("file_name").alias("versions_received"),
        F.max((F.col("received_at") <= F.col("report_at")).cast("int")).alias("arrived_before_report"))

    # all venue-days that should exist (40 venues x 91 days), so missing days are visible
    venues = spark.read.option("header", True).csv(str(C.REFERENCE / "venues.csv")).select("venue_id", "rollout_group")
    cal = spark.sql(f"SELECT explode(sequence(to_date('{C.START}'), to_date('{C.END}'), interval 1 day)) AS business_date")
    log = (venues.crossJoin(cal).join(official, ["venue_id", "business_date"], "left")
           .join(at_report, ["venue_id", "business_date"], "left").join(n_versions, ["venue_id", "business_date"], "left")
           .withColumn("status_at_report",
                       F.when(F.col("net_sales_at_report").isNull() & (F.col("arrived_before_report") == 1), "quarantined")
                        .when(F.col("net_sales_at_report").isNull(), "missing")
                        .when(~F.col("reconciles_at_report"), "provisional_unreconciled")
                        .otherwise("provisional"))
           .withColumn("revision_eur", F.round(F.col("official_net_sales") - F.coalesce("net_sales_at_report", F.lit(0.0)), 2))
           .withColumn("revision_pct", F.round(100 * F.col("revision_eur") / F.col("official_net_sales"), 2))
           .withColumn("revised_after_report", (F.col("official_received_at") > F.col("report_at")) & (F.abs("revision_pct") > 0.01))
           .withColumn("manager_alert", F.col("revised_after_report") & (F.abs("revision_pct") > C.REVISION_ALERT_PCT))
           .withColumn("final_status",
                       F.when(F.col("official_received_at").isNull(), "missing")
                        .when(F.col("official_received_at") > F.col("close_at"), "adjusted_after_close")
                        .when(~F.col("official_reconciles"), "closed_unreconciled")
                        .otherwise("closed")))
    log.write.mode("overwrite").parquet(str(C.CLEAN / "venue_day_report_log"))

    # clean zone: only the official version's lines
    off = official.select("venue_id", "business_date", F.col("official_file").alias("version_key"))
    (lines.join(off, ["venue_id", "business_date", "version_key"])
     .write.mode("overwrite").partitionBy("business_date").parquet(str(C.CLEAN / "pos_sales_lines")))


def curated_kpis(spark):
    lines = spark.read.parquet(str(C.CLEAN / "pos_sales_lines"))
    recipes = spark.read.option("header", True).csv(str(C.REFERENCE / "recipes.csv")) \
        .withColumn("qty_per_portion", F.col("qty_per_portion").cast("double"))
    inv = (spark.read.option("header", True).csv(str(C.LANDING / "invoices" / "*.csv"))
           .select("venue_id", F.to_date("delivery_date").alias("delivery_date"), "ingredient_id", "supplier",
                   F.col("qty").cast("double"), F.col("unit_price").cast("double"), F.col("total").cast("double")))
    inv.write.mode("overwrite").parquet(str(C.CLEAN / "purchases"))
    waste = (spark.read.option("header", True).csv(str(C.LANDING / "waste" / "*.csv"))
             .select("venue_id", F.to_date("business_date").alias("business_date"), "ingredient_id",
                     F.col("qty").cast("double"), "unit", "reason", "shift", "staff_id",
                     F.to_timestamp("recorded_at", "yyyy-MM-dd HH:mm").alias("recorded_at")))

    # theoretical ingredient usage = units sold x recipe
    usage = (lines.groupBy("venue_id", "business_date", "product_id").agg(F.sum("qty").alias("units"))
             .join(F.broadcast(recipes), "product_id")
             .groupBy("venue_id", "business_date", "ingredient_id")
             .agg(F.sum(F.col("units") * F.col("qty_per_portion")).alias("theoretical_qty")))

    # as-of price: latest invoice price for that venue and ingredient on or before the date
    def with_price(df, date_col):
        df = df.withColumn("_rid", F.monotonically_increasing_id())
        j = df.join(inv.select("venue_id", "ingredient_id", "delivery_date", "unit_price"),
                    ["venue_id", "ingredient_id"]).filter(F.col("delivery_date") <= F.col(date_col))
        w = Window.partitionBy("_rid").orderBy(F.col("delivery_date").desc())
        return j.withColumn("rk", F.row_number().over(w)).filter("rk = 1").drop("rk", "delivery_date", "_rid")

    usage = with_price(usage, "business_date").withColumn("theoretical_cost", F.col("theoretical_qty") * F.col("unit_price"))
    usage.write.mode("overwrite").parquet(str(C.CURATED / "daily_ingredient_usage"))
    waste_c = with_price(waste, "business_date").withColumn("waste_cost", F.col("qty") * F.col("unit_price"))
    waste_c.write.mode("overwrite").parquet(str(C.CLEAN / "waste_records"))

    sales = lines.groupBy("venue_id", "business_date").agg(
        F.round(F.sum("net_sales"), 2).cast("double").alias("net_sales"), F.countDistinct("ticket_id").alias("tickets"))
    cost = usage.groupBy("venue_id", "business_date").agg(F.round(F.sum("theoretical_cost"), 2).alias("theoretical_food_cost"))
    wcost = waste_c.groupBy("venue_id", "business_date").agg(
        F.round(F.sum("waste_cost"), 2).alias("recorded_waste_cost"), F.count("*").alias("waste_records"))
    daily = (sales.join(cost, ["venue_id", "business_date"], "left").join(wcost, ["venue_id", "business_date"], "left")
             .fillna(0, ["recorded_waste_cost", "waste_records"])
             .withColumn("food_cost_pct", F.round(100 * (F.col("theoretical_food_cost") + F.col("recorded_waste_cost")) / F.col("net_sales"), 2)))
    daily.write.mode("overwrite").parquet(str(C.CURATED / "daily_venue_kpis"))
    return daily.count()


def main():
    t0 = time.time()
    spark = spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    reg = build_file_registry(spark)
    print(f"[1] file registry: {reg.count()} files, {reg.filter('is_duplicate').count()} exact duplicates ignored")
    ingest_raw(spark, reg)
    print(f"[2] raw zone written ({time.time() - t0:.0f}s)")
    unmapped = to_clean(spark)
    reg.groupBy("contract_status").count().show()
    print(f"[3] unified lines written, lines quarantined for unknown products: {unmapped} ({time.time() - t0:.0f}s)")
    resolve_versions(spark)
    log = spark.read.parquet(str(C.CLEAN / "venue_day_report_log"))
    log.groupBy("status_at_report").count().show()
    log.groupBy("final_status").count().show()
    print(f"[4] revised after report: {log.filter('revised_after_report').count()}, "
          f"manager alerts: {log.filter('manager_alert').count()} ({time.time() - t0:.0f}s)")
    n = curated_kpis(spark)
    print(f"[5] curated daily KPIs: {n} venue-days ({time.time() - t0:.0f}s)")
    spark.stop()


if __name__ == "__main__":
    main()
