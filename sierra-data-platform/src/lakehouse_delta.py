"""Idea 1 - Lakehouse with Delta Lake: ACID MERGE of late corrections + time travel.

Module 02 names lakehouse table formats (Delta Lake, Iceberg, Hudi). Here the official daily
sales table is a Delta table. Every hourly ingestion run is ONE atomic commit (MERGE):
  * a new venue-day is inserted
  * a later version replaces the stored one only if it reconciles with takings
    (or the stored one did not)
Because Delta keeps every commit, we can ask "what did the table say on Wednesday at 07:00?"
(time travel) and "what changed, and when?" (Change Data Feed) without any extra audit code.

We then PROVE it: time travel reproduces exactly the figure every 07:00 report showed.

Uses delta-rs (`pip install deltalake`): the same open Delta format that Spark reads with the
delta-spark package (Spark + Delta needs Maven; delta-rs needs nothing else).

Run:  python src/lakehouse_delta.py
"""
import json
import warnings
import shutil
import time

import duckdb
import pandas as pd
import pyarrow as pa
from deltalake import CommitProperties, DeltaTable, write_deltalake

import config as C

warnings.filterwarnings("ignore", category=DeprecationWarning)

LAKEHOUSE = C.DATA / "lakehouse"
TABLE = LAKEHOUSE / "sales_daily"
INDEX = LAKEHOUSE / "commit_index.parquet"

SCHEMA = pa.schema([("venue_id", pa.string()), ("business_date", pa.date32()), ("net_sales", pa.float64()),
                    ("tickets", pa.int64()), ("reconciles", pa.bool_()), ("source_version", pa.string()),
                    ("available_at", pa.timestamp("us")), ("loaded_by_run", pa.timestamp("us"))])


def versions():
    con = duckdb.connect()
    df = con.sql(f"""SELECT venue_id, business_date, net_sales, tickets, reconciles, version_key AS source_version,
                            available_at, date_trunc('hour', available_at) + INTERVAL 1 HOUR AS run_at
                     FROM read_parquet('{(C.CLEAN / 'pos_file_versions').as_posix()}/*.parquet')
                     ORDER BY available_at""").df()
    return df


def build():
    if LAKEHOUSE.exists():
        shutil.rmtree(LAKEHOUSE)
    LAKEHOUSE.mkdir(parents=True)
    v = versions()
    runs = v.groupby("run_at", sort=True)
    index = []
    t0 = time.time()
    for i, (run_at, batch) in enumerate(runs):
        # inside one run keep the preferred version per venue-day (reconciling first, then latest)
        batch = (batch.sort_values(["reconciles", "available_at"]).groupby(["venue_id", "business_date"]).tail(1)
                 .drop(columns="run_at").assign(loaded_by_run=run_at))
        src = pa.Table.from_pandas(batch, schema=SCHEMA, preserve_index=False)
        meta = CommitProperties(custom_metadata={"simulated_run_at": str(run_at), "files": str(len(batch))})
        if i == 0:
            write_deltalake(TABLE, src, mode="overwrite", partition_by=None,
                            configuration={"delta.enableChangeDataFeed": "true"}, commit_properties=meta)
            stats = {"num_target_rows_inserted": len(batch), "num_target_rows_updated": 0}
        else:
            dt = DeltaTable(TABLE)
            stats = (dt.merge(src, "t.venue_id = s.venue_id AND t.business_date = s.business_date",
                              source_alias="s", target_alias="t", commit_properties=meta)
                     .when_matched_update_all(predicate="s.reconciles OR NOT t.reconciles")
                     .when_not_matched_insert_all()
                     .execute())
        index.append(dict(delta_version=i, simulated_run_at=run_at, files=len(batch),
                          inserted=stats.get("num_target_rows_inserted", 0),
                          updated=stats.get("num_target_rows_updated", 0)))
    pd.DataFrame(index).to_parquet(INDEX)
    DeltaTable(TABLE).create_checkpoint()
    print(f"Delta table built: {len(index)} commits in {time.time() - t0:.0f}s")
    return pd.DataFrame(index)


def as_of(ts, index=None):
    """Delta version that was current at a simulated timestamp."""
    index = pd.read_parquet(INDEX) if index is None else index
    ok = index[index.simulated_run_at <= pd.Timestamp(ts)]
    return None if ok.empty else int(ok.delta_version.max())


def table_as_of(ts, index=None):
    v = as_of(ts, index)
    if v is None:
        return pd.DataFrame(columns=[f.name for f in SCHEMA])
    dt = DeltaTable(TABLE)
    dt.load_as_version(v)
    return dt.to_pandas()


def prove():
    """Time travel must reproduce every 07:00 report and the final official figures."""
    idx = pd.read_parquet(INDEX)
    log = duckdb.connect().sql(f"""SELECT venue_id, business_date, net_sales_at_report, official_net_sales
                                   FROM read_parquet('{(C.CLEAN / 'venue_day_report_log').as_posix()}/*.parquet')""").df()
    log["business_date"] = pd.to_datetime(log.business_date).dt.date
    mismatches, checked = 0, 0
    for day in sorted(log.business_date.unique()):
        report_at = pd.Timestamp(day) + pd.Timedelta(hours=24 + C.REPORT_HOUR)
        snap = table_as_of(report_at, idx)
        snap = snap[pd.to_datetime(snap.business_date).dt.date == day][["venue_id", "net_sales"]]
        exp = log[log.business_date == day].merge(snap, on="venue_id", how="left")
        a, b = exp.net_sales_at_report.fillna(-1).round(2), exp.net_sales.fillna(-1).round(2)
        mismatches += int((a != b).sum())
        checked += len(exp)
    final = DeltaTable(TABLE).to_pandas()
    final["business_date"] = pd.to_datetime(final.business_date).dt.date
    f = log.merge(final, on=["venue_id", "business_date"])
    final_mismatch = int((f.official_net_sales.round(2) != f.net_sales.round(2)).sum())
    cdf = pa.table(DeltaTable(TABLE).load_cdf(starting_version=0).read_all()).to_pandas()
    result = dict(commits=len(idx), report_snapshots_checked=checked, report_mismatches=mismatches,
                  final_rows=len(final), final_mismatches=final_mismatch,
                  cdf_rows=len(cdf), cdf_change_types=cdf["_change_type"].value_counts().to_dict())
    (LAKEHOUSE / "proof.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    build()
    prove()
