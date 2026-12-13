"""Idea 8 - Why this is a Big Data problem: the same query on 2M -> 50M ticket lines.

Module 01 (volume) and Module 06 (partitions). The group today: ~2M lines per quarter.
A group of 400 venues, or several years of history, reaches tens of millions.
The query: net sales and recipe cost per venue and day (a join + a grouping).
Engines:
  * pandas      - loads everything into one process's memory
  * DuckDB      - columnar, streams the data, single machine
  * PySpark     - splits the data into partitions and tasks (local[2] here; a cluster in production)
Each run is a separate process so its peak memory can be measured. A run that dies
(out of memory or over the time limit) is reported as such - nothing is extrapolated.

Run:  python src/benchmark_scale.py            (about 10 minutes)
"""
import json
import resource
import shutil
import subprocess
import sys
import time

import numpy as np
import psutil
import pyarrow as pa
import pyarrow.parquet as pq

import config as C

OUT = C.DATA / "benchmark"
SIZES = [2, 10, 25, 50]          # millions of ticket lines
CHUNK = 5_000_000
MEM_LIMIT_GB = 6                 # like a student laptop with 8 GB
TIMEOUT = 300


def generate(m):
    d = OUT / f"lines_{m}M"
    if d.exists():
        return d
    d.mkdir(parents=True)
    rng = np.random.default_rng(m)
    n_total, part = m * 1_000_000, 0
    venues = np.array([f"V{i:03d}" for i in range(1, 401)])
    prods = np.array([f"P{i}" for i in range(101, 129)])
    while n_total > 0:
        n = min(CHUNK, n_total)
        days = rng.integers(0, 365 * 3, n)
        t = pa.table({
            "venue_id": venues[rng.integers(0, 400, n)],
            "business_date": pa.array(np.datetime64("2024-01-01") + days.astype("timedelta64[D]")),
            "ticket_id": np.char.add("T", rng.integers(0, 10**12, n).astype(str)),
            "product_id": prods[rng.integers(0, len(prods), n)],
            "qty": rng.integers(1, 3, n).astype("int8"),
            "net_sales": np.round(rng.uniform(3, 25, n), 2),
        })
        pq.write_table(t, d / f"part_{part:03d}.parquet")
        part += 1
        n_total -= n
    pq.write_table(pa.table({"product_id": prods, "unit_cost": np.round(np.linspace(1.0, 7.5, len(prods)), 2)}),
                   OUT / "recipe_cost.parquet")
    return d


ENGINES = {
    "pandas": """
import pandas as pd, sys
lines = pd.read_parquet(sys.argv[1]); cost = pd.read_parquet(sys.argv[2])
df = lines.merge(cost, on="product_id")
df["cost"] = df.qty * df.unit_cost
r = df.groupby(["venue_id", "business_date"]).agg(net=("net_sales", "sum"), cost=("cost", "sum"), lines=("qty", "size"))
print(len(r), round(r.net.sum(), 2))
""",
    "duckdb": """
import duckdb, sys
con = duckdb.connect(); con.execute("SET memory_limit='4GB'; SET threads=2")
r = con.execute(f'''SELECT count(*), round(sum(net), 2) FROM (
  SELECT venue_id, business_date, sum(net_sales) net, sum(qty * unit_cost) cost, count(*) n
  FROM read_parquet('{sys.argv[1]}/*.parquet') l JOIN read_parquet('{sys.argv[2]}') c USING (product_id)
  GROUP BY 1, 2)''').fetchall()[0]
print(*r)
""",
    "spark": """
import sys
from pyspark.sql import SparkSession, functions as F
s = (SparkSession.builder.master("local[2]").config("spark.driver.memory", "3g").config("spark.ui.enabled", "false")
     .config("spark.ui.showConsoleProgress", "false").getOrCreate())
s.sparkContext.setLogLevel("OFF")
lines = s.read.parquet(sys.argv[1]); cost = s.read.parquet(sys.argv[2])
r = (lines.join(F.broadcast(cost), "product_id").groupBy("venue_id", "business_date")
     .agg(F.sum("net_sales").alias("net"), F.sum(F.col("qty") * F.col("unit_cost")).alias("cost"), F.count("*").alias("n")))
row = r.agg(F.count("*"), F.round(F.sum("net"), 2)).collect()[0]
print(row[0], row[1]); s.stop()
""",
}


def limit_memory():
    if sys.platform.startswith("linux"):
        b = MEM_LIMIT_GB * 1024 ** 3
        resource.setrlimit(resource.RLIMIT_DATA, (b, b))


def run(engine, path):
    """Run one engine in its own process tree and sample the tree's memory (works on Mac and Linux)."""
    script = OUT / f"bench_{engine}.py"   # not named like the library it imports
    script.write_text(ENGINES[engine])
    t = time.time()
    proc = subprocess.Popen([sys.executable, str(script), str(path), str(OUT / "recipe_cost.parquet")],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                            preexec_fn=limit_memory if engine == "pandas" else None)
    peak, ps = 0, psutil.Process(proc.pid)
    while proc.poll() is None:
        try:
            rss = sum(p.memory_info().rss for p in [ps] + ps.children(recursive=True))
            peak = max(peak, rss)
            if engine == "pandas" and rss > MEM_LIMIT_GB * 1024 ** 3:   # same 6 GB limit on Mac and Windows
                for q in ps.children(recursive=True) + [ps]:
                    q.kill()
                return dict(status="out of memory", seconds=round(time.time() - t, 1),
                            peak_gb=round(rss / 1024 ** 3, 2), result=f"over the {MEM_LIMIT_GB} GB limit")
        except psutil.Error:
            pass
        if time.time() - t > TIMEOUT:
            for p in ps.children(recursive=True) + [ps]:
                p.kill()
            return dict(status=f"over {TIMEOUT}s", seconds=TIMEOUT, peak_gb=round(peak / 1024 ** 3, 2), result=None)
        time.sleep(0.1)
    out, err = proc.communicate()
    secs, peak_gb = round(time.time() - t, 1), round(peak / 1024 ** 3, 2)
    if proc.returncode != 0:
        oom = "MemoryError" in err or "Unable to allocate" in err or "std::bad_alloc" in err or proc.returncode in (-9, 137)
        return dict(status="out of memory" if oom else "failed", seconds=secs, peak_gb=peak_gb, result=err.strip()[-200:])
    return dict(status="ok", seconds=secs, peak_gb=peak_gb, result=out.strip())


def main(sizes=SIZES):
    OUT.mkdir(parents=True, exist_ok=True)
    res_path = OUT / "results.json"
    results = json.loads(res_path.read_text()) if res_path.exists() else []
    for m in sizes:
        path = generate(m)
        size_mb = sum(f.stat().st_size for f in path.glob("*.parquet")) / 1024 ** 2
        for e in ENGINES:
            if any(r["million_lines"] == m and r["engine"] == e for r in results):
                continue
            r = dict(million_lines=m, engine=e, parquet_mb=round(size_mb), **run(e, path))
            print(r, flush=True)
            results.append(r)
            res_path.write_text(json.dumps(results, indent=2))


if __name__ == "__main__":
    main([int(a) for a in sys.argv[1:]] or SIZES)
