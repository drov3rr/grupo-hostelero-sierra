"""Run the whole prototype end to end.

    python run_all.py                    # core pipeline + Big Data lab (about 8 minutes)
    python -m pytest -q tests            # data tests
    python run_all.py --with-benchmark   # also the 2M-50M scale test (about 4 more minutes, 1.4 GB on disk)
    streamlit run app/daily_report.py
"""
import subprocess
import sys
import time
from pathlib import Path

SRC = Path(__file__).resolve().parent / "src"
STEPS = [
    ("generate_data.py", "simulated sources (POS, takings, invoices, waste, stock counts)"),
    ("pipeline_spark.py", "PySpark: contracts, raw -> clean -> curated"),
    ("build_warehouse.py", "DuckDB warehouse, data quality, alerts, evaluation"),
    ("governance.py", "data catalogue, pseudonymised staff, access policies"),
    ("lakehouse_delta.py", "Delta Lake MERGE + time-travel proof"),
    ("chaos_test.py", "Spark chaos test"),
    ("streaming_kappa.py", "Structured Streaming, Kappa replay"),
    ("distributed_lab.py", "shards, replicas, CAP"),
    ("fraud_graph.py", "fraud graph"),
    ("search_index.py", "sharded search index with refresh lag"),
    ("forecast_prep.py", "prep plan forecast and backtest"),
    ("cost_model.py", "storage, retention and compute cost"),
]
if "--with-benchmark" in sys.argv:
    STEPS.append(("benchmark_scale.py", "pandas vs DuckDB vs Spark, 2M-50M lines"))
total = time.time()
for step, what in STEPS:
    t = time.time()
    print(f"\n========== {step} – {what}", flush=True)
    subprocess.run([sys.executable, str(SRC / step)], check=True, cwd=SRC)
    print(f"---------- done in {time.time() - t:.0f}s", flush=True)
print(f"\nAll done in {(time.time() - total) / 60:.1f} min. Open the app with:  streamlit run app/daily_report.py")
