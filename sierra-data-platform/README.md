# Grupo Hostelero Sierra – Daily reporting prototype

**Big Data Technology II · Final project** · Grupo Hostelero Sierra

| Member | Part of the defence |
|---|---|
| Nicolás Quetglas Sedliacikova | The problem and the decision: daily report at 07:00, alert at +2 points for 3 days |
| Álvaro Ruiz Muñoz | Architecture, data contracts and technology |
| Jaime Peñil Guldentops | Official figure, waste checks and live demo |
| Álvaro Prieto Álvarez | Evaluation, results and staggered pilot |

Grupo Hostelero Sierra (fictional, 40 restaurants) closes its accounts only once a month, with
files that arrive late, miss days or get corrected, and it records no food waste. This
prototype shows how a small Big Data platform replaces that with a **reliable 07:00 daily
report**, and measures whether that helps managers catch rising food costs earlier.

> All data is **simulated** (`src/generate_data.py`). The sector figures in the problem
> definition are real and cited there.

## Architecture

```
 landing/ (files as sent)        Data Lake (Parquet)                     Warehouse            Consumption
 ─────────────────────────       ───────────────────────────────────    ─────────────        ─────────────
 POS CajaFácil (; and ,)  ─┐     raw/      every file version + MD5     DuckDB star schema   Streamlit
 POS RestoPOS (tip incl.) ─┼──►  clean/    one definition of a sale ─►  facts + dimensions ─► daily report
 card/cash takings        ─┤     (PySpark) official version per day     data-quality tables  data quality
 supplier invoices        ─┤     curated/  daily KPIs per venue         alerts, evaluation   evaluation
 waste records, counts    ─┘
```

| Layer | Tool | Course module |
|---|---|---|
| Simulated sources | Python, Faker | M1 – data lifecycle (creation and capture) |
| Ingestion, cleaning, versions | **PySpark** | M04 – distributed processing, M06 – Spark |
| Data Lake zones | Parquet (raw / clean / curated) | M02 – storage |
| Data Warehouse | **DuckDB** (star schema) | M02–M03 – warehouse as analytical contract |
| Lakehouse | **Delta Lake** (delta-rs) | M02 – lakehouse table formats |
| Streaming | **Spark Structured Streaming** | M03 – Kappa · M06 – Kafka + Spark |
| Graph analysis | NetworkX + Graphviz | M02 – graph stores |
| Report | **Streamlit** + Altair | M02 – consumption |

## The professor's questions, and where the prototype answers them

| Question | Answer in the prototype |
|---|---|
| Which decision changes with next-morning figures? | Daily report tab: recipe cost jumps after the seafood price rise; the manager sees which ingredients moved and can change prep, orders or menu prices **the same week** instead of six weeks later. |
| A corrected file arrives after the report: which figure counts, and how does the manager know? | `pipeline_spark.resolve_versions`: every version kept in `raw/`; exact re-sends ignored by MD5; **official = latest version that reconciles with card and cash takings**; a venue-day closes 48 h after the report and later files become logged adjustments. The next report shows a **"Figure revised"** notice with the old and new figure. |
| What must staff capture about waste, and is it complete enough? | Product code from the master list, quantity, unit, reason (closed list), shift, staff, time. Usable only if records exist on ≥95% of days, ≥90% are entered by 07:00, and the **weekly stock reconciliation** leaves ≤3% unexplained (`dq_waste_by_venue`). |
| Did daily reporting help managers catch rising costs earlier? | **Staggered rollout**: group A got the daily report from 1 Oct, group B kept the monthly close. Days to detection per incident, extra cost absorbed before detection, and false alarms (`evaluation_*` tables, Evaluation tab). How the benefit would be verified in a real pilot: [below](#how-we-would-verify-the-benefit-in-a-real-pilot). |

## Results of the simulation

Each simulated incident is seen through both systems on the same venues (by rollout group: Evaluation tab).

| Incident (ground truth) | Venues | Daily report | Monthly close |
|---|---|---|---|
| Seafood price increase (13 Oct) | 30 | 4.4 days (4.9 in rollout group A) | 37 days |
| Over-portioning +25% (9 Nov) | 2 | 8 days | 36 days |
| Waste ×3 (16 Nov) | 3 | 3 days | 29 days |
| Staff record ~30% of waste | 5 | 10.4 days | 44 days |
| Waste typed in on Sundays only | 2 | 2 days | never |

* Seafood increase, extra cost absorbed before managers were told: ~€16k (daily) vs €163k–177k (monthly) per 15 venues. This is exposure before managers knew, not savings: what they do next is not simulated.
* All 3,640 official venue-day figures match the simulated true sales to the cent; 136 figures shown at 07:00 did not reconcile with takings and were later corrected, and 173 arrived after 07:00 – every one produced a "figure revised" notice.
* Limitation: the weekly stock-variance alert raised 6 false alarms out of 35 – the 3% threshold is close to normal counting noise.
* Limitation: these results come from a simulation we designed; the seafood rise is large and takings match sales exactly. The real test is the pilot below.

## How we would verify the benefit in a real pilot

The simulation shows the platform tells managers sooner; only a pilot can show that this lowers food cost.

| | |
|---|---|
| Primary metric | Actual food cost in points above target, from stock counts: (opening + purchases − closing) / net sales. Not the theoretical recipe cost that the alerts use. |
| Design | Randomised stepped-wedge rollout over the 40 venues, stratified by brand: 4 waves of 10 venues, one every 3 weeks. Every venue ends up with the daily report and is its own control before its turn. |
| Analysis | Difference-in-differences with venue and week fixed effects. |
| What is logged | Every alert, whether it was opened, and what the manager did (order, menu price, portion or supplier) and when. |
| Success criterion, fixed in advance | Food cost down by at least 0.5 points with a 95% confidence interval that excludes zero, and monthly savings above the platform's running cost. |
| Guardrails | False alarms per venue and week, and the share of alerts opened (alert fatigue). |


## Big Data lab – eight demonstrations beyond the obvious

Each one runs on the same data and is a page in the app (sidebar → *Big Data lab*).

| # | Demonstration | Course link | Result in the simulation |
|---|---|---|---|
| 1 | **Time machine (Delta Lake)** – every hourly ingestion is one ACID `MERGE` commit; time travel shows what the table said at any moment; Change Data Feed lists every overwrite | M02 lakehouse formats, ACID · M03 late corrections | 601 commits; time travel reproduces **3,640 / 3,640** 07:00 reports exactly; 138 figures overwritten later |
| 2 | **"Where does this number come from?"** – record-level lineage graph from any KPI back to the POS file (MD5, contract), the takings check, superseded versions, the Delta commit and the invoice that set each price | M01 metadata & lineage | One click per venue-day; platform-level lineage too |
| 3 | **Data contracts** – CajaFácil changes its export format without warning (18 Nov); a new dish appears before the product master knows it (25 Nov) | M03 event contracts · M01 quality | 23 files quarantined and released when contract v2 is registered; 1,506 lines held until the product exists; no wrong figure ever reaches the report |
| 4 | **Kappa architecture live** – one Friday replayed with Spark Structured Streaming, 15-min windows, watermark; then the same code replayed over the immutable log | M03 Lambda vs Kappa · M06 Kafka + Spark | 30-min watermark loses €4,190.76 of late delivery orders; Kappa replay with a 4 h watermark matches the batch to the cent (state 556 vs 200 rows) |
| 5 | **Chaos test** – Python workers killed and reduce tasks failed on purpose; every file re-sent | M06 tasks, shuffle, retries | 11 tasks retried; 5 / 5 runs identical checksum (€21,806,582.14); MD5 keeps 3,743 unique files out of 7,716 |
| 6 | **Distributed lab** – shard-key choice measured on the real 2 M lines; replica lag after revised figures; CAP during a partition (interactive) | M04 sharding, replication, lag, CAP | Date key: 100% of nightly writes on one shard; venue+date: balanced (1.04) and one shard per manager query; async replicas: 2.6% stale reads, fixed by read-your-writes |
| 7 | **Fraud graph** – staff → waste, supplier → venue, invoice = invoice | M02 graph stores | 4 / 4 simulated frauds found (theft disguised as waste, 3 duplicate invoices, 2 short deliveries), 1 false alarm with another real cause |
| 8 | **Scale test** – pandas vs DuckDB vs Spark from 2 M to 50 M lines | M01 volume · M06 partitions | pandas out of memory from 25 M (6 GB cap, applied on Linux); DuckDB fastest on one machine; Spark memory flat at ~1 GB and able to scale out |

Lessons learned while building it (worth telling): Spark summed floating-point amounts in a different
order on each run, so totals moved by a cent → line amounts are now exact `decimal(14,4)` and are summed
as decimals (daily totals are then stored rounded to the cent); and time-zone
conversions shifted arrival times by one hour → timestamps are stored without time zone (`TIMESTAMP_NTZ`).

## Completing the course map

| Demonstration | Course link | Result |
|---|---|---|
| **Governance & security** – data catalogue (owner, classification, personal data, retention, measured size), staff pseudonymised in the warehouse (it holds only a salted `staff_key`; the link to a person stays in the restricted reference zone), row-level security by role, names revealed only with a written reason, access log | M02 governance | A venue manager's `SELECT * FROM fact_waste` returns only their venue and no staff identity; the fraud graph flags a pseudonym and only HR can reveal the name; every query is logged |
| **Search index** – 35,185 documents (invoices, waste, products, contract incidents), inverted index in 3 shards, coordinator merging BM25 results, refresh every 6 h | M03–M04 search as a retrieval index | A duplicate invoice is in the warehouse at 11:00 but search finds it only after the 12:00 refresh: discovery, not truth |
| **From report to decision** – tomorrow's prep plan per venue and ingredient (weighted same-weekday forecast + safety stock), level chosen on October, backtested on November | M01 from data to decisions | Safety stock chosen on October, tested on November: short on 16.8% of ingredient-days vs 25.7% for "last week + 10%", with about the same food left over (+2.5% kg); at the same shortage level, about 30% less food left over than the buffer rule |
| **Cost & retention** – measured bytes per venue-day, lifecycle tiers, 6-year legal retention, AWS list prices | M02 storage cost, retention tiers | 6 years of data cost cents a month even at 400 venues; compute (~$72–101/month) is the real cost |
| **Data tests + CI** – 15 end-to-end checks against the ground truth; a GitHub Actions workflow (`.github/workflows/ci.yml`) runs the whole platform and the tests on every push (included; it runs when this folder is its own repository) | quality, governance | 15 / 15 pass |
| **Real cluster + Kafka (Docker)** – Spark master + 2 workers, stop a worker mid-job; Kafka producer and Spark streaming from Kafka | M04, M06 | Run on 12 Dec 2026: a worker stopped mid-job, Spark re-ran its tasks on the other one and gave the same checksum; Kafka → Spark stream verified – see `docker/README.md` |

## How to run it (Mac)

```bash
brew install openjdk@17            # PySpark needs Java 17 or later
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt    # includes deltalake (delta-rs) and networkx
python run_all.py                  # everything except the scale test (~7 min)
python run_all.py --with-benchmark # + scale test (~4 more min, 1.4 GB) – use this before a demo: the Scale test page needs it
python -m pytest -q tests          # 15 data tests
streamlit run app/daily_report.py  # opens the report in the browser
```

## Files

```
src/config.py           shared settings (dates, thresholds, folders)
src/generate_data.py    step 1 – simulated sources with realistic problems
src/pipeline_spark.py   step 2 – PySpark: landing → raw → clean → curated
src/build_warehouse.py  step 3 – DuckDB warehouse, data quality, alerts, evaluation
src/contracts.py        data contracts for the POS feeds
src/lakehouse_delta.py  Delta Lake MERGE, time travel, Change Data Feed, proof
src/lineage.py          record-level and platform-level lineage graphs
src/chaos_test.py       Spark fault injection and idempotency
src/streaming_kappa.py  Structured Streaming with watermark, Kappa replay
src/distributed_lab.py  shard keys, replica lag, CAP cluster model
src/fraud_graph.py      graph-based fraud detection
src/benchmark_scale.py  pandas vs DuckDB vs Spark
app/daily_report.py     Streamlit app: business pages
app/lab_pages.py        Streamlit app: Big Data lab pages
src/governance.py       catalogue, pseudonymisation, row-level security, access log
src/search_index.py     sharded inverted index (BM25) with refresh lag
src/forecast_prep.py    next-day prep plan and backtest
src/cost_model.py       storage tiers, retention, compute cost
tests/                  end-to-end data tests (pytest)
.github/workflows/      CI workflow: runs everything + tests on each push when this folder is its own repository
docker/                 Spark cluster + Kafka (docker compose)
docs/demo_video.mp4     3-minute captioned demo video
docs/Final_Project_Report_Grupo_Hostelero_Sierra.docx   the written report
run_all.py              runs everything
```

> Delta Lake note: the prototype writes Delta tables with **delta-rs** (`pip install deltalake`), which needs
> nothing else. Spark can read and write the same tables with the `delta-spark` package, which downloads
> its jars from Maven Central on first use.
