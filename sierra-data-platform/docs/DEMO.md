# Live demo script – 10 minutes

Before the class, on the presentation laptop: `python run_all.py --with-benchmark` once (about 11 minutes; the Scale test page needs the benchmark), then start the app: `streamlit run app/daily_report.py`. Speaker A drives the laptop,
speakers B and C talk. Every number below comes from the app.

| Time | Page | What to do | What to say (one line) |
|---|---|---|---|
| 0:00 | Business → Daily report | V03, report of 17 Oct | "Three days after the seafood supplier raised prices, the manager of V03 already knows – and which ingredients did it." |
| 1:00 | Business → Evaluation | point at the bar chart | "Same incidents, two systems: 2–10 days with the daily report, 29–44 days with the monthly close." |
| 2:00 | Big Data lab → Time machine | drag the slider across 07:00 | "Delta Lake keeps every commit. This is exactly what the 07:00 report showed – and here is the correction arriving. We checked all 3,640 reports: zero differences." |
| 3:30 | Where does this number come from? | V01, 25 Nov | "Click a number, see its whole history: the file and its fingerprint, the version that did not reconcile, the octopus held in quarantine, the invoice behind the hake price." |
| 4:30 | Data contracts | scroll to 18 Nov | "The POS vendor changed its format overnight. A naive loader would have reported zero sales. The contract stopped 23 files at the door." |
| 5:30 | Live stream (Kappa) | move the micro-batch slider | "One Friday as a stream. A 30-minute watermark loses €4,190 of late delivery orders. Kappa: same code, replay the log with a wider watermark – exact to the cent." |
| 6:45 | Chaos test | point at the red/green grid | "We killed Spark workers on purpose, before and after the shuffle. Spark re-ran them. Five runs, one checksum." |
| 7:45 | Distributed lab | toggle the partition, switch CP ↔ AP | "Shard by date and every night's writes hit one shard. During a partition we choose: no answer, or a possibly old answer with a warning." |
| 8:45 | Fraud graph | point at the red node | "The stock count looked fine, because the stolen ham was recorded as waste. The graph shows one person whose waste goes to the most expensive products – as a pseudonym: only HR can reveal who it is, with a written reason." |
| 9:30 | Scale test | point at pandas stopping | "At 25 million lines pandas runs out of memory; Spark stays at 1 GB. And DuckDB is fastest on one machine – the right tool depends on the scale." |

Backup if the laptop fails: `docs/demo_video.mp4` (3 min, captioned) and the screenshots in `docs/screenshots/`. The defence slides follow this order.
