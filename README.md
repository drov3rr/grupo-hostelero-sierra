# Sierra Data Platform · Grupo Hostelero Sierra

Big Data Technology II, Universidad Francisco de Vitoria · Final project · Defence: Saturday 19 December 2026

**Team:** Nicolás Quetglas Sedliacikova · Álvaro Ruiz Muñoz · Jaime Peñil Guldentops · Álvaro Prieto Álvarez

| Member | Part of the defence | Slides |
|---|---|---|
| Nicolás Quetglas Sedliacikova | The problem and the decision: daily report at 07:00 and the +2 points / 3 days alert | 1–6 |
| Álvaro Ruiz Muñoz | Architecture, data contracts and technology | 7–9 |
| Jaime Peñil Guldentops | Official figure, waste checks and live demo | 10–12 |
| Álvaro Prieto Álvarez | Evaluation, results and staggered pilot | 13–16 |

Start with `00_Support_material_guide.pdf`: it explains what each folder contains.

| Folder | Contents |
|---|---|
| `01_Slides` | The presentation (`Presentacion_Sierra.html` runs offline in Chrome; the PDF is the backup) and the decision workbook (Excel) |
| `02_Architecture` | Architecture diagram and the quarantine flow |
| `03_Cost_calculation` | Cost model for 40 and 400 venues (Excel with live formulas, JSON, CSV) |
| `04_Data_samples` | Rows from the incoming files, the warehouse tables and the automatic proofs |
| `05_Demo_evidence` | Demo video and screenshots of the app |
| `06_Report` | Written report (DOCX and PDF) |
| `sierra-data-platform` | Source code of the platform and the app (see below) |

All company data is simulated (40 venues, 1 September to 30 November 2026) and calibrated with published sector figures.

To view the slides from GitHub, download `01_Slides/Presentacion_Sierra.html` and open it in Google Chrome. Press F for full screen.

## Running the platform yourself

The code behind the app and the demo video is in `sierra-data-platform/`. It needs Python 3.12 and Java 17.

```bash
cd sierra-data-platform
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python run_all.py --with-benchmark    # about 11 minutes; builds data/ and the DuckDB warehouse
python -m pytest -q tests             # 15 end-to-end checks
streamlit run app/daily_report.py     # opens the app in the browser
```

`sierra-data-platform/README.md` explains each step, and `sierra-data-platform/docker/README.md` covers the optional Spark cluster and Kafka.
