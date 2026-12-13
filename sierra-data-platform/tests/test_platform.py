"""Data tests: the platform's promises, checked on every run (python run_all.py, then pytest).

These are not unit tests of functions only; they check the numbers end to end against the
simulated ground truth, so a change that breaks a business rule fails the build.
"""
import json
import sys
from pathlib import Path

import duckdb
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
import config as C  # noqa: E402
import contracts  # noqa: E402
import governance  # noqa: E402


@pytest.fixture(scope="session")
def wh():
    return duckdb.connect(str(C.WAREHOUSE), read_only=True)


def j(path):
    return json.loads((C.DATA / path).read_text())


# ---------- correctness of the official figures ----------
def test_official_sales_match_ground_truth(wh):
    gt = pd.read_csv(C.DATA / "ground_truth" / "pos_file_log.csv").groupby(["venue_id", "business_date"]).true_net_sales.max()
    log = wh.sql("SELECT venue_id, business_date::VARCHAR AS business_date, official_net_sales FROM report_log").df() \
        .set_index(["venue_id", "business_date"]).official_net_sales
    diff = (log - gt.reindex(log.index)).abs()
    assert len(log) == 40 * 91
    assert (diff > 0.05).sum() == 0, "an official figure differs from the true sales"


def test_every_venue_day_has_a_final_figure(wh):
    assert wh.execute("SELECT count(*) FROM report_log WHERE official_net_sales IS NULL").fetchall()[0][0] == 0


def test_exact_duplicates_are_ignored(wh):
    truth = (pd.read_csv(C.DATA / "ground_truth" / "pos_file_log.csv").kind == "duplicate").sum()
    assert wh.execute("SELECT count(*) FROM file_registry WHERE is_duplicate").fetchall()[0][0] == truth


def test_revisions_are_flagged_to_managers(wh):
    n = wh.execute("""SELECT count(*) FROM report_log
                      WHERE abs(coalesce(net_sales_at_report, 0) - official_net_sales) > 0.05
                        AND NOT revised_after_report""").fetchall()[0][0]
    assert n == 0, "a figure changed after the 07:00 report without a revision notice"


# ---------- data contracts ----------
def test_no_file_rejected_and_quarantined_files_released(wh):
    s = wh.sql("SELECT contract_status, count(*) n FROM file_registry GROUP BY 1").df().set_index("contract_status").n
    assert "rejected" not in s.index
    assert s.get("quarantined_then_released", 0) > 0


def test_contract_rejects_a_broken_file(tmp_path):
    bad = tmp_path / "T01_20261201_202612020100.csv"
    bad.write_text("FECHA;HORA;LOCAL;TICKET;ARTICULO;DESCRIPCION;UDS;PVP_UNIT;DTO_EUR;IMPORTE;PROPINA;CANAL\n"
                   "01/12/2026;13:00;T01;X1;A-101;HAM;1;9.5;0;9.5;0;SALA\n")   # decimal point, contract v1 wants a comma
    version, violations = contracts.check_file(bad, "CAJAFACIL")
    assert version is None and any("number format" in v or "date format" in v for v in violations)


# ---------- lakehouse, chaos, streaming ----------
def test_time_travel_reproduces_every_report():
    p = j("lakehouse/proof.json")
    assert p["report_mismatches"] == 0 and p["final_mismatches"] == 0


def test_spark_is_deterministic_under_failures():
    r = j("chaos/chaos_report.json")
    assert r["all_checksums_identical"] and r["retried_tasks"] > 0 and r["retry_storm"]["identical"]


def test_kappa_replay_matches_batch():
    runs = {r["run"]: r for r in j("streaming/summary.json")["runs"]}
    assert runs["B_replay_watermark_4h"]["matches_batch"]
    assert runs["A_watermark_30min"]["streamed_total_cents"] == runs["C_replay_of_A"]["streamed_total_cents"]


# ---------- evaluation and fraud ----------
def test_daily_report_detects_every_incident_faster(wh):
    ev = wh.sql("SELECT * FROM evaluation_summary").df()
    assert (ev.detected_daily == ev.venues).all()
    both = ev.dropna(subset=["avg_days_monthly"])
    assert (both.avg_days_daily < both.avg_days_monthly).all()


def test_fraud_graph_finds_all_simulated_frauds():
    s = j("fraud/summary.json")
    assert s["incidents_found"] == s["incidents"]


# ---------- governance ----------
def test_manager_sees_only_own_venue_and_no_staff(wh):
    df = governance.governed_query(wh, "venue_manager", "test.manager", "fact_waste", venue="V12")
    assert set(df.venue_id) == {"V12"}
    assert not {"staff_id", "staff_key", "name_masked", "name"} & set(df.columns)


def test_names_need_a_reason(wh):
    no = governance.governed_query(wh, "hr_investigator", "test.hr", "fact_waste", venue="V12", limit=5)
    yes = governance.governed_query(wh, "hr_investigator", "test.hr", "fact_waste", venue="V12",
                                    reason="Test: fraud case HR-TEST-001", limit=5)
    assert "name" not in no.columns and "name" in yes.columns


def test_warehouse_keeps_only_pseudonyms(wh):
    cols = wh.sql("SELECT table_name, column_name FROM information_schema.columns WHERE column_name = 'staff_id' "
                  "OR (table_name = 'dim_staff' AND column_name = 'name')").df()
    assert cols.empty, f"real staff identifiers found in the warehouse: {cols.values.tolist()}"


def test_manager_cannot_read_other_tables(wh):
    with pytest.raises(PermissionError):
        governance.governed_query(wh, "venue_manager", "test.manager", "file_registry", venue="V12")
