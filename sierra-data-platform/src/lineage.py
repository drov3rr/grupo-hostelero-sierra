"""Idea 2 - "Where does this number come from?" Record-level lineage as a graph.

Module 01: "if a dashboard number is questioned, lineage helps trace it back".
For any venue-day, this builds the graph from the KPI on the screen back to:
  KPI -> official sales version -> POS file (MD5, contract, arrival time) -> card/cash takings check
      -> superseded versions and ignored duplicates (why they were NOT used)
      -> Delta commit that made the figure official
  KPI -> recipe cost -> ingredients used x price -> the supplier invoice that set each price
It returns Graphviz DOT (rendered by Streamlit) plus the facts as a table.
"""
from datetime import timedelta

import duckdb
import pandas as pd

import config as C

BLUE, GREY, ORANGE, RED, INK = "#257de0", "#9a9a9a", "#f47230", "#dc3c3d", "#191919"

DATASET_LINEAGE = [  # platform-level lineage: source -> target (tool)
    ("POS files (CajaFácil, RestoPOS)", "Contract check", "Python"),
    ("Contract check", "raw / pos_* (Parquet)", "PySpark"),
    ("Card & cash takings", "clean / pos_file_versions", "PySpark"),
    ("raw / pos_* (Parquet)", "clean / pos_file_versions", "PySpark"),
    ("Product master", "clean / pos_file_versions", "PySpark"),
    ("clean / pos_file_versions", "lakehouse / sales_daily (Delta)", "delta-rs MERGE"),
    ("clean / pos_file_versions", "clean / pos_sales_lines", "PySpark"),
    ("Supplier invoices", "clean / purchases", "PySpark"),
    ("Recipes", "curated / daily_ingredient_usage", "PySpark"),
    ("clean / pos_sales_lines", "curated / daily_ingredient_usage", "PySpark"),
    ("clean / purchases", "curated / daily_ingredient_usage", "PySpark"),
    ("Waste records", "clean / waste_records", "PySpark"),
    ("curated / daily_ingredient_usage", "curated / daily_venue_kpis", "PySpark"),
    ("clean / waste_records", "curated / daily_venue_kpis", "PySpark"),
    ("curated / daily_venue_kpis", "DuckDB warehouse", "DuckDB"),
    ("Stock counts", "DuckDB warehouse", "DuckDB"),
    ("DuckDB warehouse", "Daily report 07:00", "Streamlit"),
    ("lakehouse / sales_daily (Delta)", "Time machine", "Streamlit"),
]


def dataset_dot():
    lines = ['digraph G { rankdir=LR; bgcolor="transparent"; node [shape=box, style="rounded", fontname="Helvetica", '
             f'fontsize=10, color="{GREY}"]; edge [color="{GREY}", fontname="Helvetica", fontsize=8, fontcolor="#666666"];']
    for a, b, tool in DATASET_LINEAGE:
        lines.append(f'"{a}" -> "{b}" [label="{tool}"];')
    lines.append("}")
    return "\n".join(lines)


def _q(con, sql, *p):
    return con.execute(sql, list(p)).df()


def record_lineage(con, venue_id, day):
    """Return (dot, facts DataFrame) for one venue-day."""
    k = _q(con, "SELECT * FROM fact_daily_venue WHERE venue_id = ? AND business_date = ?", venue_id, day)
    if k.empty:
        return None, None
    k = k.iloc[0]
    v = _q(con, "SELECT * FROM dim_venue WHERE venue_id = ?", venue_id).iloc[0]
    log = _q(con, "SELECT * FROM report_log WHERE venue_id = ? AND business_date = ?", venue_id, day).iloc[0]
    vers = _q(con, """SELECT * FROM pos_file_versions WHERE venue_id = ? AND business_date = ? ORDER BY available_at""",
              venue_id, day)
    files = _q(con, """SELECT * FROM file_registry WHERE pos_store_code = ? AND business_date = ? ORDER BY received_at""",
               v.pos_store_code, day)
    quar = _q(con, "SELECT * FROM quarantined_lines WHERE venue_id = ? AND business_date = ?", venue_id, day)
    usage = _q(con, """SELECT u.ingredient_id, i.name, i.supplier, u.theoretical_qty, u.unit_price, u.theoretical_cost
                       FROM fact_ingredient_usage u JOIN dim_ingredient i USING (ingredient_id)
                       WHERE venue_id = ? AND business_date = ? ORDER BY theoretical_cost DESC LIMIT 3""", venue_id, day)
    inv_glob = (C.LANDING / "invoices" / "*.csv").as_posix()
    facts = []

    def node(nid, label, color=INK, style="rounded", fill="white"):
        return f'"{nid}" [label="{label}", color="{color}", style="{style},filled", fillcolor="{fill}", fontcolor="{INK}"];'

    out = ['digraph L { rankdir=RL; bgcolor="transparent"; nodesep=0.25; ranksep=0.45;',
           'node [shape=box, fontname="Helvetica", fontsize=9, penwidth=1.4]; edge [fontname="Helvetica", fontsize=8, '
           f'color="{GREY}", fontcolor="#666666"];']
    out.append(node("kpi", f"FOOD COST {k.food_cost_pct:.1f}%\\n{v.venue_name}\\n{day:%a %d %b %Y}", BLUE, fill="#eaf2fc"))
    out.append(node("sales", f"Net sales €{k.net_sales:,.2f}\\n(no VAT, no tips)", BLUE))
    out.append(node("cost", f"Recipe cost €{k.theoretical_food_cost:,.2f}\\n= {k.recipe_cost_pct:.1f}% of sales", BLUE))
    out.append('"sales" -> "kpi" [label="divides"]; "cost" -> "kpi" [label="adds"];')
    if k.recorded_waste_cost:
        out.append(node("waste", f"Recorded waste €{k.recorded_waste_cost:,.2f}\\n{int(k.waste_records)} records", BLUE))
        out.append('"waste" -> "kpi" [label="adds"];')
    facts.append(("KPI", f"Food cost {k.food_cost_pct:.2f}% = (recipe cost + waste) / net sales"))

    # sales lineage
    for _, r in vers.iterrows():
        nid = f"ver_{r.version_no}"
        official = r.version_key == log.official_file
        label = (f"Version {r.version_no}{' (released from quarantine)' if '#released' in r.version_key else ''}\\n"
                 f"usable {r.available_at:%d %b %H:%M}\\n€{r.net_sales:,.2f} · {int(r.tickets)} tickets\\n"
                 f"takings gap {r.reconciliation_gap_pct:+.2f}% {'✔ reconciles' if r.reconciles else '✘ does not reconcile'}")
        out.append(node(nid, label, BLUE if official else GREY, "rounded" if official else "rounded,dashed"))
        out.append(f'"{nid}" -> "sales" [label="{"OFFICIAL" if official else "superseded"}", '
                   f'color="{BLUE if official else GREY}", style="{"solid" if official else "dashed"}"];')
        facts.append((f"Version {r.version_no}", f"{r.version_key}: €{r.net_sales:,.2f}, reconciles={r.reconciles}, "
                                                 f"{'OFFICIAL' if official else 'superseded'}"))
        fname = r.file_name
        out.append(f'"pay" -> "{nid}" [label="check", style="dotted"];')
        out.append(f'"file_{fname}" -> "{nid}";')
        if official:
            run = pd.Timestamp(r.available_at).floor("h") + timedelta(hours=1)
            out.append(node("delta", f"Delta commit\\nrun {run:%d %b %H:%M}\\nMERGE into sales_daily", BLUE, fill="#eaf2fc"))
            out.append(f'"delta" -> "sales" [label="time-travel ready", style="dotted", color="{BLUE}"];')
    pay = vers.total_collected.iloc[0] if not vers.empty else None
    out.append(node("pay", f"Card + cash takings\\n€{pay:,.2f} (incl. VAT, tips)" if pay else "Takings", GREY))
    for _, f in files.iterrows():
        color = ORANGE if f.contract_status != "accepted" else (GREY if f.is_duplicate else INK)
        status = ("DUPLICATE ignored (same MD5)" if f.is_duplicate else
                  f"QUARANTINED {f.quarantine_hours:.0f} h (contract v{f.contract_version})" if f.contract_status != "accepted"
                  else f"contract v{f.contract_version} ✔")
        out.append(node(f"file_{f.file_name}", f"{f.file_name}\\nreceived {f.received_at:%d %b %H:%M}\\n"
                                                f"MD5 {f.md5[:10]}…\\n{status}", color,
                        "rounded,dashed" if f.is_duplicate else "rounded"))
        if f.is_duplicate:
            first = files[(files.md5 == f.md5) & (~files.is_duplicate)]
            if not first.empty:
                out.append(f'"file_{f.file_name}" -> "file_{first.iloc[0].file_name}" [label="same content", style="dashed"];')
        facts.append(("POS file", f"{f.file_name} · {status} · MD5 {f.md5}"))
    for _, qd in quar.iterrows():
        out.append(node(f"q_{qd.vendor_sku}", f"Quarantined {int(qd.lines)} lines\\nunknown product {qd.vendor_sku}\\n"
                                              f"€{qd.net_sales:,.2f} until master data updated", ORANGE))
        out.append(f'"q_{qd.vendor_sku}" -> "sales" [label="released later", color="{ORANGE}", style="dashed"];')

    # cost lineage: ingredients and the invoice that set each price
    for _, u in usage.iterrows():
        nid = f"ing_{u.ingredient_id}"
        out.append(node(nid, f"{u['name']}\\n{u.theoretical_qty:.2f} × €{u.unit_price:.2f} = €{u.theoretical_cost:,.0f}", INK))
        out.append(f'"{nid}" -> "cost";')
        inv = con.execute(f"""SELECT invoice_id, supplier, delivery_date, unit_price FROM read_csv_auto('{inv_glob}')
                              WHERE venue_id = ? AND ingredient_id = ? AND delivery_date::DATE <= ?
                              ORDER BY delivery_date DESC LIMIT 1""", [venue_id, u.ingredient_id, day]).df()
        if not inv.empty:
            i = inv.iloc[0]
            out.append(node(f"inv_{i.invoice_id}", f"Invoice {i.invoice_id}\\n{i.supplier}\\n{pd.Timestamp(i.delivery_date):%d %b} · "
                                                   f"€{i.unit_price:.2f}/unit", GREY))
            out.append(f'"inv_{i.invoice_id}" -> "{nid}" [label="price"];')
            facts.append(("Price", f"{u['name']}: €{i.unit_price:.2f} from invoice {i.invoice_id} ({i.supplier})"))
    out.append(node("recipe", "Recipe master\\n(recipes.csv)", GREY))
    if not usage.empty:
        out.append(f'"recipe" -> "ing_{usage.iloc[0].ingredient_id}" [label="qty per dish", style="dotted"];')
    out.append("}")
    return "\n".join(out), pd.DataFrame(facts, columns=["step", "evidence"])


if __name__ == "__main__":
    con = duckdb.connect(str(C.WAREHOUSE), read_only=True)
    dot, facts = record_lineage(con, "V01", pd.Timestamp("2026-11-25").date())
    print(facts.to_string())
    (C.ROOT / "docs").mkdir(exist_ok=True)
    (C.ROOT / "docs" / "lineage_example.dot").write_text(dot)
