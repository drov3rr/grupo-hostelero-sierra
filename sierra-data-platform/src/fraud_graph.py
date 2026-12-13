"""Idea 7 - Fraud graph: who records waste, who bills what, where stock disappears (Module 02, graph stores).

Graph: staff --records waste of--> ingredient, supplier --bills--> venue, supplier --supplies--> ingredient.
Three questions a table answers badly and a graph answers well:
  1. Theft disguised as waste: one person whose waste is far above their colleagues at the same
     venue AND concentrated on expensive items. Compared within the venue, so a venue that simply
     wastes more (everyone high) is not flagged.
  2. Duplicate invoices: two invoice nodes with identical supplier, venue, day, item, quantity, amount.
  3. Short deliveries: stock that vanishes only for ONE supplier's products at one venue
     (venue-wide gaps, e.g. unrecorded waste, cancel out).
Each finding gets the first date on which the weekly check would have raised it, and is
scored against the simulated ground truth. Staff appear only as pseudonyms (staff_key): the graph
flags a pseudonym, and only HR can reveal the person, with a written reason (see governance.py).

Run:  python src/fraud_graph.py
"""
import json
import shutil

import duckdb
import networkx as nx
import pandas as pd

import config as C

OUT = C.DATA / "fraud"
EXPENSIVE = 15.0      # EUR per kg


def staff_scores(con):
    weeks = con.sql("SELECT DISTINCT week_start + 7 AS check_day FROM fact_weekly_stock_variance "
                    f"WHERE week_start >= DATE '{C.WASTE_CAPTURE_FROM}' ORDER BY 1").df().check_day
    rows = []
    for day in weeks:      # what the check would have said on each Monday, with data up to then
        s = con.execute("""
            WITH w AS (SELECT staff_key, venue_id, business_date, waste_cost, unit_price FROM fact_waste
                       WHERE business_date < ?),
            st AS (SELECT staff_key, any_value(venue_id) venue_id, count(DISTINCT business_date) AS n_days,
                          sum(waste_cost) AS cost, sum(waste_cost) FILTER (WHERE unit_price >= ?) / sum(waste_cost) AS expensive_share
                   FROM w GROUP BY 1)
            SELECT *, n_days AS days, cost / n_days AS cost_per_day,
                   (cost / n_days) / median(cost / n_days) OVER (PARTITION BY venue_id) AS vs_colleagues
            FROM st""", [day, EXPENSIVE]).df()
        s["check_day"] = day
        rows.append(s)
    s = pd.concat(rows)
    s["flag"] = (s.vs_colleagues >= 2.5) & (s.expensive_share >= 0.6) & (s.days >= 4)
    return s


def duplicate_invoices(con):
    inv = (C.LANDING / "invoices" / "*.csv").as_posix()
    return con.sql(f"""
        SELECT a.venue_id, a.supplier, a.delivery_date::DATE AS delivery_date, a.ingredient_id, a.qty, a.total,
               a.invoice_id AS invoice_a, b.invoice_id AS invoice_b, a.delivery_date::DATE + 1 AS detected_on
        FROM read_csv_auto('{inv}') a JOIN read_csv_auto('{inv}') b
          ON a.venue_id = b.venue_id AND a.supplier = b.supplier AND a.delivery_date = b.delivery_date
         AND a.ingredient_id = b.ingredient_id AND a.qty = b.qty AND a.total = b.total AND a.invoice_id < b.invoice_id
        ORDER BY delivery_date""").df()


def supplier_gaps(con):
    """Rolling 4-week gap per venue and supplier, compared with the venue's other suppliers.
    A finding needs the excess on 3 consecutive weekly checks (one noisy count is not enough)."""
    g = con.sql("""
        WITH x AS (SELECT r.venue_id, i.supplier, r.week_start,
                          sum(r.unexplained_qty * r.unit_price) AS gap, sum(r.purchased * r.unit_price) AS bought
                   FROM dq_stock_reconciliation r JOIN dim_ingredient i USING (ingredient_id) GROUP BY ALL),
        r AS (SELECT *, sum(gap) OVER w AS gap4, sum(bought) OVER w AS bought4, count(*) OVER w AS n4
              FROM x WINDOW w AS (PARTITION BY venue_id, supplier ORDER BY week_start ROWS BETWEEN 3 PRECEDING AND CURRENT ROW)),
        y AS (SELECT *, 100 * gap4 / nullif(bought4, 0) AS gap_pct FROM r WHERE n4 = 4),
        z AS (SELECT y.*, gap_pct - avg(gap_pct) OVER (PARTITION BY venue_id, week_start) AS vs_other_suppliers
              FROM y)
        SELECT *, (vs_other_suppliers >= 4.0 AND gap4 > 600) AS excess, week_start + 8 AS detected_on FROM z""").df()
    g = g.sort_values(["venue_id", "supplier", "week_start"])
    run = g.groupby(["venue_id", "supplier"]).excess.transform(
        lambda e: e.astype(int).groupby((~e).cumsum()).cumsum())
    g["flag"] = run >= 3
    return g


def build_graph(con, staff, dups):
    G = nx.MultiDiGraph()
    w = con.sql("""SELECT staff_key, venue_id, i.name ingredient, sum(waste_cost) cost FROM fact_waste f
                   JOIN dim_ingredient i USING (ingredient_id) GROUP BY ALL""").df()
    for r in w.itertuples():
        G.add_node(r.staff_key, kind="staff", venue=r.venue_id)
        G.add_node(r.ingredient, kind="ingredient")
        G.add_edge(r.staff_key, r.ingredient, kind="records_waste", cost=r.cost)
    for r in con.sql("SELECT venue_id, supplier, sum(total) t FROM fact_purchase GROUP BY ALL").df().itertuples():
        G.add_node(r.supplier, kind="supplier"); G.add_node(r.venue_id, kind="venue")
        G.add_edge(r.supplier, r.venue_id, kind="bills", amount=r.t)
    for r in dups.itertuples():
        G.add_node(r.invoice_a, kind="invoice"); G.add_node(r.invoice_b, kind="invoice")
        G.add_edge(r.invoice_a, r.invoice_b, kind="identical_to")
    return G


def staff_dot(con, venue_id, flagged):
    w = con.sql(f"""SELECT staff_key, i.name ingredient, sum(waste_cost) cost FROM fact_waste f
                    JOIN dim_ingredient i USING (ingredient_id) WHERE venue_id = '{venue_id}'
                    GROUP BY ALL""").df()
    top = w.groupby("ingredient").cost.sum().nlargest(6).index      # the 6 ingredients with most waste cost
    w = w[w.ingredient.isin(top)]
    mx = w.cost.max()
    out = ['graph S { rankdir=LR; bgcolor="transparent"; nodesep=0.15; ranksep=1.6; node [fontname="Helvetica", fontsize=9];']
    for s in sorted(w.staff_key.unique()):
        red = s in flagged
        out.append(f'"{s}" [shape=circle, style=filled, fillcolor="{"#fbe3e3" if red else "#eaf2fc"}", '
                   f'color="{"#dc3c3d" if red else "#257de0"}", penwidth={3 if red else 1}];')
    for i in w.ingredient.unique():
        out.append(f'"{i}" [shape=box, style=rounded, color="#9a9a9a"];')
    for r in w.itertuples():
        red = r.staff_key in flagged
        out.append(f'"{r.staff_key}" -- "{r.ingredient}" [penwidth={0.5 + 6 * r.cost / mx:.2f}, '
                   f'color="{"#dc3c3d" if red else "#b8c7da"}"' + (f', label="€{r.cost:,.0f}", fontsize=8, fontcolor="#dc3c3d"' if red and r.cost > 100 else "") + '];')
    out.append("}")
    return "\n".join(out)


def main():
    if OUT.exists():
        shutil.rmtree(OUT)
    OUT.mkdir(parents=True)
    con = duckdb.connect(str(C.WAREHOUSE), read_only=True)
    staff, dups, gaps = staff_scores(con), duplicate_invoices(con), supplier_gaps(con)
    staff.to_parquet(OUT / "staff_scores.parquet"); dups.to_parquet(OUT / "duplicate_invoices.parquet")
    gaps.to_parquet(OUT / "supplier_gaps.parquet")
    G = build_graph(con, staff, dups)

    findings = []
    for sid, g in staff[staff.flag].groupby("staff_key"):
        first = g.sort_values("check_day").iloc[0]
        findings.append(dict(finding="theft_disguised_as_waste", venue_id=first.venue_id, entity=sid,
                             evidence=f"waste/day {first.vs_colleagues:.1f}x colleagues, {100 * first.expensive_share:.0f}% expensive items",
                             detected_on=first.check_day + pd.Timedelta(hours=24)))
    for r in dups.itertuples():
        findings.append(dict(finding="duplicate_invoice", venue_id=r.venue_id, entity=f"{r.invoice_a} = {r.invoice_b}",
                             evidence=f"{r.supplier}, {r.delivery_date}, €{r.total:,.2f} billed twice", detected_on=r.detected_on))
    for (v, sup), g in gaps[gaps.flag].groupby(["venue_id", "supplier"]):
        first = g.sort_values("week_start").iloc[0]
        findings.append(dict(finding="short_delivery", venue_id=v, entity=sup,
                             evidence=f"{first.gap_pct:.1f}% of purchases missing vs {first.gap_pct - first.vs_other_suppliers:.1f}% for other suppliers",
                             detected_on=first.detected_on))
    f = pd.DataFrame(findings)
    f["detected_on"] = pd.to_datetime(f.detected_on).dt.date
    truth = pd.read_csv(C.DATA / "ground_truth" / "incidents.csv")
    truth = truth[truth.incident.isin(["theft_disguised_as_waste", "duplicate_invoice", "short_delivery"])]
    f["true_incident"] = f.apply(lambda r: ((truth.incident == r.finding) & (truth.venue_id == r.venue_id)).any(), axis=1)
    f.to_parquet(OUT / "findings.parquet")
    thief = set(staff[staff.flag].staff_key)
    (OUT / "staff_graph_V12.dot").write_text(staff_dot(con, "V12", thief))
    summary = dict(graph_nodes=G.number_of_nodes(), graph_edges=G.number_of_edges(),
                   findings=len(f), true_positives=int(f.true_incident.sum()), false_positives=int((~f.true_incident).sum()),
                   incidents=len(truth),
                   incidents_found=int(sum(((f.finding == t.incident) & (f.venue_id == t.venue_id)).any() for t in truth.itertuples())))
    (OUT / "summary.json").write_text(json.dumps(summary, indent=2))
    print(f.to_string(index=False))
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
