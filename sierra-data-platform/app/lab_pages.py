"""Big Data lab pages: the eight 'beyond the obvious' demonstrations, each tied to a course module."""
import json
import warnings
from datetime import date, datetime, timedelta

import altair as alt
import pandas as pd
import pyarrow as pa
import streamlit as st

import config as C

warnings.filterwarnings("ignore", category=DeprecationWarning)
import theme

BLUE, ORANGE, GREY, INK2 = theme.CHART_BLUE, theme.CHART_ORANGE, theme.CHART_GREY, theme.CHART_INK2
GOOD, CRIT, WARN = theme.CHART_GOOD, theme.CHART_CRIT, theme.CHART_WARN
_PAGE = {}


def _hero(title, tag):
    """Page header with the same title and course link as before (see theme.hero)."""
    theme.hero(_PAGE["page"], "Big Data lab", _PAGE["number"], _PAGE["total"], title=title, course=tag)


@st.cache_data
def _json(path):
    return json.loads(path.read_text())


@st.cache_data
def _pq(path):
    return pd.read_parquet(path)


# --------------------------------------------------------------------------------------
def time_machine(con, q, venues, labels):
    from deltalake import DeltaTable
    import lakehouse_delta as L
    _hero("Time machine · Delta Lake", "Module 02 – lakehouse table formats (Delta, Iceberg), ACID · Module 03 – late corrections")
    proof = _json(L.LAKEHOUSE / "proof.json")
    a, b, c, d = st.columns(4)
    a.metric("Atomic commits (hourly MERGE runs)", proof["commits"])
    b.metric("07:00 reports reproduced exactly", f"{proof['report_snapshots_checked'] - proof['report_mismatches']:,} / {proof['report_snapshots_checked']:,}")
    c.metric("Final figures matching Spark", f"{proof['final_rows'] - proof['final_mismatches']:,} / {proof['final_rows']:,}")
    d.metric("Figures overwritten later (CDF updates)", proof["cdf_change_types"].get("update_postimage", 0))

    idx = _pq(L.INDEX)

    @st.cache_data
    def cdf():
        t = pa.table(DeltaTable(L.TABLE).load_cdf(starting_version=0).read_all()).to_pandas()
        return t.merge(idx[["delta_version", "simulated_run_at"]], left_on="_commit_version", right_on="delta_version")

    ch = cdf()
    revised = q("""SELECT venue_id, business_date FROM report_log WHERE revision_type = 'correction'
                   ORDER BY abs(revision_pct) DESC LIMIT 1""").iloc[0]
    c1, c2 = st.columns([2, 1])
    vid = c1.selectbox("Venue", venues.venue_id, format_func=labels.get, key="tm_v",
                       index=int(venues.index[venues.venue_id == revised.venue_id][0]))
    day = c2.date_input("Business date", revised.business_date, min_value=C.START, max_value=C.END, key="tm_d")
    hist = ch[(ch.venue_id == vid) & (pd.to_datetime(ch.business_date).dt.date == day)
              & ch._change_type.isin(["insert", "update_postimage"])].sort_values("simulated_run_at")
    if hist.empty:
        st.warning("No file for this venue-day.")
        return
    start = pd.Timestamp(day) + pd.Timedelta(hours=18)
    end = max(hist.simulated_run_at.max() + pd.Timedelta(hours=12), pd.Timestamp(day) + pd.Timedelta(hours=60))
    as_of = st.slider("Show the table as it was at…", min_value=start.to_pydatetime(), max_value=end.to_pydatetime(),
                      value=(pd.Timestamp(day) + pd.Timedelta(hours=24 + C.REPORT_HOUR)).to_pydatetime(),
                      step=timedelta(hours=1), format="ddd DD MMM HH:mm")
    version = L.as_of(as_of, idx)
    dt = DeltaTable(L.TABLE)
    row = None
    if version is not None:
        dt.load_as_version(version)
        snap = pa.table(dt.to_pyarrow_dataset().to_table()).to_pandas()
        snap = snap[(snap.venue_id == vid) & (pd.to_datetime(snap.business_date).dt.date == day)]
        row = None if snap.empty else snap.iloc[0]
    m1, m2, m3 = st.columns(3)
    m1.metric("Delta table version", version if version is not None else "–")
    m2.metric("Net sales in the table", "not loaded yet" if row is None else f"€{row.net_sales:,.2f}")
    m3.metric("Reconciles with takings", "–" if row is None else ("yes ✔" if row.reconciles else "no ✘"))
    if row is not None:
        st.code(f"DeltaTable('lakehouse/sales_daily').load_as_version({version})   # = {as_of:%a %d %b %H:%M}\n"
                f"→ {row.source_version}", language="python")

    steps = pd.concat([hist[["simulated_run_at", "net_sales"]],
                       pd.DataFrame({"simulated_run_at": [end], "net_sales": [hist.net_sales.iloc[-1]]})])
    line = alt.Chart(steps).mark_line(interpolate="step-after", color=BLUE, strokeWidth=2).encode(
        x=alt.X("simulated_run_at:T", title=None, axis=alt.Axis(format="%a %d %H:%M")),
        y=alt.Y("net_sales:Q", title="Net sales (€)", scale=alt.Scale(zero=False)),
        tooltip=[alt.Tooltip("simulated_run_at:T", format="%a %d %b %H:%M", title="Commit"),
                 alt.Tooltip("net_sales:Q", format=",.2f", title="€")])
    pts = alt.Chart(hist).mark_point(color=BLUE, filled=True, size=70).encode(x="simulated_run_at:T", y="net_sales:Q")
    rep_t = pd.DataFrame({"t": [pd.Timestamp(day) + pd.Timedelta(hours=24 + C.REPORT_HOUR)], "label": ["07:00 report"]})
    now_t = pd.DataFrame({"t": [pd.Timestamp(as_of)], "label": ["selected time"]})
    rules = alt.Chart(rep_t).mark_rule(strokeDash=[4, 4], color=GREY).encode(x="t:T")
    rtext = alt.Chart(rep_t).mark_text(align="left", dx=4, y=8, color=INK2).encode(x="t:T", text="label:N")
    nrule = alt.Chart(now_t).mark_rule(color=ORANGE, strokeWidth=2).encode(x="t:T")
    ntext = alt.Chart(now_t).mark_text(align="left", dx=4, y=24, color=ORANGE).encode(x="t:T", text="label:N")
    st.altair_chart((line + pts + rules + rtext + nrule + ntext).properties(height=280), use_container_width=True)
    with st.expander("Delta transaction log (last commits)"):
        h = pd.DataFrame(DeltaTable(L.TABLE).history(12))
        cols = [c for c in ["version", "timestamp", "operation", "operationMetrics", "simulated_run_at"] if c in h.columns]
        st.dataframe(h[cols], hide_index=True, use_container_width=True)


# --------------------------------------------------------------------------------------
def lineage_page(con, q, venues, labels):
    import lineage
    _hero("Where does this number come from?", "Module 01 – metadata and lineage: when a dashboard number is questioned, trace it back")
    c1, c2 = st.columns([2, 1])
    vid = c1.selectbox("Venue", venues.venue_id, format_func=labels.get, key="ln_v")
    day = c2.date_input("Business date", date(2026, 11, 25), min_value=C.START, max_value=C.END, key="ln_d")
    dot, facts = lineage.record_lineage(con, vid, day)
    if dot is None:
        st.warning("No data for this venue-day.")
        return
    st.graphviz_chart(dot, use_container_width=True)
    st.caption("Blue = what the number is built from. Dashed grey = versions not used, and why. "
               "Orange = data held in quarantine by a data contract.")
    st.dataframe(facts, hide_index=True, use_container_width=True)
    with st.expander("Platform-level lineage (every dataset and the tool that builds it)"):
        st.graphviz_chart(lineage.dataset_dot(), use_container_width=True)


# --------------------------------------------------------------------------------------
def contracts_page(con, q, venues, labels):
    import contracts
    _hero("Data contracts", "Module 03 – an event contract protects meaning · Module 01 – data quality")
    reg = q("SELECT * FROM file_registry")
    a, b, c = st.columns(3)
    a.metric("POS files checked", len(reg))
    b.metric("Quarantined, then released", int((reg.contract_status != "accepted").sum()))
    ql = q("SELECT venue_id, business_date::DATE AS business_date, file_name, vendor_sku, added_on AS product_added_on, lines, net_sales FROM quarantined_lines ORDER BY business_date, venue_id")
    c.metric("Lines held for an unknown product", int(ql.lines.sum()) if not ql.empty else 0)
    st.markdown("**18 Nov 2026 – CajaFácil pushes a software update without warning.** `IMPORTE` becomes "
                "`IMPORTE_NETO`, dates become ISO and decimals use a point. A naive loader would read every "
                "amount as zero or the wrong column. The contract stops the files at the door.")
    st.dataframe(q("""SELECT file_name, received_at, contract_status, contract_version, quarantine_hours, violations_at_arrival
                      FROM file_registry WHERE contract_status <> 'accepted' ORDER BY received_at"""),
                 hide_index=True, use_container_width=True)
    st.markdown("**25 Nov 2026 – the tapas bars start selling octopus (`A-112`)** before the product master "
                "knows it. Those lines are quarantined, the rest of the file is used, and the day is shown as "
                "*not reconciling* until the product is added on 27 Nov.")
    st.dataframe(ql, hide_index=True, use_container_width=True)
    with st.expander("The contracts (JSON)"):
        st.json(contracts.CONTRACTS)


# --------------------------------------------------------------------------------------
def kappa_page(con, q, venues, labels):
    _hero("Live stream · Kappa architecture", "Module 03 – Lambda vs Kappa, one path with replay · Module 06 – Kafka + Spark, Structured Streaming")
    out = C.DATA / "streaming"
    s = _json(out / "summary.json")
    st.markdown(f"Friday **{s['meta']['day']}** replayed as a stream: **{s['meta']['events']:,} ticket events** in "
                f"**{s['meta']['files']} arrival files** (20 min each). {s['meta']['late_over_30min']} events arrive more "
                "than 30 minutes after the sale, mostly delivery-platform orders sent in batches.")
    runs = pd.DataFrame(s["runs"])[["run", "watermark", "micro_batches", "streamed_events", "missing_eur", "max_state_rows",
                                    "matches_batch"]]
    st.dataframe(runs, hide_index=True, use_container_width=True)
    st.caption("A: a 30-min watermark keeps state small but drops late orders. "
               "B: Kappa replay – same code, same immutable log, wider watermark – matches the batch to the cent. "
               "C: replaying A gives exactly A again.")

    @st.cache_data
    def states(run):
        u = pd.read_parquet(out / f"run_{run}" / "updates")
        p = pd.read_parquet(out / f"run_{run}" / "progress.parquet")
        return u, p

    ua, pa_ = states("A_watermark_30min")
    ub, _ = states("B_replay_watermark_4h")
    k = st.slider("Micro-batch", 0, int(ua.batch_id.max()), int(ua.batch_id.max()) // 2)
    def at(u, k, name):
        x = u[u.batch_id <= k].sort_values("batch_id").groupby(["window_start", "venue_id"]).tail(1)
        full = pd.date_range(ua.window_start.min(), ua.window_start.max(), freq="15min")
        return (x.groupby("window_start").net_cents.sum().div(100).reindex(full, fill_value=0)
                .rename_axis("window_start").reset_index().assign(run=name))
    cur = pd.concat([at(ua, k, "A · watermark 30 min"), at(ub, k, "B · replay, watermark 4 h")])
    p = pa_[pa_.batch_id == k].iloc[0] if (pa_.batch_id == k).any() else None
    m1, m2, m3 = st.columns(3)
    m1.metric("Events in this micro-batch", int(p.input_rows) if p is not None else 0)
    m2.metric("Watermark (A)", "–" if p is None or not p.watermark else str(p.watermark)[11:16])
    m3.metric("Group sales so far (A / B)", f"€{cur[cur.run.str.startswith('A')].net_cents.sum():,.0f} / "
                                             f"€{cur[cur.run.str.startswith('B')].net_cents.sum():,.0f}")
    ch = alt.Chart(cur).mark_line(point=True, strokeWidth=2).encode(
        x=alt.X("window_start:T", title="15-minute window (event time)", axis=alt.Axis(format="%H:%M")),
        y=alt.Y("net_cents:Q", title="Net sales, 40 venues (€)"),
        color=alt.Color("run:N", scale=alt.Scale(range=[BLUE, ORANGE]), legend=alt.Legend(title=None, orient="top")),
        tooltip=["run", alt.Tooltip("window_start:T", format="%H:%M"), alt.Tooltip("net_cents:Q", format=",.0f", title="€")])
    st.altair_chart(ch.properties(height=300), use_container_width=True)


# --------------------------------------------------------------------------------------
def chaos_page(con, q, venues, labels):
    _hero("Chaos test · break Spark on purpose", "Module 06 – tasks, partitions, shuffle boundaries, executor failure and retries")
    r = _json(C.DATA / "chaos" / "chaos_report.json")
    a, b, c = st.columns(3)
    a.metric("Runs with identical checksum", f"{len(r['runs'])} / {len(r['runs'])}" if r["all_checksums_identical"] else "NO")
    b.metric("Tasks killed or failed, then retried", r["retried_tasks"])
    c.metric("Shuffles in the physical plan", r["shuffles_in_plan"])
    st.dataframe(pd.DataFrame(r["runs"]), hide_index=True, use_container_width=True)
    att = _pq(C.DATA / "chaos" / "task_attempts.parquet")
    att["result"] = att.apply(lambda x: x.outcome if x.outcome != "ok" else ("retried ok" if x.attempt > 0 else "ok"), axis=1)
    att["task"] = att.phase + " " + att.partition.astype(str)
    att["row"] = att.run + "  · attempt " + att.attempt.astype(str)
    order = sorted(att.task.unique(), key=lambda t: (t.split()[0] != "map", int(t.split()[1])))
    grid = alt.Chart(att).mark_rect(stroke=theme.BG, strokeWidth=2, cornerRadius=3).encode(
        x=alt.X("task:N", title="Task (map = before the shuffle, reduce = after)", sort=order,
                axis=alt.Axis(labelAngle=0)),
        y=alt.Y("row:N", title=None, axis=alt.Axis(labelLimit=260)),
        color=alt.Color("result:N", scale=alt.Scale(domain=["ok", "killed", "error", "retried ok"],
                                                     range=[theme.CHART_EMPTY, CRIT, WARN, GOOD]),
                        legend=alt.Legend(title=None, orient="top")),
        tooltip=["run", "phase", "partition", "attempt", "outcome"])
    st.altair_chart(grid.properties(height=330), use_container_width=True)
    st.caption("Each square is a task. Red: Python worker killed. Yellow: task raised an error. "
               "Green: Spark re-ran it. The totals never move: €" + f"{r['runs'][0]['total_net_sales']:,.2f}.")
    s = r["retry_storm"]
    st.markdown(f"**Retry storm:** every file sent twice ({s['files_before']:,} → {s['files_after_storm']:,} files). "
                f"MD5 de-duplication keeps **{s['unique_contents_after']:,}** unique contents, the same as before: "
                f"{'identical ✔' if s['identical'] else 'DIFFERENT ✘'}.")
    with st.expander("Spark physical plan (look for Exchange = shuffle)"):
        st.code((C.DATA / "chaos" / "spark_plan.txt").read_text().split("\n\n")[0], language="text")


# --------------------------------------------------------------------------------------
def distributed_page(con, q, venues, labels):
    from distributed_lab import Cluster
    _hero("Distributed lab · shards, replicas, CAP", "Module 04 – sharding and replication, replica lag, ACID vs CAP, behaviour during a partition")
    d = C.DATA / "distributed"
    st.subheader("A. Which shard key?")
    keys = _pq(d / "shard_keys.parquet")
    st.dataframe(keys, hide_index=True, use_container_width=True)
    dist = _pq(d / "shard_distribution.parquet")
    bars = alt.Chart(dist).mark_bar(color=BLUE, cornerRadiusEnd=3).encode(
        x=alt.X("shard:N", title=None), y=alt.Y("lines:Q", title="Sales lines"),
        tooltip=["shard_key", "shard", alt.Tooltip("lines:Q", format=",")]).properties(width=150, height=140)
    st.altair_chart(bars.facet(column=alt.Column("shard_key:N", title=None)), use_container_width=False)
    st.caption("By date, every night's writes go to ONE shard (hot shard). By ticket, a manager's question touches "
               "all 6 shards. Venue + date spreads storage and writes and answers the manager from one shard.")

    st.subheader("B. Replica lag after a revised figure")
    st.dataframe(_pq(d / "replica_strategies.parquet"), hide_index=True, use_container_width=True)
    lag = _pq(d / "replica_lag.parquet")
    h = alt.Chart(lag).mark_bar(color=BLUE).encode(
        x=alt.X("lag_seconds:Q", bin=alt.Bin(maxbins=40), title="Replica lag (seconds)"),
        y=alt.Y("count():Q", title="Revised figures"), tooltip=["count()"])
    st.altair_chart(h.properties(height=200), use_container_width=True)

    st.subheader("C. A network partition at 07:00 – consistency or availability?")
    ex = _json(d / "cap_example.json")
    st.markdown(f"Venue **{ex['venue_id']}**, {ex['business_date'][:10]}: the 07:00 figure was **€{ex['at_report']:,.2f}**; "
                f"the correction (**€{ex['corrected']:,.2f}**) reached N1 and N2 but not N3.")
    c1, c2, c3 = st.columns(3)
    partitioned = c1.toggle("Cut the network between N3 and N1/N2", value=True)
    client = c2.radio("The manager's app is connected to", ["N1", "N3"], index=1, horizontal=True)
    mode = c3.radio("Database mode", ["CP", "AP"], horizontal=True,
                    help="CP = refuse rather than answer wrong. AP = always answer, maybe stale.")
    r = Cluster(ex["at_report"], ex["corrected"]).read(client, partitioned, mode)
    if r["error"]:
        st.error(r["error"], icon="⛔")
    elif r["stale"]:
        st.warning(f"€{r['answer']:,.2f} from {r['served_by']} – may be out of date (the correction cannot be confirmed).")
    else:
        st.success(f"€{r['answer']:,.2f} from {r['served_by']} – latest figure.")
    st.caption("For the 07:00 report AP with a 'may be stale' label is acceptable; for paying a supplier, CP is.")


# --------------------------------------------------------------------------------------
def fraud_page(con, q, venues, labels):
    _hero("Fraud graph", "Module 02 – graph stores: nodes, relationships, properties")
    d = C.DATA / "fraud"
    s = _json(d / "summary.json")
    a0, a, b, c = st.columns(4)
    a0.metric("Graph nodes", s["graph_nodes"])
    a.metric("Graph edges", f"{s['graph_edges']:,}")
    b.metric("Simulated frauds found", f"{s['incidents_found']} / {s['incidents']}")
    c.metric("Findings / false alarms", f"{s['findings']} / {s['false_positives']}")
    f = _pq(d / "findings.parquet")
    f["verdict"] = f.true_incident.map({True: "✔ real fraud", False: "✘ other cause"})
    st.dataframe(f.drop(columns="true_incident"), hide_index=True, use_container_width=True)
    st.subheader("Venue V12: who records waste of what")
    st.graphviz_chart((d / "staff_graph_V12.dot").read_text().replace("rankdir=LR;", 'rankdir=LR; size="11,7";'),
                      use_container_width=False)
    st.caption("Edge width = cost of waste recorded. One staff member's edges go to the most expensive products: "
               "the stock count is fine, because the stolen ham and prawns were 'explained' as waste. Staff are "
               "pseudonyms: only the hr_investigator role can reveal the name, with a written reason "
               "(Governance & security page).")
    sc = _pq(d / "staff_scores.parquet")
    last = sc[sc.check_day == sc.check_day.max()].copy()
    last["flagged"] = last.staff_key.isin(set(sc[sc.flag].staff_key))
    pts = alt.Chart(last).mark_circle(size=70, opacity=0.8).encode(
        x=alt.X("vs_colleagues:Q", title="Waste per day vs colleagues at the same venue (×)"),
        y=alt.Y("expensive_share:Q", title="Share of expensive items", axis=alt.Axis(format="%")),
        color=alt.condition("datum.flagged", alt.value(CRIT), alt.value(BLUE)),
        tooltip=["staff_key", "venue_id", alt.Tooltip("vs_colleagues:Q", format=".1f"),
                 alt.Tooltip("expensive_share:Q", format=".0%")])
    st.altair_chart(pts.properties(height=280), use_container_width=True)


# --------------------------------------------------------------------------------------
def scale_page(con, q, venues, labels):
    _hero("Scale test · why this is a Big Data problem", "Module 01 – volume · Module 06 – partitions and resources")
    path = C.DATA / "benchmark" / "results.json"
    if not path.exists():
        st.warning("The scale test has not been run on this machine yet. Run `python run_all.py --with-benchmark` "
                   "(about 4 more minutes, 1.4 GB on disk) and reload this page.", icon="⏳")
        return
    r = pd.DataFrame(_json(path))
    r["label"] = r.apply(lambda x: f"{x.seconds:.1f}s" if x.status == "ok" else "out of memory", axis=1)
    r = r.sort_values(["million_lines", "engine"])
    st.dataframe(r[["million_lines", "engine", "parquet_mb", "status", "seconds", "peak_gb"]],
                 hide_index=True, use_container_width=True)
    ok = r[r.status == "ok"]
    color = alt.Color("engine:N", scale=alt.Scale(domain=["pandas", "duckdb", "spark"], range=[ORANGE, theme.TEAL, BLUE]),
                      legend=alt.Legend(title=None, orient="top"))
    base = alt.Chart(ok).encode(x=alt.X("million_lines:Q", title="Million ticket lines"), color=color)
    c1, c2 = st.columns(2)
    c1.altair_chart(base.mark_line(point=True, strokeWidth=2).encode(
        y=alt.Y("seconds:Q", title="Seconds"), tooltip=["engine", "million_lines", "seconds"]).properties(
        title="Time", height=260), use_container_width=True)
    c2.altair_chart(base.mark_line(point=True, strokeWidth=2).encode(
        y=alt.Y("peak_gb:Q", title="Peak memory (GB)"), tooltip=["engine", "million_lines", "peak_gb"]).properties(
        title="Memory", height=260), use_container_width=True)
    st.caption("pandas runs out of memory at 25 M lines under a 6 GB limit (an 8 GB laptop). DuckDB is fastest on one "
               "machine; Spark keeps memory flat and, unlike the others, can spread the same job over many machines "
               "and survive a failed one (see the chaos test). The right tool depends on the scale.")


def render(page, con, q, venues, labels, number=1, total=12):
    _PAGE.update(page=page, number=number, total=total)
    if page in ("Governance & security", "Search index", "Prep plan (forecast)", "Cost & retention"):
        return render_more(page, con, q, venues, labels)
    {"Time machine (Delta Lake)": time_machine, "Where does this number come from?": lineage_page,
     "Data contracts": contracts_page, "Live stream (Kappa)": kappa_page, "Chaos test (Spark)": chaos_page,
     "Distributed lab (shards, replicas, CAP)": distributed_page, "Fraud graph": fraud_page,
     "Scale test": scale_page}[page](con, q, venues, labels)


# --------------------------------------------------------------------------------------
def governance_page(con, q, venues, labels):
    import duckdb
    import governance as G
    _hero("Governance & security", "Module 02 – governance: owners, classifications, access, lineage, retention")
    st.subheader("Data catalogue")
    st.dataframe(q("SELECT * FROM data_catalog"), hide_index=True, use_container_width=True)
    st.subheader("Same question, different role")
    st.dataframe(q("SELECT * FROM access_policies"), hide_index=True, use_container_width=True)
    c1, c2, c3 = st.columns([1, 1, 2])
    role = c1.selectbox("Role", list(G.POLICIES), index=0)
    vid = c2.selectbox("Venue scope", venues.venue_id, index=11, format_func=lambda v: v)
    reason = c3.text_input("Reason (only for hr_investigator; at least 15 characters)",
                           "" if role != "hr_investigator" else "Fraud finding: waste 3x colleagues, case HR-2026-014")
    try:
        df = G.governed_query(con, role, f"demo.{role}", "fact_waste",
                              venue=vid if G.POLICIES[role]["row_filter"] else None, reason=reason or None,
                              extra_where="business_date >= DATE '2026-11-28'")
        st.caption(f"`SELECT * FROM fact_waste` as **{role}** → {len(df):,} rows, venues: "
                   f"{', '.join(sorted(df.venue_id.unique())[:6])}{'…' if df.venue_id.nunique() > 6 else ''}")
        show = [c for c in ["venue_id", "business_date", "ingredient_id", "qty", "reason", "waste_cost", "staff_key",
                            "name_masked", "name"] if c in df.columns]
        df["business_date"] = pd.to_datetime(df.business_date).dt.date
        st.dataframe(df[show].head(12), hide_index=True, use_container_width=True)
    except PermissionError as e:
        st.error(str(e), icon="⛔")
    st.subheader("Access log")
    try:
        a = duckdb.connect(str(G.AUDIT_DB), read_only=True)
        st.dataframe(a.sql("SELECT * FROM access_log ORDER BY ts DESC LIMIT 15").df(), hide_index=True,
                     use_container_width=True)
        a.close()
    except Exception:
        st.caption("Access log not available yet.")


# --------------------------------------------------------------------------------------
def search_page(con, q, venues, labels):
    import search_index as S
    _hero("Search index", "Modules 03–04 – search as a retrieval index: discovery, not business truth · shards and a coordinator")
    meta = _json(S.OUT / "meta.json")
    a, b, c = st.columns(3)
    a.metric("Documents", f"{meta['documents']:,}")
    b.metric("Index shards", meta["shards"])
    c.metric("Refresh every", f"{meta['refresh_every_hours']} h")

    @st.cache_resource
    def cluster():
        return S.SearchCluster()

    c1, c2 = st.columns([2, 1])
    query = c1.text_input("Search invoices, waste, products, contract incidents", "Cárnicas V20 sirloin noviembre 2026-11-20")
    as_of = c2.text_input("As of (index view at that moment)", "2026-11-20 11:00")
    res = cluster().search(query, as_of=as_of, k=10)
    st.dataframe(res[["kind", "score", "shard", "text", "indexed_at"]] if not res.empty else res,
                 hide_index=True, use_container_width=True)
    lag = _json(S.OUT / "lag_demo.json")
    st.markdown(f"**Index lag, measured:** the duplicate invoice `INV-V20-261120-ING04-R` is in the warehouse at "
                f"{lag[0]['as_of'][11:]} but search finds **{lag[0]['found_by_search']}** result(s); after the "
                f"{lag[1]['as_of'][11:]} refresh it finds **{lag[1]['found_by_search']}**. Search helps people find things; "
                "the report reads the warehouse.")


# --------------------------------------------------------------------------------------
def forecast_page(con, q, venues, labels):
    _hero("From report to decision · tomorrow's prep plan", "Module 01 – from a business problem to a decision")
    d = C.DATA / "forecast"
    s = _json(d / "summary.json")
    best, ref = s["best_forecast"], s["reference"]
    a, b, c = st.columns(3)
    a.metric("Shortage days (Nov)", f"{best['days_short_pct']}% vs {ref['days_short_pct']}%",
             f"{-s['days_short_cut_pct']:+.1f}% vs last week + 10%", delta_color="inverse")
    b.metric("Kg prepared but not sold (Nov)", f"{best['overprepared_kg']:,} vs {ref['overprepared_kg']:,}",
             f"{s['overprepared_change_pct']:+.1f}%", delta_color="inverse")
    c.metric("Safety stock chosen on October", s["chosen_setting"])
    curve = _pq(d / "tradeoff_curve.parquet")
    ch = alt.Chart(curve).mark_line(point=alt.OverlayMarkDef(size=60), strokeWidth=2).encode(
        x=alt.X("days_short_pct:Q", title="Days with a shortage (%)"),
        y=alt.Y("overprepared_kg:Q", title="Kg prepared but not sold (November)"),
        color=alt.Color("rule:N", scale=alt.Scale(domain=["Forecast + safety stock", "Last week + buffer"], range=[BLUE, ORANGE]),
                        legend=alt.Legend(title=None, orient="top")),
        tooltip=["rule", "setting", "days_short_pct", alt.Tooltip("overprepared_kg:Q", format=",")])
    lab = alt.Chart(curve).mark_text(dx=8, dy=-8, color=INK2, fontSize=10).encode(
        x="days_short_pct:Q", y="overprepared_kg:Q", text="setting:N")
    st.altair_chart((ch + lab).properties(height=320), use_container_width=True)
    st.caption("Lower-left is better. The forecast curve lies below 'same as last week + a buffer': for the same "
               "level of shortages it prepares less food that is not sold. The safety-stock level used in the plan was "
               f"chosen on October and only then tested on November ({s['chosen_setting']}): no peeking at the test month. "
               "Over-prepared food is not all waste, but it is where waste starts.")
    plan = _pq(d / "plan_next_day.parquet")
    vid = st.selectbox("Prep plan for", venues.venue_id, format_func=labels.get, index=2, key="fc_v")
    p = plan[plan.venue_id == vid].sort_values("prepare_kg", ascending=False)
    st.dataframe(p[["for_date", "name", "unit", "kg", "safety", "prepare_kg"]].round(1), hide_index=True,
                 use_container_width=True)


# --------------------------------------------------------------------------------------
def cost_page(con, q, venues, labels):
    _hero("Cost & retention", "Module 02 – storage cost, retention tiers, partitioning and compression")
    m = _json(C.DATA / "cost_model.json")
    sc = pd.DataFrame(m["scenarios"])
    st.dataframe(sc, hide_index=True, use_container_width=True)
    t = pd.read_csv(C.DATA / "cost_tiers_400.csv")
    bars = alt.Chart(t).mark_bar(cornerRadiusEnd=3).encode(
        y=alt.Y("zone:N", title=None), x=alt.X("gb:Q", title="GB held after 6 years (400 venues)"),
        color=alt.Color("tier:N", scale=alt.Scale(domain=["S3 Standard (hot)", "S3 Standard-IA (warm)",
                                                           "S3 Glacier Deep Archive (archive)"],
                                                   range=[BLUE, theme.TEAL, ORANGE]),
                        legend=alt.Legend(title=None, orient="top", labelLimit=260)),
        tooltip=["zone", "tier", alt.Tooltip("gb:Q", format=".2f"), alt.Tooltip("usd_month:Q", format=".3f")])
    st.altair_chart(bars.properties(height=300), use_container_width=True)
    st.markdown("**What this shows:** keeping six years of data (legal retention) costs cents a month, even at 400 "
                "venues; tiering cuts it by about 80%, but the money is in **compute**. The platform's cost is driven by "
                "how often and how long the cluster runs, not by data volume – one more reason DuckDB on one machine is "
                "enough at today's size, and Spark is the plan for growth.")
    st.json(m["bytes_per_venue_day"])
    for k, v in m["sources"].items():
        st.caption(f"{k}: {v}")


def render_more(page, con, q, venues, labels):
    {"Governance & security": governance_page, "Search index": search_page,
     "Prep plan (forecast)": forecast_page, "Cost & retention": cost_page}[page](con, q, venues, labels)
