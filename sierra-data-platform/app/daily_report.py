"""Step 4 - The 07:00 daily report for venue managers, plus data-quality and evaluation views.

Run:  streamlit run app/daily_report.py
"""
import sys
from datetime import date, timedelta
from pathlib import Path

import altair as alt
import duckdb
import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import config as C  # noqa: E402
import theme  # noqa: E402

BLUE, ORANGE, GREY, INK2 = theme.CHART_BLUE, theme.CHART_ORANGE, theme.CHART_GREY, theme.CHART_INK2
st.set_page_config(page_title="Grupo Hostelero Sierra · Daily report", page_icon=":material/schedule:", layout="wide")
theme.inject()


@st.cache_resource
def con():
    return duckdb.connect(str(C.WAREHOUSE), read_only=True)


def q(sql, *params):
    return con().execute(sql, list(params)).df()


venues = q("SELECT venue_id, venue_name, brand_name, city, rollout_group, manager FROM dim_venue ORDER BY venue_id")
labels = {r.venue_id: f"{r.venue_id} · {r.venue_name} ({r.city})" for r in venues.itertuples()}

st.markdown('<div class="sx-top"><span>Grupo Hostelero Sierra · Big Data Technology II final project · all data is simulated'
            '</span><span class="sx-live"><i></i>warehouse connected</span></div>', unsafe_allow_html=True)
PAGES = {
    "Business": ["Daily report (venue manager)", "Data quality (controlling)", "Evaluation: daily vs monthly"],
    "Big Data lab": ["Time machine (Delta Lake)", "Where does this number come from?", "Data contracts",
                     "Live stream (Kappa)", "Chaos test (Spark)", "Distributed lab (shards, replicas, CAP)",
                     "Fraud graph", "Scale test", "Governance & security", "Search index",
                     "Prep plan (forecast)", "Cost & retention"],
}
theme.brand()
section = st.sidebar.radio("Section", list(PAGES), horizontal=True,
                           format_func={"Business": ":material/storefront: Business",
                                        "Big Data lab": ":material/science: Big Data lab"}.get)
theme.sidebar_heading("Business pages" if section == "Business" else "Big Data lab · 12 demonstrations")
page = st.sidebar.radio("Page", PAGES[section], label_visibility="collapsed",
                        format_func=lambda p: theme.nav_label(p, PAGES[section].index(p) + 1))
st.sidebar.caption("Big Data Technology II · N. Quetglas, Á. Ruiz, J. Peñil, Á. Prieto")
tab_report = page == "Daily report (venue manager)"
tab_quality = page == "Data quality (controlling)"
tab_eval = page == "Evaluation: daily vs monthly"

page_frame = st.container(key=theme.page_key(page))
with page_frame:
    if section == "Business":
        theme.hero(page, section, PAGES[section].index(page) + 1, len(PAGES[section]))

    # ======================================================================================
    if tab_report:
        c1, c2 = st.columns([2, 1])
        vid = c1.selectbox("Venue", venues.venue_id, format_func=labels.get, index=2)
        report_date = c2.date_input("Report of the morning of", date(2026, 10, 17),
                                    min_value=C.START + timedelta(days=1), max_value=C.END + timedelta(days=1))
        day = report_date - timedelta(days=1)
        v = venues.set_index("venue_id").loc[vid]
        if v.rollout_group == "B":
            st.info("This venue is in rollout group B (monthly close only). This view shows what its daily report "
                    "*would* have shown.", icon="ℹ️")

        report_ts = pd.Timestamp(report_date) + pd.Timedelta(hours=C.REPORT_HOUR)
        prev_ts = report_ts - pd.Timedelta(days=1)
        d = q("SELECT * FROM fact_daily_venue WHERE venue_id = ? AND business_date = ?", vid, day)
        log = q("SELECT * FROM report_log WHERE venue_id = ? AND business_date = ?", vid, day)
        # waste and stock counts as known at report time
        waste_known = q("SELECT coalesce(sum(waste_cost), 0) AS c, count(*) AS n FROM fact_waste "
                        "WHERE venue_id = ? AND business_date = ? AND recorded_at <= ?", vid, day, report_ts)

        st.subheader(f"{v.venue_name} · {day:%A %d %B %Y}")
        status = log.status_at_report.iloc[0]
        if status == "missing":
            st.error("**Sales file missing at 07:00.** Figures for yesterday will appear when the file arrives; "
                     "you will be notified.", icon="⛔")
        elif status == "quarantined":
            st.error("**Sales file held in quarantine at 07:00.** It arrived, but its format matches no registered data "
                     "contract, so its figures are not shown. They will appear as a revised figure once the file is "
                     "released.", icon="🛑")
        else:
            net = float(log.net_sales_at_report.iloc[0])
            theo = float(d.theoretical_food_cost.iloc[0]) * net / float(d.net_sales.iloc[0])  # cost of what the report saw
            target = float(d.target_recipe_cost_pct.iloc[0])
            recipe = 100 * theo / net
            waste_pct = 100 * float(waste_known.c.iloc[0]) / net
            if status == "provisional_unreconciled":
                st.warning("**Provisional – does not reconcile with card and cash takings.** The POS file may be "
                           "incomplete; a corrected file is expected.", icon="⚠️")
            m1, m2, m3, m4 = st.columns(4)
            m1.metric("Net sales (excl. VAT and tips)", f"€{net:,.0f}")
            m2.metric("Recipe cost % (current prices)", f"{recipe:.1f}%", f"{recipe - target:+.1f} pts vs target {target:.1f}%",
                      delta_color="inverse")
            if day >= C.WASTE_CAPTURE_FROM:
                m3.metric("Recorded waste % of sales", f"{waste_pct:.1f}%", f"{int(waste_known.n.iloc[0])} records")
            else:
                m3.metric("Recorded waste % of sales", "not captured yet")
            m4.metric("Food cost % (recipe + waste)", f"{recipe + waste_pct:.1f}%")

        # ---- alerts in this morning's report ----
        alerts = q("SELECT alert_type, data_date FROM alert_daily WHERE venue_id = ? AND report_date = ?", vid, report_date)
        revisions = q("""SELECT business_date, net_sales_at_report, official_net_sales, revision_eur, revision_pct, revision_type
                         FROM report_log WHERE venue_id = ? AND revised_after_report
                         AND official_received_at > ? AND official_received_at <= ? ORDER BY business_date""",
                      vid, prev_ts, report_ts)
        text = {"recipe_cost": "Recipe cost has been more than 2 points above target for 3 days. Check supplier prices "
                               "on the dishes below and review menu prices or orders.",
                "waste": "Recorded waste has been above 2.5% of sales for 3 days. Review prep quantities with the head chef.",
                "stock_variance": "Last week's stock count does not match sales + recorded waste by more than 3%. "
                                  "Check portion sizes and whether all waste is being recorded.",
                "waste_records_missing": "No waste records were entered for yesterday by 07:00."}
        theme.section_title("Alerts this morning", "notifications_active")
        if alerts.empty and revisions.empty:
            st.success("No alerts.", icon="✅")
        for a in alerts.itertuples():
            st.error(f"**{a.alert_type.replace('_', ' ').capitalize()}** ({a.data_date:%d %b}): {text[a.alert_type]}", icon="🔔")
        for r in revisions.itertuples():
            before = "missing" if pd.isna(r.net_sales_at_report) else f"€{r.net_sales_at_report:,.0f}"
            st.warning(f"**Figure revised for {r.business_date:%a %d %b}:** shown as {before} in that morning's report, "
                       f"now €{r.official_net_sales:,.0f} ({r.revision_pct:+.1f}%, {r.revision_type.replace('_', ' ')}). "
                       "Decisions taken on the old figure may need a second look.", icon="✏️")

        # ---- 28-day trend ----
        hist = q("""SELECT business_date, recipe_cost_pct, target_recipe_cost_pct, waste_pct FROM fact_daily_venue
                    WHERE venue_id = ? AND business_date BETWEEN ? AND ? ORDER BY 1""", vid, day - timedelta(days=27), day)
        if not hist.empty:
            theme.section_title("Recipe cost %, last 28 days", "show_chart")
            tgt = float(hist.target_recipe_cost_pct.iloc[0])
            base = alt.Chart(hist).encode(x=alt.X("business_date:T", title=None, axis=alt.Axis(format="%d %b", grid=False)))
            line = base.mark_line(color=BLUE, strokeWidth=2, point=alt.OverlayMarkDef(size=40, color=BLUE)).encode(
                y=alt.Y("recipe_cost_pct:Q", title="% of net sales", scale=alt.Scale(zero=False)),
                tooltip=[alt.Tooltip("business_date:T", title="Day", format="%a %d %b"),
                         alt.Tooltip("recipe_cost_pct:Q", title="Recipe cost %", format=".1f")])
            rules = alt.Chart(pd.DataFrame({"y": [tgt, tgt + C.FOOD_COST_ALERT_PTS],
                                            "label": [f"Target {tgt:.1f}%", "Alert threshold"]})).encode(y="y:Q")
            st.altair_chart((line + rules.mark_rule(color=GREY, strokeDash=[4, 4])
                             + rules.mark_text(align="left", dx=4, dy=-6, color=INK2, fontSize=11).encode(
                                 text="label:N", x=alt.value(0))).properties(height=260), use_container_width=True)

        # ---- which dishes drive cost ----
        theme.section_title("Ingredients driving yesterday's cost", "set_meal")
        ing = q("""SELECT i.name AS ingredient, round(u.theoretical_qty, 2) AS qty_used, i.unit,
                          round(u.unit_price, 2) AS price_now,
                          round((SELECT unit_price FROM fact_purchase p WHERE p.venue_id = u.venue_id AND p.ingredient_id = u.ingredient_id
                                  AND p.delivery_date <= u.business_date - 28 ORDER BY delivery_date DESC LIMIT 1), 2) AS price_4_weeks_ago,
                          round(u.theoretical_cost, 0) AS cost_eur
                   FROM fact_ingredient_usage u JOIN dim_ingredient i USING (ingredient_id)
                   WHERE u.venue_id = ? AND u.business_date = ? ORDER BY cost_eur DESC LIMIT 6""", vid, day)
        if not ing.empty:
            ing["price_change_%"] = (100 * (ing.price_now / ing.price_4_weeks_ago - 1)).round(0)
            st.dataframe(ing, hide_index=True, use_container_width=True)

    # ======================================================================================
    if tab_quality:
        qd = st.date_input("Business date", date(2026, 11, 10), min_value=C.START, max_value=C.END, key="qd")
        theme.section_title("POS files: what the 07:00 report had, and what happened afterwards", "description")
        files = q("""SELECT l.venue_id, v.venue_name, l.status_at_report, l.versions_received,
                            l.net_sales_at_report, l.official_net_sales, l.revision_pct, l.revision_type, l.final_status
                     FROM report_log l JOIN dim_venue v USING (venue_id) WHERE business_date = ? ORDER BY
                     (l.status_at_report = 'provisional') , l.venue_id""", qd)
        s1, s2, s3, s4 = st.columns(4)
        s1.metric("Venues on time and reconciled", int((files.status_at_report == "provisional").sum()))
        s2.metric("Missing or quarantined at 07:00", int(files.status_at_report.isin(["missing", "quarantined"]).sum()))
        s3.metric("Not reconciling at 07:00", int((files.status_at_report == "provisional_unreconciled").sum()))
        s4.metric("Revised after the report", int(files.revision_type.notna().sum()))
        st.dataframe(files, hide_index=True, use_container_width=True)

        theme.section_title("Waste records: can we act on them? (from 1 Nov 2026)", "delete_sweep")
        st.caption("Usable = records on ≥95% of days, ≥90% entered by 07:00 next morning, and the weekly stock count "
                   "explains all but ≤3% of ingredient usage.")
        st.dataframe(q("""SELECT w.venue_id, v.venue_name, w.coverage_pct, w.on_time_pct, w.avg_unexplained_pct,
                                 w.usable_for_decisions FROM dq_waste_by_venue w JOIN dim_venue v USING (venue_id)
                          ORDER BY w.usable_for_decisions, w.venue_id"""), hide_index=True, use_container_width=True)

        theme.section_title("Weekly stock reconciliation", "inventory_2")
        st.latex(r"\text{unexplained} = \text{opening count} + \text{purchases} - \text{recipe usage} - \text{recorded waste} - \text{closing count}")
        vq = st.selectbox("Venue", venues.venue_id, format_func=labels.get, key="vq",
                          index=int(venues.index[venues.venue_id == "V21"][0]))
        st.dataframe(q("""SELECT week_start::DATE AS week_start, unexplained_cost, usage_cost, unexplained_pct, i.name AS biggest_gap
                          FROM fact_weekly_stock_variance s JOIN dim_ingredient i ON i.ingredient_id = s.top_ingredient
                          WHERE venue_id = ? ORDER BY week_start""", vq), hide_index=True, use_container_width=True)

    # ======================================================================================
    if tab_eval:
        theme.section_title("Days from the start of a problem until a manager is told", "timer")
        ev = q("SELECT * FROM evaluation_summary")
        long = pd.concat([
            ev.assign(system="Daily report", days=ev.avg_days_daily, detected=ev.detected_daily),
            ev.assign(system="Monthly close", days=ev.avg_days_monthly, detected=ev.detected_monthly)])
        long["incident"] = long.incident.str.replace("_", " ").str.capitalize()
        long["label"] = long.apply(lambda r: "never" if pd.isna(r.days) else f"{r.days:.0f} d", axis=1)
        bars = alt.Chart(long).encode(
            y=alt.Y("incident:N", title=None, sort="-x"), yOffset="system:N",
            x=alt.X("days:Q", title="Average days to detection"),
            color=alt.Color("system:N", scale=alt.Scale(domain=["Daily report", "Monthly close"], range=[BLUE, ORANGE]),
                            legend=alt.Legend(title=None, orient="top")),
            tooltip=["incident", "system", alt.Tooltip("days:Q", format=".1f"), "detected", "venues"])
        st.altair_chart((bars.mark_bar(cornerRadiusEnd=4, height=14)
                         + bars.mark_text(align="left", dx=4, color=INK2).encode(text="label:N"))
                        .properties(height=320), use_container_width=True)
        st.caption("Weekly batch entry is never detected by the monthly close: by month end every record is there.")

        theme.section_title("Staggered rollout from 1 Oct: what each group actually received", "call_split")
        st.dataframe(q("SELECT * FROM evaluation_rollout"), hide_index=True, use_container_width=True)
        theme.section_title("Seafood price increase: extra cost absorbed before managers were told", "euro")
        st.dataframe(q("""SELECT rollout_group, count(*) AS venues,
                                 sum(excess_cost_before_daily_detection) AS eur_until_daily_alert,
                                 sum(excess_cost_before_monthly_detection) AS eur_until_monthly_close
                          FROM evaluation_cost GROUP BY 1 ORDER BY 1"""), hide_index=True, use_container_width=True)
        theme.section_title("Alerts with no real problem behind them (since 1 Oct)", "notifications_off")
        st.dataframe(q("SELECT * FROM evaluation_false_alerts ORDER BY alert_type"), hide_index=True, use_container_width=True)

    # ======================================================================================
    if section == "Big Data lab":
        import lab_pages
        lab_pages.render(page, con(), q, venues, labels, number=PAGES[section].index(page) + 1, total=len(PAGES[section]))
