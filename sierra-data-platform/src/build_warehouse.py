"""Step 3 - Data Warehouse (DuckDB), data-quality checks, alerts and evaluation.

* Star schema: dimensions (venue, product, ingredient, date) and facts (sales lines,
  daily venue KPIs, purchases, waste, stock counts).
* Data quality: waste-record completeness and timeliness, and the weekly stock
  reconciliation  opening count + purchases - theoretical usage - recorded waste = closing count.
  Any gap that remains is "unexplained" (unrecorded waste, over-portioning, theft, count errors).
* Alerts: what the 07:00 daily report would flag, and what the monthly close would flag.
* Evaluation: for each simulated incident, how many days each system took to detect it.

Run:  python src/build_warehouse.py
"""
import duckdb

import config as C

P = lambda zone, name: f"'{(zone / name).as_posix()}/**/*.parquet'"
R = lambda name: f"'{(C.REFERENCE / name).as_posix()}'"

SQL = f"""
-- ============================ DIMENSIONS ============================
CREATE OR REPLACE TABLE dim_venue AS SELECT * FROM read_csv_auto({R('venues.csv')});
CREATE OR REPLACE TABLE dim_product AS SELECT * FROM read_csv_auto({R('products.csv')});
CREATE OR REPLACE TABLE dim_ingredient AS SELECT * FROM read_csv_auto({R('ingredients.csv')});
CREATE OR REPLACE TABLE bridge_recipe AS SELECT * FROM read_csv_auto({R('recipes.csv')});
CREATE OR REPLACE TABLE dim_date AS
SELECT d::DATE AS date, dayname(d) AS weekday, isodow(d) AS iso_dow,
       date_trunc('week', d)::DATE AS week_start, strftime(d, '%Y-%m') AS month, isodow(d) >= 6 AS is_weekend
FROM range(DATE '{C.START}', DATE '{C.END}' + INTERVAL 1 DAY, INTERVAL 1 DAY) t(d);

-- ============================ FACTS ============================
CREATE OR REPLACE TABLE fact_sales_line AS
SELECT venue_id, business_date, ticket_id, product_id, qty, channel, net_sales, tip, discount, file_name
FROM read_parquet({P(C.CLEAN, 'pos_sales_lines')}, hive_partitioning = true);

CREATE OR REPLACE TABLE fact_purchase AS SELECT * FROM read_parquet({P(C.CLEAN, 'purchases')});
CREATE OR REPLACE TABLE fact_waste AS SELECT * FROM read_parquet({P(C.CLEAN, 'waste_records')});
CREATE OR REPLACE TABLE fact_stock_count AS
SELECT venue_id, count_date::DATE AS count_date, ingredient_id, counted_qty
FROM read_csv_auto('{(C.LANDING / 'stock_counts' / 'stock_counts.csv').as_posix()}');
CREATE OR REPLACE TABLE fact_ingredient_usage AS SELECT * FROM read_parquet({P(C.CURATED, 'daily_ingredient_usage')});
CREATE OR REPLACE TABLE report_log AS
SELECT *, CASE WHEN NOT revised_after_report THEN NULL
               WHEN net_sales_at_report IS NULL THEN 'late_file' ELSE 'correction' END AS revision_type
FROM read_parquet({P(C.CLEAN, 'venue_day_report_log')});
CREATE OR REPLACE TABLE file_registry AS SELECT * FROM read_parquet({P(C.RAW, 'file_registry')});
CREATE OR REPLACE TABLE quarantined_lines AS SELECT * FROM read_parquet({P(C.CLEAN, 'quarantined_lines')});
CREATE OR REPLACE TABLE pos_file_versions AS SELECT * FROM read_parquet({P(C.CLEAN, 'pos_file_versions')});

-- Target = each venue's September recipe-cost %, the group's budget reference
CREATE OR REPLACE TABLE venue_target AS
SELECT venue_id, round(100 * sum(theoretical_food_cost) / sum(net_sales), 1) AS target_recipe_cost_pct
FROM read_parquet({P(C.CURATED, 'daily_venue_kpis')}) WHERE month(business_date) = 9 GROUP BY 1;

CREATE OR REPLACE TABLE fact_daily_venue AS
SELECT k.venue_id, k.business_date, k.net_sales, k.tickets, k.theoretical_food_cost, k.recorded_waste_cost,
       k.waste_records, round(100 * k.theoretical_food_cost / k.net_sales, 2) AS recipe_cost_pct,
       round(100 * k.recorded_waste_cost / k.net_sales, 2) AS waste_pct, k.food_cost_pct,
       t.target_recipe_cost_pct, l.status_at_report, l.final_status, l.net_sales_at_report,
       l.revision_eur, l.revision_pct, l.revision_type, l.manager_alert AS revision_alert, l.versions_received
FROM read_parquet({P(C.CURATED, 'daily_venue_kpis')}) k
JOIN venue_target t USING (venue_id)
JOIN report_log l USING (venue_id, business_date);

-- ============================ DATA QUALITY: WASTE ============================
-- weekly stock reconciliation per venue and ingredient (counts taken on Monday mornings)
CREATE OR REPLACE TABLE dq_stock_reconciliation AS
WITH weeks AS (
  SELECT a.venue_id, a.ingredient_id, a.count_date AS week_start, b.count_date AS week_end_count,
         a.counted_qty AS opening, b.counted_qty AS closing
  FROM fact_stock_count a JOIN fact_stock_count b
    ON a.venue_id = b.venue_id AND a.ingredient_id = b.ingredient_id AND b.count_date = a.count_date + 7),
p AS (SELECT w.venue_id, w.ingredient_id, w.week_start, sum(f.qty) AS purchased
      FROM weeks w JOIN fact_purchase f ON f.venue_id = w.venue_id AND f.ingredient_id = w.ingredient_id
       AND f.delivery_date BETWEEN w.week_start AND w.week_start + 6 GROUP BY ALL),
u AS (SELECT w.venue_id, w.ingredient_id, w.week_start, sum(u.theoretical_qty) AS used,
             sum(u.theoretical_cost) AS used_cost, avg(u.unit_price) AS unit_price
      FROM weeks w JOIN fact_ingredient_usage u ON u.venue_id = w.venue_id AND u.ingredient_id = w.ingredient_id
       AND u.business_date BETWEEN w.week_start AND w.week_start + 6 GROUP BY ALL),
x AS (SELECT w.venue_id, w.ingredient_id, w.week_start, sum(x.qty) AS wasted
      FROM weeks w JOIN fact_waste x ON x.venue_id = w.venue_id AND x.ingredient_id = w.ingredient_id
       AND x.business_date BETWEEN w.week_start AND w.week_start + 6 GROUP BY ALL)
SELECT w.*, coalesce(p.purchased, 0) AS purchased, u.used, coalesce(x.wasted, 0) AS recorded_waste,
       w.opening + coalesce(p.purchased, 0) - u.used - coalesce(x.wasted, 0) - w.closing AS unexplained_qty,
       u.unit_price, u.used_cost
FROM weeks w JOIN u USING (venue_id, ingredient_id, week_start)
LEFT JOIN p USING (venue_id, ingredient_id, week_start) LEFT JOIN x USING (venue_id, ingredient_id, week_start);

CREATE OR REPLACE TABLE fact_weekly_stock_variance AS
SELECT venue_id, week_start, week_end_count,
       round(sum(unexplained_qty * unit_price), 2) AS unexplained_cost,
       round(sum(used_cost), 2) AS usage_cost,
       round(100 * sum(unexplained_qty * unit_price) / sum(used_cost), 2) AS unexplained_pct,
       arg_max(ingredient_id, unexplained_qty * unit_price) AS top_ingredient
FROM dq_stock_reconciliation GROUP BY ALL;

-- completeness and timeliness of waste records (from the start of capture)
CREATE OR REPLACE TABLE dq_waste_by_venue AS
WITH days AS (SELECT v.venue_id, d.date FROM dim_venue v CROSS JOIN dim_date d WHERE d.date >= DATE '{C.WASTE_CAPTURE_FROM}'),
rec AS (SELECT venue_id, business_date, count(*) AS n,
               count(*) FILTER (WHERE recorded_at <= business_date + INTERVAL 1 DAY + INTERVAL {C.REPORT_HOUR} HOUR) AS on_time
        FROM fact_waste GROUP BY ALL),
var AS (SELECT venue_id, round(avg(unexplained_pct), 2) AS avg_unexplained_pct
        FROM fact_weekly_stock_variance WHERE week_start >= DATE '{C.WASTE_CAPTURE_FROM}' GROUP BY 1)
SELECT d.venue_id, count(*) AS days, count(rec.n) AS days_with_records,
       round(100 * count(rec.n) / count(*), 1) AS coverage_pct,
       round(100 * sum(rec.on_time) / sum(rec.n), 1) AS on_time_pct, var.avg_unexplained_pct,
       (count(rec.n) / count(*) >= 0.95 AND sum(rec.on_time) / sum(rec.n) >= 0.90
        AND var.avg_unexplained_pct <= 3.0) AS usable_for_decisions
FROM days d LEFT JOIN rec ON rec.venue_id = d.venue_id AND rec.business_date = d.date
LEFT JOIN var ON var.venue_id = d.venue_id GROUP BY d.venue_id, var.avg_unexplained_pct;

-- ============================ ALERTS ============================
-- (a) daily report: 3 consecutive days above threshold; shown in the next morning's report
CREATE OR REPLACE TABLE alert_daily AS
WITH f AS (
  SELECT venue_id, business_date,
         recipe_cost_pct > target_recipe_cost_pct + {C.FOOD_COST_ALERT_PTS} AS hi_cost, waste_pct > 2.5 AS hi_waste
  FROM fact_daily_venue),
s AS (
  SELECT *, sum(hi_cost::INT) OVER w AS cost_run, sum(hi_waste::INT) OVER w AS waste_run
  FROM f WINDOW w AS (PARTITION BY venue_id ORDER BY business_date ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)),
e AS (  -- an alert fires once, on the day the run reaches 3 days (start of an episode)
  SELECT *, lag(cost_run) OVER o AS prev_cost_run, lag(waste_run) OVER o AS prev_waste_run
  FROM s WINDOW o AS (PARTITION BY venue_id ORDER BY business_date)),
raw AS (
  SELECT venue_id, business_date, 'recipe_cost' AS alert_type FROM e
   WHERE cost_run = {C.ALERT_CONSECUTIVE_DAYS} AND coalesce(prev_cost_run, 0) < {C.ALERT_CONSECUTIVE_DAYS}
  UNION ALL SELECT venue_id, business_date, 'waste' FROM e
   WHERE waste_run = {C.ALERT_CONSECUTIVE_DAYS} AND coalesce(prev_waste_run, 0) < {C.ALERT_CONSECUTIVE_DAYS}
  -- stock reconciliation only makes sense once waste is recorded; before that every gap is unrecorded waste
  UNION ALL SELECT venue_id, week_start + 6, 'stock_variance' FROM fact_weekly_stock_variance
   WHERE unexplained_pct > 3.0 AND week_start >= DATE '{C.WASTE_CAPTURE_FROM}'
  UNION ALL SELECT v.venue_id, d.date, 'waste_records_missing'
    FROM dim_venue v JOIN dim_date d ON d.date >= DATE '{C.WASTE_CAPTURE_FROM}'
    WHERE NOT EXISTS (SELECT 1 FROM fact_waste w WHERE w.venue_id = v.venue_id AND w.business_date = d.date
                      AND w.recorded_at <= d.date + INTERVAL 1 DAY + INTERVAL {C.REPORT_HOUR} HOUR))
SELECT venue_id, alert_type, business_date AS data_date,
       CASE WHEN alert_type = 'stock_variance' THEN business_date + 2 ELSE business_date + 1 END AS report_date
FROM raw;

-- (b) monthly close: published on the 15th of the following month
CREATE OR REPLACE TABLE monthly_close AS
WITH m AS (
  SELECT venue_id, date_trunc('month', business_date)::DATE AS month,
         round(100 * sum(theoretical_food_cost) / sum(net_sales), 2) AS recipe_cost_pct,
         round(100 * sum(recorded_waste_cost) / sum(net_sales), 2) AS waste_pct,
         any_value(target_recipe_cost_pct) AS target
  FROM fact_daily_venue GROUP BY ALL),
v AS (SELECT venue_id, date_trunc('month', week_start)::DATE AS month,
             round(100 * sum(unexplained_cost) / sum(usage_cost), 2) AS unexplained_pct
      FROM fact_weekly_stock_variance GROUP BY ALL)
SELECT m.*, v.unexplained_pct, (m.month + INTERVAL 1 MONTH + INTERVAL 14 DAY)::DATE AS published_on
FROM m LEFT JOIN v USING (venue_id, month);

CREATE OR REPLACE TABLE alert_monthly AS
SELECT venue_id, 'recipe_cost' AS alert_type, month, published_on AS report_date FROM monthly_close
 WHERE recipe_cost_pct > target + {C.FOOD_COST_ALERT_PTS}
UNION ALL SELECT venue_id, 'waste', month, published_on FROM monthly_close WHERE waste_pct > 2.5
UNION ALL SELECT venue_id, 'stock_variance', month, published_on FROM monthly_close
 WHERE unexplained_pct > 3.0 AND month >= DATE '{C.WASTE_CAPTURE_FROM}';

-- ============================ EVALUATION ============================
CREATE OR REPLACE TABLE incidents AS
SELECT incident, venue_id, start::DATE AS start, detail,
       CASE WHEN incident IN ('theft_disguised_as_waste', 'duplicate_invoice', 'short_delivery') THEN 'fraud'
            WHEN incident = 'seafood_price_increase' THEN 'recipe_cost' WHEN incident = 'waste_spike' THEN 'waste'
            WHEN incident = 'waste_weekly_batch' THEN 'waste_records_missing' ELSE 'stock_variance' END AS expected_alert
FROM read_csv_auto('{(C.DATA / 'ground_truth' / 'incidents.csv').as_posix()}');

CREATE OR REPLACE TABLE evaluation AS
SELECT i.incident, i.venue_id, v.rollout_group, i.start, i.expected_alert,
       (SELECT min(report_date) FROM alert_daily a WHERE a.venue_id = i.venue_id
         AND a.alert_type = i.expected_alert AND a.data_date >= i.start) AS daily_detected_on,
       (SELECT min(report_date) FROM alert_monthly a WHERE a.venue_id = i.venue_id
         AND a.alert_type = i.expected_alert AND a.month >= date_trunc('month', i.start)) AS monthly_detected_on
FROM incidents i JOIN dim_venue v USING (venue_id);

CREATE OR REPLACE TABLE evaluation_summary AS
SELECT incident, count(*) AS venues,
       count(daily_detected_on) AS detected_daily, round(avg(daily_detected_on - start), 1) AS avg_days_daily,
       count(monthly_detected_on) AS detected_monthly, round(avg(monthly_detected_on - start), 1) AS avg_days_monthly
FROM evaluation WHERE expected_alert <> 'fraud' GROUP BY 1 ORDER BY 1;

-- staggered rollout: what each group actually received from 1 Oct
CREATE OR REPLACE TABLE evaluation_rollout AS
SELECT incident, rollout_group,
       CASE rollout_group WHEN 'A' THEN 'daily report' ELSE 'monthly close' END AS system_received,
       count(*) AS venues,
       count(CASE rollout_group WHEN 'A' THEN daily_detected_on ELSE monthly_detected_on END) AS detected,
       round(avg(CASE rollout_group WHEN 'A' THEN daily_detected_on ELSE monthly_detected_on END - start), 1) AS avg_days_to_detect
FROM evaluation WHERE expected_alert <> 'fraud' GROUP BY ALL ORDER BY 1, 2;

-- extra cost absorbed before detection (seafood price increase)
CREATE OR REPLACE TABLE evaluation_cost AS
SELECT e.venue_id, e.rollout_group,
       round(sum(CASE WHEN f.business_date < e.daily_detected_on THEN greatest(f.recipe_cost_pct - f.target_recipe_cost_pct, 0) / 100 * f.net_sales END), 0) AS excess_cost_before_daily_detection,
       round(sum(CASE WHEN f.business_date < coalesce(e.monthly_detected_on, DATE '{C.END}' + 1) THEN greatest(f.recipe_cost_pct - f.target_recipe_cost_pct, 0) / 100 * f.net_sales END), 0) AS excess_cost_before_monthly_detection
FROM evaluation e JOIN fact_daily_venue f ON f.venue_id = e.venue_id AND f.business_date >= e.start
WHERE e.incident = 'seafood_price_increase' AND e.daily_detected_on IS NOT NULL GROUP BY ALL;

-- false alarms: daily alerts with no matching incident running at that venue
CREATE OR REPLACE TABLE evaluation_false_alerts AS
SELECT a.alert_type, count(*) AS alerts,
       count(*) FILTER (WHERE NOT EXISTS (SELECT 1 FROM incidents i WHERE i.venue_id = a.venue_id
                        AND (i.expected_alert = a.alert_type
                             OR (a.alert_type = 'stock_variance' AND i.incident IN ('short_delivery', 'duplicate_invoice',
                                                                                     'theft_disguised_as_waste')))
                        AND a.data_date >= i.start)) AS without_incident
FROM alert_daily a WHERE a.data_date >= DATE '2026-10-01' GROUP BY 1;
"""


def main():
    C.WAREHOUSE.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(C.WAREHOUSE))
    con.execute(SQL)
    for t in ["evaluation_summary", "evaluation_rollout", "evaluation_false_alerts", "dq_waste_by_venue"]:
        print(f"\n== {t}")
        print(con.sql(f"SELECT * FROM {t}"))
    print(con.sql("SELECT count(*) venues, sum(excess_cost_before_daily_detection) daily_eur, "
                  "sum(excess_cost_before_monthly_detection) monthly_eur FROM evaluation_cost"))
    con.close()


if __name__ == "__main__":
    main()
