"""From report to decision: tomorrow's prep plan per venue (Module 01: from data to decisions).

The daily report tells a manager what happened. This step tells them what to do:
"tomorrow prepare 22 kg of hake". Method kept deliberately simple and explainable:
  * forecast units per dish = weighted average of the same weekday in the last 4 weeks
    (0.4, 0.3, 0.2, 0.1)
  * kg per ingredient = forecast units x recipe
  * safety stock = a percentile of past forecast errors for that ingredient and venue
    (P50-P90; the level is CHOSEN on October 2026 and then TESTED on November 2026, so the
    reported result is out of sample)
Compared with simple rules a manager could use today: "same as last week" (+0% to +30%).
Measured: kg prepared but not sold (leftover -> waste risk) and ingredient-days that run short.

Run:  python src/forecast_prep.py
"""
import json
import shutil

import duckdb
import numpy as np
import pandas as pd

import config as C

OUT = C.DATA / "forecast"
W = [0.4, 0.3, 0.2, 0.1]


def load():
    con = duckdb.connect(str(C.WAREHOUSE), read_only=True)
    units = con.sql("""SELECT venue_id, business_date AS d, product_id, sum(qty) AS units
                       FROM fact_sales_line GROUP BY ALL""").df()
    rec = con.sql("SELECT product_id, ingredient_id, qty_per_portion FROM bridge_recipe").df()
    price = con.sql("""SELECT ingredient_id, avg(unit_price) AS price FROM fact_ingredient_usage
                       WHERE business_date >= DATE '2026-11-01' GROUP BY 1""").df()
    names = con.sql("SELECT ingredient_id, name, unit FROM dim_ingredient").df()
    return units, rec, price, names


def forecasts(units):
    u = units.copy()
    u["d"] = pd.to_datetime(u.d)
    full = (u.set_index(["venue_id", "product_id", "d"]).units.unstack("d", fill_value=0)
            .reindex(columns=pd.date_range(C.START, C.END), fill_value=0))
    rows = []
    for d in full.columns[28:]:
        lags = [full[d - pd.Timedelta(weeks=k)] for k in (1, 2, 3, 4)]
        fc = sum(w * l for w, l in zip(W, lags))
        rows.append(pd.DataFrame({"d": d, "actual": full[d], "model": fc, "last_week": lags[0]}))
    f = pd.concat(rows).reset_index()
    return f


def to_ingredients(f, rec):
    x = f.merge(rec, on="product_id")
    for c in ("actual", "model", "last_week"):
        x[c] = x[c] * x.qty_per_portion
    return x.groupby(["venue_id", "ingredient_id", "d"])[["actual", "model", "last_week"]].sum().reset_index()


def main():
    if OUT.exists():
        shutil.rmtree(OUT)
    OUT.mkdir(parents=True)
    units, rec, price, names = load()
    f = forecasts(units)
    g = to_ingredients(f, rec).merge(price, on="ingredient_id")
    g = g.sort_values("d")
    # safety stock from errors seen BEFORE each day (no peeking): rolling percentile of (actual - model)
    g["err"] = g.actual - g.model
    roll = lambda q: (g.groupby(["venue_id", "ingredient_id"]).err
                      .transform(lambda e: e.shift(1).rolling(21, min_periods=7).quantile(q)).clip(lower=0).fillna(0))
    known = g.ingredient_id != "ING20"                                   # octopus has no history yet
    periods = {"October 2026": known & (g.d >= "2026-10-01") & (g.d <= "2026-10-31"),   # choose the setting here...
               "November 2026": known & (g.d >= "2026-11-01")}                          # ...and report it here

    def score(plan, rule, setting, period):
        m = periods[period]
        t, pl = g[m], plan[m]
        left = (pl - t.actual).clip(lower=0)
        short = (t.actual - pl).clip(lower=0)
        return dict(period=period, rule=rule, setting=setting, overprepared_kg=round(left.sum()),
                    overprepared_eur=round((left * t.price).sum()), short_kg=round(short.sum()),
                    days_short_pct=round(100 * (short > 0.5).mean(), 1))

    QS = (0.5, 0.6, 0.7, 0.8, 0.9)
    for q in QS:
        g[f"safety_{q}"] = roll(q)
    rows = []
    for period in periods:
        rows += [score(g.last_week * (1 + b), "Last week + buffer", f"+{int(b * 100)}%", period)
                 for b in (0, .05, .10, .15, .20, .30)]
        rows += [score(g.model + g[f"safety_{q}"], "Forecast + safety stock", f"P{int(q * 100)}", period) for q in QS]
    both = pd.DataFrame(rows)
    both.to_parquet(OUT / "tradeoff_curve_all_periods.parquet")
    curve = both[both.period == "November 2026"].drop(columns="period").reset_index(drop=True)
    curve.to_parquet(OUT / "tradeoff_curve.parquet")          # the test month, shown in the app

    # Choose the safety-stock level on OCTOBER only (validation): the least over-preparation with no more
    # shortage days than "last week + 10%". Then report that same setting on NOVEMBER (test), untouched.
    pick = lambda period, rule, setting: both[(both.period == period) & (both.rule == rule) & (both.setting == setting)].iloc[0]
    ref_val = pick("October 2026", "Last week + buffer", "+10%")
    val = both[(both.period == "October 2026") & (both.rule == "Forecast + safety stock")]
    chosen = val[val.days_short_pct <= ref_val.days_short_pct].sort_values("overprepared_kg").iloc[0].setting
    ref = pick("November 2026", "Last week + buffer", "+10%").drop("period")
    best = pick("November 2026", "Forecast + safety stock", chosen).drop("period")
    res = pd.DataFrame([ref, best])
    res.to_parquet(OUT / "backtest.parquet")
    g["safety"] = g[f"safety_{int(chosen[1:]) / 100}"]
    # plan for the morning after the last day (1 Dec 2026)
    nxt = pd.Timestamp(C.END) + pd.Timedelta(hours=24)
    u = units.copy(); u["d"] = pd.to_datetime(u.d)
    lag = [u[u.d == nxt - pd.Timedelta(weeks=k)].set_index(["venue_id", "product_id"]).units for k in (1, 2, 3, 4)]
    fc = sum(w * l.reindex(lag[0].index.union(l.index), fill_value=0) for w, l in zip(W, lag)).dropna().rename("model").reset_index()
    plan = (fc.merge(rec, on="product_id").assign(kg=lambda x: x.model * x.qty_per_portion)
            .groupby(["venue_id", "ingredient_id"]).kg.sum().reset_index())
    safety = g[g.d == g.d.max()][["venue_id", "ingredient_id", "safety"]]
    plan = plan.merge(safety, on=["venue_id", "ingredient_id"], how="left").fillna({"safety": 0})
    plan["prepare_kg"] = (plan.kg + plan.safety).round(1)
    plan = plan.merge(names, on="ingredient_id")
    plan["for_date"] = nxt.date()
    plan.to_parquet(OUT / "plan_next_day.parquet")
    g[g.d >= "2026-11-01"].to_parquet(OUT / "backtest_daily.parquet")
    summary = dict(selection_period="October 2026", test_period="November 2026", chosen_setting=chosen,
                   reference=ref.to_dict(), best_forecast=best.to_dict(),
                   days_short_cut_pct=round(100 * (1 - best.days_short_pct / ref.days_short_pct), 1),
                   short_kg_cut_pct=round(100 * (1 - best.short_kg / ref.short_kg), 1),
                   overprepared_change_pct=round(100 * (best.overprepared_kg / ref.overprepared_kg - 1), 1),
                   overprepared_eur_change=int(best.overprepared_eur - ref.overprepared_eur))
    (OUT / "summary.json").write_text(json.dumps(summary, indent=2, default=str))
    print(curve.to_string(index=False)); print(summary)
    print(plan[plan.venue_id == "V03"].sort_values("prepare_kg", ascending=False).head(6).to_string(index=False))


if __name__ == "__main__":
    main()
