"""Cost and retention model (Module 02: growth increases storage, replication and backup cost;
architectures need retention tiers, partitioning, compression).

Sizes are MEASURED from this prototype (bytes per venue-day in each zone) and scaled to
40 and 400 venues. Retention follows Spanish law: business books, correspondence and supporting
documents are kept for 6 years (Código de Comercio art. 30; Ley General Tributaria).

Tiers (lifecycle rules):
  landing      : kept 30 days, then deleted (raw keeps every version in Parquet)
  raw / clean  : hot 0-90 days -> warm 90 days-1 year -> archive 1-6 years
  lakehouse    : hot (time travel kept 90 days)
  curated / wh : hot (small, read every morning)
Prices: AWS public list prices, US East (N. Virginia), per GB-month / per hour, as published by
AWS (S3 pricing page, EMR best-practices guide). Spanish region prices differ slightly.

Run:  python src/cost_model.py
"""
import json

import pandas as pd

import config as C

PRICES = {  # USD
    "S3 Standard (hot)": 0.023,
    "S3 Standard-IA (warm)": 0.0125,
    "S3 Glacier Deep Archive (archive)": 0.00099,
    "EMR m5.4xlarge node-hour (EC2 + EMR)": 0.96,
}
SOURCES = {
    "S3 storage classes": "https://aws.amazon.com/s3/pricing/ (US East list prices: Standard $0.023, Standard-IA $0.0125, Deep Archive $0.00099 per GB-month)",
    "EMR": "https://aws.github.io/aws-emr-best-practices/ (m5.4xlarge EC2 + EMR $0.960 per hour)",
    "Retention": "Código de Comercio art. 30 and Ley General Tributaria: 6 years",
}
YEARS = 6
DAYS_PROTOTYPE = (C.END - C.START).days + 1


def zone_bytes():
    def size(p):
        return sum(f.stat().st_size for f in p.rglob("*") if f.is_file()) if p.exists() else 0
    z = {
        "landing": size(C.LANDING),
        "raw": size(C.RAW),
        "clean": size(C.CLEAN),
        "lakehouse": size(C.DATA / "lakehouse"),
        "curated": size(C.CURATED),
        "warehouse": size(C.WAREHOUSE.parent),
    }
    return {k: v / (40 * DAYS_PROTOTYPE) for k, v in z.items()}   # bytes per venue-day


def steady_state(venues, per_vd, tiered=True):
    """GB held in each tier once the platform has run for 6 years."""
    gb = lambda zone, days: per_vd[zone] * venues * days / 1024 ** 3
    rows = []
    if tiered:
        rows += [("landing", "S3 Standard (hot)", gb("landing", 30))]
        for z in ("raw", "clean"):
            rows += [(z, "S3 Standard (hot)", gb(z, 90)), (z, "S3 Standard-IA (warm)", gb(z, 275)),
                     (z, "S3 Glacier Deep Archive (archive)", gb(z, 365 * (YEARS - 1)))]
        rows += [("lakehouse", "S3 Standard (hot)", gb("lakehouse", 365 * YEARS)),
                 ("curated", "S3 Standard (hot)", gb("curated", 365 * YEARS)),
                 ("warehouse", "S3 Standard (hot)", gb("warehouse", 365 * YEARS))]
    else:   # everything kept hot for 6 years, landing never deleted
        rows += [(z, "S3 Standard (hot)", gb(z, 365 * YEARS)) for z in per_vd]
    df = pd.DataFrame(rows, columns=["zone", "tier", "gb"])
    df["usd_month"] = df.gb * df.tier.map(PRICES)
    return df


def compute_cost(venues):
    """Transient cluster: 1 primary + 2 core m5.4xlarge, nightly run + 6 short runs for late files.
    Run time measured on the prototype (~2.5 min for 91 days, 40 venues on 2 cores) is far below
    the cluster start-up time, so the night run is set to 20 min and each late-file run to 5 min;
    at 400 venues the night run doubles."""
    nodes, night_min = 3, 20 if venues <= 40 else 40
    hours_month = nodes * (night_min + 6 * 5) / 60 * 30
    return hours_month * PRICES["EMR m5.4xlarge node-hour (EC2 + EMR)"], hours_month


def main():
    per_vd = zone_bytes()
    out = {"bytes_per_venue_day": {k: round(v) for k, v in per_vd.items()}, "scenarios": []}
    for venues in (40, 400):
        t, flat = steady_state(venues, per_vd, True), steady_state(venues, per_vd, False)
        comp, hrs = compute_cost(venues)
        out["scenarios"].append(dict(venues=venues, storage_gb=round(t.gb.sum(), 2),
                                     storage_usd_month_tiered=round(t.usd_month.sum(), 2),
                                     storage_usd_month_all_hot=round(flat.usd_month.sum(), 2),
                                     compute_node_hours_month=round(hrs), compute_usd_month=round(comp, 2),
                                     storage_share_of_total_pct=round(100 * t.usd_month.sum() / (t.usd_month.sum() + comp), 2)))
        t.assign(venues=venues).to_csv(C.DATA / f"cost_tiers_{venues}.csv", index=False)
    out["prices_usd"] = PRICES
    out["sources"] = SOURCES
    (C.DATA / "cost_model.json").write_text(json.dumps(out, indent=2))
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
