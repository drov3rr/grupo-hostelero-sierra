"""Shared settings for the Grupo Hostelero Sierra data platform prototype."""
from pathlib import Path
from datetime import date

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
LANDING = DATA / "landing"      # files exactly as venues/suppliers send them
RAW = DATA / "raw"              # Data Lake raw zone: every file version, never overwritten (Parquet)
CLEAN = DATA / "clean"          # Data Lake clean zone: one unified, validated version per venue-day
CURATED = DATA / "curated"      # Data Lake curated zone: daily KPIs ready for reporting
WAREHOUSE = DATA / "warehouse" / "sierra.duckdb"
REFERENCE = DATA / "reference"  # master data: venues, products, ingredients, recipes

START = date(2026, 9, 1)
END = date(2026, 11, 30)
VAT = 0.10                      # Spanish VAT for restaurant services
REPORT_HOUR = 7                 # daily report goes out at 07:00
CLOSE_AFTER_HOURS = 48          # a venue-day is closed 48 h after the report
DAILY_REPORT_FROM = date(2026, 10, 1)   # staggered rollout start for group A
WASTE_CAPTURE_FROM = date(2026, 11, 1)  # waste recording starts for all venues
FOOD_COST_ALERT_PTS = 2.0       # alert when food cost exceeds target by 2 points...
ALERT_CONSECUTIVE_DAYS = 3      # ...for 3 consecutive days
REVISION_ALERT_PCT = 2.0        # tell the manager when a revision moves sales by more than 2%
SEED = 42

# ---- data contracts ----
SCHEMA_CHANGE_DATE = date(2026, 11, 18)        # CajaFácil software update changes its export format
CONTRACT_V2_REGISTERED = "2026-11-19 10:00"    # data engineer approves contract v2 for the new format
NEW_DISH_DATE = date(2026, 11, 25)             # tapas bars start selling a new dish (octopus)...
NEW_DISH_MAPPED = "2026-11-27 09:00"           # ...that is only added to the product master two days later
