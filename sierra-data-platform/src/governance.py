"""Governance and security (Module 02: owners, classifications, access, lineage, retention).

* Data catalogue: every dataset with its zone, owner, classification, personal-data columns,
  retention period, refresh frequency, row count and size - measured, not typed by hand.
* Personal data: staff and manager names are personal data (GDPR). The warehouse only keeps a
  pseudonym (salted hash) and a masked name; real names stay in the restricted reference zone.
* Row-level security: the same SQL returns different rows depending on the role.
    venue_manager  -> only their own venue, no staff identities
    controller     -> all venues, masked staff
    hr_investigator-> may reveal staff names for ONE venue, with a written reason (logged)
* Access log: every governed query is recorded (who, role, table, rows, purpose).

Run:  python src/governance.py   (after build_warehouse.py)
"""
import hashlib
from datetime import datetime

import duckdb
import pandas as pd

import config as C

AUDIT_DB = C.WAREHOUSE.parent / "audit.duckdb"
SALT = "sierra-demo-salt"          # in production: a secret in a vault, never in code

CATALOG = [
    # dataset, zone, owner, classification, personal_data_columns, retention, refresh, description
    ("landing/pos", "landing", "Venue operations", "Confidential", "", "30 days", "nightly + late files",
     "POS exports exactly as each venue sends them"),
    ("landing/payments", "landing", "Finance", "Confidential", "", "30 days", "nightly", "Card and cash takings per venue-day"),
    ("landing/invoices", "landing", "Purchasing", "Confidential", "", "30 days", "per delivery", "Supplier invoice lines"),
    ("landing/waste", "landing", "Venue operations", "Personal data", "staff_id", "30 days", "per shift",
     "Waste records typed in by kitchen staff"),
    ("reference/staff", "reference", "HR", "Personal data - restricted", "name", "employment + 4 years", "on change",
     "Staff master: the only place with real names"),
    ("reference/venues", "reference", "Operations", "Personal data", "manager", "while active", "on change", "Venue master"),
    ("raw/pos_*", "raw", "Data engineering", "Confidential", "", "6 years (cold after 1 year)", "hourly",
     "Every POS file version, never overwritten"),
    ("raw/file_registry", "raw", "Data engineering", "Internal", "", "6 years", "hourly", "File arrivals, MD5, contract checks"),
    ("clean/pos_sales_lines", "clean", "Data engineering", "Confidential", "", "6 years (cold after 1 year)", "hourly",
     "Official version of every ticket line, one definition of a sale"),
    ("clean/waste_records", "clean", "Data engineering", "Personal data", "staff_id", "2 years", "hourly", "Validated waste records"),
    ("lakehouse/sales_daily", "lakehouse", "Data engineering", "Confidential", "", "6 years; time travel 90 days", "hourly",
     "Official daily sales, Delta table with history"),
    ("curated/daily_venue_kpis", "curated", "Controlling", "Internal", "", "6 years", "daily 06:30", "Daily KPIs per venue"),
    ("warehouse/fact_daily_venue", "warehouse", "Controlling", "Internal", "", "6 years", "daily 06:30", "Report table"),
    ("warehouse/fact_waste", "warehouse", "Controlling", "Personal data (pseudonymised)", "staff_key", "2 years", "daily",
     "Waste with cost; staff as pseudonym only"),
    ("warehouse/dim_staff", "warehouse", "HR", "Personal data (pseudonymised)", "staff_key, name_masked", "employment + 4 years",
     "on change", "Pseudonymised staff dimension"),
]

POLICIES = {
    "venue_manager": dict(row_filter="venue_id = $venue", staff="hidden",
                          tables=["fact_daily_venue", "fact_waste", "alert_daily", "report_log"]),
    "controller": dict(row_filter=None, staff="masked",
                       tables=["fact_daily_venue", "fact_waste", "alert_daily", "report_log", "monthly_close"]),
    "hr_investigator": dict(row_filter="venue_id = $venue", staff="revealed_with_reason",
                            tables=["fact_waste"]),
    "data_engineer": dict(row_filter=None, staff="masked",
                          tables=["fact_daily_venue", "fact_waste", "alert_daily", "report_log", "file_registry"]),
}


def pseudonym(staff_id):
    return "STF-" + hashlib.sha256((SALT + staff_id).encode()).hexdigest()[:10]


def mask(name):
    first, *rest = name.split()
    return f"{first[0]}. {rest[-1][0] + '*' * (len(rest[-1]) - 1) if rest else ''}"


def folder_size(rel):
    base = C.DATA / rel.split("/")[0]
    pattern = rel.split("/", 1)[1] if "/" in rel else "*"
    paths = list(base.glob(pattern)) if base.exists() else []
    files = [p for x in paths for p in ([x] if x.is_file() else x.rglob("*")) if p.is_file()]
    return sum(f.stat().st_size for f in files), len(files)


def build():
    con = duckdb.connect(str(C.WAREHOUSE))
    staff = pd.read_csv(C.REFERENCE / "staff.csv")
    staff["staff_key"] = staff.staff_id.map(pseudonym)
    staff["name_masked"] = staff.name.map(mask)
    con.register("s", staff[["staff_id", "staff_key", "venue_id", "name_masked"]])
    # The warehouse keeps ONLY the pseudonym: fact_waste swaps staff_id for staff_key and dim_staff has no
    # staff_id. The link back to a real person (staff.csv + the salt) stays in the restricted reference zone.
    if "staff_id" in con.execute("DESCRIBE fact_waste").df().column_name.values:
        con.execute("CREATE OR REPLACE TABLE fact_waste AS "
                    "SELECT f.* EXCLUDE (staff_id), s.staff_key FROM fact_waste f LEFT JOIN s USING (staff_id)")
    con.execute("CREATE OR REPLACE TABLE dim_staff AS SELECT staff_key, venue_id, name_masked FROM s")
    con.unregister("s")
    rows = []
    for ds, zone, owner, cls, pii, ret, refresh, desc in CATALOG:
        if zone == "warehouse":
            t = ds.split("/")[1]
            n = con.execute(f"SELECT count(*) FROM {t}").fetchall()[0][0]
            size, files = None, None
        else:
            size, files = folder_size(ds)
            n = None
        rows.append(dict(dataset=ds, zone=zone, owner=owner, classification=cls, personal_data=pii or "-",
                         retention=ret, refresh=refresh, description=desc, rows=n, files=files,
                         size_mb=round(size / 1024 ** 2, 1) if size is not None else None))
    con.register("c", pd.DataFrame(rows))
    con.execute("CREATE OR REPLACE TABLE data_catalog AS SELECT * FROM c")
    pol = pd.DataFrame([dict(role=r, row_filter=p["row_filter"] or "all rows", staff_identity=p["staff"],
                             tables=", ".join(p["tables"])) for r, p in POLICIES.items()])
    con.register("p", pol)
    con.execute("CREATE OR REPLACE TABLE access_policies AS SELECT * FROM p")
    con.close()
    a = duckdb.connect(str(AUDIT_DB))
    a.execute("""CREATE TABLE IF NOT EXISTS access_log (ts TIMESTAMP, user_name VARCHAR, role VARCHAR, venue VARCHAR,
                 table_name VARCHAR, rows_returned BIGINT, purpose VARCHAR, revealed_identities BOOLEAN)""")
    a.close()
    print(pd.DataFrame(rows)[["dataset", "classification", "retention", "rows", "size_mb"]].to_string(index=False))


def governed_query(con, role, user, table, venue=None, reason=None, extra_where="", limit=None):
    """Run a SELECT on `table` as `role`, applying row filter and staff masking, and log it."""
    p = POLICIES[role]
    if table not in p["tables"]:
        raise PermissionError(f"Role '{role}' has no access to {table}")
    where = []
    if p["row_filter"]:
        if not venue:
            raise PermissionError(f"Role '{role}' must be scoped to one venue")
        where.append(p["row_filter"].replace("$venue", "?"))
    if extra_where:
        where.append(extra_where)
    sql = f"SELECT * FROM {table}" + (" WHERE " + " AND ".join(where) if where else "")
    if limit:
        sql += f" LIMIT {int(limit)}"
    df = con.execute(sql, [venue] if p["row_filter"] else []).df()
    revealed = False
    if "staff_key" in df.columns:
        staff = con.execute("SELECT staff_key, name_masked FROM dim_staff").df()
        df = df.merge(staff, on="staff_key", how="left")
        if p["staff"] == "hidden":
            df = df.drop(columns=["staff_key", "name_masked"])
        elif p["staff"] == "revealed_with_reason" and reason and len(reason.strip()) >= 15:
            # only here is the pseudonym resolved, from the restricted reference zone (no reason, no names)
            names = pd.read_csv(C.REFERENCE / "staff.csv")[["staff_id", "name"]]
            names["staff_key"] = names.staff_id.map(pseudonym)
            df = df.merge(names[["staff_key", "name"]], on="staff_key", how="left")
            revealed = True
    a = duckdb.connect(str(AUDIT_DB))
    a.execute("INSERT INTO access_log VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
              [datetime.now(), user, role, venue, table, len(df), reason or "", revealed])
    a.close()
    return df


if __name__ == "__main__":
    build()
    con = duckdb.connect(str(C.WAREHOUSE), read_only=True)
    print(governed_query(con, "venue_manager", "manager.V12", "fact_waste", venue="V12", limit=3))
    print(governed_query(con, "controller", "controlling.ana", "fact_waste", limit=3))
    print(governed_query(con, "hr_investigator", "hr.luis", "fact_waste", venue="V12",
                         reason="Fraud finding: waste 3x colleagues, case HR-2026-014", limit=3))
