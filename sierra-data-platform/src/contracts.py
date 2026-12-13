"""Data contracts for the POS feeds (Module 03: an event contract protects meaning).

A contract says what a file MUST look like before its numbers are allowed into the Data Lake:
column names and order, date format, decimal separator, allowed channels, positive quantities.
A file that matches no *registered* contract is quarantined, never loaded with wrong meaning.
When the data engineer registers a new contract version, quarantined files are re-checked
and released; their figures then reach the report as a revision.

Run on its own:  python src/contracts.py
"""
import csv
import json
import re
from datetime import datetime

import config as C

CONTRACTS = [
    dict(vendor="CAJAFACIL", version=1, registered_at="2026-01-01 00:00", sep=";", decimal=",",
         columns=["FECHA", "HORA", "LOCAL", "TICKET", "ARTICULO", "DESCRIPCION", "UDS", "PVP_UNIT", "DTO_EUR",
                  "IMPORTE", "PROPINA", "CANAL"],
         date_col="FECHA", date_regex=r"^\d{2}/\d{2}/\d{4}$", amount_cols=["PVP_UNIT", "DTO_EUR", "IMPORTE", "PROPINA"],
         qty_col="UDS", channel_col="CANAL", channels=["SALA", "LLEVAR"]),
    dict(vendor="CAJAFACIL", version=2, registered_at=C.CONTRACT_V2_REGISTERED, sep=";", decimal=".",
         columns=["FECHA", "HORA", "LOCAL", "TICKET", "ARTICULO", "DESCRIPCION", "UDS", "PVP_UNIT", "DTO_EUR",
                  "IMPORTE_NETO", "PROPINA", "CANAL"],
         date_col="FECHA", date_regex=r"^\d{4}-\d{2}-\d{2}$", amount_cols=["PVP_UNIT", "DTO_EUR", "IMPORTE_NETO", "PROPINA"],
         qty_col="UDS", channel_col="CANAL", channels=["SALA", "LLEVAR"],
         change_note="Vendor software update: IMPORTE renamed IMPORTE_NETO, ISO dates, decimal point"),
    dict(vendor="RESTOPOS", version=1, registered_at="2026-01-01 00:00", sep=",", decimal=".",
         columns=["business_date", "order_ts", "store_code", "order_id", "sku", "qty", "gross_amount",
                  "discount_amount", "tip_amount", "channel"],
         date_col="business_date", date_regex=r"^\d{4}-\d{2}-\d{2}$",
         amount_cols=["gross_amount", "discount_amount", "tip_amount"], qty_col="qty", channel_col="channel",
         channels=["delivery_platform", "takeaway", "dine_in"]),
]


def _num_ok(value, decimal):
    pattern = r"^-?\d+(,\d+)?$" if decimal == "," else r"^-?\d+(\.\d+)?$"
    return re.match(pattern, value) is not None


def check_file(path, vendor, sample=200):
    """Return (contract_version or None, list of violations against the closest contract)."""
    with open(path, encoding="utf-8") as f:
        head = f.readline().rstrip("\n")
    best = None
    for c in [c for c in CONTRACTS if c["vendor"] == vendor]:
        cols = head.split(c["sep"])
        if cols != c["columns"]:
            missing = [x for x in c["columns"] if x not in cols]
            extra = [x for x in cols if x not in c["columns"]]
            v = [f"schema: missing {missing}, unexpected {extra}"]
        else:
            v = []
            with open(path, encoding="utf-8") as f:
                rows = list(csv.DictReader(f, delimiter=c["sep"]))[:sample]
            for r in rows:
                if not re.match(c["date_regex"], r[c["date_col"]]):
                    v.append(f"date format: {r[c['date_col']]!r}"); break
            for r in rows:
                bad = [a for a in c["amount_cols"] if not _num_ok(r[a], c["decimal"])]
                if bad:
                    v.append(f"number format in {bad}: {[r[a] for a in bad]}"); break
            if any(int(r[c["qty_col"]]) <= 0 for r in rows):
                v.append("quantity must be positive")
            odd = {r[c["channel_col"]] for r in rows} - set(c["channels"])
            if odd:
                v.append(f"unknown channel values {sorted(odd)}")
        if not v:
            return c, []
        if best is None or len(v) < len(best[1]):
            best = (c, v)
    return None, best[1] if best else ["no contract for vendor"]


def run(files):
    """files: list of (path, vendor, received_at datetime). Returns one dict per file."""
    out = []
    for path, vendor, received_at in files:
        contract, violations = check_file(path, vendor)
        if contract is None:
            status, available_at, version, registered = "rejected", None, None, None
        else:
            registered = datetime.strptime(contract["registered_at"], "%Y-%m-%d %H:%M")
            version = contract["version"]
            if registered <= received_at:
                status, available_at = "accepted", received_at
            else:   # matched only a contract registered after the file arrived -> was in quarantine until then
                status, available_at = "quarantined_then_released", registered
        out.append(dict(file_name=path.name, pos_vendor=vendor, received_at=received_at, contract_version=version,
                        contract_status=status, available_at=available_at,
                        violations_at_arrival="; ".join(violations) if status != "accepted" else "",
                        quarantine_hours=round((available_at - received_at).total_seconds() / 3600, 1)
                        if available_at else None))
        if status == "quarantined_then_released":
            # record what the v1 contract said when the file arrived
            c1 = [c for c in CONTRACTS if c["vendor"] == vendor and c["version"] == 1][0]
            cols = open(path, encoding="utf-8").readline().rstrip("\n").split(c1["sep"])
            out[-1]["violations_at_arrival"] = (f"schema: missing {[x for x in c1['columns'] if x not in cols]}, "
                                                f"unexpected {[x for x in cols if x not in c1['columns']]}")
    return out


if __name__ == "__main__":
    print(json.dumps(CONTRACTS, indent=2, ensure_ascii=False))
