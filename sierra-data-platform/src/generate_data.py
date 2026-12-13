"""Step 1 - Generate realistic simulated data for Grupo Hostelero Sierra.

Everything here is SIMULATED. The goal is to reproduce the problems described in the
problem definition so that the pipeline has something real to fix:

* two POS vendors with different formats and different definitions of a sale
* missing days, files that arrive after the 07:00 report, re-sent duplicates and
  corrected versions that replace an earlier file
* supplier invoices with a seafood price increase on 13 Oct 2026
* food-waste records (captured from 1 Nov 2026) with some venues under-recording
* weekly stock counts, used to check whether waste records are complete
* a ground-truth list of incidents, used later to evaluate the daily report

Run:  python src/generate_data.py
"""
import csv
import hashlib
import json
import random
import shutil
from datetime import date, datetime, timedelta

import numpy as np
from faker import Faker

import config as C

rng = np.random.default_rng(C.SEED)
random.seed(C.SEED)
fake = Faker("es_ES")
Faker.seed(C.SEED)

# --------------------------------------------------------------------------------------
# Master data
# --------------------------------------------------------------------------------------
INGREDIENTS = {  # id: (name, unit, base price EUR per unit, supplier)
    "ING01": ("Hake (merluza)", "kg", 13.5, "Pescados del Cantábrico"),
    "ING02": ("Squid (calamar)", "kg", 10.5, "Pescados del Cantábrico"),
    "ING03": ("Prawns (gambas)", "kg", 17.0, "Pescados del Cantábrico"),
    "ING04": ("Beef sirloin", "kg", 23.0, "Cárnicas La Mancha"),
    "ING05": ("Iberian pork (secreto)", "kg", 13.0, "Cárnicas La Mancha"),
    "ING06": ("Chicken", "kg", 6.8, "Cárnicas La Mancha"),
    "ING07": ("Chorizo", "kg", 9.5, "Cárnicas La Mancha"),
    "ING08": ("Cured ham", "kg", 29.0, "Cárnicas La Mancha"),
    "ING09": ("Manchego cheese", "kg", 14.5, "Lácteos Sierra"),
    "ING10": ("Mozzarella", "kg", 7.8, "Lácteos Sierra"),
    "ING11": ("Potatoes", "kg", 0.95, "Frutas y Verduras Hnos. Gil"),
    "ING12": ("Tomatoes", "kg", 1.9, "Frutas y Verduras Hnos. Gil"),
    "ING13": ("Peppers", "kg", 2.6, "Frutas y Verduras Hnos. Gil"),
    "ING14": ("Mushrooms", "kg", 8.5, "Frutas y Verduras Hnos. Gil"),
    "ING15": ("Lettuce", "kg", 2.2, "Frutas y Verduras Hnos. Gil"),
    "ING16": ("Eggs", "kg", 3.1, "Lácteos Sierra"),
    "ING17": ("Flour / dough", "kg", 0.9, "Distribuciones Centro"),
    "ING18": ("Olive oil", "l", 7.2, "Distribuciones Centro"),
    "ING19": ("Bread", "kg", 2.6, "Distribuciones Centro"),
    "ING20": ("Octopus (pulpo)", "kg", 16.0, "Pescados del Cantábrico"),
}

# product_id: (brand, name, menu price incl. VAT, target cost % of net price, {ingredient: weight}, popularity)
PRODUCTS = {
    # Taberna Sierra (tapas bars)
    "P101": ("TAB", "Ham croquettes", 9.5, 0.27, {"ING08": 3, "ING17": 2, "ING18": 1}, 10),
    "P102": ("TAB", "Patatas bravas", 6.5, 0.22, {"ING11": 6, "ING12": 1, "ING18": 1}, 12),
    "P103": ("TAB", "Spanish omelette", 7.0, 0.24, {"ING16": 3, "ING11": 3, "ING18": 1}, 9),
    "P104": ("TAB", "Fried squid", 12.0, 0.34, {"ING02": 5, "ING17": 1, "ING18": 1}, 8),
    "P105": ("TAB", "Garlic prawns", 14.0, 0.36, {"ING03": 5, "ING18": 2}, 6),
    "P106": ("TAB", "Battered hake", 15.0, 0.35, {"ING01": 6, "ING17": 1, "ING13": 1}, 7),
    "P107": ("TAB", "Manchego board", 11.0, 0.33, {"ING09": 5, "ING19": 1}, 6),
    "P108": ("TAB", "Garlic mushrooms", 9.0, 0.28, {"ING14": 5, "ING18": 1}, 5),
    "P109": ("TAB", "Mixed salad", 8.0, 0.22, {"ING15": 4, "ING12": 3, "ING18": 1}, 5),
    "P110": ("TAB", "Bread with tomato", 4.0, 0.25, {"ING19": 4, "ING12": 2, "ING18": 1}, 11),
    "P111": ("TAB", "Grilled chorizo", 7.5, 0.30, {"ING07": 5, "ING19": 1}, 6),
    "P112": ("TAB", "Galician octopus", 18.0, 0.36, {"ING20": 6, "ING11": 2, "ING18": 1}, 6),  # new dish from 25 Nov
    # Asador Sierra (grill restaurants)
    "P201": ("ASA", "Beef sirloin", 26.0, 0.36, {"ING04": 8, "ING11": 2}, 9),
    "P202": ("ASA", "Iberian secreto", 19.0, 0.33, {"ING05": 7, "ING11": 2}, 8),
    "P203": ("ASA", "Half chicken", 15.0, 0.29, {"ING06": 8, "ING11": 2}, 7),
    "P204": ("ASA", "Grilled hake", 21.0, 0.35, {"ING01": 8, "ING13": 1, "ING18": 1}, 6),
    "P205": ("ASA", "Chorizo criollo", 10.0, 0.30, {"ING07": 6, "ING19": 1}, 6),
    "P206": ("ASA", "Chips", 4.5, 0.20, {"ING11": 6, "ING18": 1}, 10),
    "P207": ("ASA", "Mixed salad", 8.0, 0.22, {"ING15": 4, "ING12": 3, "ING18": 1}, 6),
    "P208": ("ASA", "Grilled peppers", 7.0, 0.25, {"ING13": 6, "ING18": 1}, 5),
    "P209": ("ASA", "Grilled cheese", 9.0, 0.31, {"ING09": 6, "ING19": 1}, 4),
    # Pizza Sierra (delivery brand)
    "P301": ("PZ", "Margherita", 10.0, 0.24, {"ING17": 4, "ING10": 3, "ING12": 2}, 12),
    "P302": ("PZ", "Ham pizza", 13.0, 0.28, {"ING17": 4, "ING10": 3, "ING08": 2, "ING12": 1}, 8),
    "P303": ("PZ", "BBQ chicken pizza", 13.5, 0.29, {"ING17": 4, "ING10": 3, "ING06": 3}, 9),
    "P304": ("PZ", "Mushroom pizza", 12.5, 0.27, {"ING17": 4, "ING10": 3, "ING14": 2}, 6),
    "P305": ("PZ", "Four cheese pizza", 13.5, 0.31, {"ING17": 4, "ING10": 3, "ING09": 3}, 7),
    "P306": ("PZ", "Chorizo pizza", 12.0, 0.28, {"ING17": 4, "ING10": 3, "ING07": 2}, 6),
    "P307": ("PZ", "Mixed salad", 8.0, 0.22, {"ING15": 4, "ING12": 3, "ING18": 1}, 3),
    "P308": ("PZ", "Potato wedges", 4.5, 0.20, {"ING11": 6, "ING18": 1}, 7),
}

BRANDS = {
    "TAB": dict(name="Taberna Sierra", n=18, vendor="CAJAFACIL", tickets=(170, 260), lines=2.2,
                channels={"SALA": .85, "LLEVAR": .15}),
    "ASA": dict(name="Asador Sierra", n=12, vendor="CAJAFACIL", tickets=(100, 150), lines=2.6,
                channels={"SALA": .95, "LLEVAR": .05}),
    "PZ": dict(name="Pizza Sierra", n=10, vendor="RESTOPOS", tickets=(120, 190), lines=1.0,
               channels={"delivery_platform": .70, "takeaway": .20, "dine_in": .10}),
}
CITIES = ["Madrid - Chamberí", "Madrid - Salamanca", "Madrid - Retiro", "Madrid - Malasaña",
          "Madrid - Arganzuela", "Madrid - Chamartín", "Alcalá de Henares", "Getafe", "Leganés",
          "Alcobendas", "Pozuelo", "Toledo", "Talavera de la Reina", "Ciudad Real", "Puertollano",
          "Guadalajara", "Cuenca", "Albacete", "Tomelloso", "Valdepeñas"]
DOW = [0.75, 0.80, 0.85, 0.95, 1.25, 1.40, 1.10]  # Monday..Sunday

# Ground-truth incidents (used only for evaluation, never by the pipeline)
SEAFOOD_SHOCK = date(2026, 10, 13)
SEAFOOD_INCREASE = {"ING01": 1.55, "ING02": 1.35, "ING03": 1.35}


def days():
    d = C.START
    while d <= C.END:
        yield d
        d += timedelta(days=1)


def build_master():
    venues, n = [], 0
    for b, cfg in BRANDS.items():
        for i in range(cfg["n"]):
            n += 1
            vid = f"V{n:02d}"
            code = {"TAB": "T", "ASA": "A", "PZ": "PZ-"}[b] + f"{i + 1:02d}"
            venues.append(dict(
                venue_id=vid, pos_store_code=code, brand=b, brand_name=cfg["name"],
                venue_name=f"{cfg['name']} {CITIES[(n * 7) % len(CITIES)].split(' - ')[-1]}",
                city=CITIES[(n * 7) % len(CITIES)], pos_vendor=cfg["vendor"],
                rollout_group="A" if n % 2 == 1 else "B",
                base_tickets=int(rng.integers(*cfg["tickets"])), manager=fake.name()))
    # scale recipe weights so that each dish costs its target % of the net price at base prices
    recipes = []
    for pid, (b, name, price, pct, mix, _) in PRODUCTS.items():
        unit_cost_per_weight = sum(INGREDIENTS[i][2] * w for i, w in mix.items())
        scale = (price / (1 + C.VAT)) * pct / unit_cost_per_weight
        for ing, w in mix.items():
            recipes.append(dict(product_id=pid, ingredient_id=ing, qty_per_portion=round(w * scale, 4)))
    return venues, recipes


def vendor_sku(pid):
    b = PRODUCTS[pid][0]
    if b == "PZ":
        return "PZ_" + PRODUCTS[pid][1].upper().replace(" ", "_")[:14]
    return "A-" + pid[1:]


def write_csv(path, rows, fields, delimiter=",", decimal_comma=False):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, delimiter=delimiter)
        w.writerow(fields)
        for r in rows:
            vals = [r[k] for k in fields]
            if decimal_comma:
                vals = [str(v).replace(".", ",") if isinstance(v, float) else v for v in vals]
            w.writerow(vals)


def main():
    for sub in ("landing", "raw", "clean", "curated", "reference", "ground_truth", "warehouse", "lakehouse",
                "chaos", "streaming", "distributed", "fraud"):   # the slow benchmark data is kept
        if (C.DATA / sub).exists():
            shutil.rmtree(C.DATA / sub)
    for p in (C.LANDING, C.RAW, C.CLEAN, C.CURATED, C.REFERENCE, C.WAREHOUSE.parent):
        p.mkdir(parents=True, exist_ok=True)

    venues, recipes = build_master()
    recipe_map = {}
    for r in recipes:
        recipe_map.setdefault(r["product_id"], {})[r["ingredient_id"]] = r["qty_per_portion"]

    # ---- reference (master) data ----
    write_csv(C.REFERENCE / "venues.csv", venues, list(venues[0]))
    write_csv(C.REFERENCE / "ingredients.csv",
              [dict(ingredient_id=k, name=v[0], unit=v[1], supplier=v[3]) for k, v in INGREDIENTS.items()],
              ["ingredient_id", "name", "unit", "supplier"])
    write_csv(C.REFERENCE / "products.csv",
              [dict(product_id=k, brand=v[0], product_name=v[1], menu_price_incl_vat=v[2]) for k, v in PRODUCTS.items()],
              ["product_id", "brand", "product_name", "menu_price_incl_vat"])
    write_csv(C.REFERENCE / "recipes.csv", recipes, ["product_id", "ingredient_id", "qty_per_portion"])
    write_csv(C.REFERENCE / "product_map.csv",
              [dict(pos_vendor="RESTOPOS" if v[0] == "PZ" else "CAJAFACIL", vendor_sku=vendor_sku(k), product_id=k,
                    added_on=C.NEW_DISH_MAPPED if k == "P112" else "2026-01-01 00:00")
               for k, v in PRODUCTS.items()], ["pos_vendor", "vendor_sku", "product_id", "added_on"])

    # ---- incidents chosen at random (ground truth) ----
    tab_asa = [v["venue_id"] for v in venues if v["brand"] in ("TAB", "ASA")]
    overportion = {vid: date(2026, 11, 9) for vid in random.sample(tab_asa, 2)}      # invisible in POS data
    waste_spike = {vid: date(2026, 11, 16) for vid in random.sample([v["venue_id"] for v in venues], 3)}
    under_record = set(random.sample([v["venue_id"] for v in venues], 5))            # record ~30% of waste
    weekly_batch = set(random.sample([v["venue_id"] for v in venues if v["venue_id"] not in under_record], 2))
    incidents = [dict(incident="seafood_price_increase", venue_id=v["venue_id"], start=str(SEAFOOD_SHOCK),
                      detail="Hake +55%, squid and prawns +35% from the seafood supplier")
                 for v in venues if v["brand"] in ("TAB", "ASA")]
    incidents += [dict(incident="over_portioning", venue_id=k, start=str(d), detail="Meat and fish portions +25%")
                  for k, d in overportion.items()]
    incidents += [dict(incident="waste_spike", venue_id=k, start=str(d), detail="Overproduction: waste x3")
                  for k, d in waste_spike.items()]
    incidents += [dict(incident="waste_under_recording", venue_id=k, start=str(C.WASTE_CAPTURE_FROM),
                       detail="Staff record only about 30% of real waste") for k in sorted(under_record)]
    incidents += [dict(incident="waste_weekly_batch", venue_id=k, start=str(C.WASTE_CAPTURE_FROM),
                       detail="All the week's waste typed in on Sunday night") for k in sorted(weekly_batch)]
    thief_venue = "V12"
    dup_invoice_venue, short_venues = "V20", ["V05", "V25"]
    incidents += [dict(incident="theft_disguised_as_waste", venue_id=thief_venue, start=str(C.WASTE_CAPTURE_FROM),
                       detail="Staff member V12-S04 records fake waste of ham and prawns that he takes home")]
    incidents += [dict(incident="duplicate_invoice", venue_id=dup_invoice_venue, start="2026-10-01",
                       detail="Cárnicas La Mancha bills the same delivery twice on 3 days")]
    incidents += [dict(incident="short_delivery", venue_id=v, start="2026-10-20",
                       detail="Pescados del Cantábrico delivers 8% less seafood than it invoices") for v in short_venues]
    dup_days = set()
    (C.DATA / "ground_truth").mkdir(exist_ok=True)
    write_csv(C.DATA / "ground_truth" / "incidents.csv", incidents, ["incident", "venue_id", "start", "detail"])

    products_by_brand = {b: [p for p in PRODUCTS if PRODUCTS[p][0] == b] for b in BRANDS}
    staff = {v["venue_id"]: [f"{v['venue_id']}-S{i:02d}" for i in range(1, 7)] for v in venues}
    write_csv(C.REFERENCE / "staff.csv",
              [dict(staff_id=s, venue_id=vid, name=fake.name()) for vid, ss in staff.items() for s in ss],
              ["staff_id", "venue_id", "name"])

    def price(ing, d, vid):
        p = INGREDIENTS[ing][2]
        if d >= SEAFOOD_SHOCK and ing in SEAFOOD_INCREASE:
            p *= SEAFOOD_INCREASE[ing]
        return p * (1 + 0.02 * np.sin(int(vid[1:]) + d.toordinal() / 9))   # small supplier noise

    payments, invoices, waste_rows, counts, file_log = [], [], [], [], []
    stock = {v["venue_id"]: {} for v in venues}
    pending_waste = {v["venue_id"]: [] for v in venues}
    pos_dir = C.LANDING / "pos"
    stats = dict(lines=0)

    for d in days():
        dow = d.weekday()
        for v in venues:
            vid, b, cfg = v["venue_id"], v["brand"], BRANDS[v["brand"]]
            prods = [p for p in products_by_brand[b] if p != "P112" or d >= C.NEW_DISH_DATE]
            pop = np.array([PRODUCTS[p][5] for p in prods], float)
            pop /= pop.sum()
            n_tickets = int(rng.poisson(v["base_tickets"] * DOW[dow] * (1.05 if d.month == 11 else 1.0)))
            lines, true_net, true_collected = [], 0.0, 0.0
            consumption = {}
            chans, cw = list(cfg["channels"]), list(cfg["channels"].values())
            for t in range(n_tickets):
                ticket_id = f"{v['pos_store_code']}-{d:%y%m%d}-{t + 1:04d}"
                n_lines = 1 + rng.poisson(cfg["lines"])
                hour = int(rng.choice([13, 14, 15, 20, 21, 22], p=[.15, .25, .1, .15, .2, .15]))
                ts = datetime(d.year, d.month, d.day, hour, int(rng.integers(0, 60)))
                channel = random.choices(chans, cw)[0]
                discount_pct = 0.10 if rng.random() < 0.05 else 0.0
                tip = round(float(rng.choice([1, 2, 3, 5])), 2) if (b != "PZ" and rng.random() < 0.4) or (b == "PZ" and rng.random() < 0.15) else 0.0
                for ln, pid in enumerate(rng.choice(prods, size=n_lines, p=pop)):
                    qty = 1 if rng.random() < 0.85 else 2
                    unit_price = PRODUCTS[pid][2]
                    gross = round(unit_price * qty, 2)
                    disc = round(gross * discount_pct, 2)
                    line_tip = tip if ln == 0 else 0.0
                    lines.append(dict(ticket_id=ticket_id, ts=ts, pid=str(pid), qty=qty, unit_price=unit_price,
                                      gross=gross, disc=disc, tip=line_tip, channel=channel))
                    true_net += (gross - disc) / (1 + C.VAT)
                    true_collected += gross - disc + line_tip
                    for ing, q in recipe_map[pid].items():
                        factor = 1.25 if (vid in overportion and d >= overportion[vid] and ing in ("ING01", "ING04", "ING05", "ING06")) else 1.0
                        consumption[ing] = consumption.get(ing, 0) + q * qty * factor
            stats["lines"] += len(lines)

            # ---- real waste (exists every day; recorded only from WASTE_CAPTURE_FROM) ----
            rate = 0.045 * (3 if vid in waste_spike and d >= waste_spike[vid] else 1)
            for ing, q in list(consumption.items()):
                real_waste = q * rate * rng.uniform(0.3, 1.7)
                if real_waste < 0.05:
                    continue
                consumption[ing] += real_waste
                if d < C.WASTE_CAPTURE_FROM:
                    continue
                recorded = real_waste * (0.3 if vid in under_record else rng.uniform(0.9, 1.05))
                if vid in under_record and rng.random() < 0.4:
                    continue                                   # whole entry forgotten
                if rng.random() < 0.02:
                    continue                                   # normal human error
                reason = random.choices(["overproduction", "expired", "prep_error", "plate_returned", "damaged_delivery"],
                                        [.40, .25, .20, .10, .05])[0]
                entry = dict(venue_id=vid, business_date=str(d), ingredient_id=ing, qty=round(recorded, 3),
                             unit=INGREDIENTS[ing][1], reason=reason,
                             shift="lunch" if rng.random() < 0.45 else "dinner",
                             staff_id=random.choice(staff[vid]))
                if vid in weekly_batch:
                    pending_waste[vid].append(entry)
                else:
                    entry["recorded_at"] = f"{d} {23 if entry['shift'] == 'dinner' else 16}:{rng.integers(10, 59)}"
                    waste_rows.append(entry)
            if vid == thief_venue and d >= C.WASTE_CAPTURE_FROM and rng.random() < 0.7:   # thief's shifts
                for ing, q in (("ING08", rng.uniform(0.4, 0.8)), ("ING03", rng.uniform(0.4, 0.9))):
                    consumption[ing] = consumption.get(ing, 0) + q          # product really leaves the kitchen
                    waste_rows.append(dict(venue_id=vid, business_date=str(d), ingredient_id=ing, qty=round(q, 3),
                                           unit="kg", reason="expired", shift="dinner", staff_id=f"{vid}-S04",
                                           recorded_at=f"{d} 23:{rng.integers(10, 59)}"))
            if vid in weekly_batch and dow == 6:               # Sunday night: whole week typed in at once
                for e in pending_waste[vid]:
                    e["recorded_at"] = f"{d} 23:{rng.integers(30, 59)}"
                    waste_rows.append(e)
                pending_waste[vid] = []

            # ---- stock, weekly counts (Monday morning, before service) and deliveries ----
            st = stock[vid]
            for ing, q in consumption.items():
                st.setdefault(ing, q * 3)
            if dow == 0:
                for ing, s in st.items():
                    counts.append(dict(venue_id=vid, count_date=str(d), ingredient_id=ing,
                                       counted_qty=round(max(s, 0) * rng.uniform(0.99, 1.01), 3)))
            if dow in (0, 2, 4):                               # deliveries Mon / Wed / Fri
                for ing, q in consumption.items():
                    need = max(q * 3.2 - st[ing], 0)
                    if need <= 0:
                        continue
                    up = round(price(ing, d, vid), 2)
                    inv = dict(invoice_id=f"INV-{vid}-{d:%y%m%d}-{ing}", supplier=INGREDIENTS[ing][3],
                               venue_id=vid, delivery_date=str(d), ingredient_id=ing,
                               qty=round(need, 3), unit=INGREDIENTS[ing][1], unit_price=up,
                               total=round(need * up, 2))
                    invoices.append(inv)
                    received_qty = need
                    if vid in short_venues and d >= date(2026, 10, 20) and INGREDIENTS[ing][3] == "Pescados del Cantábrico":
                        received_qty = need * 0.92                     # 8% never arrives
                    if (vid == dup_invoice_venue and INGREDIENTS[ing][3] == "Cárnicas La Mancha" and ing == "ING04"
                            and d.isoformat() in ("2026-10-09", "2026-10-30", "2026-11-20")):
                        invoices.append(dict(inv, invoice_id=f"INV-{vid}-{d:%y%m%d}-{ing}-R"))   # billed twice
                    st[ing] += received_qty
            for ing, q in consumption.items():
                st[ing] -= q

            payments.append(dict(venue_id=vid, business_date=str(d), total_collected=round(true_collected, 2),
                                 card=round(true_collected * 0.78, 2), cash=round(true_collected * 0.22, 2)))

            # ---- POS file delivery, with the real-world problems ----
            def received(h_from, h_to):
                return datetime(d.year, d.month, d.day) + timedelta(hours=float(rng.uniform(h_from, h_to)))

            r = rng.random()
            versions = []
            if r < 0.03:            # arrives after the 07:00 report
                versions.append(("v1", lines, received(33, 47), "late"))
            elif r < 0.045:         # arrives days later
                versions.append(("v1", lines, received(60, 110), "very_late"))
            elif r < 0.075:         # exact duplicate re-sent
                t1 = received(24.5, 27)
                versions += [("v1", lines, t1, "ok"), ("v1", lines, t1 + timedelta(hours=float(rng.uniform(1, 5))), "duplicate")]
            elif r < 0.10:          # incomplete first file, corrected later
                if b == "PZ":
                    partial = [ln for ln in lines if ln["channel"] != "delivery_platform" or rng.random() < 0.5]
                else:
                    cut = set(random.sample(sorted({ln["ticket_id"] for ln in lines}), k=max(1, n_tickets // 9)))
                    partial = [ln for ln in lines if ln["ticket_id"] not in cut]
                versions += [("v1", partial, received(24.5, 27), "incomplete"), ("v2", lines, received(32, 44), "correction")]
            else:
                versions.append(("v1", lines, received(24.5, 27.5), "ok"))

            for ver, ls, rec, kind in versions:
                fname = f"{v['pos_store_code']}_{d:%Y%m%d}_{rec:%Y%m%d%H%M}.csv"
                path = pos_dir / v["pos_vendor"].lower() / fname
                new_fmt = v["pos_vendor"] == "CAJAFACIL" and (
                    d > C.SCHEMA_CHANGE_DATE or (d == C.SCHEMA_CHANGE_DATE and v["pos_store_code"] < "T10"))
                if new_fmt:   # software update: ISO dates, decimal point, IMPORTE renamed to IMPORTE_NETO
                    rows = [dict(FECHA=str(d), HORA=f"{ln['ts']:%H:%M}", LOCAL=v["pos_store_code"],
                                 TICKET=ln["ticket_id"], ARTICULO=vendor_sku(ln["pid"]),
                                 DESCRIPCION=PRODUCTS[ln["pid"]][1].upper(), UDS=ln["qty"],
                                 PVP_UNIT=float(ln["unit_price"]), DTO_EUR=float(ln["disc"]),
                                 IMPORTE_NETO=float(round(ln["gross"] - ln["disc"], 2)), PROPINA=float(ln["tip"]),
                                 CANAL=ln["channel"]) for ln in ls]
                    write_csv(path, rows, ["FECHA", "HORA", "LOCAL", "TICKET", "ARTICULO", "DESCRIPCION", "UDS",
                                           "PVP_UNIT", "DTO_EUR", "IMPORTE_NETO", "PROPINA", "CANAL"], delimiter=";")
                elif v["pos_vendor"] == "CAJAFACIL":
                    rows = [dict(FECHA=f"{d:%d/%m/%Y}", HORA=f"{ln['ts']:%H:%M}", LOCAL=v["pos_store_code"],
                                 TICKET=ln["ticket_id"], ARTICULO=vendor_sku(ln["pid"]),
                                 DESCRIPCION=PRODUCTS[ln["pid"]][1].upper(), UDS=ln["qty"],
                                 PVP_UNIT=float(ln["unit_price"]), DTO_EUR=float(ln["disc"]),
                                 IMPORTE=float(round(ln["gross"] - ln["disc"], 2)), PROPINA=float(ln["tip"]),
                                 CANAL=ln["channel"]) for ln in ls]
                    write_csv(path, rows, ["FECHA", "HORA", "LOCAL", "TICKET", "ARTICULO", "DESCRIPCION", "UDS",
                                           "PVP_UNIT", "DTO_EUR", "IMPORTE", "PROPINA", "CANAL"],
                              delimiter=";", decimal_comma=True)
                else:   # RestoPOS: ISO dates, gross amount INCLUDES the tip (different definition of a sale)
                    rows = [dict(business_date=str(d), order_ts=ln["ts"].isoformat(), store_code=v["pos_store_code"],
                                 order_id=ln["ticket_id"], sku=vendor_sku(ln["pid"]), qty=ln["qty"],
                                 gross_amount=round(ln["gross"] - ln["disc"] + ln["tip"], 2),
                                 discount_amount=ln["disc"], tip_amount=ln["tip"], channel=ln["channel"]) for ln in ls]
                    write_csv(path, rows, ["business_date", "order_ts", "store_code", "order_id", "sku", "qty",
                                           "gross_amount", "discount_amount", "tip_amount", "channel"])
                file_log.append(dict(file=fname, venue_id=vid, business_date=str(d), received_at=str(rec), kind=kind,
                                     md5=hashlib.md5(path.read_bytes()).hexdigest(),
                                     true_net_sales=round(true_net, 2)))

    # ---- other landing feeds ----
    by_day = {}
    for p in payments:
        by_day.setdefault(p["business_date"], []).append(p)
    for dd, rows in by_day.items():
        write_csv(C.LANDING / "payments" / f"payments_{dd.replace('-', '')}.csv", rows, list(rows[0]))
    by_day = {}
    for i in invoices:
        by_day.setdefault(i["delivery_date"], []).append(i)
    for dd, rows in by_day.items():
        write_csv(C.LANDING / "invoices" / f"invoices_{dd.replace('-', '')}.csv", rows, list(rows[0]))
    by_day = {}
    for w in waste_rows:
        by_day.setdefault(w["recorded_at"][:10], []).append(w)
    for dd, rows in by_day.items():
        write_csv(C.LANDING / "waste" / f"waste_{dd.replace('-', '')}.csv", rows,
                  ["venue_id", "business_date", "ingredient_id", "qty", "unit", "reason", "shift", "staff_id", "recorded_at"])
    write_csv(C.LANDING / "stock_counts" / "stock_counts.csv", counts, list(counts[0]))
    write_csv(C.DATA / "ground_truth" / "pos_file_log.csv", file_log,
              ["file", "venue_id", "business_date", "received_at", "kind", "md5", "true_net_sales"])

    kinds = {}
    for f in file_log:
        kinds[f["kind"]] = kinds.get(f["kind"], 0) + 1
    summary = dict(venues=len(venues), days=(C.END - C.START).days + 1, pos_lines=stats["lines"],
                   pos_files=len(file_log), file_kinds=kinds, invoices=len(invoices), waste_records=len(waste_rows),
                   stock_counts=len(counts), overportion=sorted(overportion), waste_spike=sorted(waste_spike),
                   under_record=sorted(under_record), weekly_batch=sorted(weekly_batch))
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
