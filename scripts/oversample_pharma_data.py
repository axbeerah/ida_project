"""Data Oversampling Layer: synthesise a forward refresh window for all 7 sources.

Each run writes one batch, data/oversampled/<stem>__<label>.csv.gz for the 7 OLTP
extracts plus <label>_manifest.json (counts, date ranges, calibration, validation).
Both DAGs pick the files up: etl/db.py appends them to raw.* (never truncating) and the
Phase 2 DAG unions them into its staging read.

How records are made (see docs/Data_Oversampling_Methodology_Report.pdf):
  * window      - the calendar months right after the latest event in the history
                  (baseline + earlier batches): refresh_1 = Jan-Mar 2026 ... refresh_4 = Oct-Dec 2026
  * templates   - every new record clones a real record of the same kind (same medicine,
                  plant, pharmacy, hospital or device) and keeps its time offsets, so mixes,
                  lead times and seasonality match the source
  * cascade     - 01 price revisions (SCD2) -> 02 manufacturing orders -> 03 shipment lines
                  -> 04 one warehouse lot per arriving line, simulated day by day together
                  with the lots still open at the end of the history -> 05 sales through
                  pharmacy deliveries drawn FEFO from lots with stock -> 06 the next months
                  of every hospital x medicine series -> 07 IoT readings for every warehouse
                  zone logger and every shipment in transit
  * keys        - MedicineID, ManufacturingOrderID, ShipmentID+ShipmentLineNumber,
                  InventorySnapshotID, SalesTransactionID, HospitalDemandRecordID and
                  SensorReadingID keep their source formats and continue their sequences

Usage:
  python scripts/oversample_pharma_data.py --batch-label refresh_1 [--scale-factor 1.0] [--seed 20260101]
  python scripts/oversample_pharma_data.py --batch-label refresh_2
  python scripts/oversample_pharma_data.py --batch-label refresh_1 --dry-run      # validate, write nothing
  python scripts/oversample_pharma_data.py --reset                                # remove generated batches
"""
from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import io
import json
import math
import random
import shutil
import sys
import tempfile
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from etl import config  # noqa: E402

LABELS = ("refresh_1", "refresh_2", "refresh_3", "refresh_4")   # the quarters of 2026
STEMS = list(config.SOURCES)
NONE = "None"                   # the extracts spell a missing value as the text 'None'
DQ_LAST_DATE = date(2026, 12, 31)   # staging DQ gates accept dates up to this day
EVENT_DATE_COLUMN = {           # the column that places a record in time, per source
    "01_master_data": "EffectiveFromDate",
    "02_manufacturing_data": "OrderDate",
    "03_manufacturer_delivery_data": "DispatchDate",
    "04_warehouse_data": "SnapshotDate",
    "05_pharmacy_sales_data": "SalesDate",
    "06_hospital_demand_data": "DemandMonth",
    "07_iot_streaming_data": "EventTimestampUTC",
}
PROMO_RATE = {"NONE": Decimal("0"), "SEASON5": Decimal("0.05"), "LOYALTY5": Decimal("0.05"),
              "WELLNESS8": Decimal("0.08"), "ONLINE10": Decimal("0.10")}
CENT = Decimal("0.01")


# ----------------------------------------------------------------------------- helpers
def d(value: str) -> date:
    return date.fromisoformat(value[:10])


def money(value) -> Decimal:
    return Decimal(str(value)).quantize(CENT, rounding=ROUND_HALF_UP)


def add_months(first_of_month: date, months: int) -> date:
    y, m = divmod(first_of_month.month - 1 + months, 12)
    return date(first_of_month.year + y, m + 1, 1)


def year_earlier(day: date) -> date:
    try:
        return day.replace(year=day.year - 1)
    except ValueError:          # 29 February
        return day.replace(year=day.year - 1, day=28)


def days(start: date, end: date):
    for n in range((end - start).days + 1):
        yield start + timedelta(days=n)


def gs1_check_digit(digits: str) -> str:
    total = sum(int(c) * (3 if i % 2 == 0 else 1) for i, c in enumerate(reversed(digits)))
    return str((10 - total % 10) % 10)


def sscc_for_shipment(number: int) -> str:
    body = f"0950600100{800000 + number:07d}"
    return body + gs1_check_digit(body)


def batch_path(directory: Path, stem: str, label: str) -> Path:
    return directory / f"{stem}__{label}.csv.gz"


def manifest_path(directory: Path, label: str) -> Path:
    return directory / f"{label}_manifest.json"


def sql_list(paths) -> str:
    return "[" + ", ".join("'" + p.as_posix().replace("'", "''") + "'" for p in paths) + "]"


def fetch(con, sql, params=None) -> list[dict]:
    cur = con.execute(sql, params or [])
    cols = [c[0] for c in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def scalar(con, sql, params=None):
    return con.execute(sql, params or []).fetchone()[0]


def write_csv_gz(path: Path, headers: list[str], rows: list[dict]) -> None:
    """Deterministic gzip (mtime 0, fixed name) so the same seed gives the same bytes and
    the raw-layer manifest recognises an unchanged batch."""
    with path.open("wb") as raw:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as gz:
            with io.TextIOWrapper(gz, encoding="utf-8", newline="") as text:
                writer = csv.writer(text, lineterminator="\n")
                writer.writerow(headers)
                for row in rows:
                    writer.writerow([row.get(h, NONE) for h in headers])


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


# ----------------------------------------------------------------------------- history
class History:
    """The baseline extracts plus every earlier batch, read with DuckDB (in memory)."""

    def __init__(self, files: dict[str, list[Path]]):
        self.con = duckdb.connect()
        self.files = files
        self.headers = {}
        for i, stem in enumerate(STEMS, start=1):
            self.con.execute(
                f"create view h{i:02d} as select * from read_csv({sql_list(files[stem])}, "
                f"header=true, all_varchar=true, union_by_name=true)")
            self.headers[stem] = [c[0] for c in self.con.execute(f"select * from h{i:02d} limit 0").description]

    def count(self, view: str) -> int:
        return scalar(self.con, f"select count(*) from {view}")

    def max_seq(self, view: str, column: str) -> int:
        return scalar(self.con, f"select coalesce(max(try_cast(regexp_extract({column}, '(\\d+)$', 1) as bigint)), 0) "
                                f"from {view}")

    def end_date(self) -> date:
        return max(
            d(scalar(self.con, "select max(SalesDate) from h05")),
            d(scalar(self.con, "select max(SnapshotDate) from h04")),
            add_months(d(scalar(self.con, "select max(DemandMonth) from h06")), 1) - timedelta(days=1),
            d(scalar(self.con, "select max(EventTimestampUTC) from h07")),
        )


# ----------------------------------------------------------------------------- generator
class Generator:
    def __init__(self, hist: History, label: str, scale: float, seed: int, months: int):
        self.h, self.label, self.scale, self.seed = hist, label, scale, seed
        self.rng = random.Random(f"{seed}:{label}")
        self.hist_end = hist.end_date()
        self.ws = add_months(self.hist_end.replace(day=1), 1)
        self.we = add_months(self.ws, months) - timedelta(days=1)
        if self.we > DQ_LAST_DATE:
            raise SystemExit(f"Window {self.ws}..{self.we} passes {DQ_LAST_DATE}, the last date the staging "
                             "DQ gates accept; use fewer --window-months.")
        self.out: dict[str, list[dict]] = {stem: [] for stem in STEMS}
        self.calibration: dict[str, object] = {}
        self.values: dict[str, object] = {}      # the same calibration as numbers (for the report)

    # ---------------------------------------------------------------- 01 master (SCD2 prices)
    def master(self):
        rows = fetch(self.h.con, "select * from h01")
        self.versions = defaultdict(list)
        for r in rows:
            self.versions[r["MedicineID"]].append(r)
        for v in self.versions.values():
            v.sort(key=lambda r: r["EffectiveFromDate"])
        meds = sorted(self.versions)
        k = max(1, round(len(meds) * 0.08 * self.scale))
        fresh = [m for m in meds if len(self.versions[m]) == 1] or meds
        for med in sorted(self.rng.sample(fresh, min(k, len(fresh)))):
            cur = self.versions[med][-1]
            new = dict(cur)
            f, c = Decimal(str(self.rng.uniform(1.02, 1.06))), Decimal(str(self.rng.uniform(1.01, 1.04)))
            rrp = max(money(Decimal(cur["RecommendedRetailPriceUSD"]) * f), money(cur["RecommendedRetailPriceUSD"]) + CENT)
            whs = max(money(Decimal(cur["WholesalePriceUSD"]) * f), money(cur["WholesalePriceUSD"]) + CENT)
            cost = max(money(Decimal(cur["UnitManufacturingCostUSD"]) * c), money(cur["UnitManufacturingCostUSD"]) + CENT)
            new.update(EffectiveFromDate=self.ws.isoformat(), RecommendedRetailPriceUSD=str(rrp),
                       WholesalePriceUSD=str(whs), UnitManufacturingCostUSD=str(cost))
            self.versions[med].append(new)
            self.out["01_master_data"].append(new)
        self.calibration["price_revisions"] = f"{k} of {len(meds)} medicines (8% x scale), +2-6% list price"
        self.values.update(price_revisions=k, medicines=len(meds))

    def price(self, med: str, day: date) -> dict:
        valid = [v for v in self.versions[med] if d(v["EffectiveFromDate"]) <= day]
        return valid[-1] if valid else self.versions[med][0]

    # ---------------------------------------------------------------- 02 manufacturing orders
    def manufacturing(self):
        con = self.h.con
        trailing = scalar(con, "select count(*) from h02 where OrderDate::date >= ? and OrderDate::date < ?",
                          [add_months(self.ws, -12), self.ws])
        n = max(1, round(trailing / 12 * self.months * self.scale))
        pool = fetch(con, "select * from h02 where OrderDate::date >= ? order by ManufacturingOrderID",
                     [add_months(self.ws, -24)])
        self.hist_lines = defaultdict(list)
        for line in fetch(con, "select * from h03 order by ShipmentID, ShipmentLineNumber::int"):
            self.hist_lines[line["ManufacturingOrderID"]].append(line)
        pool = [t for t in pool if t["BatchStatus"] != "Released" or self.hist_lines[t["ManufacturingOrderID"]]]
        seq = self.h.max_seq("h02", "ManufacturingOrderID")
        span = (self.we - self.ws).days + 1
        self.new_mos = []
        for order_day in sorted(self.ws + timedelta(days=self.rng.randrange(span)) for _ in range(n)):
            t = self.rng.choice(pool)
            seq += 1
            base = d(t["OrderDate"])
            mo = dict(t)

            def shift(col, _t=t, _base=base, _od=order_day):
                v = _t[col]
                return v if v in (NONE, "", None) else (_od + (d(v) - _base)).isoformat() + v[10:]

            for col in ("OrderDate", "PlannedStartDate", "PlannedCompletionDate", "ActualStartDate",
                        "ActualCompletionDate", "QualitySampleDate", "BatchReleaseDate", "ExpiryDate",
                        "RecordCreatedTimestampUTC"):
                mo[col] = shift(col)
            t_act, t_rej, t_rel = (int(t[c]) for c in ("ActualQuantityPacks", "RejectedQuantityPacks",
                                                       "ReleasedQuantityPacks"))
            actual = round(t_act * self.rng.uniform(0.985, 1.015))
            rejected = round(actual * (t_rej / t_act) * self.rng.uniform(0.8, 1.2)) if t_act else 0
            released = actual - rejected if t_act == t_rej + t_rel and t_rel else round(actual * t_rel / t_act) if t_act else 0
            s = actual / t_act if t_act else 1
            labor, material, overhead = (money(Decimal(t[c]) * Decimal(str(s)))
                                         for c in ("LaborCostUSD", "MaterialCostUSD", "OverheadCostUSD"))
            total = labor + material + overhead
            mo.update(
                ManufacturingOrderID=f"MO-{order_day.year}-{seq:05d}",
                ProductionBatchID=f"B{order_day.year % 100:02d}-{t['PlantID']}-{seq:06d}",
                GTIN14=self.versions[t["MedicineID"]][0]["GTIN14"],
                ActualQuantityPacks=str(actual), RejectedQuantityPacks=str(rejected),
                ReleasedQuantityPacks=str(released),
                YieldPct=f"{100 * released / actual:.2f}" if released and actual else t["YieldPct"],
                RunHours=f"{float(t['RunHours']) * s:.1f}" if t["RunHours"] not in (NONE, "") else t["RunHours"],
                LaborCostUSD=str(labor), MaterialCostUSD=str(material), OverheadCostUSD=str(overhead),
                TotalManufacturingCostUSD=str(total),
                CostPerReleasedPackUSD=f"{total / released:.4f}" if released else t["CostPerReleasedPackUSD"],
            )
            self.new_mos.append((mo, t))
            self.out["02_manufacturing_data"].append(mo)
        self.calibration["manufacturing_orders"] = (f"{trailing} orders in the trailing 12 months -> "
                                                    f"{trailing / 12:.1f}/month x {self.months} months x scale = {n}")
        self.values.update(mo_trailing_12m=trailing, mo_per_month=round(trailing / 12, 1), mo_new=n)

    # ---------------------------------------------------------------- 03 shipment lines
    def deliveries(self):
        lines = []
        for mo, t in self.new_mos:
            released = int(mo["ReleasedQuantityPacks"])
            template_lines = self.hist_lines[t["ManufacturingOrderID"]]
            if mo["BatchStatus"] != "Released" or not released or not template_lines:
                continue
            t_total = sum(int(x["ShippedQuantityPacks"]) for x in template_lines) or 1
            rel_new, rel_base = d(mo["BatchReleaseDate"]), d(t["BatchReleaseDate"])
            remaining = released
            for i, tl in enumerate(template_lines):
                shipped = remaining if i == len(template_lines) - 1 else round(
                    released * int(tl["ShippedQuantityPacks"]) / t_total)
                remaining -= shipped
                t_ship = int(tl["ShippedQuantityPacks"]) or 1
                damaged = round(shipped * int(tl["DamagedQuantityPacks"]) / t_ship)
                short = round(shipped * int(tl["ShortQuantityPacks"]) / t_ship)
                dispatch = rel_new + (d(tl["DispatchDate"]) - rel_base)
                promised = dispatch + (d(tl["PromisedDeliveryDate"]) - d(tl["DispatchDate"]))
                arrival = dispatch + (d(tl["ActualDeliveryDate"]) - d(tl["DispatchDate"]))
                received = shipped - damaged - short
                line = dict(tl)
                line.update(
                    ManufacturingOrderID=mo["ManufacturingOrderID"], ProductionBatchID=mo["ProductionBatchID"],
                    MedicineID=mo["MedicineID"], GTIN14=mo["GTIN14"],
                    ColdChainRequiredFlag=self.versions[mo["MedicineID"]][-1]["ColdChainFlag"],
                    DispatchDate=dispatch.isoformat(), PromisedDeliveryDate=promised.isoformat(),
                    ActualDeliveryDate=arrival.isoformat(), ShippedQuantityPacks=str(shipped),
                    ReceivedQuantityPacks=str(received), DamagedQuantityPacks=str(damaged),
                    ShortQuantityPacks=str(short), TransitHours=str((arrival - dispatch).days * 24),
                    OnTimeDeliveryFlag="Y" if arrival <= promised else "N",
                    InFullDeliveryFlag="Y" if received == shipped else "N",
                    FreightCostUSD=str(money(Decimal(tl["FreightCostPerPackUSD"]) * shipped)),
                )
                line["OTIFFlag"] = "Y" if line["OnTimeDeliveryFlag"] == line["InFullDeliveryFlag"] == "Y" else "N"
                lines.append(line)
        # consolidate lines leaving the same plant for the same warehouse with the same carrier on
        # the same day into one shipment, as the source does
        groups = defaultdict(list)
        for line in lines:
            groups[(line["DispatchDate"], line["OriginPlantID"], line["DestinationWarehouseID"],
                    line["CarrierID"])].append(line)
        number = self.h.max_seq("h03", "ShipmentID")
        for key in sorted(groups):
            number += 1
            for line_no, line in enumerate(sorted(groups[key], key=lambda x: x["ManufacturingOrderID"]), start=1):
                line.update(ShipmentID=f"MFG-SHP-{number:07d}", ShipmentLineNumber=str(line_no),
                            SSCC18=sscc_for_shipment(number), SealNumber=f"SEAL-{800000 + number:08d}")
                self.out["03_manufacturer_delivery_data"].append(line)

    # ---------------------------------------------------------------- 04 warehouse lots (daily)
    def warehouse(self):
        con, rng = self.h.con, self.rng
        all_lines = fetch(con, "select * from h03") + self.out["03_manufacturer_delivery_data"]
        expiry = {r["ProductionBatchID"]: d(r["ExpiryDate"]) for r in fetch(con, "select ProductionBatchID, ExpiryDate from h02")}
        expiry.update({mo["ProductionBatchID"]: d(mo["ExpiryDate"]) for mo, _ in self.new_mos})
        lotted = {(r["InboundShipmentID"], r["InboundShipmentLineNumber"])
                  for r in fetch(con, "select distinct InboundShipmentID, InboundShipmentLineNumber from h04")}
        last = fetch(con, """
            with ranked as (select *, row_number() over (partition by WarehouseLotID order by SnapshotDate desc) rn,
                                   count(*) filter (where InventoryStatus = 'Quarantined') over (partition by WarehouseLotID) q_spent,
                                   max(ReceivedQuantityPacks::int) over (partition by WarehouseLotID) received
                            from h04)
            select * from ranked where rn = 1 and SnapshotDate::date = ?
              and InventoryStatus not in ('Depleted', 'Expired') and ClosingQuantityPacks::int > 0
            order by WarehouseLotID""", [self.hist_end])
        recent_rate = dict(con.execute("""
            select WarehouseLotID, round(avg(ShippedQuantityPacks::int), 4) from (
                select *, row_number() over (partition by WarehouseLotID order by SnapshotDate desc) rn
                from h04 where ShippedQuantityPacks::int > 0) where rn <= 14 group by 1""").fetchall())
        fracs = [r[0] for r in con.execute("""
            select sum(ShippedQuantityPacks::int) / count(*) filter (where InventoryStatus <> 'Quarantined')
                   / max(PutawayQuantityPacks::int)
            from h04 group by WarehouseLotID
            having bool_or(InventoryStatus = 'Depleted') and max(PutawayQuantityPacks::int) > 0
               and count(*) filter (where InventoryStatus <> 'Quarantined') > 0
            order by WarehouseLotID""").fetchall()]
        zones = defaultdict(list)
        for r in fetch(con, """select distinct on (WarehouseLotID) WarehouseID, MedicineID, StorageZoneID,
                                      StorageCondition, AllocatedBinCapacityPacks from h04
                               order by WarehouseLotID, SnapshotDate"""):
            zones[(r["WarehouseID"], r["MedicineID"])].append(r)
            zones[(r["WarehouseID"], r["StorageCondition"])].append(r)
        wh_attr = {r["WarehouseID"]: r for r in fetch(con, """
            select distinct on (WarehouseID) WarehouseID, WarehouseGLN, WarehouseName, WarehouseTotalCapacityPacks
            from h04 order by WarehouseID, SnapshotDate desc""")}
        dock_hours = [r[0] for r in con.execute(
            "select DockToStockHours from h04 where ReceivedQuantityPacks::int > 0 and DockToStockHours <> 'None' "
            "order by InventorySnapshotID").fetchall()]

        lots = []
        for r in last:                                       # lots still open at the end of the history
            lots.append(dict(
                const={k: r[k] for k in LOT_CONSTANTS}, wh=r["WarehouseID"], med=r["MedicineID"],
                expiry=d(r["BatchExpiryDate"]), closing=int(r["ClosingQuantityPacks"]),
                q_left=max(0, rng.randint(1, 3) - int(r["q_spent"])) if r["InventoryStatus"] == "Quarantined" else 0,
                rate=recent_rate.get(r["WarehouseLotID"]) or rng.choice(fracs) * int(r["received"]),
                arrival=None, received=0, damaged=0, done=False))
        lot_seq = self.h.max_seq("h04", "WarehouseLotID")
        arriving = sorted((l for l in all_lines
                           if self.ws <= d(l["ActualDeliveryDate"]) <= self.we
                           and int(l["ReceivedQuantityPacks"]) > 0
                           and (l["ShipmentID"], l["ShipmentLineNumber"]) not in lotted),
                          key=lambda l: (l["ActualDeliveryDate"], l["ShipmentID"], int(l["ShipmentLineNumber"])))
        for line in arriving:                                # one new lot per arriving shipment line
            lot_seq += 1
            wh, med = line["DestinationWarehouseID"], line["MedicineID"]
            master = self.versions[med][-1]
            condition = f"{master['StorageMinTempC']}-{master['StorageMaxTempC']} C"
            zone = rng.choice(zones.get((wh, med)) or zones.get((wh, condition)) or zones[next(iter(zones))])
            received = int(line["ReceivedQuantityPacks"])
            damaged = round(received * rng.uniform(0.001, 0.004)) if rng.random() < 0.15 else 0
            const = dict(
                WarehouseLotID=f"WHLOT-{lot_seq:07d}", InboundShipmentID=line["ShipmentID"],
                InboundShipmentLineNumber=line["ShipmentLineNumber"], ProductionBatchID=line["ProductionBatchID"],
                MedicineID=med, GTIN14=line["GTIN14"], WarehouseID=wh,
                WarehouseGLN=wh_attr[wh]["WarehouseGLN"], WarehouseName=wh_attr[wh]["WarehouseName"],
                StorageZoneID=zone["StorageZoneID"], StorageCondition=zone["StorageCondition"],
                BatchExpiryDate=expiry[line["ProductionBatchID"]].isoformat(),
                AllocatedBinCapacityPacks=str(max(int(zone["AllocatedBinCapacityPacks"]),
                                                  math.ceil(received * rng.uniform(1.05, 1.25) / 100) * 100)),
                WarehouseTotalCapacityPacks=wh_attr[wh]["WarehouseTotalCapacityPacks"],
                SourceSystem="WMS_DAILY_SNAPSHOT")
            lots.append(dict(const=const, wh=wh, med=med, expiry=expiry[line["ProductionBatchID"]],
                             closing=0, q_left=0, rate=rng.choice(fracs) * (received - damaged),
                             arrival=d(line["ActualDeliveryDate"]), received=received, damaged=damaged, done=False))

        rows = []
        for day in days(self.ws, self.we):
            for lot in lots:
                if lot["done"] or (lot["arrival"] and day < lot["arrival"]):
                    continue
                rows.append(self._lot_day(lot, day, dock_hours))
        # The source's FEFOComplianceFlag is a WMS process-audit flag, independent of whether an
        # earlier-expiring lot had stock (~3.6% 'N' either way); draw it at the source rate. The
        # Phase 2 mart measures real FEFO behaviour from the lot pairs itself.
        fefo_n = scalar(con, "select round(avg((FEFOComplianceFlag = 'N')::int), 6) from h04")
        seq = self.h.max_seq("h04", "InventorySnapshotID")
        rows.sort(key=lambda r: (r["SnapshotDate"], r["WarehouseLotID"]))
        for r in rows:
            seq += 1
            r["InventorySnapshotID"] = f"INV-{seq:09d}"
            r["FEFOComplianceFlag"] = "N" if rng.random() < fefo_n else "Y"
        self.out["04_warehouse_data"] = rows
        self.lot_rows = rows
        self.calibration["warehouse_lots"] = (f"{len(last)} lots open at {self.hist_end} continued + "
                                              f"{len(arriving)} new lots (one per arriving shipment line), "
                                              "simulated daily")
        self.values.update(lots_carried_over=len(last), lots_new=len(arriving),
                           snapshot_days=(self.we - self.ws).days + 1)

    def _lot_day(self, lot, day, dock_hours) -> dict:
        rng = self.rng
        dte = (lot["expiry"] - day).days
        opening = lot["closing"]
        r = dict(lot["const"])
        r.update({c: "0" for c in QTY_COLUMNS})
        r.update(SnapshotDate=day.isoformat(), DaysToExpiry=str(dte), OpeningQuantityPacks=str(opening),
                 StockoutFlag="N", NearExpiryFlag="N", CycleCountPerformedFlag="N", CycleCountVariancePacks="0",
                 DockToStockHours=NONE, OrderPickingAccuracyPct=NONE)
        if lot["arrival"] == day:
            putaway = lot["received"] - lot["damaged"]
            lot["closing"], lot["q_left"] = putaway, rng.randint(1, 3) - 1
            r.update(InventoryStatus="Quarantined", WarehouseActivityStatus="Receive and putaway",
                     ReceivedQuantityPacks=str(lot["received"]), PutawayQuantityPacks=str(putaway),
                     QuarantineQuantityPacks=str(putaway), DamagedQuantityPacks=str(lot["damaged"]),
                     ClosingQuantityPacks=str(putaway), DockToStockHours=rng.choice(dock_hours))
            return r
        if lot["q_left"] > 0:
            lot["q_left"] -= 1
            counted = rng.random() < 0.03
            r.update(InventoryStatus="Quarantined", QuarantineQuantityPacks=str(opening),
                     ClosingQuantityPacks=str(opening), CycleCountPerformedFlag="Y" if counted else "N",
                     WarehouseActivityStatus="Cycle count" if counted else "Storage monitoring")
            return r
        if dte <= 0:
            lot["closing"], lot["done"] = 0, True
            r.update(InventoryStatus="Expired", ExpiredQuantityPacks=str(opening), ClosingQuantityPacks="0",
                     StockoutFlag="Y", WarehouseActivityStatus="Expiry disposal pending")
            return r
        near = dte <= 180
        shipped = max(1, round(lot["rate"] * rng.uniform(0.55, 1.45)))
        damaged = rng.randint(1, 5) if rng.random() < 0.01 else 0
        adjust = rng.choice((-2, -1, 1, 2)) if rng.random() < 0.004 else 0
        r.update(OrderPickingAccuracyPct=f"{rng.uniform(97.5, 100):.2f}", WarehouseActivityStatus="Pick and dispatch")
        if opening - shipped - damaged + adjust < max(1.0, 0.3 * lot["rate"]):      # last pick empties the lot
            lot["closing"], lot["done"] = 0, True
            r.update(InventoryStatus="Depleted", ShippedQuantityPacks=str(opening), PickedQuantityPacks=str(opening),
                     ClosingQuantityPacks="0", StockoutFlag="Y" if rng.random() < 0.64 else "N")
            return r
        closing = opening - shipped - damaged + adjust
        reserved = round(closing * rng.uniform(0.03, 0.15))
        counted = rng.random() < 0.035
        lot["closing"] = closing
        r.update(InventoryStatus="Near expiry" if near else "Available", NearExpiryFlag="Y" if near else "N",
                 ShippedQuantityPacks=str(shipped), PickedQuantityPacks=str(shipped - rng.randint(0, shipped // 20)),
                 DamagedQuantityPacks=str(damaged), AdjustmentQuantityPacks=str(adjust),
                 ReservedQuantityPacks=str(reserved), AvailableQuantityPacks=str(closing - reserved),
                 ClosingQuantityPacks=str(closing), CycleCountPerformedFlag="Y" if counted else "N",
                 CycleCountVariancePacks=str(rng.choice((-3, -2, -1, 1, 2, 3)) if counted and rng.random() < 0.6 else 0))
        return r

    # ---------------------------------------------------------------- 05 pharmacy sales
    def sales(self):
        con, rng = self.h.con, self.rng
        lo = add_months(self.ws, -12)
        monthly = sorted(n for _, n in con.execute(
            "select strftime(SalesDate::date, '%Y-%m'), count(*) from h05 where SalesDate::date >= ? "
            "and SalesDate::date < ? group by 1", [lo, self.ws]).fetchall())
        median = monthly[len(monthly) // 2] if len(monthly) % 2 else (monthly[len(monthly) // 2 - 1] + monthly[len(monthly) // 2]) / 2
        target = max(1, round(median * self.months * self.scale))
        weekday = dict(con.execute("select isodow(SalesDate::date), count(*) from h05 where SalesDate::date >= ? "
                                   "and SalesDate::date < ? group by 1", [lo, self.ws]).fetchall())
        per_month = math.ceil(target * 1.4 / 12)
        templates = fetch(con, """
            select * from h05 where SalesDate::date >= ? and SalesDate::date < ?
            qualify row_number() over (partition by strftime(SalesDate::date, '%Y-%m')
                                       order by hash(SalesTransactionID || ?)) <= ?""",
                          [lo, self.ws, str(self.seed) + self.label, per_month])
        templates.sort(key=lambda t: t["SalesTransactionID"])
        rng.shuffle(templates)
        max_age = scalar(con, "select quantile_disc(datediff('day', PharmacyDeliveryDate::date, SalesDate::date), 0.9) from h05")
        deliveries = {}
        for r in fetch(con, """
                select PharmacyDeliveryID, any_value(PharmacyOrderID) PharmacyOrderID, any_value(PharmacyID) PharmacyID,
                       any_value(MedicineID) MedicineID, any_value(PharmacyDeliveryDate) PharmacyDeliveryDate,
                       any_value(DeliveryQuantityPacks) DeliveryQuantityPacks, any_value(DeliveryOTIFFlag) DeliveryOTIFFlag,
                       any_value(WarehouseLotID) WarehouseLotID, any_value(SourceWarehouseID) SourceWarehouseID,
                       any_value(ProductionBatchID) ProductionBatchID, any_value(BatchExpiryDate) BatchExpiryDate,
                       sum(QuantitySoldPacks::int) sold
                from h05 group by 1 order by PharmacyDeliveryDate, PharmacyDeliveryID"""):
            deliveries[(r["PharmacyID"], r["MedicineID"])] = r       # latest delivery per pharmacy x medicine
        home_wh = {p: r["SourceWarehouseID"] for (p, _), r in deliveries.items()}
        stock = defaultdict(list)                                    # (wh, med, day) -> lots with stock
        for r in self.lot_rows:
            if r["InventoryStatus"] in ("Available", "Near expiry") and int(r["ClosingQuantityPacks"]) > 0:
                stock[(r["WarehouseID"], r["MedicineID"], r["SnapshotDate"])].append(r)
        window = list(days(self.ws, self.we))
        weights = [weekday.get(day.isoweekday(), 1) for day in window]
        sale_days = sorted(rng.choices(window, weights=weights, k=target))
        seq, order_seq = self.h.max_seq("h05", "SalesTransactionID"), self.h.max_seq("h05", "PharmacyOrderID")
        new_deliveries = lost = 0
        rows, ti = [], 0
        for sale_day in sale_days:
            for _attempt in range(25):
                t = templates[ti % len(templates)]
                ti += 1
                key, qty = (t["PharmacyID"], t["MedicineID"]), int(t["QuantitySoldPacks"])
                dl = deliveries.get(key)
                usable = (dl and d(dl["PharmacyDeliveryDate"]) <= sale_day and d(dl["BatchExpiryDate"]) >= sale_day
                          and (sale_day - d(dl["PharmacyDeliveryDate"])).days <= max_age
                          and int(dl["DeliveryQuantityPacks"]) - dl["sold"] >= qty)
                if not usable:                                       # replenish the pharmacy from its warehouse
                    delivered = max(self.ws, sale_day - timedelta(days=rng.randint(1, 10)))
                    lots = [r for r in stock.get((home_wh.get(t["PharmacyID"], t["SourceWarehouseID"]),
                                                  t["MedicineID"], delivered.isoformat()), [])
                            if d(r["BatchExpiryDate"]) >= sale_day + timedelta(days=30)]
                    if not lots:
                        lost += 1
                        continue
                    lot = min(lots, key=lambda r: (r["BatchExpiryDate"], r["WarehouseLotID"]))      # FEFO
                    order_seq += 1
                    new_deliveries += 1
                    dl = deliveries[key] = dict(
                        PharmacyDeliveryID=f"PHD-{order_seq:07d}", PharmacyOrderID=f"PHO-{order_seq:07d}",
                        PharmacyDeliveryDate=delivered.isoformat(), DeliveryQuantityPacks=t["DeliveryQuantityPacks"],
                        DeliveryOTIFFlag=t["DeliveryOTIFFlag"], WarehouseLotID=lot["WarehouseLotID"],
                        SourceWarehouseID=lot["WarehouseID"], ProductionBatchID=lot["ProductionBatchID"],
                        BatchExpiryDate=lot["BatchExpiryDate"], sold=0)
                dl["sold"] += qty
                price = self.price(t["MedicineID"], sale_day)
                unit = money(price["RecommendedRetailPriceUSD"])
                gross = unit * qty
                discount = money(gross * PROMO_RATE.get(t["PromotionCode"].upper(), Decimal("0")))
                net = gross - discount
                cogs = money(price["WholesalePriceUSD"]) * qty
                seq += 1
                row = dict(t)
                row.update(
                    SalesTransactionID=f"SALE-{seq:09d}", SalesDate=sale_day.isoformat(),
                    SalesTimestampUTC=sale_day.isoformat() + t["SalesTimestampUTC"][10:],
                    PharmacyOrderID=dl["PharmacyOrderID"], PharmacyDeliveryID=dl["PharmacyDeliveryID"],
                    PharmacyDeliveryDate=dl["PharmacyDeliveryDate"], DeliveryQuantityPacks=dl["DeliveryQuantityPacks"],
                    DeliveryOTIFFlag=dl["DeliveryOTIFFlag"], WarehouseLotID=dl["WarehouseLotID"],
                    SourceWarehouseID=dl["SourceWarehouseID"], ProductionBatchID=dl["ProductionBatchID"],
                    GTIN14=price["GTIN14"], DiseaseCategory=price["DiseaseCategory"], GenericName=price["GenericName"],
                    BatchExpiryDate=dl["BatchExpiryDate"],
                    DaysToExpiryAtSale=str((d(dl["BatchExpiryDate"]) - sale_day).days),
                    UnitRetailPriceUSD=str(unit), GrossSalesAmountUSD=str(gross), DiscountAmountUSD=str(discount),
                    NetSalesAmountUSD=str(net), SalesTaxUSD=str(money(net * Decimal("0.06"))),
                    CostOfGoodsSoldUSD=str(cogs), GrossMarginUSD=str(net - cogs),
                    PrescriptionID=f"RX-{seq:09d}" if t["PrescriptionRequiredFlag"] == "Y" else NONE)
                rows.append(row)
                break
        self.out["05_pharmacy_sales_data"] = rows
        self.calibration["pharmacy_sales"] = (f"median of the trailing 12 monthly volumes = {median:,.0f}/month "
                                              f"x {self.months} months x scale = {target:,}; {new_deliveries} new "
                                              f"pharmacy deliveries (FEFO), {lost} lost-sale draws re-sampled; "
                                              f"deliveries retire after {max_age} days (P90 delivery-to-sale lag)")
        self.values.update(sales_median_month=median, sales_max_month=monthly[-1], sales_target=target,
                           sales_written=len(rows), new_pharmacy_deliveries=new_deliveries,
                           lost_sale_draws=lost, delivery_retire_days=max_age)

    # ---------------------------------------------------------------- 06 hospital demand
    def demand(self):
        con, rng = self.h.con, self.rng
        rows = fetch(con, "select * from h06 where DemandMonth::date >= ? order by DemandMonth, HospitalDemandRecordID",
                     [add_months(self.ws, -13)])
        by_key = {(r["HospitalID"], r["MedicineID"], r["DemandMonth"][:10]): r for r in rows}
        latest_month = max(r["DemandMonth"][:10] for r in rows)
        series = sorted({(r["HospitalID"], r["MedicineID"]) for r in rows if r["DemandMonth"][:10] == latest_month})
        hospital = {}
        for r in rows:
            hospital[r["HospitalID"]] = r                             # latest attributes (SCD1)
        closing = {(h, m): int(by_key[(h, m, latest_month)]["ClosingStockPacks"]) for h, m in series}
        seq = self.h.max_seq("h06", "HospitalDemandRecordID")
        month = self.ws
        while month <= self.we:
            for h, m in series:
                t = by_key.get((h, m, year_earlier(month).isoformat())) or by_key[(h, m, latest_month)]
                f = rng.uniform(0.93, 1.07)

                def scaled(col, _t=t, _f=f):
                    return max(0, round(int(_t[col]) * _f))

                requested = scaled("RequestedQuantityPacks")
                approved = min(requested, scaled("ApprovedQuantityPacks"))
                received = min(approved, scaled("ReceivedQuantityPacks"))
                dispensed, wastage, opening = scaled("DispensedQuantityPacks"), int(t["WastageQuantityPacks"]), closing[(h, m)]
                if opening + received - wastage - dispensed < 0:
                    dispensed = max(0, opening + received - wastage)
                    wastage = opening + received - dispensed
                consumed = round(dispensed * int(t["ConsumedQuantityPacks"]) / int(t["DispensedQuantityPacks"])) \
                    if int(t["DispensedQuantityPacks"]) else dispensed
                closing[(h, m)] = opening + received - dispensed - wastage
                seq += 1
                row = dict(t)
                row.update({c: hospital[h][c] for c in HOSPITAL_COLUMNS})
                med = self.price(m, month)
                row.update(
                    HospitalDemandRecordID=f"HDEM-{seq:08d}", DemandMonth=month.isoformat(),
                    GTIN14=med["GTIN14"], GenericName=med["GenericName"], DiseaseCategory=med["DiseaseCategory"],
                    ICD10Category=med["ICD10Category"],
                    EstimatedDiseaseCases=str(scaled("EstimatedDiseaseCases")),
                    DiseaseRelatedAdmissions=str(scaled("DiseaseRelatedAdmissions")),
                    OutpatientEncounters=str(scaled("OutpatientEncounters")),
                    ForecastDemandPacks=str(scaled("ForecastDemandPacks")), RequestedQuantityPacks=str(requested),
                    ApprovedQuantityPacks=str(approved), ReceivedQuantityPacks=str(received),
                    EmergencyRequestQuantityPacks=str(scaled("EmergencyRequestQuantityPacks")),
                    OpeningStockPacks=str(opening), DispensedQuantityPacks=str(dispensed),
                    ConsumedQuantityPacks=str(consumed), WastageQuantityPacks=str(wastage),
                    ClosingStockPacks=str(closing[(h, m)]), UnfulfilledDemandPacks=str(scaled("UnfulfilledDemandPacks")))
                self.out["06_hospital_demand_data"].append(row)
            month = add_months(month, 1)
        self.calibration["hospital_demand"] = (f"{len(series)} hospital x medicine series x {self.months} months "
                                               "(grain-bound; seasonal template = same month a year earlier)")
        self.values.update(demand_series=len(series), hospitals=len({h for h, _ in series}))

    # ---------------------------------------------------------------- 07 IoT streaming
    def iot(self):
        con, rng = self.h.con, self.rng
        start_ts, end_ts = f"{self.ws}T00:00:00Z", f"{self.we + timedelta(days=1)}T00:00:00Z"
        devices = fetch(con, """select distinct on (DeviceID) * from h07 where AssetType = 'WarehouseZone'
                                order by DeviceID, EventTimestampUTC desc""")
        templates = {(r["DeviceID"], r["EventTimestampUTC"]): r for r in fetch(con, """
            select * from h07 where AssetType = 'WarehouseZone' and EventTimestampUTC >= ? and EventTimestampUTC < ?
            order by DeviceID, EventTimestampUTC""",
            [f"{year_earlier(self.ws)}T00:00:00Z", f"{year_earlier(self.we) + timedelta(days=1)}T00:00:00Z"])}
        decay = scalar(con, """select (max(BatteryLevelPct::double) - min(BatteryLevelPct::double)) / count(*)
                               from h07 where DeviceID = (select min(DeviceID) from h07 where AssetType = 'WarehouseZone')""")
        rows = []
        for dev in devices:
            battery, seq = float(dev["BatteryLevelPct"]), int(dev["EventSequenceNumber"])
            fallback = [t for (dv, _), t in templates.items() if dv == dev["DeviceID"]] or [dev]
            for day in days(self.ws, self.we):
                for hour in range(0, 24, 3):
                    ts = f"{day}T{hour:02d}:00:00Z"
                    t = templates.get((dev["DeviceID"], f"{year_earlier(day)}T{hour:02d}:00:00Z")) or rng.choice(fallback)
                    seq += 1
                    battery = max(5.0, battery - decay)
                    row = dict(t)
                    row.update(EventTimestampUTC=ts, EventSequenceNumber=str(seq),
                               TemperatureC=f"{float(t['TemperatureC']) + rng.gauss(0, 0.12):.2f}",
                               RelativeHumidityPct=f"{float(t['RelativeHumidityPct']) + rng.gauss(0, 0.4):.2f}",
                               BatteryLevelPct=f"{battery:.1f}")
                    rows.append(self._iot_finish(row, shock_breach=False))
        # shipment loggers: hourly from dispatch to arrival, only the hours inside this window
        plants = {p: (lat, lon) for p, lat, lon in con.execute("""
            select d.OriginPlantID, round(avg(i.Latitude::double), 4), round(avg(i.Longitude::double), 4)
            from h07 i join h03 d using (ShipmentID) where i.EventSequenceNumber = '1' group by 1""").fetchall()}
        whs = {r["WarehouseID"]: (float(r["Latitude"]), float(r["Longitude"])) for r in devices}
        shipments = defaultdict(list)
        for line in fetch(con, "select * from h03") + self.out["03_manufacturer_delivery_data"]:
            shipments[line["ShipmentID"]].append(line)
        in_transit = 0
        for shipment_id in sorted(shipments):
            line = min(shipments[shipment_id], key=lambda x: int(x["ShipmentLineNumber"]))
            dispatch, arrival = d(line["DispatchDate"]), d(line["ActualDeliveryDate"])
            if dispatch > self.we or arrival < self.ws:
                continue
            in_transit += 1
            rows.extend(self._shipment_readings(line, plants, whs, dispatch, arrival, start_ts, end_ts))
        rows.sort(key=lambda r: (r["EventTimestampUTC"], r["DeviceID"]))
        seq = self.h.max_seq("h07", "SensorReadingID")
        for r in rows:
            seq += 1
            r["SensorReadingID"] = f"IOTR-{seq:010d}"
        self.out["07_iot_streaming_data"] = rows
        self.calibration["iot_readings"] = (f"{len(devices)} warehouse-zone loggers x 8 readings/day (grain-bound) + "
                                            f"{in_transit} shipments in transit x 1 reading/hour")
        self.values.update(zone_loggers=len(devices), shipments_in_transit=in_transit)

    def _shipment_readings(self, line, plants, whs, dispatch, arrival, start_ts, end_ts):
        rng = random.Random(f"{self.seed}:iot:{line['ShipmentID']}")   # same track in every refresh
        master = self.versions[line["MedicineID"]][-1]
        lo, hi = float(master["StorageMinTempC"]), float(master["StorageMaxTempC"])
        cold = lo < 10
        mean_t, sd_t, mean_h = (4.91, 0.7, 61.9) if cold else (20.8, 1.5, 50.0)
        (lat0, lon0) = plants.get(line["OriginPlantID"], next(iter(plants.values())))
        (lat1, lon1) = whs.get(line["DestinationWarehouseID"], (lat0, lon0))
        hours = max(1, (arrival - dispatch).days * 24)
        battery, temp, out = rng.uniform(88, 92), mean_t, []
        start = datetime(dispatch.year, dispatch.month, dispatch.day)
        number = int(line["ShipmentID"][-7:])
        for hour in range(hours + 1):
            temp = min(hi - 0.3, max(lo + 0.3, mean_t + 0.7 * (temp - mean_t) + rng.gauss(0, sd_t * 0.7)))
            humidity = min(float(master["MaxHumidityPct"]) - 0.5, max(20.0, rng.gauss(mean_h, 4.6)))
            shock = rng.uniform(2.5, 4.5) if rng.random() < 0.004 else abs(rng.gauss(0, 0.35)) + 0.02
            latency = rng.randint(301, 3600) if rng.random() < 0.016 else rng.randint(2, 140)
            battery -= 0.02
            ts = (start + timedelta(hours=hour)).strftime("%Y-%m-%dT%H:%M:%SZ")
            if not (start_ts <= ts < end_ts):
                continue
            f = hour / hours
            out.append(self._iot_finish({
                "DeviceID": f"IOT-TRN-{number:07d}", "DeviceType": "Multi-sensor GPS logger", "AssetType": "Shipment",
                "ShipmentID": line["ShipmentID"], "SSCC18": line["SSCC18"], "WarehouseID": NONE, "StorageZoneID": NONE,
                "EventTimestampUTC": ts, "EventSequenceNumber": str(hour + 1),
                "TemperatureC": f"{temp:.2f}", "RelativeHumidityPct": f"{humidity:.2f}",
                "Latitude": f"{lat0 + (lat1 - lat0) * f + rng.gauss(0, 0.01):.6f}",
                "Longitude": f"{lon0 + (lon1 - lon0) * f + rng.gauss(0, 0.01):.6f}",
                "DoorOpenFlag": "Y" if hour in (0, hours) or rng.random() < 0.013 else "N",
                "ShockG": f"{shock:.3f}", "BatteryLevelPct": f"{battery:.1f}",
                "SignalStrengthDbm": str(rng.randint(-96, -50)),
                "StorageMinTempC": master["StorageMinTempC"], "StorageMaxTempC": master["StorageMaxTempC"],
                "MaxHumidityPct": master["MaxHumidityPct"], "DataLatencySeconds": str(latency),
                "ReadingQuality": "Suspect" if rng.random() < 0.009 else "Valid",
                "SourceStream": "mqtt/pharma/transport/telemetry"}, shock_breach=True))
        return out

    @staticmethod
    def _iot_finish(row, shock_breach) -> dict:
        t, h = float(row["TemperatureC"]), float(row["RelativeHumidityPct"])
        lo, hi, max_h = (float(row[c]) for c in ("StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct"))
        temp_breach, hum_breach = t < lo or t > hi, h > max_h
        shock = float(row["ShockG"]) if shock_breach else 0.0
        breach = temp_breach or hum_breach or shock >= 2.5
        deviation = max(t - hi, lo - t, 0.0)
        severe = deviation >= 3 or h > max_h + 10 or shock >= 3.5
        event = datetime.strptime(row["EventTimestampUTC"], "%Y-%m-%dT%H:%M:%SZ")
        latency = int(row["DataLatencySeconds"])
        row.update(TemperatureBreachFlag="Y" if temp_breach else "N", HumidityBreachFlag="Y" if hum_breach else "N",
                   ThresholdBreachFlag="Y" if breach else "N",
                   AlertSeverity=("Critical" if severe else "Warning") if breach else "Normal",
                   IngestionTimestampUTC=(event + timedelta(seconds=latency)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                   LateArrivalFlag="Y" if latency > 300 else "N")
        return row

    def run(self, months: int):
        self.months = months
        for step in (self.master, self.manufacturing, self.deliveries, self.warehouse, self.sales, self.demand, self.iot):
            step()
            print(f"  {step.__name__:<14} done")
        return self.out


LOT_CONSTANTS = ("WarehouseLotID", "InboundShipmentID", "InboundShipmentLineNumber", "ProductionBatchID",
                 "MedicineID", "GTIN14", "WarehouseID", "WarehouseGLN", "WarehouseName", "StorageZoneID",
                 "StorageCondition", "BatchExpiryDate", "AllocatedBinCapacityPacks",
                 "WarehouseTotalCapacityPacks", "SourceSystem")
QTY_COLUMNS = ("ReceivedQuantityPacks", "PutawayQuantityPacks", "QuarantineQuantityPacks", "AvailableQuantityPacks",
               "ReservedQuantityPacks", "PickedQuantityPacks", "ShippedQuantityPacks", "TransferInQuantityPacks",
               "TransferOutQuantityPacks", "DamagedQuantityPacks", "ExpiredQuantityPacks",
               "AdjustmentQuantityPacks", "ClosingQuantityPacks")
HOSPITAL_COLUMNS = ("HospitalGLN", "HospitalName", "HospitalType", "HospitalPharmacyID", "City", "State",
                    "CountryCode", "LicensedBeds", "ICUBeds", "AverageOccupancyRatePct", "TraumaLevel",
                    "CatchmentPopulation")


# ----------------------------------------------------------------------------- validation
VALIDATION_SQL = [
    # (name, sql returning a failure count); h = history views, n = new batch views, a = all
    ("01 key unique (MedicineID, EffectiveFromDate)",
     "select count(*) - count(distinct (MedicineID, EffectiveFromDate)) from a01"),
    ("02 key unique ManufacturingOrderID / ProductionBatchID",
     "select (count(*) - count(distinct ManufacturingOrderID)) + (count(*) - count(distinct ProductionBatchID)) from a02"),
    ("03 key unique (ShipmentID, ShipmentLineNumber)",
     "select count(*) - count(distinct (ShipmentID, ShipmentLineNumber)) from a03"),
    ("04 key unique InventorySnapshotID and (WarehouseLotID, SnapshotDate)",
     "select (count(*) - count(distinct InventorySnapshotID)) + (count(*) - count(distinct (WarehouseLotID, SnapshotDate))) from a04"),
    ("05 key unique SalesTransactionID", "select count(*) - count(distinct SalesTransactionID) from a05"),
    ("06 key unique HospitalDemandRecordID and (hospital, medicine, month)",
     "select (count(*) - count(distinct HospitalDemandRecordID)) + (count(*) - count(distinct (HospitalID, MedicineID, DemandMonth))) from a06"),
    ("07 key unique SensorReadingID and (DeviceID, EventTimestampUTC)",
     "select (count(*) - count(distinct SensorReadingID)) + (count(*) - count(distinct (DeviceID, EventTimestampUTC))) from a07"),
    ("FK 02.MedicineID -> 01", "select count(*) from n02 where MedicineID not in (select MedicineID from a01)"),
    ("FK 03 -> 02 (order, batch, medicine; released batches only)",
     "select count(*) from n03 l left join a02 m using (ManufacturingOrderID) where m.ProductionBatchID is null "
     "or m.ProductionBatchID <> l.ProductionBatchID or m.MedicineID <> l.MedicineID or m.BatchStatus <> 'Released'"),
    ("FK 04 lot -> 03 inbound line (batch, medicine, warehouse)",
     "select count(*) from (select distinct WarehouseLotID, InboundShipmentID, InboundShipmentLineNumber, ProductionBatchID, "
     "MedicineID, WarehouseID from n04) w left join a03 l on l.ShipmentID = w.InboundShipmentID "
     "and l.ShipmentLineNumber = w.InboundShipmentLineNumber where l.ShipmentID is null "
     "or l.ProductionBatchID <> w.ProductionBatchID or l.MedicineID <> w.MedicineID or l.DestinationWarehouseID <> w.WarehouseID"),
    ("04 lot expiry = batch expiry in 02",
     "select count(*) from n04 w join a02 m using (ProductionBatchID) where w.BatchExpiryDate <> m.ExpiryDate"),
    ("04 lot attributes constant across days",
     "select count(*) from (select WarehouseLotID from a04 group by 1 having count(distinct (ProductionBatchID, "
     "InboundShipmentID, InboundShipmentLineNumber, BatchExpiryDate, WarehouseID)) > 1)"),
    ("04 continuity: first new opening = last historical closing",
     "select count(*) from (select distinct on (WarehouseLotID) * from n04 order by WarehouseLotID, SnapshotDate) f "
     "join (select distinct on (WarehouseLotID) * from h04 order by WarehouseLotID, SnapshotDate desc) l using (WarehouseLotID) "
     "where f.OpeningQuantityPacks::int <> l.ClosingQuantityPacks::int or f.SnapshotDate::date <> l.SnapshotDate::date + 1"),
    ("04 Closing = Opening + In - Out +/- Adjustment",
     "select count(*) from n04 where ClosingQuantityPacks::int <> OpeningQuantityPacks::int + ReceivedQuantityPacks::int "
     "- ShippedQuantityPacks::int + TransferInQuantityPacks::int - TransferOutQuantityPacks::int - DamagedQuantityPacks::int "
     "- ExpiredQuantityPacks::int + AdjustmentQuantityPacks::int"),
    ("04 no negative quantities",
     "select count(*) from n04 where least(OpeningQuantityPacks::int, ReceivedQuantityPacks::int, ShippedQuantityPacks::int, "
     "ClosingQuantityPacks::int, AvailableQuantityPacks::int, ReservedQuantityPacks::int, PickedQuantityPacks::int) < 0"),
    ("FK 05 lot -> 04 (batch, warehouse)",
     "select count(*) from n05 s left join (select distinct WarehouseLotID, ProductionBatchID, WarehouseID from a04) w "
     "using (WarehouseLotID) where w.WarehouseLotID is null or w.ProductionBatchID <> s.ProductionBatchID "
     "or w.WarehouseID <> s.SourceWarehouseID"),
    ("FK 05.MedicineID -> 01", "select count(*) from n05 where MedicineID not in (select MedicineID from a01)"),
    ("05 delivery date <= sale date <= batch expiry",
     "select count(*) from n05 where PharmacyDeliveryDate::date > SalesDate::date or SalesDate::date > BatchExpiryDate::date"),
    ("05 Gross = Qty x Price, Net = Gross - Discount, Margin = Net - COGS",
     "select count(*) from n05 where abs(GrossSalesAmountUSD::decimal(12,2) - QuantitySoldPacks::int * UnitRetailPriceUSD::decimal(12,2)) > 0.011 "
     "or abs(NetSalesAmountUSD::decimal(12,2) - (GrossSalesAmountUSD::decimal(12,2) - DiscountAmountUSD::decimal(12,2))) > 0.011 "
     "or abs(GrossMarginUSD::decimal(12,2) - (NetSalesAmountUSD::decimal(12,2) - CostOfGoodsSoldUSD::decimal(12,2))) > 0.011"),
    ("05 unit price = list price valid on the sale date (SCD2)",
     "select count(*) from n05 s where UnitRetailPriceUSD::decimal(12,2) <> (select m.RecommendedRetailPriceUSD::decimal(12,2) "
     "from a01 m where m.MedicineID = s.MedicineID and m.EffectiveFromDate::date <= s.SalesDate::date "
     "order by m.EffectiveFromDate desc limit 1)"),
    ("06 hospitals and medicines exist in history",
     "select count(*) from n06 where HospitalID not in (select HospitalID from h06) or MedicineID not in (select MedicineID from a01)"),
    ("06 Closing = Opening + Received - Dispensed - Wastage",
     "select count(*) from n06 where ClosingStockPacks::int <> OpeningStockPacks::int + ReceivedQuantityPacks::int "
     "- DispensedQuantityPacks::int - WastageQuantityPacks::int or ClosingStockPacks::int < 0"),
    ("06 continuity: opening = previous month closing",
     "select count(*) from (select OpeningStockPacks::int o, lag(ClosingStockPacks::int) over (partition by HospitalID, "
     "MedicineID order by DemandMonth) p, HospitalDemandRecordID from a06) x "
     "where p is not null and o <> p and HospitalDemandRecordID in (select HospitalDemandRecordID from n06)"),
    ("FK 07 shipment readings -> 03", "select count(*) from n07 where AssetType = 'Shipment' and ShipmentID not in (select ShipmentID from a03)"),
    ("FK 07 zone loggers -> 04 warehouses", "select count(*) from n07 where AssetType = 'WarehouseZone' and WarehouseID not in (select WarehouseID from h04)"),
]


def validate(hist: History, new_files: dict[str, Path], ws: date, we: date) -> list[dict]:
    con = hist.con
    for i, stem in enumerate(STEMS, start=1):
        con.execute(f"create or replace view n{i:02d} as select * from read_csv({sql_list([new_files[stem]])}, "
                    f"header=true, all_varchar=true)")
        con.execute(f"create or replace view a{i:02d} as select * from h{i:02d} union all by name select * from n{i:02d}")
    checks = [(name, sql) for name, sql in VALIDATION_SQL]
    for i, stem in enumerate(STEMS, start=1):
        col = EVENT_DATE_COLUMN[stem]
        if stem == "03_manufacturer_delivery_data":
            checks.append((f"03 dispatch on/after {ws}", f"select count(*) from n03 where DispatchDate::date < '{ws}'"))
            continue
        checks.append((f"{stem[:2]} {col} inside window {ws}..{we}",
                       f"select count(*) from n{i:02d} where {col}[1:10]::date not between '{ws}' and '{we}'"))
    results = [{"check": name, "failed_rows": int(scalar(con, sql))} for name, sql in checks]
    return results


# ----------------------------------------------------------------------------- stats
def profile(con, view: str, stem: str) -> dict:
    col = EVENT_DATE_COLUMN[stem]
    n, lo, hi = con.execute(f"select count(*), min({col}[1:10]), max({col}[1:10]) from {view}").fetchone()
    return {"rows": n, "min_date": lo, "max_date": hi}


# ----------------------------------------------------------------------------- CLI
def reset(output_dir: Path):
    removed = 0
    for label in LABELS:
        for path in [*(batch_path(output_dir, s, label) for s in STEMS), manifest_path(output_dir, label)]:
            if path.exists():
                path.unlink()
                removed += 1
    print(f"Removed {removed} generated file(s) from {output_dir}. The next DAG run retracts their rows from raw.*.")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--batch-label", choices=LABELS, help="Refresh window to generate (refresh_2 follows refresh_1).")
    parser.add_argument("--scale-factor", type=float, default=1.0,
                        help="Multiplier on rate-driven volumes (orders, sales, price revisions). Default 1.0.")
    parser.add_argument("--seed", type=int, default=20260101, help="Random seed (same seed -> identical files).")
    parser.add_argument("--window-months", type=int, default=3, help="Calendar months per refresh window. Default 3.")
    parser.add_argument("--output-dir", type=Path, default=config.OVERSAMPLE_DIR,
                        help=f"Landing directory (default {config.OVERSAMPLE_DIR.relative_to(ROOT)}).")
    parser.add_argument("--dry-run", action="store_true", help="Generate and validate, but write no batch files.")
    parser.add_argument("--reset", action="store_true", help="Remove every generated batch and manifest.")
    args = parser.parse_args()
    out_dir = args.output_dir.resolve()
    if args.reset:
        return reset(out_dir)
    if not args.batch_label:
        parser.error("--batch-label is required (or use --reset)")
    if not 0.05 <= args.scale_factor <= 10:
        parser.error("--scale-factor must be between 0.05 and 10")

    label_idx = LABELS.index(args.batch_label)
    earlier, later = LABELS[:label_idx], LABELS[label_idx + 1:]
    if any(not manifest_path(out_dir, e).exists() for e in earlier):
        raise SystemExit(f"{args.batch_label} continues {earlier[-1]}: generate {earlier[-1]} first.")
    if any(manifest_path(out_dir, lt).exists() for lt in later) and not args.dry_run:
        raise SystemExit(f"{later[0]} already continues this window; run --reset and regenerate in order.")
    if out_dir == config.OVERSAMPLE_DIR.resolve():
        clashes = [p.name for p in config.INCREMENTAL_DIR.glob("*_delta*.csv")] + \
                  [p.name for p in (ROOT / "data" / "incremental_p2").glob("*.csv*") if "_template" not in p.name]
        if clashes:
            raise SystemExit("The Milestone 2 / Phase 2 single-day deltas overlap the 2026 windows "
                             f"({', '.join(clashes)}); remove them with their --reset first.")

    files = {s: [config.source_path(s), *(batch_path(out_dir, s, e) for e in earlier)] for s in STEMS}
    hist = History(files)
    gen = Generator(hist, args.batch_label, args.scale_factor, args.seed, args.window_months)
    print(f"{args.batch_label}: history ends {gen.hist_end}; window {gen.ws} .. {gen.we}; "
          f"scale {args.scale_factor}; seed {args.seed}")
    out = gen.run(args.window_months)

    with tempfile.TemporaryDirectory(prefix="oversample_") as tmp:
        staged = {s: batch_path(Path(tmp), s, args.batch_label) for s in STEMS}
        for stem in STEMS:
            write_csv_gz(staged[stem], hist.headers[stem], out[stem])
        results = validate(hist, staged, gen.ws, gen.we)
        failed = [r for r in results if r["failed_rows"]]
        summary = {}
        for i, stem in enumerate(STEMS, start=1):
            summary[stem] = {"before": profile(hist.con, f"h{i:02d}", stem),
                             "batch": profile(hist.con, f"n{i:02d}", stem),
                             "after": profile(hist.con, f"a{i:02d}", stem),
                             "event_date_column": EVENT_DATE_COLUMN[stem]}
        manifest = {
            "batch_label": args.batch_label, "seed": args.seed, "scale_factor": args.scale_factor,
            "window_start": gen.ws.isoformat(), "window_end": gen.we.isoformat(),
            "history_end": gen.hist_end.isoformat(), "history_files": {s: [p.name for p in f] for s, f in files.items()},
            "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "calibration": gen.calibration, "calibration_values": gen.values,
            "files": {}, "summary": summary, "validation": results,
        }
        print(f"\n{'source':<32}{'before':>10}{'batch':>9}{'after':>10}   date range after")
        for stem, s in summary.items():
            print(f"{stem:<32}{s['before']['rows']:>10,}{s['batch']['rows']:>9,}{s['after']['rows']:>10,}   "
                  f"{s['after']['min_date']} .. {s['after']['max_date']}")
        print(f"\nvalidation: {len(results) - len(failed)}/{len(results)} checks passed")
        for r in failed:
            print(f"  FAIL {r['check']}: {r['failed_rows']} rows")
        hist.con.close()
        if failed:
            raise SystemExit("Validation failed; nothing was written.")
        if args.dry_run:
            print("Dry run: batch files were generated and validated in a temporary directory, then discarded.")
            return
        out_dir.mkdir(parents=True, exist_ok=True)
        for stem in STEMS:
            target = batch_path(out_dir, stem, args.batch_label)
            shutil.copyfile(staged[stem], target)
            manifest["files"][stem] = {"file": target.name, "rows": summary[stem]["batch"]["rows"],
                                       "sha256": sha256(target)}
        manifest_path(out_dir, args.batch_label).write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        print(f"Wrote 7 batch files and {manifest_path(out_dir, args.batch_label).name} to {out_dir}")


if __name__ == "__main__":
    main()
