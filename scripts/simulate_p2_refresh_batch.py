"""Generate or remove deterministic Phase 2 inventory refresh deltas."""
import argparse
import csv
import gzip
import os
from collections import defaultdict
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
INCREMENTAL_DIR = PROJECT_ROOT / "data" / "incremental_p2"
DB_PATH = Path(os.environ.get(
    "PHARMA_P2_DB_PATH", PROJECT_ROOT / "warehouse" / "pharma_sdi.duckdb"
))
WAREHOUSES = ("WH001", "WH002", "WH003", "WH004", "WH005", "WH006")


def _read_source(stem):
    path = RAW_DIR / f"{stem}.csv.gz"
    with gzip.open(path, "rt", encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if not reader.fieldnames:
            raise ValueError(f"Source has no column headers: {path}")
        return reader.fieldnames, list(reader)


def _write_delta(stem, headers, rows):
    INCREMENTAL_DIR.mkdir(parents=True, exist_ok=True)
    path = INCREMENTAL_DIR / f"{stem}.csv"
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=headers, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    return path


def _date(value):
    return datetime.strptime(value, "%Y-%m-%d").date()


def _money(value):
    return f"{Decimal(str(value)):.2f}"


def _medicine_plan(master_rows):
    by_disease = {}
    for row in sorted(master_rows, key=lambda item: item["MedicineID"]):
        by_disease.setdefault(row["DiseaseCategory"], row)
    if len(by_disease) != 7:
        raise ValueError(f"Expected 7 disease/therapeutic groups, found {len(by_disease)}")
    selected = list(by_disease.values())
    used = {row["MedicineID"] for row in selected}
    for row in sorted(master_rows, key=lambda item: item["MedicineID"]):
        if row["MedicineID"] not in used:
            selected.append(row)
            used.add(row["MedicineID"])
        if len(selected) == 13:
            break
    if len(selected) != 13:
        raise ValueError("Could not select 13 distinct medicines for the batch")
    return selected + selected[:5]


def _build_manufacturing(master_by_id, manufacturing_rows, refresh_date, headers):
    sample_by_medicine = {}
    for row in manufacturing_rows:
        sample_by_medicine.setdefault(row["MedicineID"], row)

    planned = _medicine_plan(list(master_by_id.values()))
    batch_medicines = []
    for index, medicine in enumerate(planned):
        if index < 5:
            expiry_offset = 10
        elif index < 13:
            expiry_offset = 45 if index < 9 else 75
        else:
            expiry_offset = 15
        batch_medicines.append((medicine, expiry_offset))

    rows = []
    for index, (medicine, expiry_offset) in enumerate(batch_medicines, start=1):
        source = sample_by_medicine.get(medicine["MedicineID"])
        if source is None:
            raise ValueError(f"No manufacturing baseline row for {medicine['MedicineID']}")
        completed = refresh_date - timedelta(days=14)
        start = completed - timedelta(days=12)
        planned_start = start - timedelta(days=2)
        planned_completion = completed - timedelta(days=1)
        quantity = 10000 + index * 100
        rejected = 100 + index
        released = quantity - rejected
        expiry = refresh_date + timedelta(days=expiry_offset)
        total_cost = Decimal("12500.00") + Decimal(index * 17)
        values = dict(source)
        values.update({
            "ManufacturingOrderID": f"MO-P2-{refresh_date:%Y%m%d}-{index:04d}",
            "ProductionBatchID": f"B26-P2-{index:06d}",
            "MedicineID": medicine["MedicineID"],
            "GTIN14": medicine["GTIN14"],
            "PlantID": medicine["PrimaryPlantID"],
            "OrderDate": (planned_start - timedelta(days=2)).isoformat(),
            "DemandSignalSource": "Safety stock replenishment",
            "PlanningRunType": "Exception planning",
            "ManufacturingPriority": "High" if index % 3 == 0 else "Normal",
            "PlannedStartDate": planned_start.isoformat(),
            "PlannedCompletionDate": planned_completion.isoformat(),
            "ActualStartDate": start.isoformat(),
            "ActualCompletionDate": completed.isoformat(),
            "PlannedQuantityPacks": str(quantity),
            "ActualQuantityPacks": str(quantity),
            "RejectedQuantityPacks": str(rejected),
            "ReleasedQuantityPacks": str(released),
            "YieldPct": f"{100 * released / quantity:.2f}",
            "BatchStatus": "Released",
            "QualityTestStatus": "Passed",
            "QualitySampleDate": (completed + timedelta(days=1)).isoformat(),
            "BatchReleaseDate": (completed + timedelta(days=2)).isoformat(),
            "ExpiryDate": expiry.isoformat(),
            "StandardBatchSizePacks": str(quantity),
            "ManufacturingLeadTimeDays": "21",
            "SetupHours": "4.50",
            "RunHours": "12.00",
            "DowntimeHours": "0.00",
            "DelayDays": "0",
            "DelayReason": "None",
            "LaborCostUSD": _money(total_cost * Decimal("0.12")),
            "MaterialCostUSD": _money(total_cost * Decimal("0.70")),
            "OverheadCostUSD": _money(total_cost * Decimal("0.18")),
            "TotalManufacturingCostUSD": _money(total_cost),
            "CostPerReleasedPackUSD": f"{total_cost / released:.4f}",
            "DeviationFlag": "N",
            "DeviationCategory": "None",
            "SourceSystem": "MES_QMS_INTEGRATED",
            "RecordCreatedTimestampUTC": (
                completed + timedelta(days=3)
            ).isoformat() + "T06:00:00Z",
        })
        rows.append({column: values.get(column, "") for column in headers})
    return headers, rows, batch_medicines


def _build_deliveries(manufacturing, delivery_rows, refresh_date, headers):
    template = delivery_rows[0]
    rows = []
    for index in range(24):
        manufacture_index = index % len(manufacturing)
        batch = manufacturing[manufacture_index]
        shipped = 800 + index * 10
        is_transit = index < 3
        is_short = 3 <= index < 5
        received = 0 if is_transit else shipped - (100 + index if is_short else 0)
        dispatch = refresh_date
        arrival = "" if is_transit else (dispatch + timedelta(days=1 + index % 2)).isoformat()
        row = dict(template)
        row.update({
            "ShipmentID": f"P2-SHP-{refresh_date:%Y%m%d}-{index + 1:04d}",
            "ShipmentLineNumber": "1",
            "SSCC18": f"09506002{index + 1:010d}",
            "ManufacturingOrderID": batch["ManufacturingOrderID"],
            "ProductionBatchID": batch["ProductionBatchID"],
            "MedicineID": batch["MedicineID"],
            "GTIN14": batch["GTIN14"],
            "DispatchDate": dispatch.isoformat(),
            "PromisedDeliveryDate": (dispatch + timedelta(days=2)).isoformat(),
            "ActualDeliveryDate": arrival,
            "ShipmentStatus": "In Transit" if is_transit else "Delivered",
            "ShippedQuantityPacks": str(shipped),
            "ReceivedQuantityPacks": str(received),
            "DamagedQuantityPacks": "0",
            "ShortQuantityPacks": str(shipped - received if is_short else 0),
            "OnTimeDeliveryFlag": "N" if is_transit else "Y",
            "InFullDeliveryFlag": "N" if is_transit or is_short else "Y",
            "OTIFFlag": "N" if is_transit or is_short else "Y",
            "FreightCostUSD": _money(Decimal("225.00") + Decimal(index * 2)),
            "FreightCostPerPackUSD": f"{(Decimal('225.00') + Decimal(index * 2)) / shipped:.4f}",
            "SealNumber": f"P2-SEAL-{index + 1:04d}",
            "ProofOfDeliveryFlag": "N" if is_transit else "Y",
            "DeliveryExceptionReason": (
                "In transit" if is_transit else "Partial delivery" if is_short else "None"
            ),
            "EPCISEventType": "ShippingEvent" if is_transit else "ShippingEvent / ReceivingEvent",
            "SourceSystem": "TMS_EPCIS_GATEWAY",
        })
        rows.append({column: row.get(column, "") for column in headers})
    return headers, rows


def _build_inventory(batch_medicines, delivery_rows, warehouse_rows, refresh_date, headers):
    warehouse_template = {}
    for row in warehouse_rows:
        warehouse_template.setdefault((row["WarehouseID"], row["MedicineID"]), row)
        warehouse_template.setdefault((row["WarehouseID"], "*"), row)

    delivery_for_batch = {}
    for row in delivery_rows:
        delivery_for_batch.setdefault(row["ProductionBatchID"], row)
    rows = []
    stockout_medicine = batch_medicines[12][0]["MedicineID"]
    overstock_medicine = batch_medicines[11][0]["MedicineID"]
    lot_number = 0

    for batch_index, (medicine, expiry_offset) in enumerate(batch_medicines):
        batch_id = f"B26-P2-{batch_index + 1:06d}"
        shipment = delivery_for_batch[batch_id]
        expiry = refresh_date + timedelta(days=expiry_offset)
        for lot_index in range(70):
            lot_number += 1
            warehouse_id = WAREHOUSES[0] if lot_index == 0 else WAREHOUSES[1 + (lot_index - 1) % 5]
            template = warehouse_template.get(
                (warehouse_id, medicine["MedicineID"]),
                warehouse_template.get((warehouse_id, "*")),
            )
            if template is None:
                raise ValueError(f"No warehouse metadata for {warehouse_id}")

            is_stockout = medicine["MedicineID"] == stockout_medicine
            is_overstock = medicine["MedicineID"] == overstock_medicine
            is_fefo_event = batch_index >= 13 and batch_index - 13 < 5 and lot_index == 0
            is_fefo_pair = batch_index < 5 or batch_index >= 13
            opening = 100001 if is_overstock else 0 if is_stockout else 1000
            shipped = (
                1 if is_overstock or is_fefo_event
                else 0 if is_stockout or is_fefo_pair
                else 10
            )
            closing = opening - shipped
            days_to_expiry = expiry_offset
            values = dict(template)
            values.update({
                "InventorySnapshotID": f"P2-INV-{lot_number:06d}",
                "SnapshotDate": refresh_date.isoformat(),
                "WarehouseLotID": f"P2-WHLOT-{lot_number:06d}",
                "InboundShipmentID": shipment["ShipmentID"],
                "InboundShipmentLineNumber": shipment["ShipmentLineNumber"],
                "ProductionBatchID": batch_id,
                "MedicineID": medicine["MedicineID"],
                "GTIN14": medicine["GTIN14"],
                "WarehouseID": warehouse_id,
                "BatchExpiryDate": expiry.isoformat(),
                "DaysToExpiry": str(days_to_expiry),
                "InventoryStatus": "Depleted" if is_stockout else (
                    "Near expiry" if days_to_expiry <= 90 else "Available"
                ),
                "OpeningQuantityPacks": str(opening),
                "ReceivedQuantityPacks": "0",
                "PutawayQuantityPacks": "0",
                "QuarantineQuantityPacks": "0",
                "AvailableQuantityPacks": str(closing),
                "ReservedQuantityPacks": "0",
                "PickedQuantityPacks": str(shipped),
                "ShippedQuantityPacks": str(shipped),
                "TransferInQuantityPacks": "0",
                "TransferOutQuantityPacks": "0",
                "DamagedQuantityPacks": "0",
                "ExpiredQuantityPacks": "0",
                "AdjustmentQuantityPacks": "0",
                "ClosingQuantityPacks": str(closing),
                "StockoutFlag": "Y" if is_stockout else "N",
                "NearExpiryFlag": "Y" if 0 < days_to_expiry <= 90 else "N",
                "FEFOComplianceFlag": "N" if is_fefo_event else "Y",
                "CycleCountPerformedFlag": "N",
                "CycleCountVariancePacks": "0",
                "DockToStockHours": "",
                "OrderPickingAccuracyPct": "99.50",
                "AllocatedBinCapacityPacks": "150000",
                "WarehouseTotalCapacityPacks": "900000",
                "WarehouseActivityStatus": "Pick and dispatch" if shipped else "Storage monitoring",
                "SourceSystem": "WMS_DAILY_SNAPSHOT",
            })
            rows.append({column: values.get(column, "") for column in headers})

    if len(rows) != 1260:
        raise ValueError(f"Expected 1,260 inventory snapshots; generated {len(rows)}")
    return headers, rows


def _validate(manufacturing_headers, manufacturing, delivery_headers, deliveries,
              inventory_headers, inventory, master_by_id, refresh_date):
    expected = {
        "manufacturing": (manufacturing_headers, manufacturing, 18),
        "delivery": (delivery_headers, deliveries, 24),
        "warehouse": (inventory_headers, inventory, 1260),
    }
    for label, (headers, rows, count) in expected.items():
        if len(rows) != count:
            raise ValueError(f"{label}: expected {count} rows, found {len(rows)}")
        if any(set(row) != set(headers) for row in rows):
            raise ValueError(f"{label}: generated fields do not match baseline headers")

    if len({row["ManufacturingOrderID"] for row in manufacturing}) != 18:
        raise ValueError("ManufacturingOrderID values must be unique")
    if len({row["ShipmentID"] for row in deliveries}) != 24:
        raise ValueError("ShipmentID values must be unique")
    if len({row["InventorySnapshotID"] for row in inventory}) != 1260:
        raise ValueError("InventorySnapshotID values must be unique")
    if {master_by_id[row["MedicineID"]]["DiseaseCategory"] for row in manufacturing} != {
        row["DiseaseCategory"] for row in master_by_id.values()
    }:
        raise ValueError("The manufacturing delta must cover all 7 therapeutic groups")

    for row in manufacturing:
        for key in ("OrderDate", "PlannedStartDate", "PlannedCompletionDate",
                    "ActualStartDate", "ActualCompletionDate", "QualitySampleDate",
                    "BatchReleaseDate", "ExpiryDate"):
            _date(row[key])
        for key in ("PlannedQuantityPacks", "ActualQuantityPacks",
                    "RejectedQuantityPacks", "ReleasedQuantityPacks",
                    "StandardBatchSizePacks", "ManufacturingLeadTimeDays", "DelayDays"):
            int(row[key])
        for key in ("SetupHours", "RunHours", "DowntimeHours", "YieldPct",
                    "LaborCostUSD", "MaterialCostUSD", "OverheadCostUSD",
                    "TotalManufacturingCostUSD", "CostPerReleasedPackUSD"):
            Decimal(row[key])
        datetime.fromisoformat(row["RecordCreatedTimestampUTC"].replace("Z", "+00:00"))
        if row["ExpiryDate"] <= row["ActualCompletionDate"]:
            raise ValueError("Manufacturing expiry must follow completion")
        if int(row["ReleasedQuantityPacks"]) + int(row["RejectedQuantityPacks"]) != int(
            row["ActualQuantityPacks"]
        ):
            raise ValueError("Released and rejected packs must equal actual packs")

    transit_count = 0
    shortfall_count = 0
    for row in deliveries:
        int(row["ShipmentLineNumber"])
        shipped = int(row["ShippedQuantityPacks"])
        received = int(row["ReceivedQuantityPacks"])
        if shipped < received or received < 0:
            raise ValueError("Shipment quantities violate the delivery DQ rules")
        _date(row["DispatchDate"])
        _date(row["PromisedDeliveryDate"])
        if row["ActualDeliveryDate"]:
            if _date(row["ActualDeliveryDate"]) < _date(row["DispatchDate"]):
                raise ValueError("Delivery arrival precedes dispatch")
        else:
            transit_count += 1
        if row["ShipmentStatus"] == "Delivered" and shipped > received:
            shortfall_count += 1
        expected_short = (
            shipped - received
            if row["ShipmentStatus"] == "Delivered" and shipped > received
            else 0
        )
        if int(row["ShortQuantityPacks"]) != expected_short:
            raise ValueError("ShortQuantityPacks does not match delivered quantity")
        for key in ("DistanceMiles", "TransitHours", "FreightCostUSD", "FreightCostPerPackUSD"):
            Decimal(row[key])
    if transit_count != 3 or shortfall_count != 2:
        raise ValueError("Expected 3 in-transit and 2 partial-delivery shipments")

    bucket_days = set()
    snapshots_by_group_date = defaultdict(list)
    for row in inventory:
        _date(row["SnapshotDate"])
        expiry = _date(row["BatchExpiryDate"])
        days = int(row["DaysToExpiry"])
        if days != (expiry - refresh_date).days:
            raise ValueError("DaysToExpiry does not match the snapshot and expiry dates")
        bucket_days.add(days)
        numbers = {
            key: int(row[key])
            for key in (
                "OpeningQuantityPacks", "ReceivedQuantityPacks", "PutawayQuantityPacks",
                "QuarantineQuantityPacks", "AvailableQuantityPacks", "ReservedQuantityPacks",
                "PickedQuantityPacks", "ShippedQuantityPacks", "TransferInQuantityPacks",
                "TransferOutQuantityPacks", "DamagedQuantityPacks", "ExpiredQuantityPacks",
                "AdjustmentQuantityPacks", "ClosingQuantityPacks",
                "AllocatedBinCapacityPacks", "WarehouseTotalCapacityPacks",
            )
        }
        balance = (
            numbers["OpeningQuantityPacks"] + numbers["ReceivedQuantityPacks"]
            - numbers["ShippedQuantityPacks"] - numbers["DamagedQuantityPacks"]
            - numbers["ExpiredQuantityPacks"] - numbers["TransferOutQuantityPacks"]
            + numbers["TransferInQuantityPacks"] + numbers["AdjustmentQuantityPacks"]
        )
        if balance != numbers["ClosingQuantityPacks"]:
            raise ValueError("Warehouse opening/receipt/dispatch/closing balance failed")
        if any(value < 0 for value in numbers.values()):
            raise ValueError("Warehouse numeric DQ fields cannot be negative")
        snapshots_by_group_date[
            (row["WarehouseID"], row["MedicineID"], row["SnapshotDate"])
        ].append(row)
        for key in ("DockToStockHours", "OrderPickingAccuracyPct"):
            if row[key]:
                Decimal(row[key])
        int(row["InboundShipmentLineNumber"])
        int(row["CycleCountVariancePacks"])

    if not {10, 15, 45, 75}.issubset(bucket_days):
        raise ValueError("Inventory snapshots must populate all three 1-30/31-60/61-90d buckets")
    fefo_violations = 0
    for events in snapshots_by_group_date.values():
        for event in events:
            if int(event["ShippedQuantityPacks"]) <= 0:
                continue
            has_older_stock = any(
                other["ProductionBatchID"] != event["ProductionBatchID"]
                and _date(other["BatchExpiryDate"]) < _date(event["BatchExpiryDate"])
                and int(other["ClosingQuantityPacks"]) > 0
                for other in events
            )
            fefo_violations += int(has_older_stock)
    if fefo_violations != 5:
        raise ValueError(f"Expected 5 multi-batch FEFO violations, found {fefo_violations}")


def _apply():
    master_headers, master_rows = _read_source("01_master_data")
    manufacturing_headers, manufacturing_baseline = _read_source("02_manufacturing_data")
    delivery_headers, delivery_baseline = _read_source("03_manufacturer_delivery_data")
    inventory_headers, inventory_baseline = _read_source("04_warehouse_data")
    if not master_headers:
        raise ValueError("Master data source has no columns")

    master_by_id = {row["MedicineID"]: row for row in master_rows}
    if len(master_by_id) != len(master_rows):
        raise ValueError("Master medicine identifiers are not unique")
    latest_snapshot = max(_date(row["SnapshotDate"]) for row in inventory_baseline)
    if DB_PATH.exists():
        import duckdb

        with duckdb.connect(str(DB_PATH), read_only=True) as con:
            required = {
                (row[0], row[1])
                for row in con.execute("""
                    select table_schema, table_name
                    from information_schema.tables
                    where (table_schema, table_name) in (
                        ('dwh', 'dim_date'), ('dwh', 'fact_inventory_snapshot')
                    )
                """).fetchall()
            }
            if required == {("dwh", "dim_date"), ("dwh", "fact_inventory_snapshot")}:
                warehouse_latest = con.execute("""
                    select max(d.Date)
                    from dwh.fact_inventory_snapshot f
                    join dwh.dim_date d on d.DateKey = f.DateKey
                """).fetchone()[0]
                if warehouse_latest and warehouse_latest > latest_snapshot:
                    latest_snapshot = warehouse_latest
    refresh_date = latest_snapshot + timedelta(days=1)

    manufacture_headers, manufacturing, batch_medicines = _build_manufacturing(
        master_by_id, manufacturing_baseline, refresh_date, manufacturing_headers
    )
    delivery_headers, deliveries = _build_deliveries(
        manufacturing, delivery_baseline, refresh_date, delivery_headers
    )
    inventory_headers, inventory = _build_inventory(
        batch_medicines, deliveries, inventory_baseline, refresh_date, inventory_headers
    )
    _validate(
        manufacture_headers, manufacturing, delivery_headers, deliveries,
        inventory_headers, inventory, master_by_id, refresh_date,
    )

    paths = (
        _write_delta("02_manufacturing_data", manufacture_headers, manufacturing),
        _write_delta("03_manufacturer_delivery_data", delivery_headers, deliveries),
        _write_delta("04_warehouse_data", inventory_headers, inventory),
    )
    print(
        f"Generated Refresh #2 for {refresh_date}: 18 manufacturing rows, "
        f"24 delivery lines, 1,260 inventory snapshots."
    )
    for path in paths:
        print(path)


def _clear_history():
    if not DB_PATH.exists():
        print("No warehouse database exists; Phase 2 refresh history was not present.")
        return
    import duckdb

    with duckdb.connect(str(DB_PATH)) as con:
        exists = con.execute("""
            select count(*) from information_schema.tables
            where table_schema = 'audit' and table_name = 'p2_refresh_history'
        """).fetchone()[0]
        if exists:
            con.execute("delete from audit.p2_refresh_history")
            print("Cleared audit.p2_refresh_history.")
        else:
            print("audit.p2_refresh_history does not exist; nothing to clear.")


def _reset():
    for path in sorted(INCREMENTAL_DIR.glob("*.csv")):
        path.unlink()
        print(f"Removed {path}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--apply", action="store_true", help="Generate deterministic Refresh #2 deltas.")
    group.add_argument("--reset", action="store_true",
                       help="Remove CSV files from data/incremental_p2.")
    parser.add_argument("--clear-history", action="store_true",
                        help="Clear audit.p2_refresh_history; may be combined with --reset.")
    args = parser.parse_args()
    if args.apply and args.clear_history:
        parser.error("--clear-history cannot be combined with --apply")
    if args.reset:
        _reset()
    elif args.apply:
        _apply()
    if args.clear_history:
        _clear_history()
    if not (args.apply or args.reset or args.clear_history):
        parser.error("choose --apply, --reset, or --clear-history")


if __name__ == "__main__":
    main()
