"""Generate or remove a deterministic Milestone 2 incremental batch."""
import argparse
import csv
import gzip
import random
from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP

from etl import config

SEED = 202601
BATCH_FILES = {
    "01_master_data": "01_master_data_delta.csv",
    "04_warehouse_data": "04_warehouse_data_delta.csv",
    "05_pharmacy_sales_data": "05_pharmacy_sales_data_delta.csv",
    "06_hospital_demand_data": "06_hospital_demand_data_delta.csv",
}


def _read_gzip(stem):
    path = config.RAW_DIR / f"{stem}.csv.gz"
    with gzip.open(path, "rt", encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        return reader.fieldnames, list(reader)


def _read_gzip_first(stem):
    path = config.RAW_DIR / f"{stem}.csv.gz"
    with gzip.open(path, "rt", encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        return reader.fieldnames, next(reader, None)


def _write_csv(stem, rows):
    config.INCREMENTAL_DIR.mkdir(parents=True, exist_ok=True)
    path = config.INCREMENTAL_DIR / BATCH_FILES[stem]
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    return path


def _money(value):
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _apply():
    rng = random.Random(SEED)
    master_headers, master_reader = _read_gzip("01_master_data")
    medicines = {row["MedicineID"]: row for row in master_reader}
    for row in medicines.values():
        if (not row["InternalSKU"].strip() or len(row["GTIN14"].strip()) != 14
                or not row["GTIN14"].strip().isdigit()):
            raise ValueError(f"Invalid source SKU/GTIN for {row['MedicineID']}")

    sales_headers, sales_sample = _read_gzip_first("05_pharmacy_sales_data")
    if sales_sample is None:
        raise ValueError("The pharmacy sales source is empty")

    cold_ids = {
        medicine_id for medicine_id, row in medicines.items()
        if row.get("ColdChainFlag", "").strip().upper() in {"Y", "YES", "1", "TRUE"}
        and row.get("ProductStatus", "").strip().lower() == "active"
    }
    inventory_path = config.RAW_DIR / "04_warehouse_data.csv.gz"
    inventory_samples = {}
    with gzip.open(inventory_path, "rt", encoding="utf-8-sig", newline="") as stream:
        inventory_reader = csv.DictReader(stream)
        inventory_headers = inventory_reader.fieldnames
        for row in inventory_reader:
            medicine_id = row["MedicineID"].strip()
            if medicine_id in cold_ids:
                inventory_samples.setdefault(medicine_id, row)
    cold_with_inventory = [m for m in sorted(cold_ids) if m in inventory_samples]
    if not cold_with_inventory:
        raise ValueError("No cold-chain medicine has a warehouse lot in the source data")

    change_id = cold_with_inventory[0]
    changed_master = dict(medicines[change_id])
    changed_master["EffectiveFromDate"] = "2026-01-01"
    changed_master["WholesalePriceUSD"] = str(_money(changed_master["WholesalePriceUSD"]) + Decimal("0.15"))
    changed_master["RecommendedRetailPriceUSD"] = str(
        _money(changed_master["RecommendedRetailPriceUSD"]) + Decimal("0.25")
    )
    medicines[change_id] = changed_master

    # Keep one lot per cold-chain medicine so every generated daily row resolves
    # to the existing warehouse, lot and batch dimensions.
    selected_inventory = []
    for medicine_id in cold_with_inventory:
        row = inventory_samples[medicine_id]
        if row["WarehouseLotID"] not in {r["WarehouseLotID"] for r in selected_inventory}:
            selected_inventory.append(row)
        if len(selected_inventory) == 12:
            break
    inventory_rows = []
    for lot_num, source_row in enumerate(selected_inventory, start=1):
        opening = 3000
        for day_num in range(7):
            row = dict(source_row)
            ship = rng.randint(5, 25)
            row.update({
                "InventorySnapshotID": f"M2INV-{lot_num:02d}-{day_num + 1:02d}",
                "SnapshotDate": (date(2026, 1, 1) + timedelta(days=day_num)).isoformat(),
                "InventoryStatus": "Available",
                "OpeningQuantityPacks": opening,
                "ReceivedQuantityPacks": 0,
                "PutawayQuantityPacks": 0,
                "QuarantineQuantityPacks": 0,
                "AvailableQuantityPacks": opening - ship,
                "ReservedQuantityPacks": 0,
                "PickedQuantityPacks": ship,
                "ShippedQuantityPacks": ship,
                "TransferInQuantityPacks": 0,
                "TransferOutQuantityPacks": 0,
                "DamagedQuantityPacks": 0,
                "ExpiredQuantityPacks": 0,
                "AdjustmentQuantityPacks": 0,
                "ClosingQuantityPacks": opening - ship,
                "StockoutFlag": "N",
                "NearExpiryFlag": "N",
                "WarehouseActivityStatus": "Storage monitoring",
            })
            inventory_rows.append({key: row.get(key, "") for key in inventory_headers})
            opening -= ship
    sales_rows = []
    for i in range(2500):
        medicine_id = sorted(medicines)[i % len(medicines)]
        medicine = medicines[medicine_id]
        quantity = rng.randint(1, 8)
        unit_price = _money(medicine["RecommendedRetailPriceUSD"])
        gross = unit_price * quantity
        discount = _money(gross * Decimal(str(rng.choice([0, 0.03, 0.05, 0.08]))))
        net = gross - discount
        cost = _money(Decimal(medicine["UnitManufacturingCostUSD"]) * quantity)
        row = dict(sales_sample)
        sale_date = date(2026, 1, 1) + timedelta(days=rng.randrange(31))
        row.update({
            "SalesTransactionID": f"M2SALE-{i + 1:08d}",
            "SalesDate": sale_date.isoformat(),
            "SalesTimestampUTC": sale_date.isoformat() + "T12:00:00Z",
            "PharmacyOrderID": f"M2ORD-{i + 1:08d}",
            "PharmacyDeliveryID": f"M2DEL-{i + 1:08d}",
            "MedicineID": medicine_id,
            "GTIN14": medicine["GTIN14"],
            "DiseaseCategory": medicine["DiseaseCategory"],
            "GenericName": medicine["GenericName"],
            "BatchExpiryDate": "2027-12-31",
            "QuantitySoldPacks": quantity,
            "UnitRetailPriceUSD": f"{unit_price:.2f}",
            "GrossSalesAmountUSD": f"{gross:.2f}",
            "DiscountAmountUSD": f"{discount:.2f}",
            "NetSalesAmountUSD": f"{net:.2f}",
            "SalesTaxUSD": f"{_money(net * Decimal('0.06')):.2f}",
            "CostOfGoodsSoldUSD": f"{cost:.2f}",
            "GrossMarginUSD": f"{net - cost:.2f}",
            "ReturnedQuantityPacks": 0,
            "ReturnFlag": "N",
        })
        sales_rows.append({key: row.get(key, "") for key in sales_headers})
    demand_headers, demand_data = _read_gzip("06_hospital_demand_data")
    hospital_samples = {}
    for row in demand_data:
        hospital_samples.setdefault(row["HospitalID"], row)
    if len(hospital_samples) != 12:
        raise ValueError(f"Expected 12 source hospitals, found {len(hospital_samples)}")
    demand_rows = []
    for hospital_id in sorted(hospital_samples):
        hospital = hospital_samples[hospital_id]
        for medicine_id in sorted(medicines):
            medicine = medicines[medicine_id]
            i = len(demand_rows) + 1
            forecast = rng.randint(70, 180)
            requested = forecast + rng.randint(0, 30)
            if rng.random() < 0.08:
                approved = requested - rng.randint(1, min(10, requested))
                received = approved - rng.randint(0, min(15, approved))
            else:
                approved = requested
                received = approved
            opening = rng.randint(30, 200)
            dispensed = min(received, rng.randint(20, 120))
            wastage = rng.randint(0, 2)
            closing = opening + received - dispensed - wastage
            row = dict(hospital)
            row.update({
                "HospitalDemandRecordID": f"M2HDEM-{i:06d}",
                "DemandMonth": "2026-01-01",
                "MedicineID": medicine_id,
                "GTIN14": medicine["GTIN14"],
                "GenericName": medicine["GenericName"],
                "DiseaseCategory": medicine["DiseaseCategory"],
                "ICD10Category": medicine["ICD10Category"],
                "ForecastDemandPacks": forecast,
                "RequestedQuantityPacks": requested,
                "ApprovedQuantityPacks": approved,
                "ReceivedQuantityPacks": received,
                "EmergencyRequestQuantityPacks": max(0, requested - approved),
                "OpeningStockPacks": opening,
                "DispensedQuantityPacks": dispensed,
                "ConsumedQuantityPacks": dispensed,
                "WastageQuantityPacks": wastage,
                "ClosingStockPacks": closing,
                "UnfulfilledDemandPacks": requested - received,
                "StockoutDays": 1 if requested > received else 0,
                "ServiceLevelPct": f"{100 * received / requested:.2f}",
            })
            demand_rows.append({key: row.get(key, "") for key in demand_headers})
    if len(demand_rows) != 756:
        raise ValueError(f"Expected 756 demand rows, created {len(demand_rows)}")
    _write_csv("01_master_data", [{key: changed_master[key] for key in master_headers}])
    _write_csv("04_warehouse_data", inventory_rows)
    _write_csv("05_pharmacy_sales_data", sales_rows)
    _write_csv("06_hospital_demand_data", demand_rows)
    print(f"Generated deterministic batch: 2,500 sales, 756 demand, "
          f"{len(inventory_rows)} inventory rows, 1 price version ({change_id}).")


def _reset(clear_history):
    for filename in BATCH_FILES.values():
        path = config.INCREMENTAL_DIR / filename
        if path.exists():
            path.unlink()
            print(f"Removed {path}")
    if clear_history:
        if not config.DB_PATH.exists():
            print("No warehouse database exists; refresh history was not present.")
            return
        import duckdb

        with duckdb.connect(str(config.DB_PATH)) as con:
            exists = con.execute("""
                select count(*) from information_schema.tables
                where table_schema = 'audit' and table_name = 'refresh_history'
            """).fetchone()[0]
            if exists:
                con.execute("delete from audit.refresh_history")
                print("Cleared audit.refresh_history.")
            else:
                print("audit.refresh_history does not exist; nothing to clear.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--apply", action="store_true", help="Generate the deterministic delta files.")
    group.add_argument("--reset", action="store_true", help="Remove this script's generated delta files.")
    parser.add_argument("--clear-history", action="store_true",
                        help="With --reset, clear audit.refresh_history in the configured warehouse.")
    args = parser.parse_args()
    if args.clear_history and not args.reset:
        parser.error("--clear-history can only be used with --reset")
    if args.apply:
        _apply()
    else:
        _reset(args.clear_history)


if __name__ == "__main__":
    main()
