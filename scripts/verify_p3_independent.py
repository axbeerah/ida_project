"""Recompute the Phase 3 KPIs from the raw CSV files with pandas, without the pipeline.

Prints one line per stage (baseline, + refresh_1, + refresh_2) to compare with
audit.p3_refresh_history and the mart.p3_* views. Stages whose batches are not in
data/oversampled are skipped. Needs pandas.

  python scripts/verify_p3_independent.py [--data-dir data]
"""
import argparse
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
ZONE_MINUTES = 180


def load(data: Path, stem: str, stage: int, **kwargs) -> pd.DataFrame:
    files = [data / "raw" / f"{stem}.csv.gz"]
    files += [data / "oversampled" / f"{stem}__refresh_{i}.csv.gz" for i in range(1, stage + 1)]
    return pd.concat([pd.read_csv(f, low_memory=False, keep_default_na=False, na_values=[""], **kwargs) for f in files],
                     ignore_index=True)


def stage_kpis(data: Path, stage: int) -> dict:
    iot = load(data, "07_iot_streaming_data", stage).drop_duplicates("SensorReadingID", keep="last")
    ship = load(data, "03_manufacturer_delivery_data", stage)
    stock = load(data, "04_warehouse_data", stage, usecols=[
        "SnapshotDate", "WarehouseID", "StorageZoneID", "MedicineID", "OpeningQuantityPacks", "ClosingQuantityPacks"])
    med = load(data, "01_master_data", stage).drop_duplicates("MedicineID", keep="last").set_index("MedicineID")
    limits = med[["StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct"]].astype(float)
    limits.columns = ["lo", "hi", "hum"]

    iot["ts"] = pd.to_datetime(iot.EventTimestampUTC, utc=True).dt.tz_localize(None)
    iot["day"] = iot.ts.dt.strftime("%Y-%m-%d")

    stock["packs"] = stock[["OpeningQuantityPacks", "ClosingQuantityPacks"]].astype(float).max(axis=1)
    stock = stock[stock.packs > 0]
    part = stock.StorageZoneID.str.split("-", expand=True)
    # a class has two loggers; odd zones are covered by logger 01, even zones by logger 02
    stock["logger"] = part[0] + "-" + part[1] + "-0" + (2 - part[2].astype(int) % 2).astype(str)
    zone = stock.groupby(["SnapshotDate", "logger", "MedicineID"], as_index=False).packs.sum()

    z = iot[iot.AssetType == "WarehouseZone"].merge(
        zone, left_on=["day", "StorageZoneID"], right_on=["SnapshotDate", "logger"])
    t = iot[iot.AssetType == "Shipment"].merge(
        ship.groupby(["ShipmentID", "MedicineID"], as_index=False).ShippedQuantityPacks.sum(), on="ShipmentID")
    events = {}
    for name, frame in (("zone", z), ("transit", t)):
        f = frame.merge(limits, left_on="MedicineID", right_index=True)
        temp = (f.TemperatureC < f.lo) | (f.TemperatureC > f.hi)
        hum = f.RelativeHumidityPct > f.hum
        f["dev"] = pd.concat([f.lo - f.TemperatureC, f.TemperatureC - f.hi], axis=1).max(axis=1).clip(lower=0)
        f["critical"] = (f.dev >= 2) | (f.RelativeHumidityPct - f.hum >= 10)
        events[name] = f[temp | hum]
    zone_rows = int((iot.AssetType == "WarehouseZone").sum()) * 3
    transit_rows = iot[iot.AssetType == "Shipment"].assign(h=lambda d: d.ts.dt.floor("h")).drop_duplicates(
        ["DeviceID", "h"]).shape[0]
    otif = ship.OTIFFlag.eq("Y")
    return {
        "readings": len(iot), "hourly_rows": zone_rows + transit_rows,
        "zone_events": len(events["zone"]), "transit_events": len(events["transit"]),
        "critical": int(events["zone"].critical.sum() + events["transit"].critical.sum()),
        "zone_readings_out": events["zone"].SensorReadingID.nunique(),
        "shipments_out": events["transit"].ShipmentID.nunique(),
        "suspect_events": int(sum((e.ReadingQuality != "Valid").sum() for e in events.values())),
        "lines": len(ship), "otif_pct": round(100 * otif.mean(), 2),
        "on_time_pct": round(100 * ship.OnTimeDeliveryFlag.eq("Y").mean(), 2),
        "in_full_pct": round(100 * ship.InFullDeliveryFlag.eq("Y").mean(), 2),
        "freight_usd": round(float(ship.FreightCostUSD.astype(float).sum()), 2),
        "shocks": int((iot.ShockG >= 2.5).sum()),
        "late_readings": int(iot.LateArrivalFlag.eq("Y").sum()),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data-dir", type=Path, default=ROOT / "data")
    data = parser.parse_args().data_dir
    for stage in range(3):
        if stage and not (data / "oversampled" / f"07_iot_streaming_data__refresh_{stage}.csv.gz").exists():
            break
        print("baseline" if stage == 0 else f"refresh_{stage}", stage_kpis(data, stage))


if __name__ == "__main__":
    main()
