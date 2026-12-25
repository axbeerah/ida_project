"""Prove that the Phase 2 reconciliation gates stop the pipeline on each known error.

Works on a temporary copy of the warehouse; run the corrected Phase 2 DAG once first.
  python tests/test_p2_reconcile.py
"""
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "scripts")]
import verify_p2_dual_refresh as p2  # noqa: E402

BREAKS = {
    "P2_DQ_08": "insert into dwh.fact_manufacturer_delivery select * from dwh.fact_manufacturer_delivery limit 1",
    "P2_DQ_09": """insert into dwh.fact_manufacturing
        select * replace ('MO-OLD-BATCH' as ManufacturingOrderID) from dwh.fact_manufacturing limit 1""",
    "P2_DQ_10": """update dwh.fact_inventory_snapshot set LotKey = LotKey + 1
        where InventorySnapshotID = (select min(InventorySnapshotID) from staging.stg_warehouse_snapshot)""",
    "P2_DQ_11": """create or replace view mart.p2_stockout_overstock_monitor as
        select * from staging.stg_warehouse_snapshot
        qualify row_number() over (partition by WarehouseID, MedicineID order by SnapshotDate desc, WarehouseLotID) = 1""",
}


def main():
    source = ROOT / "warehouse" / "pharma_sdi.duckdb"
    dag = p2._load_dag()
    with tempfile.TemporaryDirectory(prefix="pharma_p2_gates_") as tmp:
        dag.WAREHOUSE_DIR = Path(tmp)
        dag.DB_PATH = Path(tmp) / "pharma_sdi.duckdb"
        shutil.copy2(source, dag.DB_PATH)
        dag._run_sql_file("06_reconcile_p2.sql")
        print("PASS: the untouched warehouse passes all four gates")
        for gate, statement in BREAKS.items():
            shutil.copy2(source, dag.DB_PATH)
            con = dag._connect()
            con.execute(statement)
            con.close()
            try:
                dag._run_sql_file("06_reconcile_p2.sql")
            except Exception as error:
                assert gate in str(error), f"{gate} expected, got: {error}"
                print(f"PASS: {gate} stopped the run")
            else:
                raise AssertionError(f"{gate} did not catch its error")


if __name__ == "__main__":
    main()
