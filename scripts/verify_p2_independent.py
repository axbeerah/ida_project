"""Recompute the Phase 2 KPIs from the raw CSV files with pandas, without the pipeline.

Prints one line per stage (baseline, + refresh_1, + refresh_2) to compare with
audit.p2_refresh_history: stock date, packs on hand, stockout / critical-low / overstock positions,
value expiring in 1-90 days, FEFO dispatches and violations, in-transit lines and packs.
Stages whose batches are not in data/oversampled are skipped. Needs pandas.

  python scripts/verify_p2_independent.py
"""
import glob
from pathlib import Path

import numpy as np
import pandas as pd

R = (Path(__file__).resolve().parents[1] / "data").as_posix() + "/"
def L(stem,n): return pd.concat([pd.read_csv(f,dtype=str) for f in [R+f'raw/{stem}.csv.gz']+[R+f'oversampled/{stem}__refresh_{i}.csv.gz' for i in range(1,n+1)]])
for n in range(3):
    if n and not glob.glob(R+f'oversampled/04_warehouse_data__refresh_{n}.csv.gz'): break
    w=L('04_warehouse_data',n);d=L('03_manufacturer_delivery_data',n);m=L('01_master_data',n)
    for c in ['SnapshotDate','BatchExpiryDate']: w[c]=pd.to_datetime(w[c])
    for c in ['ClosingQuantityPacks','ShippedQuantityPacks']: w[c]=w[c].astype(int)
    asof=w.SnapshotDate.max(); last=w.sort_values('SnapshotDate').groupby('WarehouseLotID').tail(1)
    pos=last.groupby(['WarehouseID','MedicineID']).ClosingQuantityPacks.sum()
    days=w.groupby(['WarehouseID','MedicineID']).agg(s=('ShippedQuantityPacks','sum'),n=('SnapshotDate','nunique'))
    t=w[w.SnapshotDate>asof-pd.Timedelta(days=30)].groupby(['WarehouseID','MedicineID']).agg(s=('ShippedQuantityPacks','sum'),n=('SnapshotDate','nunique'))
    o=(t.s/t.n).replace(0,np.nan).reindex(pos.index).fillna(days.s/days.n)
    cov=pos/o
    price=m.assign(e=pd.to_datetime(m.EffectiveFromDate)).sort_values('e').groupby('MedicineID').tail(1).set_index('MedicineID').WholesalePriceUSD.astype(float)
    r=last[last.ClosingQuantityPacks>0]; dl=(r.BatchExpiryDate-asof).dt.days; k=dl.between(1,90)
    risk=(r.ClosingQuantityPacks*r.MedicineID.map(price))[k].sum()
    v=w[w.BatchExpiryDate>w.SnapshotDate]; g=v.groupby(['WarehouseID','MedicineID','SnapshotDate'])
    ev=viol=0
    multi=v[g.ProductionBatchID.transform('nunique')>1]
    for _,x in multi.groupby(['WarehouseID','MedicineID','SnapshotDate']):
        b=x.ProductionBatchID.values;e=x.BatchExpiryDate.values;c=x.ClosingQuantityPacks.values;s=x.ShippedQuantityPacks.values
        for i in range(len(b)):
            if s[i]>0:
                ev+=1; viol+=bool(((b!=b[i])&(e<e[i])&(c>0)).any())
    dd=pd.to_datetime(d.DispatchDate);a=pd.to_datetime(d.ActualDeliveryDate);tr=(dd<=asof)&(a.isna()|(a>asof))
    print(asof.date(),pos.sum(),'out',(pos<=0).sum(),'crit',((pos>0)&(cov<=14)).sum(),'over',((pos>0)&(cov>90)).sum(),'risk',round(risk,2),'fefo',ev,viol,'transit',tr.sum(),d.ShippedQuantityPacks[tr].astype(int).sum())
