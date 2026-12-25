"""Build the three Phase Excel deliverables from the warehouse (read-only).

    python scripts/generate_phase_excel_files.py [--db PATH] [--out-dir exports] [--skip-verify]

  exports/Phase1_SDI_Mart.xlsx                  hospital forecast vs consumption, channel margin, cold-chain velocity
  exports/Phase2_Inventory_Expiry_Mart.xlsx     regional stockout/overstock, 30/60/90-day expiry risk, FEFO score
  exports/Phase3_Traceability_ColdChain_Mart.xlsx  excursions by zone & vehicle, hourly exposure log, carrier OTIF

Data sheets (Data_*) hold the mart rows as values. Every analysis cell is a live Excel formula
(SUM, SUMIFS, AVERAGEIFS, COUNTIFS, IF, ...) over those ranges, so editing a data row or a target
cell recalculates the workbook; charts are native Excel charts over the formula cells.

Verification: each workbook is opened in Excel (COM, Windows), fully recalculated and every
used cell of every sheet is scanned for error values (#REF!, #NAME?, #VALUE!, #DIV/0!, #N/A,
#NUM!, #NULL!). The recalculated workbook is saved so the cached values ship with the file.
Without Excel a static check runs instead (sheet references, function names, range sizes).
The DuckDB file is only ever opened with read_only=True.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

import duckdb
from openpyxl import Workbook, load_workbook
from openpyxl.chart import BarChart, LineChart, PieChart, Reference
from openpyxl.chart.label import DataLabelList
from openpyxl.formatting.rule import CellIsRule, ColorScaleRule, DataBarRule, FormulaRule
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter
from openpyxl.worksheet.datavalidation import DataValidation

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DB = ROOT / "warehouse" / "pharma_sdi.duckdb"

NAVY = "1F3864"
HDR_FILL = PatternFill("solid", fgColor=NAVY)
HDR_FONT = Font(bold=True, color="FFFFFF")
SUB_FILL = PatternFill("solid", fgColor="D9E1F2")
INPUT_FILL = PatternFill("solid", fgColor="FFF2CC")
TOTAL_FONT = Font(bold=True)
TITLE_FONT = Font(bold=True, size=15, color=NAVY)
H2_FONT = Font(bold=True, size=12, color=NAVY)
NOTE_FONT = Font(italic=True, size=9, color="595959")
THIN = Side(style="thin", color="BFBFBF")
BOX = Border(top=THIN, bottom=THIN, left=THIN, right=THIN)

INT = "#,##0"
DEC1 = "#,##0.0"
DEC2 = "#,##0.00"
USD = "$#,##0"
USD2 = "$#,##0.00"
USD4 = "$#,##0.0000"
PCT = "0.0%"

REGION_SQL = """case when {s} in ('CT','ME','MA','NH','RI','VT','NJ','NY','PA') then 'Northeast'
                     when {s} in ('IL','IN','MI','OH','WI','IA','KS','MN','MO','NE','ND','SD') then 'Midwest'
                     when {s} in ('AZ','CO','ID','MT','NV','NM','UT','WY','AK','CA','HI','OR','WA') then 'West'
                     when {s} is null then 'Unknown' else 'South' end"""


# ------------------------------------------------------------------ helpers
def _val(v):
    if isinstance(v, Decimal):
        return float(v)
    return v


def query(con, sql: str) -> tuple[list[str], list[tuple]]:
    cur = con.execute(sql)
    cols = [d[0] for d in cur.description]
    return cols, [tuple(_val(v) for v in row) for row in cur.fetchall()]


class Data:
    """A Data_* sheet: header in row 1, values from row 2; gives absolute column ranges."""

    def __init__(self, ws, cols: list[str], n: int):
        self.ws, self.cols, self.n = ws, cols, n
        self.letter = {c: get_column_letter(i + 1) for i, c in enumerate(cols)}

    def r(self, col: str) -> str:
        L = self.letter[col]
        return f"'{self.ws.title}'!${L}$2:${L}${max(self.n, 1) + 1}"

    def cell(self, col: str, row: int) -> str:
        return f"'{self.ws.title}'!{self.letter[col]}{row + 1}"


def style_header(ws, row: int, c0: int, c1: int):
    for c in range(c0, c1 + 1):
        cell = ws.cell(row, c)
        cell.fill, cell.font, cell.border = HDR_FILL, HDR_FONT, BOX
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)


def data_sheet(wb, name, cols, rows, fmts=None, formulas=None, widths=None) -> Data:
    """formulas: list of (header, template) appended as live columns; template uses {r} for the row."""
    ws = wb.create_sheet(name)
    formulas = formulas or []
    all_cols = cols + [h for h, _ in formulas]
    ws.append(all_cols)
    for i, row in enumerate(rows, start=2):
        ws.append(list(row) + [t.format(r=i) for _, t in formulas])
    style_header(ws, 1, 1, len(all_cols))
    ws.freeze_panes = "A2"
    ws.auto_filter.ref = f"A1:{get_column_letter(len(all_cols))}{max(len(rows), 1) + 1}"
    fmts = fmts or {}
    for i, c in enumerate(all_cols, start=1):
        L = get_column_letter(i)
        ws.column_dimensions[L].width = (widths or {}).get(c, max(10, min(34, len(c) + 3)))
        if c in fmts:
            for row in ws.iter_rows(min_row=2, max_row=len(rows) + 1, min_col=i, max_col=i):
                row[0].number_format = fmts[c]
    ws.row_dimensions[1].height = 30
    return Data(ws, all_cols, len(rows))


def title(ws, text, sub=None):
    ws["A1"] = text
    ws["A1"].font = TITLE_FONT
    if sub:
        ws["A2"] = sub
        ws["A2"].font = NOTE_FONT
    ws.sheet_view.showGridLines = False


def h2(ws, ref, text):
    ws[ref] = text
    ws[ref].font = H2_FONT


def table(ws, top: int, left: int, headers: list[str], rows: list[list], fmts: list | None = None,
          total: list | None = None) -> tuple[int, int]:
    """Write header + rows (+ optional bold total row). Returns (first data row, last row written)."""
    for j, h in enumerate(headers):
        ws.cell(top, left + j, h)
    style_header(ws, top, left, left + len(headers) - 1)
    ws.row_dimensions[top].height = 32
    r = top + 1
    for row in rows + ([total] if total else []):
        for j, v in enumerate(row):
            cell = ws.cell(r, left + j, v)
            cell.border = BOX
            if fmts and fmts[j]:
                cell.number_format = fmts[j]
            if total is not None and row is total:
                cell.font = TOTAL_FONT
                cell.fill = SUB_FILL
        r += 1
    return top + 1, r - 1


def widths(ws, spec: dict):
    for col, w in spec.items():
        ws.column_dimensions[col].width = w


def kpi(ws, row, label, formula, fmt, note=""):
    ws.cell(row, 2, label).font = Font(bold=True)
    c = ws.cell(row, 3, formula)
    c.number_format, c.font, c.border = fmt, Font(bold=True, size=12, color=NAVY), BOX
    if note:
        ws.cell(row, 4, note).font = NOTE_FONT


def target(ws, ref, label_ref, label, value, fmt):
    ws[label_ref] = label
    ws[label_ref].font = Font(bold=True)
    ws[ref] = value
    ws[ref].number_format, ws[ref].fill, ws[ref].border = fmt, INPUT_FILL, BOX


def _axes(ch):
    """Visible axes, straight lines, one colour per series, title and legend outside the plot."""
    ch.x_axis.delete = False
    ch.y_axis.delete = False
    ch.varyColors = False
    if ch.title is not None:
        ch.title.overlay = False
    for ax in (ch.x_axis, ch.y_axis):
        if ax.title is not None:
            ax.title.overlay = False
    for s in ch.series:
        if isinstance(ch, LineChart):
            s.smooth = False
    if len(ch.series) <= 1:
        ch.legend = None
    else:
        ch.legend.position = "r" if len(ch.series) > 3 else "b"
    return ch


def bar(ws, anchor, ttl, data_ref, cats_ref, ytitle=None, horizontal=False, stacked=False, w=18, h=8.5,
        fmt=None):
    ch = BarChart()
    ch.type = "bar" if horizontal else "col"
    if stacked:
        ch.grouping, ch.overlap = "stacked", 100
    ch.title, ch.width, ch.height = ttl, w, h
    ch.add_data(data_ref, titles_from_data=True)
    ch.set_categories(cats_ref)
    if ytitle:
        ch.y_axis.title = ytitle
    if fmt:
        ch.y_axis.numFmt = fmt
    ws.add_chart(_axes(ch), anchor)


def line(ws, anchor, ttl, data_ref, cats_ref, ytitle=None, w=18, h=8.5):
    ch = LineChart()
    ch.title, ch.width, ch.height = ttl, w, h
    ch.add_data(data_ref, titles_from_data=True)
    ch.set_categories(cats_ref)
    if ytitle:
        ch.y_axis.title = ytitle
    ws.add_chart(_axes(ch), anchor)


def about(ws, row, sources: list[str], generated: str):
    h2(ws, f"B{row}", "About this workbook")
    lines = [
        f"Generated {generated} from warehouse/pharma_sdi.duckdb (opened read-only) by scripts/generate_phase_excel_files.py.",
        "Data_* sheets hold mart rows as values; every other number is a live formula over them (SUM, SUMIFS, "
        "AVERAGEIFS, COUNTIFS, IF), so edits and the yellow target cells recalculate the workbook and its charts.",
        "Source views: " + ", ".join(sources) + ".",
    ]
    for i, text in enumerate(lines, start=1):
        ws.cell(row + i, 2, text).font = NOTE_FONT


def new_book() -> Workbook:
    wb = Workbook()
    wb.remove(wb.active)
    wb.calculation.fullCalcOnLoad = True
    return wb


# ------------------------------------------------------------------ Phase 1
def build_phase1(con, out: Path, generated: str) -> Path:
    wb = new_book()
    summary = wb.create_sheet("Summary")
    hosp_ws = wb.create_sheet("Hospital_Forecast")
    chan_ws = wb.create_sheet("Channel_Margin")
    cold_ws = wb.create_sheet("ColdChain_Velocity")

    cols, rows = query(con, """
        select YearMonth, cast(replace(YearMonth, '-', '') as integer) as YearMonthNum, HospitalName, HospitalType,
               DiseaseCategory, sum(ForecastPacks) as ForecastPacks, sum(ConsumedPacks) as ConsumedPacks,
               sum(DispensedPacks) as DispensedPacks, sum(UnfulfilledPacks) as UnfulfilledPacks,
               sum(abs(ForecastErrorPacks)) as AbsErrorPacks
        from mart.q2_demand_vs_sales group by all order by 1, 3, 5""")
    hd = data_sheet(wb, "Data_HospitalDemand", cols, rows, {c: INT for c in cols[5:]},
                    widths={"HospitalName": 32, "DiseaseCategory": 30})
    cols, rows = query(con, """
        select Year, YearMonth, ChannelGroup, DiseaseCategory, sum(Transactions) as Transactions,
               sum(PacksSold) as PacksSold, sum(NetSalesUSD) as NetSalesUSD, sum(GrossMarginUSD) as GrossMarginUSD
        from mart.q1_sales_trend group by all order by 2, 3, 4""")
    cs = data_sheet(wb, "Data_ChannelSales", cols, rows,
                    {"Transactions": INT, "PacksSold": INT, "NetSalesUSD": USD2, "GrossMarginUSD": USD2},
                    widths={"DiseaseCategory": 30})
    cols, rows = query(con, """
        with s as (select MedicineID, YearMonth, sum(QuantitySoldPacks) as packs, sum(NetSalesAmountUSD) as net,
                          sum(GrossMarginUSD) as gm from mart.v_sales group by 1, 2)
        select s.MedicineID, m.GenericName, m.TherapeuticClass, m.ColdChainFlag,
               m.StorageMinTempC::double || '-' || m.StorageMaxTempC::double || ' C' as StorageRange,
               sum(s.packs) as TotalPacksSold, count(*) as ActiveMonths,
               round(sum(s.packs) / count(*), 2) as AvgMonthlyPacks,
               sum(s.net) as NetSalesUSD, sum(s.gm) as GrossMarginUSD
        from s join dwh.dim_medicine m on m.MedicineID = s.MedicineID and m.CurrentFlag = 'Yes'
        group by all order by AvgMonthlyPacks desc, s.MedicineID""")
    mv = data_sheet(wb, "Data_MedicineVelocity", cols, rows,
                    {"TotalPacksSold": INT, "AvgMonthlyPacks": DEC1, "NetSalesUSD": USD2, "GrossMarginUSD": USD2},
                    widths={"GenericName": 22, "TherapeuticClass": 30})
    velocity_rows = rows
    cols, rows = query(con, """
        select YearMonth, cast(replace(YearMonth, '-', '') as integer) as YearMonthNum, MedicineID, GenericName,
               sum(QuantitySoldPacks) as PacksSold, sum(NetSalesAmountUSD) as NetSalesUSD
        from mart.v_sales where ColdChainFlag = 'Yes' group by all order by 1, 3""")
    cm = data_sheet(wb, "Data_ColdChainMonthly", cols, rows, {"PacksSold": INT, "NetSalesUSD": USD2})
    cold_months = sorted({r[0] for r in rows})
    cols, rows = query(con, "select * from mart.q4_cold_chain_velocity order by VelocityRankDesc")
    data_sheet(wb, "Data_Q4_ColdChain", cols, rows)

    # ---- Hospital_Forecast
    ws = hosp_ws
    title(ws, "Hospital forecast vs actual consumption & unfulfilled demand",
          "Source: mart.q2_demand_vs_sales (hospital x medicine x month). Yellow cells are editable targets.")
    target(ws, "N4", "M4", "Forecast accuracy target", 0.9, PCT)
    target(ws, "N5", "M5", "Unfulfilled tolerance", 0.02, PCT)
    hospitals = [r for r in con.execute(
        "select HospitalName, any_value(HospitalType) from mart.q2_demand_vs_sales group by 1 order by 1").fetchall()]
    h2(ws, "A4", "By hospital")
    body = []
    top = 5
    for i, (name, htype) in enumerate(hospitals):
        r = top + 1 + i
        crit = f"{hd.r('HospitalName')},$A{r}"
        body.append([name, htype,
                     f"=SUMIFS({hd.r('ForecastPacks')},{crit})", f"=SUMIFS({hd.r('ConsumedPacks')},{crit})",
                     f"=SUMIFS({hd.r('DispensedPacks')},{crit})", f"=SUMIFS({hd.r('UnfulfilledPacks')},{crit})",
                     f"=SUMIFS({hd.r('AbsErrorPacks')},{crit})",
                     f"=IF(D{r}=0,0,1-G{r}/D{r})", f"=IF(D{r}=0,0,(C{r}-D{r})/D{r})", f"=IF(D{r}=0,0,F{r}/D{r})",
                     f'=IF(H{r}<$N$4,"Review forecast",IF(J{r}>$N$5,"Unmet demand risk","On track"))'])
    tr = top + 1 + len(hospitals)
    total = ["Total", "", *[f"=SUM({c}{top + 1}:{c}{tr - 1})" for c in "CDEFG"],
             f"=IF(D{tr}=0,0,1-G{tr}/D{tr})", f"=IF(D{tr}=0,0,(C{tr}-D{tr})/D{tr})", f"=IF(D{tr}=0,0,F{tr}/D{tr})",
             f'=IF(H{tr}<$N$4,"Review forecast",IF(J{tr}>$N$5,"Unmet demand risk","On track"))']
    hdr = ["Hospital", "Type", "Forecast packs", "Consumed packs", "Dispensed packs", "Unfulfilled packs",
           "Abs forecast error", "Forecast accuracy", "Forecast bias", "Unfulfilled % of consumption", "Status"]
    f = [None, None, INT, INT, INT, INT, INT, PCT, PCT, PCT, None]
    h_first, h_last = table(ws, top, 1, hdr, body, f, total)
    ws.conditional_formatting.add(f"K{h_first}:K{h_last}", FormulaRule(
        formula=[f'K{h_first}<>"On track"'], fill=PatternFill("solid", fgColor="F8CBAD")))
    ws.conditional_formatting.add(f"H{h_first}:H{h_last - 1}", DataBarRule(
        start_type="num", start_value=0, end_type="num", end_value=1, color="5B9BD5"))

    mtop = h_last + 3
    h2(ws, f"A{mtop - 1}", "Monthly trend (all hospitals)")
    months = sorted({r[0] for r in con.execute("select distinct YearMonth from mart.q2_demand_vs_sales").fetchall()})
    body = []
    for i, m in enumerate(months):
        r = mtop + 1 + i
        crit = f"{hd.r('YearMonth')},$A{r}"
        body.append([m, f"=SUMIFS({hd.r('ForecastPacks')},{crit})", f"=SUMIFS({hd.r('ConsumedPacks')},{crit})",
                     f"=SUMIFS({hd.r('DispensedPacks')},{crit})", f"=SUMIFS({hd.r('UnfulfilledPacks')},{crit})",
                     f"=IF(C{r}=0,0,1-SUMIFS({hd.r('AbsErrorPacks')},{crit})/C{r})"])
    m_first, m_last = table(ws, mtop, 1, ["Month", "Forecast packs", "Consumed packs", "Dispensed packs",
                                          "Unfulfilled packs", "Forecast accuracy"],
                            body, [None, INT, INT, INT, INT, PCT])

    dtop = m_last + 3
    h2(ws, f"A{dtop - 1}", "By disease category")
    diseases = sorted({r[0] for r in con.execute("select distinct DiseaseCategory from mart.q2_demand_vs_sales").fetchall()})
    body = []
    for i, d in enumerate(diseases):
        r = dtop + 1 + i
        crit = f"{hd.r('DiseaseCategory')},$A{r}"
        body.append([d, f"=SUMIFS({hd.r('ForecastPacks')},{crit})", f"=SUMIFS({hd.r('ConsumedPacks')},{crit})",
                     f"=SUMIFS({hd.r('UnfulfilledPacks')},{crit})", f"=IF(C{r}=0,0,D{r}/C{r})",
                     f"=COUNTIFS({hd.r('DiseaseCategory')},$A{r},{hd.r('UnfulfilledPacks')},\">0\")"])
    table(ws, dtop, 1, ["Disease category", "Forecast packs", "Consumed packs", "Unfulfilled packs",
                        "Unfulfilled %", "Hospital-months with unmet demand"], body, [None, INT, INT, INT, PCT, INT])
    widths(ws, {"A": 34, "B": 20, "K": 20, "M": 26, "N": 10})
    for c in "CDEFGHIJ":
        ws.column_dimensions[c].width = 14
    line(ws, "M8", "Forecast vs consumed packs per month",
         Reference(ws, min_col=2, max_col=3, min_row=mtop, max_row=m_last),
         Reference(ws, min_col=1, min_row=m_first, max_row=m_last), "Packs", w=22)
    bar(ws, "M26", "Unfulfilled packs by hospital", Reference(ws, min_col=6, min_row=top, max_row=h_last - 1),
        Reference(ws, min_col=1, min_row=h_first, max_row=h_last - 1), horizontal=True, w=22, h=11)

    # ---- Channel_Margin
    ws = chan_ws
    title(ws, "Channel revenue & gross margin split", "Source: mart.q1_sales_trend (net of discounts, ex. tax).")
    channels = [r[0] for r in con.execute(
        "select ChannelGroup from mart.q1_sales_trend group by 1 order by sum(NetSalesUSD) desc").fetchall()]
    top = 5
    h2(ws, "A4", "Channel split")
    body = []
    tr = top + 1 + len(channels)
    for i, ch in enumerate(channels):
        r = top + 1 + i
        crit = f"{cs.r('ChannelGroup')},$A{r}"
        body.append([ch, f"=SUMIFS({cs.r('Transactions')},{crit})", f"=SUMIFS({cs.r('PacksSold')},{crit})",
                     f"=SUMIFS({cs.r('NetSalesUSD')},{crit})", f"=SUMIFS({cs.r('GrossMarginUSD')},{crit})",
                     f"=IF(D{r}=0,0,E{r}/D{r})", f"=IF($D${tr}=0,0,D{r}/$D${tr})",
                     f"=IF(C{r}=0,0,D{r}/C{r})", f"=IF(C{r}=0,0,E{r}/C{r})"])
    total = ["Total", *[f"=SUM({c}{top + 1}:{c}{tr - 1})" for c in "BCDE"], f"=IF(D{tr}=0,0,E{tr}/D{tr})",
             f"=IF($D${tr}=0,0,D{tr}/$D${tr})", f"=IF(C{tr}=0,0,D{tr}/C{tr})", f"=IF(C{tr}=0,0,E{tr}/C{tr})"]
    c_first, c_last = table(ws, top, 1, ["Channel", "Transactions", "Packs sold", "Net sales", "Gross margin",
                                         "Gross margin %", "Revenue share", "Net sales / pack", "Margin / pack"],
                            body, [None, INT, INT, USD, USD, PCT, PCT, USD2, USD2], total)
    years = sorted({r[0] for r in con.execute("select distinct Year from mart.q1_sales_trend").fetchall()})
    ytop = c_last + 3
    h2(ws, f"A{ytop - 1}", "Net sales by year and channel")
    body = []
    for i, y in enumerate(years):
        r = ytop + 1 + i
        body.append([y, *[f"=SUMIFS({cs.r('NetSalesUSD')},{cs.r('Year')},$A{r},{cs.r('ChannelGroup')},{get_column_letter(2 + j)}${ytop})"
                          for j in range(len(channels))],
                     f"=SUM(B{r}:{get_column_letter(1 + len(channels))}{r})"])
    y_first, y_last = table(ws, ytop, 1, ["Year", *channels, "Total"], body, [None] + [USD] * (len(channels) + 1))
    gtop = y_last + 3
    h2(ws, f"A{gtop - 1}", "Gross margin % by year and channel")
    body = []
    for i, y in enumerate(years):
        r = gtop + 1 + i
        cells = []
        for j in range(len(channels)):
            hdr_ref = f"{get_column_letter(2 + j)}${gtop}"
            net = f"SUMIFS({cs.r('NetSalesUSD')},{cs.r('Year')},$A{r},{cs.r('ChannelGroup')},{hdr_ref})"
            gm = f"SUMIFS({cs.r('GrossMarginUSD')},{cs.r('Year')},$A{r},{cs.r('ChannelGroup')},{hdr_ref})"
            cells.append(f"=IF({net}=0,0,{gm}/{net})")
        body.append([y, *cells])
    table(ws, gtop, 1, ["Year", *channels], body, [None] + [PCT] * len(channels))
    dtop = gtop + len(years) + 3
    h2(ws, f"A{dtop - 1}", "Disease category: net sales by channel and blended margin")
    diseases = sorted({r[0] for r in con.execute("select distinct DiseaseCategory from mart.q1_sales_trend").fetchall()})
    body = []
    nl = get_column_letter(1 + len(channels))
    tl = get_column_letter(2 + len(channels))
    for i, d in enumerate(diseases):
        r = dtop + 1 + i
        body.append([d, *[f"=SUMIFS({cs.r('NetSalesUSD')},{cs.r('DiseaseCategory')},$A{r},{cs.r('ChannelGroup')},{get_column_letter(2 + j)}${dtop})"
                          for j in range(len(channels))],
                     f"=SUM(B{r}:{nl}{r})",
                     f"=IF({tl}{r}=0,0,SUMIFS({cs.r('GrossMarginUSD')},{cs.r('DiseaseCategory')},$A{r})/{tl}{r})"])
    table(ws, dtop, 1, ["Disease category", *channels, "Total", "Gross margin %"], body,
          [None] + [USD] * (len(channels) + 1) + [PCT])
    widths(ws, {"A": 34, **{get_column_letter(i): 16 for i in range(2, 10)}})
    pie = PieChart()
    pie.title, pie.width, pie.height = "Revenue split by channel", 13, 8
    pie.add_data(Reference(ws, min_col=4, min_row=top, max_row=c_last - 1), titles_from_data=True)
    pie.set_categories(Reference(ws, min_col=1, min_row=c_first, max_row=c_last - 1))
    pie.title.overlay = False
    pie.legend.position = "r"
    pie.dataLabels = DataLabelList()
    pie.dataLabels.showPercent = True
    for attr in ("showVal", "showSerName", "showCatName", "showLegendKey"):
        setattr(pie.dataLabels, attr, False)
    ws.add_chart(pie, "K4")
    bar(ws, "K21", "Net sales by year and channel",
        Reference(ws, min_col=2, max_col=1 + len(channels), min_row=ytop, max_row=y_last),
        Reference(ws, min_col=1, min_row=y_first, max_row=y_last), "USD", w=16)
    bar(ws, "K38", "Gross margin % by channel", Reference(ws, min_col=6, min_row=top, max_row=c_last - 1),
        Reference(ws, min_col=1, min_row=c_first, max_row=c_last - 1), fmt="0%", w=16)

    # ---- ColdChain_Velocity
    ws = cold_ws
    title(ws, "Top fast / slow cold-chain medicines (2-8 C)",
          "Velocity = average packs sold per active month (mart.v_sales). Portfolio rank is among all medicines.")
    target(ws, "M4", "L4", "Recent window starts (YYYYMM)", int(cold_months[-6].replace("-", "")) if len(cold_months) >= 6 else 0, "0")
    cold = [r for r in velocity_rows if r[3] == "Yes"]
    top = 5
    h2(ws, "A4", "Cold-chain medicines ranked by velocity")
    body = []
    n_all = f"COUNT({mv.r('AvgMonthlyPacks')})"
    last = top + len(cold)
    for i, r0 in enumerate(cold):
        r = top + 1 + i
        crit = f"{cm.r('MedicineID')},$A{r}"
        body.append([r0[0], r0[1], r0[4],
                     f"=SUMIFS({cm.r('PacksSold')},{crit})",
                     f"=COUNTIFS({crit},{cm.r('PacksSold')},\">0\")",
                     f"=IF(E{r}=0,0,D{r}/E{r})",
                     f"=IF(COUNTIFS({crit},{cm.r('YearMonthNum')},\">=\"&$M$4)=0,0,AVERAGEIFS({cm.r('PacksSold')},{crit},{cm.r('YearMonthNum')},\">=\"&$M$4))",
                     f"=IF(F{r}=0,0,G{r}/F{r}-1)",
                     f"=COUNTIF($F${top + 1}:$F${last},\">\"&F{r})+1",
                     f"=COUNTIF({mv.r('AvgMonthlyPacks')},\">\"&F{r})+1",
                     f'=IF(I{r}=1,"Fastest cold-chain",IF(I{r}=COUNT($F${top + 1}:$F${last}),"Slowest cold-chain","Mid cold-chain"))',
                     f'=IF(J{r}<=ROUND({n_all}/4,0),"Fast-moving (top quartile)",IF(J{r}>ROUND({n_all}*3/4,0),"Slow-moving (bottom quartile)","Steady"))',
                     f"=SUMIFS({cm.r('NetSalesUSD')},{crit})",
                     f"=IF(M{r}=0,0,SUMIFS({mv.r('GrossMarginUSD')},{mv.r('MedicineID')},$A{r})/SUMIFS({mv.r('NetSalesUSD')},{mv.r('MedicineID')},$A{r}))"])
    k_first, k_last = table(ws, top, 1, ["Medicine", "Generic name", "Storage", "Packs sold", "Active months",
                                         "Avg monthly packs", "Recent avg monthly packs", "Recent trend",
                                         "Cold-chain rank", "Portfolio rank", "Cold-chain tier",
                                         "Portfolio position", "Net sales", "Gross margin %"],
                            body, [None, None, None, INT, INT, DEC1, DEC1, PCT, INT, INT, None, None, USD, PCT])
    ttop = k_last + 3
    h2(ws, f"A{ttop - 1}", "Monthly packs sold per cold-chain medicine")
    body = []
    for i, m in enumerate(cold_months):
        r = ttop + 1 + i
        body.append([m, *[f"=SUMIFS({cm.r('PacksSold')},{cm.r('YearMonth')},$A{r},{cm.r('MedicineID')},{get_column_letter(2 + j)}${ttop})"
                          for j in range(len(cold))]])
    t_first, t_last = table(ws, ttop, 1, ["Month", *[c[0] for c in cold]], body, [None] + [INT] * len(cold))
    ptop = 5
    h2(ws, "P4", "Portfolio context: fastest and slowest 10 medicines")
    body = []
    n = len(velocity_rows)
    picks = list(range(min(10, n))) + list(range(max(n - 10, 10), n))
    for k, idx in enumerate(picks):
        dr = idx + 2
        body.append(["Fastest" if k < 10 else "Slowest", f"={mv.cell('MedicineID', idx + 1)}",
                     f"={mv.cell('GenericName', idx + 1)}", f"={mv.cell('ColdChainFlag', idx + 1)}",
                     f"={mv.cell('AvgMonthlyPacks', idx + 1)}"])
    p_first, p_last = table(ws, ptop, 16, ["Group", "Medicine", "Generic name", "Cold chain", "Avg monthly packs"],
                            body, [None, None, None, None, DEC1])
    ws.conditional_formatting.add(f"P{p_first}:T{p_last}", FormulaRule(
        formula=[f'$S{p_first}="Yes"'], fill=PatternFill("solid", fgColor="DDEBF7"), font=Font(bold=True)))
    widths(ws, {"A": 12, "B": 18, "C": 12, "K": 18, "L": 28, "P": 10, "Q": 11, "R": 20, "S": 10, "T": 12})
    bar(ws, "A" + str(t_last + 3), "Average monthly packs: cold-chain medicines",
        Reference(ws, min_col=6, max_col=7, min_row=top, max_row=k_last),
        Reference(ws, min_col=2, min_row=k_first, max_row=k_last), "Packs / month", w=16)
    line(ws, "J" + str(t_last + 3), "Cold-chain packs sold per month",
         Reference(ws, min_col=2, max_col=1 + len(cold), min_row=ttop, max_row=t_last),
         Reference(ws, min_col=1, min_row=t_first, max_row=t_last), "Packs", w=20)

    # ---- Summary
    ws = summary
    title(ws, "Phase 1 - Sales & Demand Intelligence mart", f"Generated {generated}")
    hs = "Hospital_Forecast"
    kpis = [
        ("Hospital forecast packs", f"=SUM({hd.r('ForecastPacks')})", INT, ""),
        ("Hospital consumed packs", f"=SUM({hd.r('ConsumedPacks')})", INT, ""),
        ("Unfulfilled hospital demand (packs)", f"=SUM({hd.r('UnfulfilledPacks')})", INT, ""),
        ("Forecast accuracy (1 - WAPE)", f"=IF(C5=0,0,1-SUM({hd.r('AbsErrorPacks')})/C5)", PCT, "weighted absolute % error vs consumption"),
        ("Unfulfilled % of consumption", "=IF(C5=0,0,C6/C5)", PCT, ""),
        ("Hospitals flagged for review", f'=COUNTIFS({hs}!K{h_first}:K{h_last - 1},"<>On track")', INT, "see Hospital_Forecast"),
        ("Net sales (all channels)", f"=SUM({cs.r('NetSalesUSD')})", USD, ""),
        ("Gross margin", f"=SUM({cs.r('GrossMarginUSD')})", USD, ""),
        ("Gross margin %", "=IF(C10=0,0,C11/C10)", PCT, ""),
        ("Largest channel revenue share", f"=MAX(Channel_Margin!G{c_first}:G{c_last - 1})", PCT, ""),
        ("Cold-chain medicines tracked", f'=COUNTIFS({mv.r("ColdChainFlag")},"Yes")', INT, ""),
        ("Fastest cold-chain medicine (avg packs / month)", f"=MAX(ColdChain_Velocity!F{k_first}:F{k_last})", DEC1, ""),
        ("Slowest cold-chain medicine (avg packs / month)", f"=MIN(ColdChain_Velocity!F{k_first}:F{k_last})", DEC1, ""),
    ]
    h2(ws, "B3", "Key indicators")
    for i, (label, fml, fmt, note) in enumerate(kpis):
        kpi(ws, 4 + i, label, fml, fmt, note)
    widths(ws, {"A": 3, "B": 46, "C": 18, "D": 50})
    about(ws, 4 + len(kpis) + 2, ["mart.q2_demand_vs_sales", "mart.q1_sales_trend", "mart.v_sales",
                                  "mart.q4_cold_chain_velocity"], generated)
    path = out / "Phase1_SDI_Mart.xlsx"
    wb.save(path)
    return path


# ------------------------------------------------------------------ Phase 2
def build_phase2(con, out: Path, generated: str) -> Path:
    wb = new_book()
    summary = wb.create_sheet("Summary")
    stock_ws = wb.create_sheet("Stock_Monitor")
    exp_ws = wb.create_sheet("Expiry_Risk_Matrix")
    fefo_ws = wb.create_sheet("FEFO_Compliance")
    wh_sql = f"""(select w.WarehouseID, w.WarehouseName, {REGION_SQL.format(s='l.State')} as Region
                  from dwh.dim_warehouse w left join dwh.dim_location l on l.LocationKey = w.LocationKey
                  where w.WarehouseKey <> -1)"""
    cols, rows = query(con, f"""
        select w.Region, s.WarehouseID, w.WarehouseName, s.MedicineID, m.GenericName, m.TherapeuticClass,
               s.ClosingQuantityPacks, s.AvgDailyOutflow, s.DaysOfCover, s.InTransitPacks, s.Status,
               m.WholesalePriceUSD as UnitWholesaleUSD
        from mart.p2_stockout_overstock_monitor s
        left join {wh_sql} w on w.WarehouseID = s.WarehouseID
        left join dwh.dim_medicine m on m.MedicineID = s.MedicineID and m.CurrentFlag = 'Yes'
        order by 1, 2, 4""")
    sm = data_sheet(wb, "Data_StockMonitor", cols, rows,
                    {"ClosingQuantityPacks": INT, "AvgDailyOutflow": DEC2, "DaysOfCover": DEC1,
                     "InTransitPacks": INT, "UnitWholesaleUSD": USD2, "StockValueUSD": USD},
                    formulas=[("StockValueUSD", "=G{r}*L{r}")],
                    widths={"WarehouseName": 30, "TherapeuticClass": 28})
    cols, rows = query(con, f"""
        select w.Region, e.WarehouseID, w.WarehouseName, e.MedicineID, m.GenericName, m.TherapeuticClass,
               e.SnapshotDate, e.DaysRemainingShelfLife, e.ShelfLifeBucket, e.FinancialAtRiskUSD,
               e.ProductionBatchID, e.BatchExpiryDate, e.ClosingQuantityPacks, e.StockValueUSD
        from mart.p2_near_expiry_matrix e
        left join {wh_sql} w on w.WarehouseID = e.WarehouseID
        left join dwh.dim_medicine m on m.MedicineID = e.MedicineID and m.CurrentFlag = 'Yes'
        order by 1, 2, 8""")
    ne = data_sheet(wb, "Data_NearExpiry", cols, rows,
                    {"SnapshotDate": "yyyy-mm-dd", "DaysRemainingShelfLife": INT, "FinancialAtRiskUSD": USD2,
                     "BatchExpiryDate": "yyyy-mm-dd", "ClosingQuantityPacks": INT, "StockValueUSD": USD2},
                    widths={"WarehouseName": 30, "TherapeuticClass": 28, "ShelfLifeBucket": 20})
    cols, rows = query(con, f"""
        select w.Region, f.WarehouseID, w.WarehouseName, f.MedicineID, m.GenericName, f.SnapshotDate,
               f.DispatchEventCount, f.ViolationCount, f.FEFOCompliancePct, f.FEFOFlag,
               f.AllDispatchCount, f.WMSFlaggedCount
        from mart.p2_fefo_compliance f
        left join {wh_sql} w on w.WarehouseID = f.WarehouseID
        left join dwh.dim_medicine m on m.MedicineID = f.MedicineID and m.CurrentFlag = 'Yes'
        order by 1, 2, 4""")
    fe = data_sheet(wb, "Data_FEFO", cols, rows,
                    {"SnapshotDate": "yyyy-mm-dd", "DispatchEventCount": INT, "ViolationCount": INT,
                     "FEFOCompliancePct": DEC2, "AllDispatchCount": INT, "WMSFlaggedCount": INT}, widths={"WarehouseName": 30})
    warehouses = con.execute(f"select Region, WarehouseID, WarehouseName from {wh_sql} order by 1, 2").fetchall()
    regions = sorted({w[0] for w in warehouses})
    statuses = ["Stockout", "Critical Low", "Optimal", "Overstock"]

    # ---- Stock_Monitor
    ws = stock_ws
    title(ws, "Regional warehouse stockout vs overstock monitor",
          "Source: mart.p2_stockout_overstock_monitor (all open lots per warehouse x medicine, as of the last snapshot date).")
    target(ws, "R4", "Q4", "Stockout alert threshold", 0.5, PCT)
    top = 5
    h2(ws, "A4", "By warehouse")
    hdr = ["Region", "Warehouse", "Name", *statuses, "Positions", "Stockout %", "Overstock %", "Closing packs",
           "Stock value", "Avg days of cover", "In-transit packs", "Balance signal"]
    body = []
    for i, (reg, wid, name) in enumerate(warehouses):
        r = top + 1 + i
        crit = f"{sm.r('WarehouseID')},$B{r}"
        body.append([reg, wid, name,
                     *[f'=COUNTIFS({crit},{sm.r("Status")},"{s}")' for s in statuses],
                     f"=SUM(D{r}:G{r})", f"=IF(H{r}=0,0,D{r}/H{r})", f"=IF(H{r}=0,0,G{r}/H{r})",
                     f"=SUMIFS({sm.r('ClosingQuantityPacks')},{crit})", f"=SUMIFS({sm.r('StockValueUSD')},{crit})",
                     f'=IF(COUNTIFS({crit},{sm.r("DaysOfCover")},"<>")=0,0,AVERAGEIFS({sm.r("DaysOfCover")},{crit}))',
                     f"=SUMIFS({sm.r('InTransitPacks')},{crit})",
                     f'=IF(I{r}>=$R$4,"Stockout alert",IF(I{r}>J{r},"Stockout-led",IF(J{r}>I{r},"Overstock-led","Balanced")))'])
    fmts = [None, None, None, INT, INT, INT, INT, INT, PCT, PCT, INT, USD, DEC1, INT, None]
    tr = top + 1 + len(warehouses)
    total = ["Total", "", "", *[f"=SUM({c}{top + 1}:{c}{tr - 1})" for c in "DEFGH"],
             f"=IF(H{tr}=0,0,D{tr}/H{tr})", f"=IF(H{tr}=0,0,G{tr}/H{tr})", f"=SUM(K{top + 1}:K{tr - 1})",
             f"=SUM(L{top + 1}:L{tr - 1})",
             f'=IF(COUNTIFS({sm.r("DaysOfCover")},"<>")=0,0,AVERAGE({sm.r("DaysOfCover")}))',
             f"=SUM(N{top + 1}:N{tr - 1})", ""]
    w_first, w_last = table(ws, top, 1, hdr, body, fmts, total)
    ws.conditional_formatting.add(f"O{w_first}:O{w_last - 1}", FormulaRule(
        formula=[f'O{w_first}="Stockout alert"'], fill=PatternFill("solid", fgColor="F8CBAD")))
    rtop = w_last + 3
    h2(ws, f"A{rtop - 1}", "By region")
    body = []
    for i, reg in enumerate(regions):
        r = rtop + 1 + i
        crit = f"{sm.r('Region')},$A{r}"
        body.append([reg, *[f'=COUNTIFS({crit},{sm.r("Status")},"{s}")' for s in statuses],
                     f"=SUM(B{r}:E{r})", f"=IF(F{r}=0,0,B{r}/F{r})", f"=IF(F{r}=0,0,E{r}/F{r})",
                     f"=SUMIFS({sm.r('StockValueUSD')},{crit})",
                     f'=IF(COUNTIFS({crit},{sm.r("DaysOfCover")},"<>")=0,0,AVERAGEIFS({sm.r("DaysOfCover")},{crit}))'])
    r_first, r_last = table(ws, rtop, 1, ["Region", *statuses, "Positions", "Stockout %", "Overstock %",
                                          "Stock value", "Avg days of cover"],
                            body, [None, INT, INT, INT, INT, INT, PCT, PCT, USD, DEC1])
    widths(ws, {"A": 12, "B": 11, "C": 30, "O": 16, "Q": 24, "R": 10})
    for c in "DEFGHIJKLMN":
        ws.column_dimensions[c].width = 12
    bar(ws, f"A{r_last + 3}", "Stock status positions by warehouse",
        Reference(ws, min_col=4, max_col=7, min_row=top, max_row=w_last - 1),
        Reference(ws, min_col=3, min_row=w_first, max_row=w_last - 1), "Positions", horizontal=True,
        stacked=True, w=20, h=9)
    bar(ws, f"I{r_last + 3}", "Stockout % vs overstock % by region",
        Reference(ws, min_col=7, max_col=8, min_row=rtop, max_row=r_last),
        Reference(ws, min_col=1, min_row=r_first, max_row=r_last), fmt="0%", w=16, h=9)

    # ---- Expiry_Risk_Matrix
    ws = exp_ws
    title(ws, "30 / 60 / 90-day near-expiry risk matrix with financial value at risk",
          "Days of shelf life left per stocked batch on the last snapshot date (mart.p2_near_expiry_matrix). "
          "Bucket limits in yellow are editable.")
    for ref, lab, v in (("C4", "B4", 30), ("D4", "B4", 60), ("E4", "B4", 90)):
        ws[ref] = v
        ws[ref].fill, ws[ref].border, ws[ref].number_format = INPUT_FILL, BOX, "0"
    ws["B4"] = "Bucket upper limits (days)"
    ws["B4"].font = Font(bold=True)
    dcol, vcol, wcol = ne.r("DaysRemainingShelfLife"), ne.r("StockValueUSD"), ne.r("WarehouseID")

    def bucket_formula(fn, value_rng, key_rng, key_ref, b):
        crit = f"{key_rng},{key_ref}," if key_rng else ""
        if b == 0:
            cond = f'{dcol},"<=0"'
        elif b == 1:
            cond = f'{dcol},">0",{dcol},"<="&$C$4'
        elif b == 2:
            cond = f'{dcol},">"&$C$4,{dcol},"<="&$D$4'
        elif b == 3:
            cond = f'{dcol},">"&$D$4,{dcol},"<="&$E$4'
        else:
            cond = f'{dcol},">"&$E$4'
        return f"={fn}({value_rng + ',' if value_rng else ''}{crit}{cond})"

    bucket_hdr = ['Expired (<=0d)', '="1-"&$C$4&"d"', '=$C$4+1&"-"&$D$4&"d"', '=$D$4+1&"-"&$E$4&"d"', '=">"&$E$4&"d"']
    top = 7
    h2(ws, f"A{top - 1}", "Financial value at risk (USD) by warehouse and days to expiry")
    body = []
    for i, (reg, wid, name) in enumerate(warehouses):
        r = top + 1 + i
        body.append([wid, name, *[bucket_formula("SUMIFS", vcol, wcol, f"$A{r}", b) for b in range(5)],
                     f"=SUM(C{r}:F{r})", f"=SUM(C{r}:G{r})", f"=IF(I{r}=0,0,H{r}/I{r})"])
    tr = top + 1 + len(warehouses)
    total = ["Total", "", *[f"=SUM({c}{top + 1}:{c}{tr - 1})" for c in "CDEFGHI"], f"=IF(I{tr}=0,0,H{tr}/I{tr})"]
    v_first, v_last = table(ws, top, 1, ["Warehouse", "Name", *bucket_hdr, "Value at risk (<= 90d incl. expired)",
                                         "Total inventory value", "% of value at risk"],
                            body, [None, None, USD, USD, USD, USD, USD, USD, USD, PCT], total)
    ws.conditional_formatting.add(f"C{v_first}:F{v_last - 1}", ColorScaleRule(
        start_type="min", start_color="FFFFFF", mid_type="percentile", mid_value=50, mid_color="FFD966",
        end_type="max", end_color="C00000"))
    ctop = v_last + 3
    h2(ws, f"A{ctop - 1}", "Stocked batches (warehouse x medicine x batch) by days to expiry")
    body = []
    for i, (reg, wid, name) in enumerate(warehouses):
        r = ctop + 1 + i
        body.append([wid, name, *[bucket_formula("COUNTIFS", "", wcol, f"$A{r}", b) for b in range(5)],
                     f"=SUM(C{r}:F{r})", f"=SUM(C{r}:G{r})"])
    tr = ctop + 1 + len(warehouses)
    total = ["Total", "", *[f"=SUM({c}{ctop + 1}:{c}{tr - 1})" for c in "CDEFGHI"]]
    n_first, n_last = table(ws, ctop, 1, ["Warehouse", "Name", *bucket_hdr, "Batches at risk", "All batches"],
                            body, [None, None] + [INT] * 7, total)
    ws.conditional_formatting.add(f"C{n_first}:F{n_last - 1}", ColorScaleRule(
        start_type="min", start_color="FFFFFF", end_type="max", end_color="F4B183"))
    gtop = n_last + 3
    h2(ws, f"A{gtop - 1}", "Value at risk by region")
    body = []
    for i, reg in enumerate(regions):
        r = gtop + 1 + i
        body.append([reg, "", *[bucket_formula("SUMIFS", vcol, ne.r("Region"), f"$A{r}", b) for b in range(5)],
                     f"=SUM(C{r}:F{r})"])
    g_first, g_last = table(ws, gtop, 1, ["Region", "", *bucket_hdr, "Value at risk"], body,
                            [None, None] + [USD] * 6)
    widths(ws, {"A": 12, "B": 30, "C": 14, "D": 14, "E": 14, "F": 14, "G": 16, "H": 18, "I": 16, "J": 12})
    bar(ws, "L6", "Value at risk by warehouse (expired + 1-90 days)",
        Reference(ws, min_col=3, max_col=6, min_row=top, max_row=v_last - 1),
        Reference(ws, min_col=2, min_row=v_first, max_row=v_last - 1), "USD", horizontal=True, stacked=True,
        w=20, h=10)

    # ---- FEFO_Compliance
    ws = fefo_ws
    title(ws, "FEFO compliance score per warehouse",
          "Score = 1 - violations / dispatches made while at least two unexpired batches were in stock. Violation: "
          "a batch expiring earlier still had stock at the end of the day. Full history. Source: mart.p2_fefo_compliance.")
    target(ws, "N4", "M4", "Compliance target", 0.98, PCT)
    target(ws, "N5", "M5", "Monitor floor", 0.95, PCT)
    top = 5
    h2(ws, "A4", "By warehouse")
    body = []
    last = top + len(warehouses)
    for i, (reg, wid, name) in enumerate(warehouses):
        r = top + 1 + i
        crit = f"{fe.r('WarehouseID')},$B{r}"
        body.append([reg, wid, name, f"=SUMIFS({fe.r('DispatchEventCount')},{crit})",
                     f"=SUMIFS({fe.r('ViolationCount')},{crit})", f"=IF(D{r}=0,1,1-E{r}/D{r})",
                     f"=COUNTIFS({crit})", f'=COUNTIFS({crit},{fe.r("FEFOFlag")},"FAIL")',
                     f"=COUNTIF($F${top + 1}:$F${last},\">\"&F{r})+1", f"=F{r}-$N$4",
                     f'=IF(F{r}>=$N$4,"A - Compliant",IF(F{r}>=$N$5,"B - Monitor","C - Corrective action"))'])
    tr = last + 1
    total = ["Network", "", "", f"=SUM(D{top + 1}:D{last})", f"=SUM(E{top + 1}:E{last})",
             f"=IF(D{tr}=0,1,1-E{tr}/D{tr})", f"=SUM(G{top + 1}:G{last})", f"=SUM(H{top + 1}:H{last})", "",
             f"=F{tr}-$N$4", f'=IF(F{tr}>=$N$4,"A - Compliant",IF(F{tr}>=$N$5,"B - Monitor","C - Corrective action"))']
    f_first, f_last = table(ws, top, 1, ["Region", "Warehouse", "Name", "Dispatches with a batch choice", "FEFO violations",
                                         "Compliance score", "Positions audited", "Positions failing", "Rank",
                                         "Gap to target", "Grade"],
                            body, [None, None, None, INT, INT, PCT, INT, INT, INT, '+0.0%;-0.0%;0.0%', None], total)
    ws.conditional_formatting.add(f"F{f_first}:F{f_last}", CellIsRule(
        operator="lessThan", formula=["$N$5"], fill=PatternFill("solid", fgColor="F8CBAD")))
    ws.conditional_formatting.add(f"F{f_first}:F{f_last}", CellIsRule(
        operator="greaterThanOrEqual", formula=["$N$4"], fill=PatternFill("solid", fgColor="C6EFCE")))
    rtop = f_last + 3
    h2(ws, f"A{rtop - 1}", "By region")
    body = []
    for i, reg in enumerate(regions):
        r = rtop + 1 + i
        crit = f"{fe.r('Region')},$A{r}"
        body.append([reg, f"=SUMIFS({fe.r('DispatchEventCount')},{crit})", f"=SUMIFS({fe.r('ViolationCount')},{crit})",
                     f"=IF(B{r}=0,1,1-C{r}/B{r})",
                     f'=IF(COUNTIFS({crit},{fe.r("DispatchEventCount")},">0")=0,0,AVERAGEIFS({fe.r("FEFOCompliancePct")},{crit})/100)'])
    table(ws, rtop, 1, ["Region", "Dispatch events", "FEFO violations", "Compliance score",
                        "Avg position score"], body, [None, INT, INT, PCT, PCT])
    widths(ws, {"A": 12, "B": 11, "C": 30, "K": 22, "M": 20, "N": 10})
    for c in "DEFGHIJ":
        ws.column_dimensions[c].width = 13
    bar(ws, "M8", "FEFO compliance score by warehouse", Reference(ws, min_col=6, min_row=top, max_row=last),
        Reference(ws, min_col=3, min_row=f_first, max_row=last), fmt="0%", horizontal=True, w=18, h=9)

    # ---- Summary
    ws = summary
    title(ws, "Phase 2 - Inventory, Expiry & Replenishment mart", f"Generated {generated}")
    h2(ws, "B3", "Key indicators")
    kpis = [
        ("Warehouse x medicine positions", f"=COUNTA({sm.r('Status')})", INT, ""),
        ("Stockout positions", f'=COUNTIFS({sm.r("Status")},"Stockout")', INT, ""),
        ("Critical-low positions", f'=COUNTIFS({sm.r("Status")},"Critical Low")', INT, ""),
        ("Overstock positions", f'=COUNTIFS({sm.r("Status")},"Overstock")', INT, ""),
        ("Stockout rate", "=IF(C4=0,0,C5/C4)", PCT, ""),
        ("Inventory value on hand", f"=SUM({sm.r('StockValueUSD')})", USD, "closing packs x wholesale price"),
        ("Value at risk, expired + within 90 days", f"=Expiry_Risk_Matrix!H{v_last}", USD, "bucket limits editable"),
        ("Value at risk, within 30 days", f"=Expiry_Risk_Matrix!D{v_last}", USD, ""),
        ("Network FEFO compliance score", f"=FEFO_Compliance!F{f_last}", PCT, ""),
        ("Warehouses below FEFO target", f'=COUNTIFS(FEFO_Compliance!F{f_first}:F{f_last - 1},"<"&FEFO_Compliance!N4)', INT, ""),
    ]
    for i, (label, fml, fmt, note) in enumerate(kpis):
        kpi(ws, 4 + i, label, fml, fmt, note)
    widths(ws, {"A": 3, "B": 44, "C": 18, "D": 40})
    about(ws, 4 + len(kpis) + 2, ["mart.p2_stockout_overstock_monitor", "mart.p2_near_expiry_matrix",
                                  "mart.p2_fefo_compliance"], generated)
    path = out / "Phase2_Inventory_Expiry_Mart.xlsx"
    wb.save(path)
    return path


# ------------------------------------------------------------------ Phase 3
def build_phase3(con, out: Path, generated: str) -> Path:
    wb = new_book()
    summary = wb.create_sheet("Summary")
    exc_ws = wb.create_sheet("Excursion_Summary")
    heat_ws = wb.create_sheet("Thermal_Heatmap")
    log_placeholder = "Hourly_Exposure_Log"
    otif_ws = wb.create_sheet("Carrier_OTIF")

    cols, rows = query(con, "select * from mart.p3_excursion_summary order by LocationType desc, LocationGroup, Location")
    ex = data_sheet(wb, "Data_Excursions", cols, rows,
                    {c: INT for c in ("MonitoredHours", "Readings", "ExcursionHours", "TempExcursionMinutes",
                                      "HumidityExcursionMinutes", "ExcursionEvents", "CriticalEvents",
                                      "PeakPacksAtRisk", "LoggerAlertReadings", "ShockEvents")},
                    widths={"LocationGroup": 30, "Location": 38, "LocationKey": 26})
    cols, rows = query(con, "select * from mart.p3_excursion_heatmap order by LocationType desc, Location, HourOfDay")
    hm = data_sheet(wb, "Data_Heatmap", cols, rows, widths={"Location": 44})
    heat_locations = {}
    for r in rows:
        heat_locations.setdefault(r[0], [])
        if r[1] not in heat_locations[r[0]]:
            heat_locations[r[0]].append(r[1])
    cols, rows = query(con, """
        select EventHour, LocationType, coalesce(WarehouseName, '') as WarehouseName, coalesce(StorageZoneID, '') as StorageZoneID,
               coalesce(CarrierName, '') as CarrierName, coalesce(ShipmentID, '') as ShipmentID, DeviceID,
               MonitoredMinutes, AvgTempC, MinTempC, MaxTempC, AvgHumidityPct, MaxHumidityPct,
               AllowedMinTempC, AllowedMaxTempC, AllowedMaxHumidityPct, MedicinesExposed, PacksExposed,
               MedicinesBreached, PacksAtRisk, TempExcursionMinutes, HumidityExcursionMinutes, DegreeMinutes,
               DeviceAlertReadings, ShockEvents, MaxShockG, ExposureStatus
        from mart.p3_thermal_exposure_log order by EventHour, DeviceID""")
    log_cols = cols
    lg = data_sheet(wb, log_placeholder, cols, rows,
                    {"EventHour": "yyyy-mm-dd hh:mm", "PacksExposed": INT, "PacksAtRisk": INT, "DegreeMinutes": DEC1},
                    formulas=[
                        ("TempDeviationC", "=IF(K{r}>O{r},K{r}-O{r},IF(J{r}<N{r},N{r}-J{r},0))"),
                        ("HumidityDeviationPct", "=IF(M{r}>P{r},M{r}-P{r},0)"),
                        ("ShareOfHourInExcursion", "=IF(H{r}=0,0,MAX(U{r},V{r})/H{r})"),
                        ("Severity", '=IF(OR(AB{r}>=2,AC{r}>=10),"Critical",IF(OR(AB{r}>0,AC{r}>0),"Minor",'
                                     'IF(X{r}>0,"Logger alert","OK")))'),
                    ],
                    widths={"EventHour": 17, "WarehouseName": 28, "CarrierName": 26, "ExposureStatus": 30})
    lws = lg.ws
    for c in ("AB", "AC"):
        for row in lws.iter_rows(min_row=2, max_row=lg.n + 1, min_col=lws[c + "1"].column, max_col=lws[c + "1"].column):
            row[0].number_format = DEC2
    for row in lws.iter_rows(min_row=2, max_row=lg.n + 1, min_col=lws["AD1"].column, max_col=lws["AD1"].column):
        row[0].number_format = PCT
    lws.conditional_formatting.add(f"AE2:AE{lg.n + 1}", CellIsRule(
        operator="equal", formula=['"Critical"'], fill=PatternFill("solid", fgColor="F8CBAD")))
    cols, rows = query(con, """
        select *, cast(strftime(DispatchDate, '%Y') as varchar) || '-Q' || cast(quarter(DispatchDate) as varchar) as DispatchQuarter
        from mart.p3_shipment_traceability order by ShipmentID, LineNo""")
    sh = data_sheet(wb, "Data_Shipments", cols, rows,
                    {"DispatchDate": "yyyy-mm-dd", "PromisedDeliveryDate": "yyyy-mm-dd", "ArrivalDate": "yyyy-mm-dd",
                     "FreightCostUSD": USD2, "PackMiles": INT, "ShippedPacks": INT},
                    formulas=[("FirstLineOfShipment", "=IF(COUNTIF($A$2:A{r},A{r})=1,1,0)")],
                    widths={"GenericName": 18, "OriginPlant": 28, "DestinationWarehouse": 28, "CarrierName": 26})
    quarters = sorted({r[-1] for r in rows if r[-1]})
    cols, rows = query(con, "select * from mart.p3_range_validation_medicine order by ExcursionReadings desc, MedicineID")
    rv = data_sheet(wb, "Data_RangeValidation", cols, rows, widths={"GenericName": 20})
    vehicles = con.execute("""select VehicleID, CarrierName, TransportMode from dwh.dim_vehicle
                              where VehicleKey <> -1 order by CarrierName""").fetchall()
    warehouses = con.execute("""select FacilityName from dwh.dim_facility
                                where FacilityType = 'Distribution warehouse' order by FacilityID""").fetchall()

    # ---- Excursion_Summary
    ws = exc_ws
    title(ws, "Temperature / humidity excursion summary by warehouse zone & vehicle",
          "Dynamic range validation: each reading is tested against the storage limits of every medicine exposed "
          "to it (Dim_Medicine). Source: mart.p3_excursion_summary.")
    top = 5
    h2(ws, "A4", "Warehouses (zone loggers)")
    hdr = ["Warehouse", "Monitored hours", "Excursion hours", "Excursion hour %", "Temp excursion min",
           "Humidity excursion min", "Ambient-zone excursion hours", "Cold-zone excursion hours",
           "Medicine excursion events", "Critical events", "Critical share", "Peak packs at risk", "Max temp deviation (C)"]
    body = []
    zone = f'{ex.r("LocationType")},"Warehouse zone"'
    for i, (wname,) in enumerate(warehouses):
        r = top + 1 + i
        crit = f"{zone},{ex.r('LocationGroup')},$A{r}"
        body.append([wname, f"=SUMIFS({ex.r('MonitoredHours')},{crit})", f"=SUMIFS({ex.r('ExcursionHours')},{crit})",
                     f"=IF(B{r}=0,0,C{r}/B{r})", f"=SUMIFS({ex.r('TempExcursionMinutes')},{crit})",
                     f"=SUMIFS({ex.r('HumidityExcursionMinutes')},{crit})",
                     f'=SUMIFS({ex.r("ExcursionHours")},{crit},{ex.r("StorageClass")},"AMB")',
                     f'=SUMIFS({ex.r("ExcursionHours")},{crit},{ex.r("StorageClass")},"COLD")',
                     f"=SUMIFS({ex.r('ExcursionEvents')},{crit})", f"=SUMIFS({ex.r('CriticalEvents')},{crit})",
                     f"=IF(I{r}=0,0,J{r}/I{r})",
                     f"=IF(COUNTIFS({crit})=0,0,AVERAGEIFS({ex.r('PeakPacksAtRisk')},{crit}))",
                     f"=IF(COUNTIFS({crit})=0,0,AVERAGEIFS({ex.r('MaxTempDeviationC')},{crit}))"])
    tr = top + 1 + len(warehouses)
    total = ["All warehouses", *[f"=SUM({c}{top + 1}:{c}{tr - 1})" for c in "BC"], f"=IF(B{tr}=0,0,C{tr}/B{tr})",
             *[f"=SUM({c}{top + 1}:{c}{tr - 1})" for c in "EFGHIJ"], f"=IF(I{tr}=0,0,J{tr}/I{tr})",
             f"=SUM(L{top + 1}:L{tr - 1})", f"=IF(COUNT(M{top + 1}:M{tr - 1})=0,0,AVERAGE(M{top + 1}:M{tr - 1}))"]
    w_first, w_last = table(ws, top, 1, hdr, body,
                            [None, INT, INT, '0.00%', INT, INT, INT, INT, INT, INT, PCT, INT, DEC2], total)
    ws["M4"] = "Peak packs / max deviation: average over the warehouse's zone loggers"
    ws["M4"].font = NOTE_FONT
    vtop = w_last + 3
    h2(ws, f"A{vtop - 1}", "Vehicles (in-transit loggers, carrier x transport mode)")
    body = []
    transit = f'{ex.r("LocationType")},"In-transit"'
    for i, (vid, cname, mode) in enumerate(vehicles):
        r = vtop + 1 + i
        crit = f"{transit},{ex.r('LocationKey')},$B{r}"
        body.append([f"{cname} - {mode}", vid, f"=SUMIFS({ex.r('MonitoredHours')},{crit})",
                     f"=SUMIFS({ex.r('ExcursionHours')},{crit})", f"=IF(C{r}=0,0,D{r}/C{r})",
                     f"=SUMIFS({ex.r('TempExcursionMinutes')},{crit})", f"=SUMIFS({ex.r('HumidityExcursionMinutes')},{crit})",
                     f"=SUMIFS({ex.r('ExcursionEvents')},{crit})", f"=SUMIFS({ex.r('LoggerAlertReadings')},{crit})",
                     f"=SUMIFS({ex.r('ShockEvents')},{crit})", f"=IF(C{r}=0,0,J{r}/C{r}*1000)",
                     f"=SUMIFS({ex.r('ShipmentsAffected')},{crit})"])
    tr = vtop + 1 + len(vehicles)
    total = ["All vehicles", "", *[f"=SUM({c}{vtop + 1}:{c}{tr - 1})" for c in "CD"], f"=IF(C{tr}=0,0,D{tr}/C{tr})",
             *[f"=SUM({c}{vtop + 1}:{c}{tr - 1})" for c in "FGHIJ"], f"=IF(C{tr}=0,0,J{tr}/C{tr}*1000)",
             f"=SUM(L{vtop + 1}:L{tr - 1})"]
    v_first, v_last = table(ws, vtop, 1, ["Vehicle", "Vehicle ID", "Monitored hours", "Excursion hours",
                                          "Excursion hour %", "Temp excursion min", "Humidity excursion min",
                                          "Medicine excursion events", "Logger alerts", "Shock events (>=2.5 g)",
                                          "Shocks per 1,000 h", "Shipments with excursion"],
                            body, [None, None, INT, INT, '0.00%', INT, INT, INT, INT, INT, DEC2, INT], total)
    ztop = v_last + 3
    h2(ws, f"A{ztop - 1}", "Zone detail (one row per zone logger)")
    zones = [r for r in con.execute("""select LocationGroup, LocationKey, StorageClass from mart.p3_excursion_summary
                                       where LocationType = 'Warehouse zone' order by 1, 2""").fetchall()]
    body = []
    for i, (grp, key, cls) in enumerate(zones):
        r = ztop + 1 + i
        crit = f"{ex.r('LocationKey')},$B{r}"
        body.append([grp, key, cls, f"=SUMIFS({ex.r('ExcursionHours')},{crit})",
                     f"=SUMIFS({ex.r('TempExcursionMinutes')},{crit})", f"=SUMIFS({ex.r('HumidityExcursionMinutes')},{crit})",
                     f"=SUMIFS({ex.r('ExcursionEvents')},{crit})", f"=SUMIFS({ex.r('CriticalEvents')},{crit})",
                     f"=SUMIFS({ex.r('MedicinesAffected')},{crit})", f"=SUMIFS({ex.r('MinTempC')},{crit})",
                     f"=SUMIFS({ex.r('MaxTempC')},{crit})", f"=SUMIFS({ex.r('MaxHumidityPct')},{crit})",
                     f'=IF(D{r}=0,"In range",IF(G{r}=0,"Zone out of range, no product exposed",'
                     f'IF(H{r}>0,"Product exposed - critical","Product exposed - minor")))'])
    z_first, z_last = table(ws, ztop, 1, ["Warehouse", "Zone logger", "Class", "Excursion hours", "Temp excursion min",
                                          "Humidity excursion min", "Medicine events", "Critical events",
                                          "Medicines affected", "Min temp (C)", "Max temp (C)", "Max RH %", "Assessment"],
                            body, [None, None, None, INT, INT, INT, INT, INT, INT, DEC1, DEC1, DEC1, None])
    ws.conditional_formatting.add(f"D{z_first}:D{z_last}", DataBarRule(
        start_type="min", end_type="max", color="ED7D31"))
    widths(ws, {"A": 38, "B": 26, "C": 12, "M": 36})
    for c in "DEFGHIJKL":
        ws.column_dimensions[c].width = 14
    bar(ws, "O4", "Excursion minutes by warehouse (temperature vs humidity)",
        Reference(ws, min_col=5, max_col=6, min_row=top, max_row=w_last - 1),
        Reference(ws, min_col=1, min_row=w_first, max_row=w_last - 1), "Minutes", horizontal=True, w=20, h=9)
    bar(ws, "O23", "In-transit shock events by vehicle", Reference(ws, min_col=10, min_row=vtop, max_row=v_last - 1),
        Reference(ws, min_col=1, min_row=v_first, max_row=v_last - 1), "Shock events", horizontal=True, w=20, h=8)

    # ---- Thermal_Heatmap
    ws = heat_ws
    title(ws, "Warehouse / in-transit excursion heatmap by hour of day (UTC)",
          "Choose the metric in the yellow cells. Source: mart.p3_excursion_heatmap (hourly thermal exposure fact). "
          "Zone loggers read every 3 h, so warehouse values repeat in 3-hour blocks; in-transit loggers read every 30 min.")
    metrics = ["Temperature excursion minutes", "Humidity excursion minutes", "Excursion hours", "Logger alert hours",
               "Shock events", "Degree-minutes"]
    metric_col = {"Temperature excursion minutes": "TempExcursionMinutes",
                  "Humidity excursion minutes": "HumidityExcursionMinutes", "Excursion hours": "ExcursionHours",
                  "Logger alert hours": "LoggerAlertHours", "Shock events": "ShockEvents",
                  "Degree-minutes": "DegreeMinutes"}
    dv = DataValidation(type="list", formula1='"' + ",".join(metrics) + '"', allow_blank=False)
    ws.add_data_validation(dv)

    def heat_block(top_row, loc_type, locations, default_metric):
        sel = f"$C${top_row - 1}"
        ws.cell(top_row - 1, 1, f"{loc_type} metric").font = Font(bold=True)
        c = ws.cell(top_row - 1, 3, default_metric)
        c.fill, c.border = INPUT_FILL, BOX
        dv.add(c.coordinate)
        ws.merge_cells(start_row=top_row - 1, start_column=3, end_row=top_row - 1, end_column=9)
        hours = list(range(24))
        body = []
        for i, loc in enumerate(locations):
            r = top_row + 1 + i
            crit = f'{hm.r("LocationType")},"{loc_type}",{hm.r("Location")},$A{r},{hm.r("HourOfDay")},{get_column_letter(2)}${top_row}'
            cells = []
            for h in hours:
                hc = f"{get_column_letter(2 + h)}${top_row}"
                crit = f'{hm.r("LocationType")},"{loc_type}",{hm.r("Location")},$A{r},{hm.r("HourOfDay")},{hc}'
                expr = "SUMIFS({rng}," + crit + ")"
                f_ = "=" + "".join(f'IF({sel}="{m}",{expr.format(rng=hm.r(metric_col[m]))},' for m in metrics[1:]) \
                     + expr.format(rng=hm.r(metric_col[metrics[0]])) + ")" * (len(metrics) - 1)
                cells.append(f_)
            body.append([loc, *cells, f"=SUM(B{r}:Y{r})"])
        tr = top_row + 1 + len(locations)
        total = ["All locations", *[f"=SUM({get_column_letter(2 + h)}{top_row + 1}:{get_column_letter(2 + h)}{tr - 1})"
                                    for h in hours], f"=SUM(Z{top_row + 1}:Z{tr - 1})"]
        first, lst = table(ws, top_row, 1, ["Location \\ hour", *hours, "Total"], body, [None] + [DEC1] * 25, total)
        ws.conditional_formatting.add(f"B{first}:Y{lst - 1}", ColorScaleRule(
            start_type="min", start_color="FFFFFF", mid_type="percentile", mid_value=60, mid_color="FFD966",
            end_type="max", end_color="C00000"))
        return first, lst

    wh_first, wh_last = heat_block(6, "Warehouse zone", heat_locations.get("Warehouse zone", []), metrics[0])
    tt = wh_last + 4
    h2(ws, f"A{tt - 2}", "In-transit (vehicles)")
    tr_first, tr_last = heat_block(tt, "In-transit", heat_locations.get("In-transit", []), "Logger alert hours")
    h2(ws, "A4", "Warehouse zones (warehouse x storage class)")
    ws.column_dimensions["A"].width = 46
    for h in range(24):
        ws.column_dimensions[get_column_letter(2 + h)].width = 7.5
    ws.column_dimensions["Z"].width = 11
    ws.freeze_panes = "B7"
    prof = LineChart()
    prof.title, prof.width, prof.height = "Hourly profile of the selected warehouse metric (all zones)", 24, 8
    prof.add_data(Reference(ws, min_col=1, max_col=25, min_row=wh_last, max_row=wh_last), from_rows=True,
                  titles_from_data=True)
    prof.set_categories(Reference(ws, min_col=2, max_col=25, min_row=6, max_row=6))
    prof.x_axis.title = "Hour of day (UTC)"
    ws.add_chart(_axes(prof), f"A{tr_last + 3}")

    # ---- Carrier_OTIF
    ws = otif_ws
    title(ws, "Carrier OTIF (On-Time In-Full) & freight cost efficiency",
          "Line grain from mart.p3_shipment_traceability; vehicle = carrier x transport mode. Yellow cells are editable.")
    target(ws, "W4", "V4", "OTIF target", 0.9, PCT)
    top = 5
    h2(ws, "A4", "By carrier")
    hdr = ["Carrier - mode", "Vehicle ID", "Transport mode", "Shipments", "Lines", "On-time lines", "In-full lines",
           "OTIF lines", "On-time %", "In-full %", "OTIF %", "Shipped packs", "Damaged packs", "Short packs",
           "Freight cost", "Cost / pack", "Cost / shipment-mile", "Cost / 1,000 pack-miles", "Cost index vs mode avg",
           "Avg transit hours", "OTIF rank", "Assessment"]
    body = []
    last = top + len(vehicles)
    for i, (vid, cname, mode) in enumerate(vehicles):
        r = top + 1 + i
        crit = f"{sh.r('VehicleID')},$B{r}"
        mode_cost = (f"SUMIFS({sh.r('FreightCostUSD')},{sh.r('TransportMode')},$C{r})"
                     f"/SUMIFS({sh.r('PackMiles')},{sh.r('TransportMode')},$C{r})")
        body.append([f"{cname} - {mode}", vid, mode,
                     f"=SUMIFS({sh.r('FirstLineOfShipment')},{crit})", f"=COUNTIFS({crit})",
                     f"=SUMIFS({sh.r('OnTimeFlag')},{crit})", f"=SUMIFS({sh.r('InFullFlag')},{crit})",
                     f"=SUMIFS({sh.r('OTIFFlag')},{crit})",
                     f"=IF(E{r}=0,0,F{r}/E{r})", f"=IF(E{r}=0,0,G{r}/E{r})", f"=IF(E{r}=0,0,H{r}/E{r})",
                     f"=SUMIFS({sh.r('ShippedPacks')},{crit})", f"=SUMIFS({sh.r('DamagedPacks')},{crit})",
                     f"=SUMIFS({sh.r('ShortPacks')},{crit})", f"=SUMIFS({sh.r('FreightCostUSD')},{crit})",
                     f"=IF(L{r}=0,0,O{r}/L{r})",
                     f"=IF(SUMIFS({sh.r('AllocatedMiles')},{crit})=0,0,O{r}/SUMIFS({sh.r('AllocatedMiles')},{crit}))",
                     f"=IF(SUMIFS({sh.r('PackMiles')},{crit})=0,0,1000*O{r}/SUMIFS({sh.r('PackMiles')},{crit}))",
                     f"=IF(OR(SUMIFS({sh.r('PackMiles')},{crit})=0,SUMIFS({sh.r('PackMiles')},{sh.r('TransportMode')},$C{r})=0,"
                     f"SUMIFS({sh.r('FreightCostUSD')},{sh.r('TransportMode')},$C{r})=0),0,"
                     f"100*(O{r}/SUMIFS({sh.r('PackMiles')},{crit}))/({mode_cost}))",
                     f"=IF(E{r}=0,0,AVERAGEIFS({sh.r('TransitHours')},{crit}))",
                     f"=COUNTIF($K${top + 1}:$K${last},\">\"&K{r})+1",
                     f'=IF(AND(K{r}>=$W$4,S{r}<=100),"Preferred",IF(K{r}<$W$4,"OTIF below target","Cost above mode average"))'])
    tr = last + 1
    total = ["Network", "", "", *[f"=SUM({c}{top + 1}:{c}{last})" for c in "DEFGH"],
             f"=IF(E{tr}=0,0,F{tr}/E{tr})", f"=IF(E{tr}=0,0,G{tr}/E{tr})", f"=IF(E{tr}=0,0,H{tr}/E{tr})",
             *[f"=SUM({c}{top + 1}:{c}{last})" for c in "LMNO"], f"=IF(L{tr}=0,0,O{tr}/L{tr})",
             f"=IF(SUM({sh.r('AllocatedMiles')})=0,0,O{tr}/SUM({sh.r('AllocatedMiles')}))",
             f"=IF(SUM({sh.r('PackMiles')})=0,0,1000*O{tr}/SUM({sh.r('PackMiles')}))", "",
             f"=IF(COUNT({sh.r('TransitHours')})=0,0,AVERAGE({sh.r('TransitHours')}))", "",
             f'=IF(K{tr}>=$W$4,"Network on target","Network below target")']
    o_first, o_last = table(ws, top, 1, hdr, body,
                            [None, None, None, INT, INT, INT, INT, INT, PCT, PCT, PCT, INT, INT, INT, USD, USD4,
                             USD2, USD4, DEC1, DEC1, INT, None], total)
    ws.conditional_formatting.add(f"K{o_first}:K{o_last}", CellIsRule(
        operator="lessThan", formula=["$W$4"], fill=PatternFill("solid", fgColor="F8CBAD")))
    ws.conditional_formatting.add(f"K{o_first}:K{o_last}", CellIsRule(
        operator="greaterThanOrEqual", formula=["$W$4"], fill=PatternFill("solid", fgColor="C6EFCE")))
    qtop = o_last + 3
    h2(ws, f"A{qtop - 1}", "OTIF % by dispatch quarter")
    body = []
    for i, q in enumerate(quarters):
        r = qtop + 1 + i
        cells = []
        for j in range(len(vehicles)):
            vc = f"{get_column_letter(2 + j)}${qtop}"
            crit = f"{sh.r('DispatchQuarter')},$A{r},{sh.r('VehicleID')},{vc}"
            cells.append(f"=IF(COUNTIFS({crit})=0,0,SUMIFS({sh.r('OTIFFlag')},{crit})/COUNTIFS({crit}))")
        crit = f"{sh.r('DispatchQuarter')},$A{r}"
        body.append([q, *cells, f"=IF(COUNTIFS({crit})=0,0,SUMIFS({sh.r('OTIFFlag')},{crit})/COUNTIFS({crit}))"])
    q_first, q_last = table(ws, qtop, 1, ["Quarter", *[v[0] for v in vehicles], "Network"], body,
                            [None] + [PCT] * (len(vehicles) + 1))
    ctop = q_last + 3
    h2(ws, f"A{ctop - 1}", "Freight cost by transport mode")
    modes = sorted({v[2] for v in vehicles})
    body = []
    for i, m in enumerate(modes):
        r = ctop + 1 + i
        crit = f"{sh.r('TransportMode')},$A{r}"
        body.append([m, f"=COUNTIFS({crit})", f"=SUMIFS({sh.r('FreightCostUSD')},{crit})",
                     f"=SUMIFS({sh.r('ShippedPacks')},{crit})", f"=IF(D{r}=0,0,C{r}/D{r})",
                     f"=IF(SUMIFS({sh.r('PackMiles')},{crit})=0,0,1000*C{r}/SUMIFS({sh.r('PackMiles')},{crit}))",
                     f"=IF(COUNTIFS({crit})=0,0,SUMIFS({sh.r('OTIFFlag')},{crit})/COUNTIFS({crit}))",
                     f'=COUNTIFS({crit},{sh.r("ColdChainRequiredFlag")},"Yes")'])
    table(ws, ctop, 1, ["Mode", "Lines", "Freight cost", "Shipped packs", "Cost / pack", "Cost / 1,000 pack-miles",
                        "OTIF %", "Cold-chain lines"], body, [None, INT, USD, INT, USD4, USD4, PCT, INT])
    widths(ws, {"A": 42, "B": 24, "C": 17, "V": 14, "W": 22})
    for i in range(4, 22):
        ws.column_dimensions[get_column_letter(i)].width = 12
    ws.column_dimensions["V"].width = 24
    bar(ws, f"I{q_last + 3}", "OTIF % by carrier", Reference(ws, min_col=11, min_row=top, max_row=last),
        Reference(ws, min_col=1, min_row=o_first, max_row=last), fmt="0%", horizontal=True, w=17, h=8)
    bar(ws, f"Q{q_last + 3}", "Freight cost per 1,000 pack-miles", Reference(ws, min_col=18, min_row=top, max_row=last),
        Reference(ws, min_col=1, min_row=o_first, max_row=last), "USD", horizontal=True, w=17, h=8)
    line(ws, f"I{q_last + 20}", "OTIF % by dispatch quarter",
         Reference(ws, min_col=2, max_col=2 + len(vehicles), min_row=qtop, max_row=q_last),
         Reference(ws, min_col=1, min_row=q_first, max_row=q_last), w=25)

    # ---- Summary
    ws = summary
    title(ws, "Phase 3 - End-to-End Traceability & Cold Chain Performance mart", f"Generated {generated}")
    h2(ws, "B3", "Key indicators")
    kpis = [
        ("Logger-hours monitored", f"=SUM({ex.r('MonitoredHours')})", INT, "hourly thermal exposure fact"),
        ("Hours in excursion (vs medicine limits)", f"=SUM({ex.r('ExcursionHours')})", INT, ""),
        ("Excursion hour rate", "=IF(C4=0,0,C5/C4)", '0.00%', ""),
        ("Temperature excursion minutes", f"=SUM({ex.r('TempExcursionMinutes')})", INT, ""),
        ("Humidity excursion minutes", f"=SUM({ex.r('HumidityExcursionMinutes')})", INT, ""),
        ("Medicine excursion events (reading x medicine)", f"=SUM({ex.r('ExcursionEvents')})", INT, ""),
        ("Critical events (>= 2 C or >= 10 pp RH)", f"=SUM({ex.r('CriticalEvents')})", INT, ""),
        ("Hours in hourly exposure log", f"=COUNTA({lg.r('ExposureStatus')})", INT, "Hourly_Exposure_Log sheet"),
        ("Critical hours in log", f'=COUNTIFS({lg.r("Severity")},"Critical")', INT, ""),
        ("In-transit shock events", f"=SUM({ex.r('ShockEvents')})", INT, ""),
        ("Network OTIF %", f"=Carrier_OTIF!K{o_last}", PCT, ""),
        ("Carriers below OTIF target", f'=COUNTIFS(Carrier_OTIF!K{o_first}:K{o_last - 1},"<"&Carrier_OTIF!W4)', INT, ""),
        ("Freight cost", f"=SUM({sh.r('FreightCostUSD')})", USD, ""),
        ("Freight cost per pack", f"=IF(SUM({sh.r('ShippedPacks')})=0,0,C16/SUM({sh.r('ShippedPacks')}))", USD4, ""),
        ("Shipment lines fully traced (SSCC -> lot)", f'=IF(COUNTA({sh.r("TraceStatus")})=0,0,COUNTIFS({sh.r("TraceStatus")},"Fully traced")/COUNTA({sh.r("TraceStatus")}))', PCT, ""),
        ("Medicines with an excursion", f"=SUMPRODUCT(1/COUNTIF({rv.r('MedicineID')},{rv.r('MedicineID')}))", INT,
         "distinct medicines in Data_RangeValidation"),
    ]
    for i, (label, fml, fmt, note) in enumerate(kpis):
        kpi(ws, 4 + i, label, fml, fmt, note)
    widths(ws, {"A": 3, "B": 48, "C": 18, "D": 44})
    about(ws, 4 + len(kpis) + 2, ["mart.p3_excursion_summary", "mart.p3_excursion_heatmap",
                                  "mart.p3_thermal_exposure_log", "mart.p3_shipment_traceability",
                                  "mart.p3_range_validation_medicine"], generated)
    # sheet order: Summary, Excursion_Summary, Thermal_Heatmap, Hourly_Exposure_Log, Carrier_OTIF, Data_*
    wb.move_sheet(log_placeholder, offset=3 - wb.sheetnames.index(log_placeholder))
    path = out / "Phase3_Traceability_ColdChain_Mart.xlsx"
    wb.save(path)
    return path


# ------------------------------------------------------------------ verification
ERROR_CODES = {-2146826281: "#DIV/0!", -2146826246: "#N/A", -2146826259: "#NAME?", -2146826288: "#NULL!",
               -2146826252: "#NUM!", -2146826265: "#REF!", -2146826273: "#VALUE!"}
ERROR_TEXT = set(ERROR_CODES.values()) | {"#SPILL!", "#CALC!"}


def count_formulas(path: Path) -> int:
    wb = load_workbook(path)
    return sum(1 for ws in wb.worksheets for row in ws.iter_rows() for c in row
               if isinstance(c.value, str) and c.value.startswith("="))


def verify_with_excel(paths: list[Path], save: bool = True) -> dict:
    import pythoncom
    import win32com.client

    pythoncom.CoInitialize()
    xl = win32com.client.DispatchEx("Excel.Application")
    xl.Visible, xl.DisplayAlerts = False, False
    report = {}
    try:
        for path in paths:
            wb = xl.Workbooks.Open(str(path.resolve()))
            xl.CalculateFull()
            sheets, errors, cells = {}, [], 0
            for ws in wb.Worksheets:
                used = ws.UsedRange
                values = used.Value
                r0, c0 = used.Row, used.Column
                if not isinstance(values, tuple):
                    values = ((values,),)
                n = 0
                for i, row in enumerate(values):
                    for j, v in enumerate(row):
                        n += 1
                        if (isinstance(v, int) and v in ERROR_CODES) or (isinstance(v, str) and v in ERROR_TEXT):
                            errors.append(f"{ws.Name}!{get_column_letter(c0 + j)}{r0 + i}="
                                          f"{ERROR_CODES.get(v, v) if isinstance(v, int) else v}")
                sheets[ws.Name] = n
                cells += n
            if save and not errors:
                wb.Save()
            wb.Close(SaveChanges=False)
            report[path.name] = {"engine": "Microsoft Excel (COM, full recalculation)", "cells_scanned": cells,
                                 "sheets": sheets, "formulas": count_formulas(path), "errors": errors}
    finally:
        xl.Quit()
    return report


KNOWN_FUNCS = {"SUM", "SUMIFS", "AVERAGEIFS", "COUNTIFS", "COUNTIF", "IF", "AND", "OR", "MAX", "MIN", "AVERAGE",
               "COUNT", "COUNTA", "ROUND", "SUMPRODUCT"}


def verify_static(paths: list[Path]) -> dict:
    report = {}
    for path in paths:
        wb = load_workbook(path)
        names, problems, n = set(wb.sheetnames), [], 0
        for ws in wb.worksheets:
            for row in ws.iter_rows():
                for c in row:
                    if not (isinstance(c.value, str) and c.value.startswith("=")):
                        continue
                    n += 1
                    f = c.value
                    for s in re.findall(r"'([^']+)'!", f) + re.findall(r"(?<!['\w])([A-Za-z_]\w*)!", f):
                        if s not in names:
                            problems.append(f"{ws.title}!{c.coordinate}: unknown sheet {s}")
                    for fn in re.findall(r"([A-Z]+)\(", re.sub(r'"[^"]*"', "", f)):
                        if fn not in KNOWN_FUNCS:
                            problems.append(f"{ws.title}!{c.coordinate}: unknown function {fn}")
                    if f.count("(") != f.count(")"):
                        problems.append(f"{ws.title}!{c.coordinate}: unbalanced parentheses")
        report[path.name] = {"engine": "static (Excel not available)", "formulas": n, "errors": problems}
    return report


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--db", default=str(DEFAULT_DB))
    ap.add_argument("--out-dir", default=str(ROOT / "exports"))
    ap.add_argument("--skip-verify", action="store_true")
    args = ap.parse_args()
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    generated = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    con = duckdb.connect(args.db, read_only=True)
    try:
        paths = [build_phase1(con, out, generated), build_phase2(con, out, generated),
                 build_phase3(con, out, generated)]
    finally:
        con.close()
    for p in paths:
        print(f"wrote {p}")
    if args.skip_verify:
        return 0
    try:
        report = verify_with_excel(paths)
    except Exception as exc:  # no Excel / pywin32: fall back to the static check
        print(f"Excel COM unavailable ({exc}); running static formula check")
        report = verify_static(paths)
    static = verify_static(paths)
    for name in report:
        report[name]["static_check_errors"] = static[name]["errors"]
    (out / "excel_verification.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    bad = 0
    for name, r in report.items():
        errs = r["errors"] + r["static_check_errors"]
        bad += len(errs)
        print(f"{name}: {r.get('formulas')} formulas, {r.get('cells_scanned', '-')} cells scanned "
              f"[{r['engine']}] -> {len(errs)} errors")
        for e in errs[:20]:
            print("   ", e)
    print("VERIFIED: zero formula errors in all workbooks" if bad == 0 else f"FAILED: {bad} errors")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
