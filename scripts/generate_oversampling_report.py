"""Build docs/Data_Oversampling_Methodology_Report.pdf (2 pages) from the oversampling run.

Reads only the generator's manifests (refresh_1_manifest.json, refresh_2_manifest.json) and,
when present, pipeline_verification.json from --input-dir. It never opens the warehouse.

  pip install reportlab
  python scripts/generate_oversampling_report.py [--input-dir data/oversampled] [--output docs/...pdf]
"""
import argparse
import json
import sys
from datetime import date
from pathlib import Path

from reportlab.lib import colors
from reportlab.lib.enums import TA_LEFT
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.platypus import PageBreak, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from etl import config  # noqa: E402

DEFAULT_OUTPUT = ROOT / "docs" / "Data_Oversampling_Methodology_Report.pdf"
INK, MUTED, RULE, HEAD_BG, ACCENT = (colors.HexColor(c) for c in ("#1F2933", "#5B6670", "#C9D1D9", "#EEF2F6", "#1D4E89"))
SOURCE_NAMES = {
    "01_master_data": "01 Medicine master",
    "02_manufacturing_data": "02 Manufacturing orders",
    "03_manufacturer_delivery_data": "03 Manufacturer deliveries",
    "04_warehouse_data": "04 Warehouse lot snapshots",
    "05_pharmacy_sales_data": "05 Pharmacy sales",
    "06_hospital_demand_data": "06 Hospital demand",
    "07_iot_streaming_data": "07 IoT streaming",
}

base = getSampleStyleSheet()["BodyText"]
S = {
    "title": ParagraphStyle("title", parent=base, fontName="Helvetica-Bold", fontSize=17, leading=21, textColor=INK),
    "sub": ParagraphStyle("sub", parent=base, fontSize=9, leading=12, textColor=MUTED, spaceAfter=6),
    "h": ParagraphStyle("h", parent=base, fontName="Helvetica-Bold", fontSize=10.5, leading=13, textColor=ACCENT,
                        spaceBefore=7, spaceAfter=3),
    "p": ParagraphStyle("p", parent=base, fontSize=8.6, leading=11.4, textColor=INK, alignment=TA_LEFT, spaceAfter=3),
    "b": ParagraphStyle("b", parent=base, fontSize=8.6, leading=11.2, textColor=INK, leftIndent=9, bulletIndent=0,
                        spaceAfter=1.5),
    "cell": ParagraphStyle("cell", parent=base, fontSize=7.4, leading=9, textColor=INK),
    "cellb": ParagraphStyle("cellb", parent=base, fontName="Helvetica-Bold", fontSize=7.4, leading=9, textColor=INK),
    "note": ParagraphStyle("note", parent=base, fontSize=7.4, leading=9.4, textColor=MUTED),
    "code": ParagraphStyle("code", parent=base, fontName="Courier", fontSize=7.3, leading=9.2, textColor=INK),
}


def n(value) -> str:
    return f"{value:,}"


def bullet(text):
    return Paragraph(text, S["b"], bulletText=chr(0x2022))


def table(rows, widths, bold_last=False):
    last = len(rows) - 1
    data = [[Paragraph(str(c), S["cellb"] if r == 0 or (bold_last and r == last) else S["cell"]) for c in row]
            for r, row in enumerate(rows)]
    t = Table(data, colWidths=widths, repeatRows=1)
    style = [
        ("BACKGROUND", (0, 0), (-1, 0), HEAD_BG),
        ("LINEBELOW", (0, 0), (-1, 0), 0.6, ACCENT),
        ("LINEBELOW", (0, 1), (-1, -1), 0.3, RULE),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("TOPPADDING", (0, 0), (-1, -1), 2.2),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 2.2),
        ("LEFTPADDING", (0, 0), (-1, -1), 3),
        ("RIGHTPADDING", (0, 0), (-1, -1), 3),
    ]
    if bold_last:
        style.append(("LINEABOVE", (0, -1), (-1, -1), 0.6, INK))
    t.setStyle(TableStyle(style))
    return t


def footer(canvas, doc):
    canvas.saveState()
    canvas.setFont("Helvetica", 7)
    canvas.setFillColor(MUTED)
    canvas.drawString(18 * mm, 10 * mm, "Pharma supply-chain DWH  |  Data Oversampling Layer methodology")
    canvas.drawRightString(A4[0] - 18 * mm, 10 * mm, f"Page {doc.page}")
    canvas.restoreState()


def build(input_dir: Path, output: Path):
    m1 = json.loads((input_dir / "refresh_1_manifest.json").read_text(encoding="utf-8"))
    m2 = json.loads((input_dir / "refresh_2_manifest.json").read_text(encoding="utf-8"))
    ver_path = input_dir / "pipeline_verification.json"
    ver = json.loads(ver_path.read_text(encoding="utf-8")) if ver_path.exists() else None
    v1, v2 = m1["calibration_values"], m2["calibration_values"]
    s1, s2 = m1["summary"], m2["summary"]
    rows = lambda m, stem: m["summary"][stem]["batch"]["rows"]  # noqa: E731
    checks = len(m1["validation"])
    story = []

    # ------------------------------------------------------------------ page 1
    story += [
        Paragraph("Data Oversampling Methodology", S["title"]),
        Paragraph(f"Pharmaceutical supply-chain data warehouse  |  two forward refreshes for the SDI and "
                  f"Inventory/Expiry marts  |  seed {m1['seed']}, scale factor {m1['scale_factor']}  |  "
                  f"report built {date.today():%d %B %Y}", S["sub"]),
        Paragraph("1. Purpose", S["h"]),
        Paragraph(
            f"The seven OLTP extracts stop on {m1['history_end']}. To demonstrate repeatable incremental loading, "
            f"the Data Oversampling Layer synthesises two consecutive, non-overlapping refresh windows - "
            f"<b>refresh_1 = {m1['window_start']} to {m1['window_end']}</b> and "
            f"<b>refresh_2 = {m2['window_start']} to {m2['window_end']}</b> - across all seven files. Each window "
            "is landed as one gzip batch per source in <font face='Courier'>data/oversampled/</font>; the DAGs "
            "<b>append</b> it to the history (raw.* is never truncated: every landing file is ingested once and "
            "logged with its SHA-256 in audit.raw_ingest_manifest) and the facts grow by exactly the batch rows.",
            S["p"]),
        Paragraph("2. Oversampling logic", S["h"]),
        bullet("<b>Forward windows.</b> A window starts on the first day of the month after the latest event in "
               "the history (baseline plus earlier batches), so refresh_2 continues refresh_1 without gaps or "
               "overlap and both stay inside the staging DQ date gate (up to 2026-12-31)."),
        bullet("<b>Template cloning, not random noise.</b> Every new record copies a real record of the same kind "
               "(same medicine, plant, pharmacy, hospital or logger) and keeps its time offsets - order-to-release "
               "lead times, dispatch and transit days, time of day of a sale, the same calendar month a year earlier "
               "for demand and IoT - so channel, payer, product and seasonal mixes match the source."),
        bullet("<b>Referential cascade.</b> 01 SCD2 price revisions -> 02 manufacturing orders -> 03 shipment lines "
               "(1-3 per released batch, cloned from the template order) -> 04 one warehouse lot per arriving "
               "line, simulated day by day together with the lots still open at the cut-off (quarantine 1-3 days, "
               "pick and dispatch, near-expiry at 180 days, depletion or expiry) -> 05 sales routed through pharmacy "
               "deliveries drawn FEFO from lots that have stock on that day, priced at the list price valid on the "
               "sale date -> 06 the next months of every hospital x medicine series, opening at the prior closing "
               "-> 07 readings for every warehouse-zone logger and every shipment in transit."),
        bullet("<b>Keys and arithmetic.</b> MedicineID, ManufacturingOrderID, ShipmentID + ShipmentLineNumber, "
               "InventorySnapshotID, SalesTransactionID, HospitalDemandRecordID and SensorReadingID keep their "
               "source formats and continue their sequences (SSCC-18 with a valid GS1 check digit). Stock balances, "
               "sales amounts (gross, discount, 6% tax, COGS at wholesale) and demand closing stock are recomputed, "
               "not copied."),
        bullet(f"<b>Validated and reproducible.</b> {checks} checks run against history + batch before anything "
               "is written (key uniqueness, foreign keys, lot and demand continuity, balance identities, window "
               "bounds); the same seed always produces byte-identical files."),
        Paragraph("3. Why these volumes - two refreshes per mart / constellation", S["h"]),
        Paragraph(
            "Rate-driven volumes are calibrated on the trailing 12 months before each window and multiplied by "
            "the window length (3 months) and --scale-factor; grain-driven volumes cover the complete grain so "
            "every snapshot fact is whole. A quarter per refresh gives each monthly snapshot three new periods and "
            "every daily partition a full season, while adding only about 4% to the history, so a correct "
            "incremental load is visibly an append rather than a reload.", S["p"]),
        table([
            ["Mart / constellation", "Fact or dimension (source)", "refresh_1", "refresh_2", "Basis of the volume"],
            ["SDI - sales & demand", "FactPharmacySales (05)", n(rows(m1, "05_pharmacy_sales_data")),
             n(rows(m2, "05_pharmacy_sales_data")),
             f"Median month of the trailing 12 ({n(round(v1['sales_median_month']))}) x 3. The median, not the mean, "
             f"so the one-off January 2025 spike ({n(v1['sales_max_month'])} sales) does not inflate the window; "
             f"{n(v1['new_pharmacy_deliveries'])} / {n(v2['new_pharmacy_deliveries'])} new pharmacy deliveries."],
            ["SDI - sales & demand", "FactHospitalDemand (06)", n(rows(m1, "06_hospital_demand_data")),
             n(rows(m2, "06_hospital_demand_data")),
             f"Complete monthly grain: {v1['hospitals']} hospitals x {v1['medicines']} medicines "
             f"({n(v1['demand_series'])} series) x 3 months."],
            ["SDI + Inventory/Expiry", "FactInventorySnapshot (04), daily Parquet partitions",
             n(rows(m1, "04_warehouse_data")), n(rows(m2, "04_warehouse_data")),
             f"Every open lot every day: {v1['lots_carried_over']} / {v2['lots_carried_over']} lots carried over "
             f"plus {v1['lots_new']} / {v2['lots_new']} new lots; +{v1['snapshot_days']} / +{v2['snapshot_days']} "
             "SnapshotDate partitions."],
            ["Inventory/Expiry & replenishment", "FactManufacturing (02)", n(rows(m1, "02_manufacturing_data")),
             n(rows(m2, "02_manufacturing_data")),
             f"Trailing order rate {v1['mo_per_month']} / {v2['mo_per_month']} per month x 3."],
            ["Inventory/Expiry & replenishment", "FactManufacturerDelivery (03)",
             n(rows(m1, "03_manufacturer_delivery_data")), n(rows(m2, "03_manufacturer_delivery_data")),
             "1-3 lines per released order, consolidated per plant, warehouse, carrier and day."],
            ["Conformed dimension", "DimMedicine SCD Type 2 (01)", n(rows(m1, "01_master_data")),
             n(rows(m2, "01_master_data")),
             f"8% of the {v1['medicines']} medicines repriced (+2-6%) at each window start, so Type 2 history "
             "is exercised by both refreshes."],
            ["Traceability / streaming", "raw IoT feed (07)", n(rows(m1, "07_iot_streaming_data")),
             n(rows(m2, "07_iot_streaming_data")),
             f"{v1['zone_loggers']} zone loggers x 8 readings/day, plus hourly telemetry for "
             f"{v1['shipments_in_transit']} / {v2['shipments_in_transit']} shipments in transit."],
        ], [31 * mm, 37 * mm, 15 * mm, 15 * mm, 76 * mm]),
        PageBreak(),
    ]

    # ------------------------------------------------------------------ page 2
    stat_rows = [["Source file", "Date column", "Baseline", "+ refresh_1", "+ refresh_2", "After", "Growth",
                  "Date range before", "Date range after"]]
    totals = [0, 0, 0, 0]
    for stem in config.SOURCES:
        before, r1, r2, after = (s1[stem]["before"]["rows"], s1[stem]["batch"]["rows"],
                                 s2[stem]["batch"]["rows"], s2[stem]["after"]["rows"])
        totals = [a + b for a, b in zip(totals, (before, r1, r2, after))]
        stat_rows.append([SOURCE_NAMES[stem], s1[stem]["event_date_column"], n(before), n(r1), n(r2), n(after),
                          f"{100 * (after - before) / before:.1f}%",
                          f"{s1[stem]['before']['min_date']} - {s1[stem]['before']['max_date']}",
                          f"{s2[stem]['after']['min_date']} - {s2[stem]['after']['max_date']}"])
    stat_rows.append(["All seven files", "", *(n(t) for t in totals), f"{100 * (totals[3] - totals[0]) / totals[0]:.1f}%",
                      "", ""])
    story += [
        Paragraph("4. Summary statistics - before and after both refreshes", S["h"]),
        table(stat_rows, [29 * mm, 29 * mm, 14 * mm, 14 * mm, 14 * mm, 15 * mm, 13 * mm, 23 * mm, 23 * mm],
              bold_last=True),
        Spacer(1, 2),
        Paragraph("Date ranges use each file's event column. 02 and 03 extend beyond the window because, as in the "
                  "source extract, an order carries its planned completion and every shipment line of its batch; "
                  "lots are only created when a line arrives inside a window, so lines still in transit at a "
                  "cut-off become lots in the next refresh (the baseline's in-transit lines arrive in refresh_1).",
                  S["note"]),
    ]
    if ver:
        snaps = ver["snapshots"]
        vrows = [["Pipeline run", "raw sales", "Sales fact", "Inventory fact", "Demand fact",
                  "Mfg order fact", "Delivery fact", "M1 DQ checks", "Phase 2 DQ"]]
        for s in snaps:
            f = s["fact_rows"]
            vrows.append([s["step"], n(s["raw_rows"]["05_pharmacy_sales_data"]), n(f["05_pharmacy_sales_data"]),
                          n(f["04_warehouse_data"]), n(f["06_hospital_demand_data"]), n(f["02_manufacturing_data"]),
                          n(f["03_manufacturer_delivery_data"]),
                          f"{s['m1_dq_checks'] - s['m1_dq_errors_failed'] - s['m1_dq_warnings']}/{s['m1_dq_checks']} clean",
                          f"{s['p2_dq_passed']}/{s['p2_dq_total']}"])
        story += [
            Paragraph("5. Two consecutive refreshes through the real pipelines", S["h"]),
            Paragraph(
                "scripts/verify_oversampling_refresh.py ran the Milestone 1 SDI pipeline and the Phase 2 "
                "inventory DAG code three times in a temporary DuckDB (baseline, + refresh_1, + refresh_2). "
                f"Verdict: <b>{ver['verdict']}</b>. Every raw table grew by exactly its batch, the "
                f"{n(snaps[0]['raw_rows']['05_pharmacy_sales_data'])} baseline sales rows kept their original load "
                "timestamp through both refreshes (append, not truncate-and-reload), every fact and DimMedicine "
                "grew by exactly the batch rows, and the facts end on each window's last day.", S["p"]),
            table(vrows, [19 * mm, 15 * mm, 19 * mm, 21 * mm, 20 * mm, 18 * mm, 18 * mm, 21 * mm, 15 * mm]),
        ]
    story += [
        Paragraph(f"{'6' if ver else '5'}. Design notes and limits", S["h"]),
        bullet("Sales are capped by stock: a sale whose pharmacy needs replenishment while its home warehouse holds "
               f"no lot of that medicine is a lost sale and is re-drawn ({n(v1['lost_sale_draws'])} / "
               f"{n(v2['lost_sale_draws'])} draws), mirroring stockouts rather than inventing supply."),
        bullet("Pharmacy deliveries retire after the source's 90th-percentile delivery-to-sale lag "
               f"({v1['delivery_retire_days']} days) or when their quantity is sold, which reproduces the source's "
               "replenishment rhythm."),
        bullet("The WMS FEFOComplianceFlag is drawn at the source's audit rate (about 3.6% 'N', independent of lot "
               "pairs, as in the source); the Phase 2 mart measures true FEFO behaviour from the lot pairs itself."),
        bullet("The Milestone 2 and Phase 2 single-day deltas also target January 2026; the generator refuses to "
               "land a batch while they are present, so their keys can never collide."),
        Paragraph(f"{'7' if ver else '6'}. Reproduce", S["h"]),
        Paragraph("python scripts/oversample_pharma_data.py --batch-label refresh_1 --scale-factor 1.0 --seed "
                  f"{m1['seed']}<br/>python scripts/oversample_pharma_data.py --batch-label refresh_2 --seed "
                  f"{m1['seed']}<br/>python scripts/verify_oversampling_refresh.py<br/>"
                  "python scripts/generate_oversampling_report.py", S["code"]),
    ]
    output.parent.mkdir(parents=True, exist_ok=True)
    doc = SimpleDocTemplate(str(output), pagesize=A4, leftMargin=18 * mm, rightMargin=18 * mm, topMargin=15 * mm,
                            bottomMargin=16 * mm, title="Data Oversampling Methodology Report",
                            author="Pharma supply-chain DWH project", subject="Data Oversampling Layer")
    doc.build(story, onFirstPage=footer, onLaterPages=footer)
    return doc.page


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--input-dir", type=Path, default=config.OVERSAMPLE_DIR,
                        help="Directory with refresh_1/refresh_2 manifests (and pipeline_verification.json).")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()
    pages = build(args.input_dir.resolve(), args.output.resolve())
    print(f"Wrote {args.output} ({pages} page{'s' if pages != 1 else ''})")


if __name__ == "__main__":
    main()
