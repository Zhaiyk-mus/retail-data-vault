"""Создаёт шесть дневных выгрузок с управляемыми дефектами."""
import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from pyspark.sql import functions as F

import dimensions
import sales
from common import ROOT, START, parse_day, session


def normalize_parquet(part, target):
    # Порядок кодировок в служебном блоке Spark Parquet зависит от процесса JVM.
    # На учебном объёме одна поставка помещается в память.
    table = pq.read_table(part, use_threads=False)
    pq.write_table(table, target, compression="snappy", use_deprecated_int96_timestamps=True)


def write_source(frame, folder: Path):
    # Для этих небольших таблиц хватает одного файла на источник.
    folder.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=folder.parent, prefix=".writing-") as temp:
        out = Path(temp) / "parts"
        frame.coalesce(1).write.parquet(str(out))
        part, = out.glob("part-*.parquet")
        final = Path(temp) / "data.parquet"
        normalize_parquet(part, final)
        final.replace(folder / "data.parquet")


def generate(spark, when, seed, defects="off"):
    enabled = defects == "on"
    landing = ROOT / "landing"
    for manifest in landing.glob("*/_ready.json"):
        meta = json.loads(manifest.read_text())
        if (meta["defects"], meta["seed"]) != (defects, seed):
            raise ValueError("Для другого seed или режима задайте отдельный DV_ROOT")
    day = (when - START).days + 1
    folder = ROOT / "landing" / when.isoformat()
    folder.mkdir(parents=True, exist_ok=True)
    ready = folder / "_ready.json"
    ready.unlink(missing_ok=True)
    for name, build in (
        ("stores", dimensions.stores), ("products", dimensions.products),
        ("clients", dimensions.clients), ("cards", dimensions.cards),
    ):
        frame = build(spark, day)
        if enabled and day == 3 and name == "clients":
            duplicates = frame.filter("client_id <= 200").withColumn(
                "phone", F.concat(F.col("phone"), F.lit("-dup")))
            frame = frame.unionByName(duplicates)
        write_source(frame, folder / f"src_{name}")
    events = sales.events(spark, day, seed, enabled).cache()
    try:
        write_source(sales.headers(events, day, enabled), folder / "src_receipts")
        write_source(sales.lines(events, day, enabled), folder / "src_receipt_lines")
    finally:
        events.unpersist()
    if enabled:
        line_count = pq.read_metadata(folder / "src_receipt_lines/data.parquet").num_rows
        faults = {3: ("client_unique", 200), 5: ("zero_cost", line_count),
                  7: ("open_store", 300), 8: ("opening_hours", 1800),
                  10: ("receipt_exists", 50), 11: ("receipt_volume", 4500),
                  12: ("receipt_amount", 100), 13: ("card_delay", 30)}
        entries = []
        if day in faults:
            name, count = faults[day]
            entries.append({"defect": name, "rows": count})
        (folder / "_defects.json").write_text(json.dumps(entries, indent=2))
    ready.write_text(json.dumps({"date": str(when), "seed": seed, "defects": defects}))
    print(f"Landing готов: {folder}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=parse_day, required=True)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--defects", choices=["off", "on"], default="off")
    args = parser.parse_args()
    with session() as spark:
        generate(spark, args.date, args.seed, args.defects)
