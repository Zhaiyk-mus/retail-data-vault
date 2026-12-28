"""Добавляет срезы в Raw, сверяет повторные загрузки."""
import argparse
import json

from pyspark.sql import functions as F

from common import ROOT, SOURCES, parse_day, session


def load(spark, when):
    folder = ROOT / "landing" / when.isoformat()
    meta = json.loads((folder / "_ready.json").read_text())
    if meta["date"] != str(when):
        raise ValueError("Дата в метаданных расходится с датой запуска")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS dv")
    for name in SOURCES:
        source = f"src_{name}"
        table = f"dv.raw_{name}"
        data = (spark.read.parquet(str(folder / source / "data.parquet"))
                .withColumn("load_date", F.lit(when))
                .withColumn("record_source", F.lit(source)))
        if not spark.catalog.tableExists(table):
            data.writeTo(table).using("iceberg").partitionedBy("load_date").create()
        else:
            previous = spark.table(table).filter(F.col("load_date") == when).select(*data.columns)
            if not previous.isEmpty():
                if not previous.exceptAll(data).isEmpty() or not data.exceptAll(previous).isEmpty():
                    raise ValueError(f"{table}: изменились данные за {when}. Проверь seed и выгрузку.")
                print(f"{table}: уже загружено, строки совпали", flush=True)
                continue
            data.writeTo(table).append()
        print(f"{table}: добавлен день {when}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=parse_day, required=True)
    args = parser.parse_args()
    with session() as spark:
        load(spark, args.date)
