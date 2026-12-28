"""Экспорт текущего снимка Iceberg для чтения вне проекта."""
from tempfile import TemporaryDirectory
from pathlib import Path

from pyspark.sql import functions as F

from common import ROOT, session


def export(spark):
    target = ROOT / "reports" / "mart_sales_line.parquet"
    target.parent.mkdir(exist_ok=True)
    # Сохраняем время на часах кассы, чтобы просмотрщик не менял его
    # в зависимости от часового пояса компьютера или версии базы часовых зон.
    sales = spark.table("dv.mart_sales_line").withColumn(
        "receipt_ts", F.col("receipt_ts").cast("timestamp_ntz")
    )
    with TemporaryDirectory(dir=target.parent) as temp:
        folder = Path(temp) / "data"
        (sales.coalesce(1).sortWithinPartitions("sale_date", "receipt_id", "line_no")
         .write.option("compression", "zstd").parquet(str(folder)))
        part, = folder.glob("part-*.parquet")
        part.replace(target)
    print(target)


if __name__ == "__main__":
    with session() as spark:
        export(spark)
