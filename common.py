"""Общие настройки генератора и загрузки в Raw."""
import argparse
import os
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(os.environ.get("DV_ROOT", Path(__file__).resolve().parent)).resolve()
START = date(2027, 1, 1)
END = START + timedelta(days=13)
SOURCES = ("stores", "products", "clients", "cards", "receipts", "receipt_lines")
PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1"


def parse_day(value):
    day = date.fromisoformat(value)
    if not START <= day <= END:
        raise argparse.ArgumentTypeError(f"Ожидается дата от {START} до {END}")
    return day


def session():
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    jar = os.environ.get("ICEBERG_JAR")
    return (
        SparkSession.builder.master("local[2]").appName("dv-retail")
        .config("spark.jars" if jar else "spark.jars.packages", jar or PACKAGE)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.spark_catalog", "org.apache.iceberg.spark.SparkSessionCatalog")
        .config("spark.sql.catalog.spark_catalog.type", "hadoop")
        .config("spark.sql.catalog.spark_catalog.warehouse", str(ROOT / "warehouse"))
        .config("spark.sql.warehouse.dir", str(ROOT / "warehouse"))
        .config("spark.sql.session.timeZone", "Asia/Almaty")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
