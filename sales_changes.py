"""Журнал опубликованных строк. Запускать одним писателем после тестов витрины."""
from pyspark.sql import functions as F, Window

MART = 'dv.mart_sales_line'
LOG = 'dv.mart_sales_line_changes'


def capture(spark, day):
    current = spark.table(MART)
    columns = current.columns
    if not spark.catalog.tableExists(LOG):
        (current.limit(0).withColumn('change_date', F.lit(day))
         .withColumn('revision', F.lit(0).cast('long'))
         .withColumn('operation', F.lit('INS'))
         .writeTo(LOG).using('iceberg').partitionedBy('change_date').create())
    history = spark.table(LOG)
    revision = (history.agg(F.max('revision')).first()[0] or 0) + 1
    # При замене в одном пакете INS идёт после DEL.
    order = Window.partitionBy('receipt_line_hk').orderBy(
        F.desc('revision'), F.desc('operation'))
    previous = (history.withColumn('_rank', F.row_number().over(order))
                .filter("_rank = 1 and operation = 'INS'").select(*columns))
    removed = previous.exceptAll(current).withColumn('operation', F.lit('DEL'))
    added = current.exceptAll(previous).withColumn('operation', F.lit('INS'))
    changes = (removed.unionByName(added).withColumn('change_date', F.lit(day))
               .withColumn('revision', F.lit(revision).cast('long'))
               .select(*history.columns).persist())
    try:
        counts = {r.operation:r.n for r in changes.groupBy('operation').agg(F.count('*').alias('n')).collect()}
        if counts:
            changes.writeTo(LOG).append()
        print(f'{LOG} {day}: {counts}', flush=True)
        return counts
    finally:
        changes.unpersist()
