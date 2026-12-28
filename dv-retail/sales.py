"""Одна кассовая смена на магазин. Все суммы и количества положительные."""
from pyspark.sql import functions as F

PER_STORE = 300
PER_DAY = 20 * PER_STORE


def receipt_key(day, store, seq):
    # Первый чек сохраняет короткий номер из учебного примера.
    suffix = F.when(seq == 1, "").otherwise(F.concat(F.lit("-"), F.lpad(seq, 3, "0")))
    return F.concat(F.lit("202701"), F.lpad(day, 2, "0"), F.lit("-"), F.lpad(store, 3, "0"), suffix)


def events(spark, day, seed, defects=False):
    """Собираем поступление и, каждые 7 дней, переоценку."""
    reprice = day in (7, 14)
    first = max(1, day - (10 if reprice else 2))
    if defects and day in (6, 9):
        first = day - (3 if day == 6 else 4)
    # Для каждой покупки задаём магазин, порядковый номер и день прихода.
    sales = spark.range((first - 1) * PER_DAY, day * PER_DAY).selectExpr(
        "int(id div 6000) + 1 as sale_day",
        "int((id div 300) % 20) + 1 as store_id",
        "int(id % 300) + 1 as seq",
    )
    sold, store, seq = F.col("sale_day"), F.col("store_id"), F.col("seq")
    # Последние 9 из 300 чеков каждого магазина поступают с опозданием.
    lag = F.when(seq <= 291, 0).when(seq <= 296, 1).otherwise(2)
    arrived = sold + lag
    if defects:
        # Недостающий пакет и сокращение объёма учитываем и при переоценке.
        arrived = F.when((store == 7) & (arrived == 7), 9).otherwise(arrived)
        sales = sales.filter((arrived != 11) | (seq <= 75))
    keep = arrived == day
    if defects and day == 6:
        keep = keep | (arrived == 5)
    if reprice:
        keep = arrived <= day
    sales = sales.filter(keep)

    # Чеки 11–15 возвращают позиции чеков 1–5 в том же магазине.
    returned = seq.between(11, 15)
    original = F.when(returned, seq - 10).otherwise(seq)
    demo = (store == 1) & (original == 1)
    code = F.xxhash64(F.lit(seed), sold, store, original)
    card = (F.when(demo & (sold == 2), 60001)
            .when(demo | ((store == 1) & (original == 2)), 1)
            .when(original % 7 == 0, F.lit(None))
            .otherwise(F.pmod(code, F.lit(59998)) + 3))
    # Позиции чека и их цены вычисляются из тех же параметров, что и итог.
    size = F.when(demo, 3).otherwise(3 + F.pmod(code, F.lit(3))).cast("int")
    price = F.when(demo, 500).otherwise(200 + F.pmod(code, F.lit(801)))
    return sales.select(
        receipt_key(sold, store, seq).alias("receipt_id"), "store_id", "sale_day",
        arrived.alias("arrived"), "seq", card.alias("card_id"),
        F.when(returned, receipt_key(sold, store, original)).alias("original_receipt_id"),
        size.alias("size"), price.alias("price"),
        (F.pmod(code, F.lit(2000))).alias("offset"),
    )


def headers(events_df, day, defects=False):
    # Демо-чек в полдень, возвраты после 20:00, остальные продажи с 08:00.
    rows = events_df.filter(F.col("arrived") == day).selectExpr(
        "receipt_id", "store_id", "seq",
        """timestamp '2027-01-01 00:00:00' + (sale_day-1) * interval 1 day
            + (case when original_receipt_id is not null then 1200 + seq
                    when seq = 1 then 720 else 480 + 2 * seq end) * interval 1 minute
            as receipt_ts""",
        "if(original_receipt_id is null, 'Продажа', 'Возврат') as receipt_type",
        "original_receipt_id", "card_id", "store_id as cashier_id",
        "if(seq % 3 = 0, 'Наличные', 'Банковская карта') as payment_method",
        "cast(size * price as decimal(12,2)) as total_amount",
    )


    if defects and day == 8:
        rows = rows.withColumn("receipt_ts", F.expr(
            "if(seq <= 90, receipt_ts - interval 5 hours, receipt_ts)"))
    if defects and day == 12:
        rows = rows.withColumn("total_amount", F.expr(
            "cast(if(seq <= 5, total_amount + 10, total_amount) as decimal(12,2))"))
    if defects and day == 13:
        rows = rows.withColumn("card_id", F.expr(
            "if(store_id = 1 and seq <= 30, 90000 + seq, card_id)"))
    return rows.drop("seq")


def lines(events_df, day, defects=False):
    # На 7-й и 14-й день повторно отправляем известные строки прошлых 10 дней.
    # Ставка 16% общая для всех товаров в dimensions.py.
    expanded = events_df.withColumn("line_no", F.explode(F.sequence(F.lit(1), F.col("size"))))
    revision = F.when(F.col("sale_day") < day, day // 7 * 5).otherwise(0) if day in (7, 14) else F.lit(0)
    rows = expanded.select(
        "receipt_id", "line_no",
        ((F.col("offset") + F.col("line_no") - 1) % 2000 + 1).alias("product_id"),
        F.lit(1).alias("quantity"),
        F.col("price").cast("decimal(12,2)").alias("amount_with_vat"),
        F.expr("cast(price / 1.16 as decimal(12,2))").alias("amount_without_vat"),
        (F.expr("price * 0.60") + revision).cast("decimal(12,2)").alias("cost"),
    )
    if defects and day == 5:
        rows = rows.withColumn("cost", F.lit(0).cast("decimal(12,2)"))
    if defects and day == 10:
        extra = (rows.filter("line_no = 1").orderBy("receipt_id").limit(50)
                 .withColumn("receipt_id", F.concat(F.lit("missing-"), F.col("receipt_id"))))
        rows = rows.unionByName(extra)
    return rows
