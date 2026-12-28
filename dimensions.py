"""Полные срезы. День 1 соответствует 1 января 2027."""
from datetime import date

from pyspark.sql import functions as F


def city(key):
    return (F.when(key % 3 == 1, "Астана")
            .when(key % 3 == 2, "Шымкент").otherwise("Алматы"))


def stores(spark, day):
    key = F.col("id")
    supermarket = (key % 2 == 0) | ((key == 1) & F.lit(day >= 10))
    return spark.range(1, 21).select(
        key.alias("store_id"),
        F.concat(F.lit("Магазин "), key).alias("store_name"),
        city(key).alias("city"),
        F.when(supermarket, "Супермаркет").otherwise("Магазин у дома").alias("format"),
        F.lit("08:00").alias("opening_time"), F.lit("22:00").alias("closing_time"),
    )


def products(spark, day):
    key = F.col("id")
    changed = F.when(key <= (day - 1) * 20, 1).otherwise(0)
    groups = F.array(*[F.lit(x) for x in ("Напитки", "Бакалея", "Сладости", "Снеки")])
    position = ((key - 1 + changed) % 4 + 1).cast("int")
    return spark.range(1, 2001).select(
        key.alias("product_id"),
        F.concat(F.lit("Товар "), key).alias("product_name"),
        F.element_at(groups, position).alias("product_group"),
        F.lit(16).alias("vat_rate_pct"),
    )


def clients(spark, day):
    elapsed = day - 1
    key = F.col("id")
    active = spark.range(1, 50001 - elapsed).union(spark.range(50001, 50001 + elapsed))
    phone = F.concat(F.lit("TEL-"), F.lpad(key, 6, "0"),
                     F.when(key <= elapsed * 250, "-2").otherwise("-1"))
    registered = F.when(key > 50000, F.date_add(F.lit(date(2027, 1, 1)), (key - 50000).cast("int")))
    return active.select(
        key.alias("client_id"), phone.alias("phone"),
        F.when(key % 3 == 1, "Астана").when(key % 3 == 2, "Алматы").otherwise("Шымкент").alias("city"),
        registered.otherwise(F.lit(date(2026, 12, 1))).alias("registration_date"),
    )


def cards(spark, day):
    key = F.col("id")
    owner = ((key - 1) % 40000) + 1
    if day >= 2:
        owner = F.when(key == 1, 2).otherwise(owner)
    blocked = (key == 2) & F.lit(day >= 3)
    return spark.range(1, 60002 if day >= 4 else 60001).select(
        key.alias("card_id"),
        F.concat(F.lit("CARD-"), F.lpad(key, 6, "0")).alias("card_number"),
        owner.alias("client_id"),
        F.when(key % 10 == 0, "Оптовая").otherwise("Розничная").alias("card_type"),
        F.when(blocked, "Заблокирована").otherwise("Активна").alias("status"),
    )
