from common import session

with session() as spark:

    spark.sql("CREATE NAMESPACE IF NOT EXISTS dv")

    print("\n=== ДАТЫ ЗАГРУЗКИ ===")

    spark.sql("""
        SELECT
            MIN(load_date) AS first_date,
            MAX(load_date) AS last_date,
            COUNT(DISTINCT load_date) AS days
        FROM dv.raw_receipts
    """).show()

    print("\n=== ПЕРВЫЕ 10 ПРОДАЖ ===")

    spark.sql("""
        SELECT
            sale_date,
            receipt_id,
            store_id,
            product_id,
            quantity,
            amount_with_vat,
            cost
        FROM dv.mart_sales_line
        LIMIT 10
    """).show(truncate=False)

    print("\n=== ОБЩАЯ СТАТИСТИКА ===")

    spark.sql("""
        SELECT
            COUNT(DISTINCT receipt_id) AS receipts,
            COUNT(*) AS positions
        FROM dv.mart_sales_line
    """).show()

    print("\n=== ПРОДАЖИ ПО ДНЯМ ===")

    spark.sql("""
        SELECT
            sale_date,
            COUNT(DISTINCT receipt_id) AS receipts,
            COUNT(*) AS positions,
            SUM(amount_with_vat) AS revenue
        FROM dv.mart_sales_line
        GROUP BY sale_date
        ORDER BY sale_date
    """).show(20, False)

    print("\n=== НАШ ЧЕК ПО КАРТЕ 60001 ===")

    spark.sql("""
        SELECT
            sale_date,
            receipt_id,
            line_no,
            card_id,
            client_id,
            amount_with_vat,
            cost
        FROM dv.mart_sales_line
        WHERE receipt_id = '20270102-001'
        ORDER BY line_no
    """).show(truncate=False)
    