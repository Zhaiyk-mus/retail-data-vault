"""Изолированный тест замен, повторов, пропуска дня и удаления."""
import os
from tempfile import TemporaryDirectory
from datetime import date


def check(spark):
    from sales_changes import MART, LOG, capture
    spark.sql('create namespace if not exists dv')
    def step(day, values, expected):
        spark.sql(f"""create or replace table {MART} using iceberg as
                  select * from values {values} as t(receipt_line_hk,cost)""")
        actual = capture(spark, date(2027,1,day))
        if actual != expected:
            raise AssertionError((day,actual,expected))
    step(6,"('A',300),('B',200)",{'INS':2})
    step(7,"('A',305),('B',200)",{'DEL':1,'INS':1})
    step(7,"('A',305),('B',200)",{})
    step(8,"('A',305)",{'DEL':1})
    state = {'A':300,'B':200}
    for row in spark.sql(f"select * from {LOG} where revision > 1 order by revision, operation").collect():
        if row.operation == 'DEL':
            assert state.pop(row.receipt_line_hk) == row.cost
        else:
            state[row.receipt_line_hk] = row.cost
    assert state == {'A':305}
    print('PASS')


if __name__ == '__main__':
    with TemporaryDirectory() as tmp:
        os.environ['DV_ROOT'] = tmp
        from common import session
        with session() as spark:
            check(spark)
