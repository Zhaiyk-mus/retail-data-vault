"""Последовательная генерация и загрузка одной даты или диапазона."""
import argparse
from datetime import timedelta
from fcntl import LOCK_EX, LOCK_NB, flock

from common import ROOT, parse_day, session
from generate import generate
from load_raw import load


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("date", type=parse_day)
    parser.add_argument("--through", type=parse_day)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--defects", choices=["off", "on"], default="off")
    parser.add_argument("--publish", action="store_true", help="Построить Vault и витрину")
    parser.add_argument("--daily", action="store_true", help="Публиковать после каждой даты")
    args = parser.parse_args()
    ROOT.mkdir(exist_ok=True, parents=True)
    last = args.through or args.date
    if last < args.date:
        parser.error("Конечная дата раньше начальной")
    with (ROOT / ".run.lock").open("a") as lock:
        flock(lock, LOCK_EX | LOCK_NB)
        with session() as spark:
            when = args.date
            while when <= last:
                generate(spark, when, args.seed, args.defects)
                load(spark, when)
                if args.publish and (args.daily or when == last):
                    from pipeline import publish
                    latest = spark.sql("select max(load_date) from dv.raw_stores").first()[0]
                    publish(spark, max(when, latest))
                when += timedelta(days=1)


if __name__ == "__main__":
    main()
