"""
TC-6 — bronze incremental read of payment.merchant_transaction without an index on txn_ts → tuning TU-008.

Problem: the one-day window "txn_ts >= DATE '{cob_dt}' AND txn_ts < DATE '{next_dt}'" runs in Postgres; with no
index on txn_ts every daily run scans the WHOLE table (all days), and the cost grows with the history kept.
Fix: an index on txn_ts (init-data/postgres/05_merchant_transaction.sql + the live database), like
idx_transaction_date on t24.transaction.

Fake data: perf.merchant_transaction, 500k rows per day x 10 days, rows in random time order
(fake_data/fake_postgres.py create). The variant sets the index on the PERF table only:
    before → DROP INDEX IF EXISTS perf.idx_perf_merchant_txn_ts
    after  → CREATE INDEX IF NOT EXISTS perf.idx_perf_merchant_txn_ts
Measured: (1) the window query alone in Postgres (EXPLAIN ANALYZE execution time), (2) the bronze path: read 1 day
with Jdbc.read + overwrite the cob_dt partition of bronze.perf.merchant_transaction.

Run (spark-client-dungafk):
    spark-submit /home/spark/jobs/tuning/tc6_source_index.py --variant before
    spark-submit /home/spark/jobs/tuning/tc6_source_index.py --variant after
"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))  # jobs/
from common.jdbc import Jdbc  # noqa: E402
from common.parsers import parse_date  # noqa: E402
from tuning.bronze_bench import job_schema, window, write_bronze  # noqa: E402
from tuning.perf_common import PERF_START, PG_SCHEMA, banner, bench, cores, spark_session  # noqa: E402

SOURCE = f"{PG_SCHEMA}.merchant_transaction"
INDEX = "idx_perf_merchant_txn_ts"


def set_index(db: Jdbc, variant: str) -> None:
    sql = (f"CREATE INDEX IF NOT EXISTS {INDEX} ON {SOURCE} (txn_ts)" if variant == "after"
           else f"DROP INDEX IF EXISTS {PG_SCHEMA}.{INDEX}")
    with db.connect(timeout=30) as conn, conn.cursor() as cur:
        start = time.perf_counter()
        cur.execute(sql)
        cur.execute(f"ANALYZE {SOURCE}")
        conn.commit()
        print(f"  {sql}  ({time.perf_counter() - start:.1f} s, incl. ANALYZE)")


def explain_ms(db: Jdbc, where: str) -> str:
    """Postgres execution time of the window query (the part the index changes)."""
    with db.connect(timeout=30) as conn, conn.cursor() as cur:
        cur.execute(f"EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM {SOURCE} WHERE {where}")
        plan = cur.fetchone()[0][0]
        return f"{plan['Plan']['Node Type']}, {plan['Plan']['Actual Rows']:,} rows, {plan['Execution Time']:.0f} ms"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("--variant", choices=["before", "after"], required=True)
    parser.add_argument("--cob-dt", type=parse_date, default=PERF_START)
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()

    db = Jdbc()
    set_index(db, args.variant)
    where = window("txn_ts", args.cob_dt)
    spark = spark_session("tc6")
    try:
        schema = job_schema("payment", "merchant_transaction")
        banner(f"TC-6 {args.variant}: {SOURCE} {args.cob_dt} → bronze.perf.merchant_transaction "
               f"(spark.cores.max={cores(spark)})")
        for i in range(1, args.runs + 1):
            print(f"  [TC-6 {args.variant}] Postgres window query run {i}: {explain_ms(db, where)}", flush=True)

        def run():
            df = db.read(spark, SOURCE, schema, [where])
            return write_bronze(spark, df, "merchant_transaction", args.cob_dt, SOURCE)

        bench(f"TC-6 {args.variant} bronze read+write", run, args.runs)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
