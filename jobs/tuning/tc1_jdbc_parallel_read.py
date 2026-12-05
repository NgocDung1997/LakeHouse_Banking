"""
TC-1 — bronze JDBC read of a big incremental table (t24.transaction) → tuning TU-003.

Problem: Jdbc.read() sends ONE query; Spark reads it with ONE task / ONE connection, so a 2M-row day is fetched
row by row by a single core while the other cores of the worker are idle.
Fix (jobs/common/jdbc.py): PARALLEL_READS + _read_partitions(): a day with >= 500k rows is split into range
queries on transaction_id (max 8), read by several tasks; the job gets more cores with --conf spark.cores.max=4.

Fake data: perf.transaction, 2M rows per day (fake_data/fake_postgres.py create).
Measured: read 1 day + add technical columns + overwrite the cob_dt partition of bronze.perf.transaction.

Run (spark-client-dungafk), same date for every variant:
    spark-submit /home/spark/jobs/tuning/tc1_jdbc_parallel_read.py --variant before
    spark-submit /home/spark/jobs/tuning/tc1_jdbc_parallel_read.py --variant after
    spark-submit --conf spark.cores.max=4 /home/spark/jobs/tuning/tc1_jdbc_parallel_read.py --variant before
    spark-submit --conf spark.cores.max=4 /home/spark/jobs/tuning/tc1_jdbc_parallel_read.py --variant after
    add --full to read the whole table (10M rows, the job's full load) instead of one day
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))  # jobs/
from common.parsers import parse_date  # noqa: E402
from tuning.bronze_bench import job_schema, window, write_bronze, write_bronze_full  # noqa: E402
from tuning.perf_common import PERF_START, banner, bench, cores, spark_session  # noqa: E402
from common.jdbc import Jdbc  # noqa: E402

SOURCE = "perf.transaction"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("--variant", choices=["before", "after"], required=True)
    parser.add_argument("--cob-dt", type=parse_date, default=PERF_START)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--full", action="store_true", help="full load: whole table (5 days, 10M rows)")
    args = parser.parse_args()

    spark = spark_session("tc1")
    try:
        schema = job_schema("t24", "transaction")
        db = Jdbc()
        split = "transaction_id" if args.variant == "after" else None
        banner(f"TC-1 {args.variant}: {SOURCE} {args.cob_dt} → bronze.perf.transaction "
               f"(split={split}, spark.cores.max={cores(spark)})")

        def run():
            if args.full:   # like the job without a date: whole table, cob_dt = date of transaction_date
                df = db.read(spark, SOURCE, schema, [], split_column=split)
                return write_bronze_full(spark, df, "transaction", "transaction_date", SOURCE)
            df = db.read(spark, SOURCE, schema, [window("transaction_date", args.cob_dt)], split_column=split)
            return write_bronze(spark, df, "transaction", args.cob_dt, SOURCE)

        bench(f"TC-1 {args.variant} cores={cores(spark)}", run, args.runs)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
