"""
TC-2 — bronze read of a big SFTP CSV file (card.card_txn) → tuning TU-004.

Problem: Sftp.read() parsed every file on the DRIVER into a Python list and called spark.createDataFrame(list).
The rows then cross Python → JVM on the driver (512 MB heap), so a file of a few hundred MB either fails
(OutOfMemoryError / Java heap space) or is slow, and only the driver works.
Fix (jobs/common/sftp.py): a CSV of SPARK_CSV_MIN_BYTES (32 MB) or more is downloaded to a temp file, copied to MinIO
(s3a://lakehouse/_staging/sftp/...) and read by the executors with spark.read.csv.

Fake data: /home/dungnn/perf/card_txn_20261001.csv, 2M rows ≈ 315 MB (fake_data/fake_sftp_card_txn.py).
The bench registers a perf spec "perf.card_txn" (in memory only) pointing at the perf folder.
    before → the driver path is forced (SPARK_CSV_MIN_BYTES set very high for this run)
    after  → default (the file is above 32 MB → MinIO + spark.read.csv)
Measured: Sftp.read for 1 day + add technical columns + overwrite the partition of bronze.perf.card_txn.

Run (spark-client-dungafk); add --conf spark.driver.memory=2g to see the old path finish:
    spark-submit /home/spark/jobs/tuning/tc2_sftp_big_csv.py --variant before
    spark-submit /home/spark/jobs/tuning/tc2_sftp_big_csv.py --variant after
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))  # jobs/
import common.sftp as sftp_module  # noqa: E402
from common.parsers import parse_date  # noqa: E402
from common.sftp import SFTP_SPECS, Sftp  # noqa: E402
from tuning.bronze_bench import job_schema, write_bronze  # noqa: E402
from tuning.perf_common import PERF_START, SFTP_PERF_DIR, banner, bench, cores, spark_session  # noqa: E402

SOURCE = "perf.card_txn"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("--variant", choices=["before", "after"], required=True)
    parser.add_argument("--cob-dt", type=parse_date, default=PERF_START)
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()

    SFTP_SPECS[SOURCE] = dict(SFTP_SPECS["card.card_txn"], remote_dir=SFTP_PERF_DIR)
    if args.variant == "before":
        sftp_module.SPARK_CSV_MIN_BYTES = 10 ** 15      # never take the Spark path = the code before TU-004
    spark = spark_session("tc2")
    try:
        schema = job_schema("card", "card_txn")
        reader = Sftp()
        banner(f"TC-2 {args.variant}: SFTP {SFTP_PERF_DIR}/card_txn_{args.cob_dt:%Y%m%d}.csv → bronze.perf.card_txn "
               f"(spark.cores.max={cores(spark)}, driver memory {spark.conf.get('spark.driver.memory')})")

        def run():
            df = reader.read(spark, SOURCE, schema, cob_dt=args.cob_dt)
            return write_bronze(spark, df, "card_txn", args.cob_dt, SOURCE, source_system="sftp")

        bench(f"TC-2 {args.variant}", run, args.runs)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
