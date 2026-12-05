"""
cleanup_perf.py — delete ALL fake data of the tuning lab (destructive: run only with the user's OK).

    Iceberg   every table of bronze.perf, silver.perf, gold.perf (DROP TABLE ... PURGE = data files deleted),
              then the namespaces
    Postgres  DROP SCHEMA perf CASCADE
    SFTP      every file in /home/dungnn/perf, then the folder
    MinIO     s3a://lakehouse/_staging/sftp/perf (staged copies of the perf CSV files)

Nothing outside these perf locations is touched. --yes is required.

Run (spark-client-dungafk):
    spark-submit /home/spark/jobs/tuning/cleanup_perf.py --yes
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))  # jobs/
from common.jdbc import Jdbc  # noqa: E402
from common.sftp import STAGING_URI, Sftp  # noqa: E402
from tuning.perf_common import BRONZE_NS, GOLD_NS, PG_SCHEMA, SFTP_PERF_DIR, SILVER_NS  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="Delete all fake data of the tuning lab")
    parser.add_argument("--yes", action="store_true", required=True, help="confirm the deletion")
    parser.parse_args()

    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("tuning-cleanup").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        for ns in (BRONZE_NS, SILVER_NS, GOLD_NS):
            catalog = ns.split(".")[0]
            if ns.split(".")[1] not in [r[0] for r in spark.sql(f"SHOW NAMESPACES IN {catalog}").collect()]:
                continue
            for row in spark.sql(f"SHOW TABLES IN {ns}").collect():
                spark.sql(f"DROP TABLE IF EXISTS {ns}.{row.tableName} PURGE")
                print(f"  dropped {ns}.{row.tableName}")
            spark.sql(f"DROP NAMESPACE IF EXISTS {ns}")
            print(f"  dropped namespace {ns}")
        jvm = spark._jvm
        path = jvm.org.apache.hadoop.fs.Path(f"{STAGING_URI}/perf")
        fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
        if fs.exists(path):
            fs.delete(path, True)
            print(f"  deleted {STAGING_URI}/perf")
    finally:
        spark.stop()

    with Jdbc().connect(timeout=30) as conn, conn.cursor() as cur:
        cur.execute(f"DROP SCHEMA IF EXISTS {PG_SCHEMA} CASCADE")
        conn.commit()
        print(f"  dropped Postgres schema {PG_SCHEMA}")

    with Sftp().connect() as (_, sftp):
        try:
            for name in sftp.listdir(SFTP_PERF_DIR):
                sftp.remove(f"{SFTP_PERF_DIR}/{name}")
                print(f"  deleted {SFTP_PERF_DIR}/{name}")
            sftp.rmdir(SFTP_PERF_DIR)
            print(f"  deleted {SFTP_PERF_DIR}")
        except IOError:
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
