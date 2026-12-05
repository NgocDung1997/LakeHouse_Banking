"""
iceberg_maintenance.py — Iceberg table maintenance (tuning TU-007): compaction of small files (and of merge-on-read
delete files), snapshot expiry, manifest rewrite, orphan-file clean-up.

Why: every daily overwrite / MERGE / re-run adds files and a snapshot. Small files and many manifests make every
reader (Spark, Trino) slower: more files to open, more metadata to plan. Merge-on-read tables (TU-005) also keep
delete files that readers must apply until the data is compacted.

Steps per table (each can be skipped):
    1. rewrite_data_files       bin-pack small files into ~--target-file-mb files; files with delete files are
                                rewritten too (the deletes are applied) — delete-file-threshold = 1
    2. rewrite_manifests        fewer, larger manifest files (faster planning)
    3. expire_snapshots         drop snapshots older than --expire-days, keep at least --retain-last;
                                LOSES TIME TRAVEL to those snapshots (their unused files are deleted)
    4. remove_orphan_files      delete files no snapshot references, older than --orphan-days (default 3, min 1:
                                never touch files of a write that is still running)

Run (spark-client-dungafk):
    spark-submit /home/spark/jobs/tuning/iceberg_maintenance.py --tables silver.perf.small_files
    spark-submit /home/spark/jobs/tuning/iceberg_maintenance.py --namespace silver.base [--skip-expire]
Real tables (bronze / silver / gold): run only with the user's OK — step 3 removes history (time travel).
"""
import argparse
import os
import sys
import time
from typing import List

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))  # jobs/
from tuning.perf_common import file_stats  # noqa: E402


def tables_of(spark, namespace: str) -> List[str]:
    catalog = namespace.split(".", 1)[0]
    return [f"{catalog}.{r.namespace}.{r.tableName}" for r in spark.sql(f"SHOW TABLES IN {namespace}").collect()]


def snapshots(spark, table: str) -> int:
    return spark.sql(f"SELECT COUNT(*) FROM {table}.snapshots").first()[0]


def maintain(spark, table: str, args) -> None:
    catalog, name = table.split(".", 1)
    call = f"CALL {catalog}.system"
    print(f"▶ {table}: {file_stats(spark, table)}, {snapshots(spark, table)} snapshots", flush=True)

    def step(label: str, sql: str) -> None:
        start = time.perf_counter()
        row = spark.sql(sql).collect()
        print(f"    {label:<22} {time.perf_counter() - start:6.1f} s  {row[0].asDict() if row else ''}", flush=True)

    if not args.skip_compact:
        step("rewrite_data_files", f"""{call}.rewrite_data_files(table => '{name}', options => map(
                 'target-file-size-bytes', '{args.target_file_mb * 1024 * 1024}', 'min-input-files', '2',
                 'delete-file-threshold', '1', 'partial-progress.enabled', 'true'))""")
        step("rewrite_manifests", f"{call}.rewrite_manifests(table => '{name}')")
    # cut-off times come from Spark (session time zone), not from Python: the container clock is UTC while a
    # TIMESTAMP literal is read in the session time zone (+7 h), which made every snapshot look "too new".
    # Procedure arguments must be literals, hence the extra query.
    def cutoff(days: int) -> str:
        return spark.sql(f"SELECT date_format(current_timestamp() - INTERVAL {days} DAYS, "
                         f"'yyyy-MM-dd HH:mm:ss')").first()[0]

    if not args.skip_expire:
        step("expire_snapshots", f"{call}.expire_snapshots(table => '{name}', "
                                 f"older_than => TIMESTAMP '{cutoff(args.expire_days)}', "
                                 f"retain_last => {args.retain_last})")
    if not args.skip_orphans:
        step("remove_orphan_files", f"{call}.remove_orphan_files(table => '{name}', "
                                    f"older_than => TIMESTAMP '{cutoff(args.orphan_days)}')")
    print(f"  ✔ {table}: {file_stats(spark, table)}, {snapshots(spark, table)} snapshots", flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="Iceberg maintenance: compaction, snapshot expiry, orphan clean-up")
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--tables", nargs="+", help="full table names, e.g. silver.base.dim_party")
    target.add_argument("--namespace", help="every table of <catalog>.<namespace>, e.g. silver.base")
    parser.add_argument("--target-file-mb", type=int, default=128)
    parser.add_argument("--expire-days", type=int, default=7, help="expire snapshots older than this (default 7)")
    parser.add_argument("--retain-last", type=int, default=5, help="always keep this many snapshots (default 5)")
    parser.add_argument("--orphan-days", type=int, default=3,
                        help="delete orphan files older than this (default 3, minimum 1: Iceberg refuses < 24 h)")
    parser.add_argument("--skip-compact", action="store_true")
    parser.add_argument("--skip-expire", action="store_true")
    parser.add_argument("--skip-orphans", action="store_true")
    args = parser.parse_args()
    if args.orphan_days < 1:
        parser.error("--orphan-days must be >= 1 (Iceberg refuses to remove orphan files younger than 24 h)")

    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("iceberg-maintenance").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    failed = 0
    try:
        for table in (args.tables or tables_of(spark, args.namespace)):
            try:
                maintain(spark, table, args)
            except Exception as exc:   # continue with the next table
                failed += 1
                print(f"  ✘ {table}: {exc}", flush=True)
    finally:
        spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
