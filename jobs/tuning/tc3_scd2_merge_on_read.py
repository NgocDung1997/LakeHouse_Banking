"""
TC-3 — silver SCD2 MERGE on a big dimension (silver.base.dim_account) → tuning TU-005.

Problem: Iceberg tables are copy-on-write (COW) by default: a MERGE rewrites EVERY data file that holds a matched
row. 1 % of 2M accounts changing per day are spread over all files, so the daily SCD2 MERGE rewrites the whole
table (2M rows) to close 20k versions.
Fix: the SCD tables use merge-on-read (MOR): write.merge.mode / write.update.mode / write.delete.mode =
merge-on-read. The MERGE writes only the new rows + small position-delete files; readers merge the deletes until
the table is compacted (jobs/tuning/iceberg_maintenance.py, TU-007).

Fake data: perf.account (2M accounts, fake_data/fake_postgres.py). `prepare` builds everything the bench needs:
    1. bronze.perf.account snapshots: 2026-10-01 (as generated) and 2026-10-02 (after changing 1 % = 20k accounts)
    2. silver.perf.dim_account_cow and silver.perf.dim_account_mor, both loaded with 2026-10-01 by scd2() (2M rows)
Bench: scd2() for 2026-10-02 on the COW table (before) or the MOR table (after) — the real silver YAML SQL and the
real load_patterns.scd2; the table is rolled back to its 2026-10-01 snapshot before every run.
Also measured (cost of MOR for readers): a full read of the current versions right after the MERGE.

Run (spark-client-dungafk):
    spark-submit /home/spark/jobs/tuning/tc3_scd2_merge_on_read.py prepare
    spark-submit /home/spark/jobs/tuning/tc3_scd2_merge_on_read.py bench --variant before
    spark-submit /home/spark/jobs/tuning/tc3_scd2_merge_on_read.py bench --variant after
"""
import argparse
import os
import sys
from datetime import timedelta

import yaml

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))  # jobs/
from bronze.bronze_columns import add_technical_columns  # noqa: E402
from common.dates import run_stamp  # noqa: E402
from common.jdbc import Jdbc  # noqa: E402
from common.load_patterns import overwrite_partition, scd2  # noqa: E402
from tuning.bronze_bench import job_schema  # noqa: E402
from tuning.fake_data.fake_postgres import change_accounts, create as create_pg  # noqa: E402
from tuning.perf_common import (BRONZE_NS, JOBS_DIR, PERF_START, SILVER_NS, banner, bench, cores, file_stats,  # noqa: E402
                                latest_snapshot, rollback, spark_session, timed)

D1, D2 = PERF_START, PERF_START + timedelta(days=1)
BRONZE = f"{BRONZE_NS}.account"
TABLES = {"before": f"{SILVER_NS}.dim_account_cow", "after": f"{SILVER_NS}.dim_account_mor"}
MODES = {"before": "copy-on-write", "after": "merge-on-read"}
YAML_PATH = os.path.join(JOBS_DIR, "silver", "base", "silver__base__dim_account.yaml")


def source_view(spark, cob_dt) -> str:
    """Temp view of the real silver__base__dim_account SQL, reading bronze.perf.account instead of t24."""
    with open(YAML_PATH, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    sql = cfg["source"]["sql"].replace("bronze.t24.account", BRONZE).replace("{cob_dt}", str(cob_dt))
    spark.sql(sql).createOrReplaceTempView("src_dim_account")
    return "src_dim_account"


def load_scd2(spark, table: str, cob_dt) -> int:
    view = source_view(spark, cob_dt)
    return scd2(spark, view, table, ["account_num"], "account_sk", cob_dt, f"dim_account_{run_stamp()}",
                dedup_order="__batch_id DESC")


def bronze_snapshot(spark, cob_dt) -> None:
    df = Jdbc().read(spark, "perf.account", job_schema("t24", "account"))
    out = add_technical_columns(df, cob_dt, "snapshot", "perf.account", f"account_{run_stamp()}")
    overwrite_partition(spark, out, BRONZE, f"cob_dt = DATE '{cob_dt}'", None, merge_schema=True,
                        create_table=Jdbc.create_bronze_table)


def prepare(spark, args) -> None:
    banner("TC-3 prepare")
    create_pg(argparse.Namespace(only="account", accounts=args.accounts))
    bronze_snapshot(spark, D1)
    change_accounts(argparse.Namespace(round=1, pct=1.0))
    bronze_snapshot(spark, D2)
    print(f"  {BRONZE}: {file_stats(spark, BRONZE)}")
    for variant, table in TABLES.items():
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
        seconds, rows = timed(lambda: load_scd2(spark, table, D1))
        mode = MODES[variant]
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('write.merge.mode'='{mode}', "
                  f"'write.update.mode'='{mode}', 'write.delete.mode'='{mode}')")
        print(f"  {table}: first load {rows:,} rows in {seconds:.1f} s, {mode}; {file_stats(spark, table)}")


def run_bench(spark, args) -> None:
    table = TABLES[args.variant]
    base = latest_snapshot(spark, table)
    banner(f"TC-3 {args.variant}: scd2 {D2} into {table} ({MODES[args.variant]}, spark.cores.max={cores(spark)}); "
           f"start: {file_stats(spark, table)}")

    def run():
        return f"{load_scd2(spark, table, D2):,} rows merged; {file_stats(spark, table)}"

    bench(f"TC-3 {args.variant} MERGE", run, args.runs, reset=lambda: rollback(spark, table, base))
    bench(f"TC-3 {args.variant} read current versions",
          lambda: f"{spark.sql(f'SELECT COUNT(*) FROM {table} WHERE is_current').first()[0]:,} rows", args.runs)
    rollback(spark, table, base)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("prepare")
    p.add_argument("--accounts", type=int, default=2_000_000)
    b = sub.add_parser("bench")
    b.add_argument("--variant", choices=["before", "after"], required=True)
    b.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    spark = spark_session("tc3")
    try:
        (prepare if args.cmd == "prepare" else run_bench)(spark, args)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
