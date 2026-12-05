"""
fake_silver.py — big fake SILVER tables for the gold benchmarks (TC-4, c360), generated directly in Spark
(spark.range + hash expressions: deterministic, no source / bronze run needed). Written to silver.perf.* with the
same column names and types as silver.base.*, plus gold.perf.agg_party_cashflow_daily built by the REAL gold
YAML SQL of gold__common__agg_party_cashflow_daily.

    silver.perf.dim_party             --customers (200k), one open version each (party_sk = customer_id)
    silver.perf.fact_transaction      --txn-per-day (1M) x --days (35) from 2026-10-01, partition cob_dt
    silver.perf.fact_account_balance  2 accounts per customer, only for the last --snapshot-days (5) dates
    silver.perf.fact_loan_balance     1 loan per 10 customers, the same dates
    gold.perf.agg_party_cashflow_daily  every fact_transaction date (timed per date: the daily cost it adds)

Run (spark-client-dungafk; more cores make the generation faster, they do not change the data):
    spark-submit --conf spark.cores.max=4 /home/spark/jobs/tuning/fake_data/fake_silver.py
        [--customers 200000] [--txn-per-day 1000000] [--days 35] [--snapshot-days 5] [--only cashflow]
"""
import argparse
import os
import sys
import time

import yaml

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))  # jobs/
from tuning.perf_common import (GOLD_NS, JOBS_DIR, SILVER_NS, file_stats, perf_dates,  # noqa: E402
                                spark_session)

CASHFLOW_YAML = os.path.join(JOBS_DIR, "gold", "common", "gold__common__agg_party_cashflow_daily.yaml")


def _r(expr: str, salt: int) -> str:
    """Deterministic number in [0, 1) from a column expression."""
    return f"(pmod(hash({expr}, {salt}), 1000000) / 1000000.0)"


def _pick(values, expr: str, salt: int) -> str:
    arr = "array(" + ", ".join(f"'{v}'" for v in values) + ")"
    return f"element_at({arr}, CAST(floor({_r(expr, salt)} * {len(values)}) AS INT) + 1)"


def write(spark, df, table: str, partitioned: bool) -> None:
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    writer = (df.writeTo(table).using("iceberg").tableProperty("format-version", "2")
              .tableProperty("write.distribution-mode", "hash"))   # one file per partition per writer task
    if partitioned:
        writer = writer.partitionedBy(df["cob_dt"])
    start = time.perf_counter()
    writer.create()
    print(f"  {table}: {file_stats(spark, table)}  ({time.perf_counter() - start:.1f} s)", flush=True)


def dim_party(spark, a):
    return spark.sql(f"""
        SELECT CAST(id AS BIGINT) AS party_sk, CAST(id AS INT) AS customer_id, 'INDIVIDUAL' AS party_type,
               {_pick(['M', 'F'], 'id', 1)} AS gender, {_pick(['18-25', '26-35', '36-45', '46-60', '60+'], 'id', 2)}
               AS age_band, {_pick(['TP.HCM', 'Hà Nội', 'Đà Nẵng', 'Cần Thơ'], 'id', 3)} AS city,
               {_pick(['RETAIL', 'RETAIL', 'PRIORITY', 'VIP'], 'id', 4)} AS customer_segment, true AS is_active,
               DATE '2020-01-01' AS register_date, DATE '1900-01-01' AS valid_from, DATE '9999-12-31' AS valid_to,
               true AS is_current, sha2(CAST(id AS STRING), 256) AS _row_hash, 'perf' AS _batch_id,
               current_timestamp() AS _updated_at, DATE '2026-10-01' AS cob_dt
        FROM range(1, {a.customers + 1})""")


def fact_transaction(spark, a, dates):
    start, n = dates[0], len(dates)
    return spark.sql(f"""
        SELECT CAST(id AS INT) AS transaction_id, cob_dt,
               CAST(cob_dt AS TIMESTAMP_NTZ) + make_interval(0, 0, 0, 0, 0, 0, floor({_r('id', 5)} * 86399))
               AS transaction_ts,
               CAST(acc AS BIGINT) AS account_sk, CAST(1 + pmod(acc, {a.customers}) AS BIGINT) AS party_sk,
               concat('19', lpad(CAST(acc AS STRING), 10, '0')) AS account_num, ttype AS transaction_type,
               CASE WHEN ttype = 'DEPOSIT' THEN 'IN' ELSE 'OUT' END AS direction, amount,
               CASE WHEN ttype = 'DEPOSIT' THEN amount ELSE -amount END AS signed_amount,
               {_pick(['SUCCESS', 'SUCCESS', 'SUCCESS', 'SUCCESS', 'FAILED', 'PENDING'], 'id', 6)}
               AS transaction_status, {_pick(['ATM', 'ONLINE', 'MOBILE', 'BRANCH'], 'id', 7)} AS channel,
               CAST(NULL AS STRING) AS description, 'perf' AS _batch_id, current_timestamp() AS _updated_at
        FROM (SELECT id, date_add(DATE '{start}', CAST(pmod(id, {n}) AS INT)) AS cob_dt,
                     1 + pmod(hash(id, 8), {a.customers * 2}) AS acc,
                     {_pick(['DEPOSIT', 'WITHDRAWAL', 'TRANSFER', 'PAYMENT'], 'id', 9)} AS ttype,
                     CAST(10000 + {_r('id', 10)} * 49990000 AS DECIMAL(15,2)) AS amount
              FROM range(1, {a.txn_per_day * n + 1}))""")


def fact_account_balance(spark, a, dates):
    values = ", ".join(f"DATE '{d}'" for d in dates)
    return spark.sql(f"""
        SELECT d.cob_dt, CAST(r.id AS BIGINT) AS account_sk, CAST(1 + pmod(r.id, {a.customers}) AS BIGINT) AS party_sk,
               concat('19', lpad(CAST(r.id AS STRING), 10, '0')) AS account_num,
               CAST(1 + pmod(r.id, {a.customers}) AS INT) AS customer_id,
               {_pick(['ACTIVE', 'ACTIVE', 'ACTIVE', 'FROZEN', 'CLOSED'], 'r.id', 11)} AS account_status,
               CAST({_r('r.id', 12)} * 500000000 AS DECIMAL(15,2)) AS balance, 'perf' AS _batch_id,
               current_timestamp() AS _updated_at
        FROM range(1, {a.customers * 2 + 1}) r CROSS JOIN (SELECT explode(array({values})) AS cob_dt) d""")


def fact_loan_balance(spark, a, dates):
    values = ", ".join(f"DATE '{d}'" for d in dates)
    return spark.sql(f"""
        SELECT d.cob_dt, CAST(r.id AS INT) AS contract_id, CAST(r.id AS BIGINT) AS contract_sk, 1L AS product_sk,
               CAST(r.id * 10 AS BIGINT) AS party_sk, CAST(NULL AS BIGINT) AS account_sk,
               CAST(r.id * 10 AS INT) AS customer_id, 'PERF' AS product_code, 'ACTIVE' AS contract_status,
               CAST(500000000 AS DECIMAL(18,2)) AS principal_amount,
               CAST({_r('r.id', 13)} * 500000000 AS DECIMAL(18,2)) AS outstanding_balance,
               CAST(floor({_r('r.id', 14)} * 120) AS INT) AS days_past_due, 'perf' AS dpd_bucket, 1 AS ifrs9_stage,
               1 AS debt_group_contract, CAST(1 + floor({_r('r.id', 15)} * 5) AS INT) AS debt_group,
               'perf' AS debt_group_name, false AS is_npl, false AS is_npl_contract,
               CAST(0 AS DECIMAL(6,4)) AS provision_rate, CAST(0 AS DECIMAL(18,2)) AS specific_provision_amount,
               CAST(0 AS DECIMAL(18,2)) AS general_provision_amount, 'perf' AS _batch_id,
               current_timestamp() AS _updated_at
        FROM range(1, {a.customers // 10 + 1}) r CROSS JOIN (SELECT explode(array({values})) AS cob_dt) d""")


def cashflow(spark, dates) -> None:
    """gold.perf.agg_party_cashflow_daily with the real gold YAML SQL, one date at a time (as the daily job)."""
    with open(CASHFLOW_YAML, encoding="utf-8") as f:
        sql = yaml.safe_load(f)["source"]["sql"].replace("silver.base.", f"{SILVER_NS}.")
    target = f"{GOLD_NS}.agg_party_cashflow_daily"
    spark.sql(f"DROP TABLE IF EXISTS {target} PURGE")
    times = []
    for d in dates:
        start = time.perf_counter()
        df = spark.sql(sql.replace("{cob_dt}", str(d)))
        if not spark.catalog.tableExists(target):
            df.writeTo(target).using("iceberg").tableProperty("format-version", "2").partitionedBy(df["cob_dt"]).create()
        else:
            df.writeTo(target).overwritePartitions()
        times.append(time.perf_counter() - start)
    print(f"  {target}: {file_stats(spark, target)}; per date: min {min(times):.1f} s, "
          f"median {sorted(times)[len(times) // 2]:.1f} s, max {max(times):.1f} s", flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="Big fake silver tables for the gold benchmarks (tuning TC-4)")
    parser.add_argument("--customers", type=int, default=200_000)
    parser.add_argument("--txn-per-day", type=int, default=1_000_000)
    parser.add_argument("--days", type=int, default=35)
    parser.add_argument("--snapshot-days", type=int, default=5)
    parser.add_argument("--only", choices=["cashflow"], help="rebuild only the gold cashflow table")
    args = parser.parse_args()
    dates = perf_dates(args.days)
    snap = dates[-args.snapshot_days:]
    spark = spark_session("fake-silver")
    try:
        if not args.only:
            write(spark, dim_party(spark, args), f"{SILVER_NS}.dim_party", False)
            write(spark, fact_transaction(spark, args, dates), f"{SILVER_NS}.fact_transaction", True)
            write(spark, fact_account_balance(spark, args, snap), f"{SILVER_NS}.fact_account_balance", True)
            write(spark, fact_loan_balance(spark, args, snap), f"{SILVER_NS}.fact_loan_balance", True)
        cashflow(spark, dates)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
