"""
TC-5 — many small files and snapshots slow every reader → tuning TU-007.

Problem: daily partition overwrites, re-runs, backfills and small appends each add files + a snapshot; nothing
compacts them. After months a table has thousands of tiny files and hundreds of manifests: Trino / Spark spend
their time opening files and planning, not reading rows.
Fix: jobs/tuning/iceberg_maintenance.py (rewrite_data_files, rewrite_manifests, expire_snapshots,
remove_orphan_files), to be scheduled (e.g. weekly) per layer.

Fake data (`prepare`): silver.perf.small_files, partitioned by cob_dt, 90 days x 20k rows = 1.8M rows, written in
--rounds (10) appends, each by 8 unsorted writer tasks → ~8 files per partition per append (7,200 files of
~250 rows) and 10+ snapshots — the shape a table gets after weeks of re-runs.
Bench: the same 2 queries in Trino (REST API, wall time) and Spark, 3 runs each:
    Q1 full aggregate      SELECT channel, COUNT(*), SUM(amount) ... GROUP BY channel
    Q2 one-month filter    ... WHERE cob_dt BETWEEN <day 31> AND <day 60> GROUP BY cob_dt
    before → as prepared;  after → after iceberg_maintenance.py (run it between the two benches).

Run (spark-client-dungafk):
    spark-submit /home/spark/jobs/tuning/tc5_small_files.py prepare
    spark-submit /home/spark/jobs/tuning/tc5_small_files.py bench --variant before
    spark-submit /home/spark/jobs/tuning/iceberg_maintenance.py --tables silver.perf.small_files --expire-days 0 --retain-last 1 --orphan-days 1
    spark-submit /home/spark/jobs/tuning/tc5_small_files.py bench --variant after
(--expire-days 0 --retain-last 1 drops the history of the perf table: fine for fake data only.)
"""
import argparse
import json
import os
import sys
import time
import urllib.request
from datetime import timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))  # jobs/
from tuning.perf_common import PERF_START, SILVER_NS, banner, bench, cores, file_stats, spark_session  # noqa: E402

TABLE = f"{SILVER_NS}.small_files"
TRINO_URL = os.environ.get("TRINO_URL", "http://trino-dungafk:8080")
D31, D60 = PERF_START + timedelta(days=30), PERF_START + timedelta(days=59)
QUERIES = {
    "Q1 full aggregate": f"SELECT channel, COUNT(*), SUM(amount) FROM {TABLE} GROUP BY channel",
    "Q2 one-month filter": f"SELECT cob_dt, COUNT(*), SUM(amount) FROM {TABLE} "
                           f"WHERE cob_dt BETWEEN DATE '{D31}' AND DATE '{D60}' GROUP BY cob_dt",
}


def trino(sql: str) -> str:
    """Run sql on Trino through its REST API (no auth, any user); returns the number of result rows."""
    req = urllib.request.Request(f"{TRINO_URL}/v1/statement", data=sql.encode(), method="POST",
                                 headers={"X-Trino-User": "tuning"})
    rows = 0
    while req is not None:
        with urllib.request.urlopen(req, timeout=300) as resp:
            body = json.loads(resp.read())
        if "error" in body:
            raise RuntimeError(body["error"].get("message"))
        rows += len(body.get("data", []))
        req = urllib.request.Request(body["nextUri"]) if body.get("nextUri") else None
    return f"{rows} rows"


def prepare(spark, args) -> None:
    banner(f"TC-5 prepare: {TABLE}, 90 days x {args.rows_per_day:,} rows in {args.rounds} appends")
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
    spark.sql(f"""CREATE TABLE {TABLE} (txn_id BIGINT, cob_dt DATE, channel STRING, amount DECIMAL(15,2))
                  USING iceberg PARTITIONED BY (cob_dt)
                  TBLPROPERTIES ('format-version'='2', 'write.distribution-mode'='none',
                                 'write.spark.fanout.enabled'='true')""")
    per_round = args.rows_per_day * 90 // args.rounds
    start = time.perf_counter()
    for r in range(args.rounds):
        spark.sql(f"""
            SELECT CAST({r * per_round} + id AS BIGINT) AS txn_id,
                   date_add(DATE '{PERF_START}', CAST(pmod(id, 90) AS INT)) AS cob_dt,
                   element_at(array('ATM', 'ONLINE', 'MOBILE', 'BRANCH'), CAST(pmod(id, 4) AS INT) + 1) AS channel,
                   CAST(10000 + pmod(hash(id, {r}), 49990000) AS DECIMAL(15,2)) AS amount
            FROM range(0, {per_round})""").repartition(8).writeTo(TABLE).append()
    print(f"  {TABLE}: {file_stats(spark, TABLE)}, "
          f"{spark.sql(f'SELECT COUNT(*) FROM {TABLE}.snapshots').first()[0]} snapshots, "
          f"{spark.sql(f'SELECT COUNT(*) FROM {TABLE}.manifests').first()[0]} manifests "
          f"({time.perf_counter() - start:.1f} s)")


def run_bench(spark, args) -> None:
    banner(f"TC-5 {args.variant}: {TABLE}: {file_stats(spark, TABLE)}, "
           f"{spark.sql(f'SELECT COUNT(*) FROM {TABLE}.manifests').first()[0]} manifests "
           f"(spark.cores.max={cores(spark)})")
    for label, sql in QUERIES.items():
        bench(f"TC-5 {args.variant} Trino {label}", lambda: trino(sql), args.runs)
    for label, sql in QUERIES.items():
        bench(f"TC-5 {args.variant} Spark {label}", lambda: f"{len(spark.sql(sql).collect())} rows", args.runs)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("prepare")
    p.add_argument("--rows-per-day", type=int, default=20_000)
    p.add_argument("--rounds", type=int, default=10)
    b = sub.add_parser("bench")
    b.add_argument("--variant", choices=["before", "after"], required=True)
    b.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    spark = spark_session("tc5")
    try:
        (prepare if args.cmd == "prepare" else run_bench)(spark, args)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
