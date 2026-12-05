"""
backdate_tuning.py — back-dated runs over ONE MONTH (30 business dates): cases BD-1 … BD-7 (docs/known_issues.md
Part B, TU-023 …). Fake data only (perf area). Every case writes its BEFORE and AFTER into separate perf tables and
checks that both give the same rows.

    BD-1  bronze incremental, 30 dates: one JDBC query + one commit per date vs. ONE range query + ONE commit
    BD-2  silver fact (fact_transaction SQL), 30 dates: per date vs. per-date SQL in one UNION + one commit vs. one
          range SQL
    BD-3  gold c360 (30-day window), 30 dates: per date vs. UNION + one commit vs. one range SQL
    BD-4  SCD2 dimension corrected from an old date: roll back + scd2() date by date vs. scd2_replay() (one MERGE)
    BD-5  one Spark app per date (Airflow backfill = one DAG run per date) vs. one app for the whole range
          (timed from the host by a shell loop around `load-dates`, see below)
    BD-6  three apps writing the same table in parallel vs. one app (shell, `load-dates`)
    BD-7  reading a table after a date-by-date backfill vs. after a range write, then after compaction

Fake data:
    perf.transaction: fake_data/fake_postgres.py create --only transaction --txn-per-day 200000 --txn-days 30
    silver.perf.* / gold.perf.*: fake_data/fake_silver.py (TC-4) and sql_tuning.py prepare (dim_account_hist)
    prepare-scd: bronze.perf.account_snap_v1 / _v2 (200k accounts x 30 dates; v2 = corrected from 2026-10-05) and
                 silver.perf.dim_account_bd loaded date by date from v1 (+ the snapshot id after every date)

Run (spark-client-dungafk):
    spark-submit /home/spark/jobs/tuning/backdate_tuning.py prepare-scd
    spark-submit /home/spark/jobs/tuning/backdate_tuning.py bench --case bd1     (bd1 first: bd2 / bd7 read its table)
    spark-submit /home/spark/jobs/tuning/backdate_tuning.py load-dates --from 2026-10-01 --to 2026-10-30 \\
                 --table transaction_bd_apps [--range]                            (BD-5 / BD-6, timed by the caller)
"""
import argparse
import importlib.util
import os
import sys
from datetime import date, timedelta
from functools import reduce

import yaml

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))  # jobs/
from common.dates import run_stamp  # noqa: E402
from common.parsers import parse_date  # noqa: E402
from tuning.perf_common import (BRONZE_NS, GOLD_NS, JOBS_DIR, PERF_START, SILVER_NS, banner, bench,  # noqa: E402
                                cores, file_stats, latest_snapshot, perf_dates, spark_session, timed)

SOURCE = "perf.transaction"
DATES = perf_dates(30)                                   # 2026-10-01 .. 2026-10-30
C360_DATES = perf_dates(35)[-30:]                        # 2026-10-06 .. 2026-11-04 (fake_silver.py dates)
SCD_FROM = date(2026, 10, 5)                             # BD-4: corrected data from this date on
BD_DIM = f"{SILVER_NS}.dim_account_bd"
SNAPS = f"{SILVER_NS}.dim_account_bd_snaps"


# ============================================================================ helpers
def set_snapshot(spark, table: str, snapshot_id: int) -> None:
    """Make any snapshot current (also one that is no longer an ancestor, unlike rollback_to_snapshot)."""
    catalog, rest = table.split(".", 1)
    spark.sql(f"CALL {catalog}.system.set_current_snapshot('{rest}', {snapshot_id})")


def same_rows(spark, a: str, b: str, skip=("_batch_id", "_updated_at")) -> str:
    """'IDENTICAL (n rows)' when both tables hold exactly the same rows (all columns except `skip`)."""
    cols = ", ".join(f"`{c}`" for c in spark.table(a).columns if c not in skip)
    only_a = spark.sql(f"SELECT {cols} FROM {a} EXCEPT ALL SELECT {cols} FROM {b}").count()
    only_b = spark.sql(f"SELECT {cols} FROM {b} EXCEPT ALL SELECT {cols} FROM {a}").count()
    n = spark.table(a).count()
    return f"{'IDENTICAL' if only_a == only_b == 0 else 'DIFFERENT'} ({n:,} rows; only {a}: {only_a}, only {b}: {only_b})"


def pair(label: str, before, after, runs: int, reset=None) -> None:
    for fn in (before, after):           # one untimed warm-up each
        if reset:
            reset()
        fn()
    bench(f"{label} BEFORE", before, runs, reset)
    bench(f"{label} AFTER", after, runs, reset)


def union_view(spark, dfs, view: str) -> None:
    reduce(lambda x, y: x.unionByName(y), dfs).createOrReplaceTempView(view)


def in_list(dates) -> str:
    return ", ".join(f"DATE '{d}'" for d in dates)


# ============================================================================ BD-1 bronze (and BD-5 / BD-6 / BD-7)
def bronze_loop(spark, table: str, dates) -> str:
    """Like ingest_table.py today: one window query + one overwrite_partition commit per date."""
    from common.jdbc import Jdbc
    from tuning.bronze_bench import job_schema, window, write_bronze
    db, schema = Jdbc(), job_schema("t24", "transaction")
    for d in dates:
        write_bronze(spark, db.read(spark, SOURCE, schema, [window("transaction_date", d)]), table, d, SOURCE)
    return f"{len(dates)} dates, {file_stats(spark, f'{BRONZE_NS}.{table}')}"


def bronze_range(spark, table: str, dates) -> str:
    """ONE query for the whole window, cob_dt = date of transaction_date, ONE commit replacing the range."""
    from pyspark.sql import functions as F
    from bronze.bronze_columns import add_technical_columns
    from common.jdbc import Jdbc
    from common.load_patterns import overwrite_partition
    from tuning.bronze_bench import job_schema
    first, last = dates[0], dates[-1]
    cond = f"transaction_date >= DATE '{first}' AND transaction_date < DATE '{last + timedelta(days=1)}'"
    df = Jdbc().read(spark, SOURCE, job_schema("t24", "transaction"), [cond])
    target = f"{BRONZE_NS}.{table}"
    out = add_technical_columns(df, F.to_date(F.col("transaction_date")), "incremental", SOURCE,
                                f"{table}_{run_stamp()}")
    overwrite_partition(spark, out, target, f"cob_dt BETWEEN DATE '{first}' AND DATE '{last}'", None,
                        merge_schema=True, create_table=Jdbc.create_bronze_table)
    return f"{len(dates)} dates, {file_stats(spark, target)}"


def bd1(spark, runs):
    loop, rng = "transaction_bd_loop", "transaction_bd_range"
    pair("BD-1 bronze 30 dates (per date -> one range query)", lambda: bronze_loop(spark, loop, DATES),
         lambda: bronze_range(spark, rng, DATES), runs)
    print(f"  compare: {same_rows(spark, f'{BRONZE_NS}.{loop}', f'{BRONZE_NS}.{rng}')}")


def bd7(spark, runs):
    """Read cost after the BD-1 backfills (loop table = 30 commits per run, range table = 1), then after compaction."""
    from tuning.sql_tuning import trino
    agg = "SELECT cob_dt, COUNT(*), SUM(amount) FROM {t} GROUP BY cob_dt ORDER BY cob_dt"
    for name in ("transaction_bd_loop", "transaction_bd_range"):
        t = f"{BRONZE_NS}.{name}"
        snaps = spark.sql(f"SELECT COUNT(*) FROM {t}.snapshots").first()[0]
        manifests = spark.sql(f"SELECT COUNT(*) FROM {t}.manifests").first()[0]
        print(f"  {t}: {file_stats(spark, t)}, {snaps} snapshots, {manifests} manifests", flush=True)
        bench(f"BD-7 Spark read {name}", lambda t=t: str(spark.sql(agg.format(t=t)).count()), runs)
        bench(f"BD-7 Trino read {name}", lambda t=t: trino(agg.format(t=t)), runs)
    t = f"{BRONZE_NS}.transaction_bd_loop"
    seconds, _ = timed(lambda: (spark.sql(f"CALL bronze.system.rewrite_data_files(table => 'perf.transaction_bd_loop', "
                                          f"options => map('min-input-files', '2'))").collect(),
                                spark.sql("CALL bronze.system.rewrite_manifests('perf.transaction_bd_loop')").collect()))
    manifests = spark.sql(f"SELECT COUNT(*) FROM {t}.manifests").first()[0]
    print(f"  compaction of {t}: {seconds:.1f} s → {file_stats(spark, t)}, {manifests} manifests", flush=True)
    bench("BD-7 Spark read transaction_bd_loop after compaction", lambda: str(spark.sql(agg.format(t=t)).count()), runs)
    bench("BD-7 Trino read transaction_bd_loop after compaction", lambda: trino(agg.format(t=t)), runs)


# ============================================================================ BD-2 silver fact
def fact_sql() -> str:
    path = os.path.join(JOBS_DIR, "silver", "base", "silver__base__fact_transaction.yaml")
    with open(path, encoding="utf-8") as f:
        sql = yaml.safe_load(f)["source"]["sql"]
    return (sql.replace("bronze.t24.transaction", f"{BRONZE_NS}.transaction_bd_range")
               .replace("silver.base.dim_account", f"{SILVER_NS}.dim_account_hist")
               .replace("silver.base.dim_party", f"{SILVER_NS}.dim_party"))


FACT_RANGE_SQL = f"""
    SELECT b.transaction_id, b.cob_dt, b.transaction_date AS transaction_ts,
           COALESCE(a.account_sk, -1) AS account_sk, COALESCE(p.party_sk, -1) AS party_sk,
           TRIM(b.account_num) AS account_num, UPPER(TRIM(b.transaction_type)) AS transaction_type,
           CASE WHEN UPPER(TRIM(b.transaction_type)) = 'DEPOSIT' THEN 'IN' ELSE 'OUT' END AS direction,
           b.amount,
           CASE WHEN UPPER(TRIM(b.transaction_type)) = 'DEPOSIT' THEN b.amount ELSE -b.amount END AS signed_amount,
           UPPER(TRIM(b.status)) AS transaction_status, UPPER(TRIM(b.channel)) AS channel,
           TRIM(b.description) AS description
    FROM {BRONZE_NS}.transaction_bd_range b
    LEFT JOIN (SELECT * FROM {SILVER_NS}.dim_account_hist
               WHERE valid_from <= DATE '{{to_dt}}' AND valid_to >= DATE '{{from_dt}}') a
           ON a.account_num = TRIM(b.account_num) AND b.cob_dt BETWEEN a.valid_from AND a.valid_to
    LEFT JOIN (SELECT * FROM {SILVER_NS}.dim_party
               WHERE valid_from <= DATE '{{to_dt}}' AND valid_to >= DATE '{{from_dt}}') p
           ON p.customer_id = a.customer_id AND b.cob_dt BETWEEN p.valid_from AND p.valid_to
    WHERE b.cob_dt BETWEEN DATE '{{from_dt}}' AND DATE '{{to_dt}}'"""


def bd2(spark, runs):
    from common.load_patterns import overwrite_where
    sql, dates = fact_sql(), DATES
    t = {v: f"{SILVER_NS}.fact_transaction_bd_{v}" for v in ("loop", "union", "range")}

    def loop():
        for d in dates:
            spark.sql(sql.replace("{cob_dt}", str(d))).createOrReplaceTempView("bd2_view")
            overwrite_where(spark, "bd2_view", t["loop"], f"cob_dt = DATE '{d}'", f"bd2_{run_stamp()}", ["cob_dt"])
        return file_stats(spark, t["loop"])

    def union():
        union_view(spark, [spark.sql(sql.replace("{cob_dt}", str(d))) for d in dates], "bd2_view")
        overwrite_where(spark, "bd2_view", t["union"], f"cob_dt IN ({in_list(dates)})", f"bd2_{run_stamp()}",
                        ["cob_dt"])
        return file_stats(spark, t["union"])

    def rng():
        spark.sql(FACT_RANGE_SQL.replace("{from_dt}", str(dates[0])).replace("{to_dt}", str(dates[-1]))) \
            .createOrReplaceTempView("bd2_view")
        overwrite_where(spark, "bd2_view", t["range"], f"cob_dt BETWEEN DATE '{dates[0]}' AND DATE '{dates[-1]}'",
                        f"bd2_{run_stamp()}", ["cob_dt"])
        return file_stats(spark, t["range"])

    pair("BD-2 silver fact 30 dates (per date -> UNION, one commit)", loop, union, runs)
    bench("BD-2 silver fact 30 dates: one range SQL", rng, runs)
    print(f"  compare loop/union: {same_rows(spark, t['loop'], t['union'])}")
    print(f"  compare loop/range: {same_rows(spark, t['loop'], t['range'])}")


# ============================================================================ BD-3 gold c360
def _run_gold():
    spec = importlib.util.spec_from_file_location("run_gold", os.path.join(JOBS_DIR, "gold", "run_gold.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _perf(sql: str) -> str:
    return sql.replace("silver.base.", f"{SILVER_NS}.").replace("gold.common.", f"{GOLD_NS}.")


C360_RANGE_SQL = f"""
    WITH d AS (
        SELECT DISTINCT cob_dt AS d FROM {SILVER_NS}.fact_account_balance
        WHERE cob_dt BETWEEN DATE '{{from_dt}}' AND DATE '{{to_dt}}'),
    party AS (
        SELECT d.d, p.customer_id, p.party_sk, p.customer_segment, p.age_band, p.gender, p.city, p.is_active
        FROM {SILVER_NS}.dim_party p JOIN d ON d.d BETWEEN p.valid_from AND p.valid_to),
    acct AS (
        SELECT cob_dt AS d, customer_id, CAST(COUNT(*) AS BIGINT) AS account_cnt,
               CAST(SUM(CASE WHEN account_status = 'ACTIVE' THEN 1 ELSE 0 END) AS BIGINT) AS active_account_cnt,
               CAST(SUM(balance) AS DECIMAL(20,2)) AS total_balance
        FROM {SILVER_NS}.fact_account_balance
        WHERE cob_dt BETWEEN DATE '{{from_dt}}' AND DATE '{{to_dt}}'
        GROUP BY cob_dt, customer_id),
    loan_map AS (   -- per date: the latest loan date on / before it (the {{lookup.loan_as_of_dt}} of each date)
        SELECT d.d, MAX(l.cob_dt) AS loan_dt
        FROM d JOIN (SELECT DISTINCT cob_dt FROM {SILVER_NS}.fact_loan_balance WHERE cob_dt <= DATE '{{to_dt}}') l
          ON l.cob_dt <= d.d
        GROUP BY d.d),
    loan_agg AS (
        SELECT cob_dt AS loan_dt, customer_id, CAST(COUNT(*) AS BIGINT) AS loan_cnt,
               CAST(SUM(outstanding_balance) AS DECIMAL(20,2)) AS loan_outstanding, MAX(days_past_due) AS max_dpd,
               MAX(debt_group) AS worst_debt_group, MAX(cob_dt) AS loan_as_of_dt
        FROM {SILVER_NS}.fact_loan_balance
        WHERE cob_dt IN (SELECT loan_dt FROM loan_map)
        GROUP BY cob_dt, customer_id),
    loan AS (SELECT m.d, a.* FROM loan_map m JOIN loan_agg a ON a.loan_dt = m.loan_dt),
    cf AS (         -- cashflow summed per customer and day once, then over each 30-day window
        SELECT cob_dt, customer_id, SUM(txn_cnt) AS c, SUM(in_amount) AS i, SUM(out_amount) AS o
        FROM {GOLD_NS}.agg_party_cashflow_daily
        WHERE cob_dt BETWEEN date_sub(DATE '{{from_dt}}', 29) AND DATE '{{to_dt}}'
        GROUP BY cob_dt, customer_id),
    txn AS (
        SELECT d.d, cf.customer_id, CAST(SUM(cf.c) AS BIGINT) AS txn_cnt_30d,
               CAST(NULLIF(SUM(cf.i), 0) AS DECIMAL(20,2)) AS txn_in_amt_30d,
               CAST(NULLIF(SUM(cf.o), 0) AS DECIMAL(20,2)) AS txn_out_amt_30d, MAX(cf.cob_dt) AS last_txn_dt
        FROM d JOIN cf ON cf.cob_dt BETWEEN date_sub(d.d, 29) AND d.d
        GROUP BY d.d, cf.customer_id)
    SELECT p.d AS cob_dt, p.customer_id, p.party_sk, p.customer_segment, p.age_band, p.gender, p.city, p.is_active,
           COALESCE(a.account_cnt, 0L) AS account_cnt, COALESCE(a.active_account_cnt, 0L) AS active_account_cnt,
           a.total_balance, COALESCE(l.loan_cnt, 0L) AS loan_cnt, l.loan_outstanding, l.max_dpd,
           l.worst_debt_group, l.loan_as_of_dt, COALESCE(t.txn_cnt_30d, 0L) AS txn_cnt_30d,
           t.txn_in_amt_30d, t.txn_out_amt_30d, t.last_txn_dt
    FROM party p
    LEFT JOIN acct a ON a.d = p.d AND a.customer_id = p.customer_id
    LEFT JOIN loan l ON l.d = p.d AND l.customer_id = p.customer_id
    LEFT JOIN txn  t ON t.d = p.d AND t.customer_id = p.customer_id"""


def bd3(spark, runs):
    from common.load_patterns import overwrite_where
    rg = _run_gold()
    with open(os.path.join(JOBS_DIR, "gold", "c360", "gold__c360__c360_customer_snapshot.yaml"), encoding="utf-8") as f:
        src = yaml.safe_load(f)["source"]
    sql = _perf(src["sql"])
    lookups = {"lookups": {n: _perf(s) for n, s in src["lookups"].items()}}
    dates = C360_DATES
    t = {v: f"{GOLD_NS}.c360_bd_{v}" for v in ("loop", "range")}

    def day(d):
        return spark.sql(rg.render(sql, d, rg.lookup_literals(spark, lookups, d)))

    def loop():
        for d in dates:
            day(d).createOrReplaceTempView("bd3_view")
            overwrite_where(spark, "bd3_view", t["loop"], f"cob_dt = DATE '{d}'", f"bd3_{run_stamp()}", ["cob_dt"])
        return file_stats(spark, t["loop"])

    def rng():
        spark.sql(C360_RANGE_SQL.replace("{from_dt}", str(dates[0])).replace("{to_dt}", str(dates[-1]))) \
            .createOrReplaceTempView("bd3_view")
        overwrite_where(spark, "bd3_view", t["range"], f"cob_dt BETWEEN DATE '{dates[0]}' AND DATE '{dates[-1]}'",
                        f"bd3_{run_stamp()}", ["cob_dt"])
        return file_stats(spark, t["range"])

    # No UNION variant here: BD-2 showed it gains nothing, and 30 c360 plans in one query did not finish one
    # warm-up in 40 min on 1 core. Run this case with --conf spark.cores.max=4 (heavy gold job, TU-003).
    pair("BD-3 gold c360 30 dates (per date -> one range SQL)", loop, rng, runs)
    print(f"  compare loop/range: {same_rows(spark, t['loop'], t['range'])}")


# ============================================================================ BD-4 SCD2 back-dated correction
SNAP_SQL = """
    SELECT d.cob_dt, concat('19', lpad(CAST(r.id AS STRING), 10, '0')) AS account_num,
           CAST(1 + pmod(r.id, 50000) AS INT) AS customer_id,
           CASE WHEN {corrected} THEN 'CORRECTED'
                ELSE element_at(array('CHECKING', 'SAVINGS', 'CREDIT'), CAST(1 + pmod(r.id, 3) AS INT)) END
               AS account_type,
           -- 1 % of the accounts change status each day: account id % 100 = day number
           CASE WHEN pmod(r.id, 100) BETWEEN 1 AND datediff(d.cob_dt, DATE '{start}') THEN 'FROZEN' ELSE 'ACTIVE' END
               AS account_status,
           DATE '2021-01-01' AS open_date
    FROM range(1, 200001) r CROSS JOIN (SELECT explode(sequence(DATE '{first}', DATE '{last}')) AS cob_dt) d"""


def prepare_scd(spark, _args) -> None:
    """Bronze snapshots v1 / v2 (v2: 0.5 % of the accounts get account_type CORRECTED from SCD_FROM on) and the SCD2
    dimension loaded date by date from v1, with the snapshot id after each date in dim_account_bd_snaps."""
    from common.load_patterns import scd2
    banner("BD prepare-scd")
    for v, corrected in (("v1", "false"), ("v2", f"d.cob_dt >= DATE '{SCD_FROM}' AND pmod(r.id, 200) = 7")):
        t = f"{BRONZE_NS}.account_snap_{v}"
        spark.sql(f"DROP TABLE IF EXISTS {t} PURGE")
        spark.sql(f"CREATE TABLE {t} USING iceberg PARTITIONED BY (cob_dt) AS " +
                  SNAP_SQL.format(corrected=corrected, start=PERF_START, first=DATES[0], last=DATES[-1]))
        print(f"  {t}: {file_stats(spark, t)}", flush=True)
    spark.sql(f"DROP TABLE IF EXISTS {BD_DIM} PURGE")
    snaps = []
    for d in DATES:
        spark.sql(f"SELECT * FROM {BRONZE_NS}.account_snap_v1 WHERE cob_dt = DATE '{d}'") \
            .createOrReplaceTempView("bd4_view")
        rows = scd2(spark, "bd4_view", BD_DIM, ["account_num"], "account_sk", d, f"bd4_{run_stamp()}")
        snaps.append((d, latest_snapshot(spark, BD_DIM)))
        print(f"  [{d}] {rows:,} rows merged", flush=True)
    spark.createDataFrame(snaps, "cob_dt DATE, snapshot_id BIGINT").writeTo(SNAPS).createOrReplace()
    print(f"  {BD_DIM}: {file_stats(spark, BD_DIM)}", flush=True)


def bd4(spark, runs):
    from common.load_patterns import scd2, scd2_replay
    snap = dict(spark.table(SNAPS).collect())
    full = snap[DATES[-1]]                                   # dimension loaded up to the last date
    before_start = snap[SCD_FROM - timedelta(days=1)]        # state after the day before the correction
    replay_dates = [d for d in DATES if d >= SCD_FROM]
    v2 = f"{BRONZE_NS}.account_snap_v2"

    def reset():
        set_snapshot(spark, BD_DIM, full)

    def sequential():
        set_snapshot(spark, BD_DIM, before_start)
        n = 0
        for d in replay_dates:
            spark.sql(f"SELECT * FROM {v2} WHERE cob_dt = DATE '{d}'").createOrReplaceTempView("bd4_view")
            n += scd2(spark, "bd4_view", BD_DIM, ["account_num"], "account_sk", d, f"bd4_{run_stamp()}")
        return f"{len(replay_dates)} MERGEs, {n:,} rows"

    def replay():
        spark.sql(f"SELECT * FROM {v2} WHERE cob_dt >= DATE '{SCD_FROM}'").createOrReplaceTempView("bd4_view")
        n = scd2_replay(spark, "bd4_view", BD_DIM, ["account_num"], "account_sk", SCD_FROM, f"bd4_{run_stamp()}")
        return f"1 MERGE, {n:,} rows"

    # correctness: same version history both ways (surrogate keys / batch columns aside); replay re-run = 0 rows
    skip = ("account_sk", "_batch_id", "_updated_at")
    reset(); sequential()
    spark.table(BD_DIM).writeTo(f"{BD_DIM}_expected").createOrReplace()
    reset(); print(f"  replay: {replay()}; re-run: {replay()}")
    print(f"  compare sequential/replay: {same_rows(spark, f'{BD_DIM}_expected', BD_DIM, skip)}")
    pair(f"BD-4 SCD2 correction from {SCD_FROM} ({len(replay_dates)} dates, rollback + scd2 per date -> replay)",
         sequential, replay, runs, reset=reset)
    reset()


# ============================================================================ BD-5 / BD-6 helper
def load_dates(spark, args) -> None:
    dates = [args.from_dt + timedelta(days=i) for i in range((args.to_dt - args.from_dt).days + 1)]
    fn = bronze_range if args.range else bronze_loop
    seconds, result = timed(lambda: fn(spark, args.table, dates))
    print(f"  load-dates {args.from_dt}..{args.to_dt} ({'range' if args.range else 'per date'}) "
          f"→ {BRONZE_NS}.{args.table}: {seconds:.2f} s in the app, {result}", flush=True)


CASES = {"bd1": bd1, "bd2": bd2, "bd3": bd3, "bd4": bd4, "bd7": bd7}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("prepare-scd")
    b = sub.add_parser("bench")
    b.add_argument("--case", choices=sorted(CASES), required=True)
    b.add_argument("--runs", type=int, default=3)
    ld = sub.add_parser("load-dates")
    ld.add_argument("--from", dest="from_dt", type=parse_date, required=True)
    ld.add_argument("--to", dest="to_dt", type=parse_date, required=True)
    ld.add_argument("--table", required=True, help="bronze.perf.<table>")
    ld.add_argument("--range", action="store_true", help="one range query + one commit instead of per date")
    args = parser.parse_args()
    spark = spark_session("backdate")
    try:
        if args.cmd == "prepare-scd":
            prepare_scd(spark, args)
        elif args.cmd == "load-dates":
            load_dates(spark, args)
        else:
            banner(f"{args.case.upper()} (spark.cores.max={cores(spark)})")
            CASES[args.case](spark, args.runs)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
