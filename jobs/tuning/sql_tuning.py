"""
sql_tuning.py — SQL-level tuning cases SQL-1 … SQL-8 (docs/known_issues.md Part B, TU-009 …), on the fake data of
the tuning lab (perf area only). Each case runs its BEFORE and AFTER query in the same app, 3 runs each (median),
after one untimed warm-up run of each.

    SQL-1  bucket(16, account_num) on an SCD dimension: SCD2 MERGE with storage-partitioned join enabled
    SQL-2  dimension files sorted by the key (WRITE ORDERED BY): SCD2 MERGE + a key-range lookup
    SQL-3  "latest date <= X" as a join to a MAX() sub-query vs. the date computed first and used as a literal
    SQL-4  MAX(sk) / has_rows by scanning the table vs. reading Iceberg metadata tables
    SQL-5  SCD2 range join (cob_dt BETWEEN valid_from AND valid_to): dimension filtered before the join or not
    SQL-6  small dimension joined with / without a BROADCAST hint
    SQL-7  SCD staging: ROW_NUMBER de-duplication always vs. only when the keys have duplicates
    SQL-8  functions on the partition column vs. a plain range on cob_dt, in Trino and in Spark

Nested-join cases (TU-017 ...):
    NJ-1   pipeline temp view read twice (EWS shape): re-computed vs. materialized once (localCheckpoint)
    NJ-2   NOT IN (sub-query) vs. NOT EXISTS (anti join)
    NJ-3   OR in a join condition vs. UNION ALL of two equi-joins
    NJ-4   self-join to the previous date vs. LAG() over one scan
    NJ-5   join then COUNT(DISTINCT) vs. pre-aggregate the fact before the join (agg_transaction_daily shape)
    NJ-6   skewed -1 key (half of the fact) in a shuffle join: as is / AQE skew tuned / -1 rows kept out of the join

Fake data needed: tc3_scd2_merge_on_read.py prepare (perf.account, bronze.perf.account, silver.perf.dim_account_mor)
and fake_data/fake_silver.py (silver.perf.fact_transaction, dim_party). `prepare` adds the extra perf tables:
    silver.perf.dim_account_multi    the 2M accounts in 8 files, random order (baseline for SQL-1 / SQL-2)
    silver.perf.dim_account_sorted   same rows, WRITE ORDERED BY account_num (files cover narrow key ranges)
    silver.perf.dim_account_bucket   same rows, PARTITIONED BY bucket(16, account_num)
    silver.perf.dim_account_hist     400k accounts x 5 SCD2 versions (SQL-5)
    silver.perf.fact_loan_hist       100k contracts x 60 dates (SQL-3)

Run (spark-client-dungafk):
    spark-submit /home/spark/jobs/tuning/sql_tuning.py prepare
    spark-submit /home/spark/jobs/tuning/sql_tuning.py bench --case sql1 [--runs 3]
    spark-submit /home/spark/jobs/tuning/sql_tuning.py prepare-nj          (NJ-6 table silver.perf.fact_txn_skew)
    spark-submit --conf spark.cores.max=4 /home/spark/jobs/tuning/sql_tuning.py bench --case nj6
"""
import argparse
import json
import os
import sys
import urllib.request
from datetime import timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))  # jobs/
import common.load_patterns as lp  # noqa: E402
from tuning.perf_common import (PERF_START, SILVER_NS, banner, bench, cores, file_stats,  # noqa: E402
                                latest_snapshot, rollback, spark_session)
from tuning.tc3_scd2_merge_on_read import D2, load_scd2  # noqa: E402

S = SILVER_NS
MOR = ("'format-version'='2', 'write.merge.mode'='merge-on-read', 'write.update.mode'='merge-on-read', "
       "'write.delete.mode'='merge-on-read'")
FACT_DAY = PERF_START + timedelta(days=34)          # last fake fact_transaction date (2026-11-04)
TRINO_URL = os.environ.get("TRINO_URL", "http://trino-dungafk:8080")


# ============================================================================ prepare
def prepare(spark, _args) -> None:
    banner("SQL tuning prepare")
    base = f"{S}.dim_account_mor"
    for name, ddl, writer in [
        ("dim_account_multi", "", lambda df: df.repartition(8)),
        ("dim_account_sorted", "", lambda df: df.repartitionByRange(8, "account_num").sortWithinPartitions("account_num")),
        ("dim_account_bucket", "PARTITIONED BY (bucket(16, account_num))", None),
    ]:
        table = f"{S}.{name}"
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
        spark.sql(f"CREATE TABLE {table} USING iceberg {ddl} TBLPROPERTIES ({MOR}) AS SELECT * FROM {base} LIMIT 0")
        if name == "dim_account_sorted":
            spark.sql(f"ALTER TABLE {table} WRITE ORDERED BY account_num")
        df = spark.table(base)
        (writer(df) if writer else df).writeTo(table).append()
        print(f"  {table}: {file_stats(spark, table)}", flush=True)

    hist = f"{S}.dim_account_hist"
    spark.sql(f"DROP TABLE IF EXISTS {hist} PURGE")
    spark.sql(f"""
        CREATE TABLE {hist} USING iceberg TBLPROPERTIES ({MOR}) AS
        SELECT CAST(a * 5 + v AS BIGINT) AS account_sk, concat('19', lpad(CAST(a AS STRING), 10, '0')) AS account_num,
               CAST(1 + pmod(a, 200000) AS INT) AS customer_id, 'SAVINGS' AS account_type,
               element_at(array('ACTIVE', 'FROZEN', 'ACTIVE', 'CLOSED', 'ACTIVE'), v + 1) AS account_status,
               DATE '2021-01-01' AS open_date,
               CASE WHEN v = 0 THEN DATE '1900-01-01' ELSE add_months(DATE '2026-06-01', v) END AS valid_from,
               CASE WHEN v = 4 THEN DATE '9999-12-31' ELSE date_sub(add_months(DATE '2026-06-01', v + 1), 1) END
                   AS valid_to,
               v = 4 AS is_current
        FROM range(1, 400001) r(a) CROSS JOIN (SELECT explode(sequence(0, 4)) AS v)""")
    print(f"  {hist}: {file_stats(spark, hist)}", flush=True)

    loan = f"{S}.fact_loan_hist"
    spark.sql(f"DROP TABLE IF EXISTS {loan} PURGE")
    spark.sql(f"""
        CREATE TABLE {loan} USING iceberg PARTITIONED BY (cob_dt)
        TBLPROPERTIES ('format-version'='2', 'write.distribution-mode'='hash') AS
        SELECT d.cob_dt, CAST(r.id AS INT) AS contract_id, CAST(r.id * 2 AS INT) AS customer_id,
               CAST(pmod(hash(r.id, d.cob_dt), 500000000) AS DECIMAL(18,2)) AS outstanding_balance,
               CAST(pmod(hash(r.id, d.cob_dt, 1), 120) AS INT) AS days_past_due,
               CAST(1 + pmod(hash(r.id, d.cob_dt, 2), 5) AS INT) AS debt_group
        FROM range(1, 100001) r
        CROSS JOIN (SELECT explode(sequence(DATE '2026-09-01', DATE '2026-10-30')) AS cob_dt) d""")
    print(f"  {loan}: {file_stats(spark, loan)}", flush=True)


# ============================================================================ helpers
def trino(sql: str) -> str:
    req = urllib.request.Request(f"{TRINO_URL}/v1/statement", data=sql.encode(), method="POST",
                                 headers={"X-Trino-User": "tuning"})
    rows = []
    while req is not None:
        with urllib.request.urlopen(req, timeout=600) as resp:
            body = json.loads(resp.read())
        if "error" in body:
            raise RuntimeError(body["error"].get("message"))
        rows += body.get("data", [])
        req = urllib.request.Request(body["nextUri"]) if body.get("nextUri") else None
    return str(rows[:1])


def pair(label: str, before, after, runs: int, reset=None) -> None:
    """Warm-up once each (untimed), then `runs` timed runs of before, then of after."""
    for fn in (before, after):
        if reset:
            reset()
        fn()
    bench(f"{label} BEFORE", before, runs, reset)
    bench(f"{label} AFTER", after, runs, reset)


def merge_bench(spark, label: str, before_table: str, after_table: str, runs: int, after_conf=None) -> None:
    """SCD2 MERGE of 2026-10-02 (TC-3 data) into two layouts of the same dimension, rolled back before every run."""
    snaps = {t: latest_snapshot(spark, t) for t in (before_table, after_table)}

    def run(table, conf):
        def fn():
            for k, v in (conf or {}).items():
                spark.conf.set(k, v)
            try:
                return f"{load_scd2(spark, table, D2):,} rows merged; {file_stats(spark, table)}"
            finally:
                for k in (conf or {}):
                    spark.conf.unset(k)
        return fn

    for table in (before_table, after_table):
        print(f"  {table}: {file_stats(spark, table)}")
    run(before_table, None)()
    rollback(spark, before_table, snaps[before_table])
    run(after_table, after_conf)()
    rollback(spark, after_table, snaps[after_table])
    bench(f"{label} BEFORE MERGE ({before_table})", run(before_table, None), runs,
          reset=lambda: rollback(spark, before_table, snaps[before_table]))
    bench(f"{label} AFTER MERGE ({after_table})", run(after_table, after_conf), runs,
          reset=lambda: rollback(spark, after_table, snaps[after_table]))
    for table in (before_table, after_table):
        rollback(spark, table, snaps[table])


def q(spark, sql: str):
    return lambda: str(spark.sql(sql).collect()[:1])


# ============================================================================ cases
def sql1(spark, runs):
    spj = {"spark.sql.sources.v2.bucketing.enabled": "true",
           "spark.sql.iceberg.planning.preserve-data-grouping": "true",
           "spark.sql.requireAllClusterKeysForCoPartition": "false",
           "spark.sql.sources.v2.bucketing.pushPartValues.enabled": "true"}
    merge_bench(spark, "SQL-1 bucket", f"{S}.dim_account_multi", f"{S}.dim_account_bucket", runs, spj)


def sql2(spark, runs):
    merge_bench(spark, "SQL-2 sorted", f"{S}.dim_account_multi", f"{S}.dim_account_sorted", runs)
    lookup = ("SELECT COUNT(*), MAX(account_status) FROM {t} WHERE is_current AND "
              "account_num BETWEEN '190000500000' AND '190000510000'")
    pair("SQL-2 key-range lookup (10k keys)", q(spark, lookup.format(t=f"{S}.dim_account_multi")),
         q(spark, lookup.format(t=f"{S}.dim_account_sorted")), runs)


def sql3(spark, runs):
    t, x = f"{S}.fact_loan_hist", "2026-10-15"
    before = f"""
        WITH loan_dt AS (SELECT MAX(cob_dt) AS d FROM {t} WHERE cob_dt <= DATE '{x}')
        SELECT COUNT(*), SUM(b.outstanding_balance), MAX(b.days_past_due)
        FROM {t} b INNER JOIN loan_dt ON b.cob_dt = loan_dt.d"""

    def after():
        d = spark.sql(f"SELECT MAX(cob_dt) FROM {t} WHERE cob_dt <= DATE '{x}'").first()[0]
        return str(spark.sql(f"SELECT COUNT(*), SUM(outstanding_balance), MAX(days_past_due) FROM {t} "
                             f"WHERE cob_dt = DATE '{d}'").collect())
    print(f"  results: before {q(spark, before)()} / after {after()}")
    pair("SQL-3 latest date", q(spark, before), after, runs)


def sql4(spark, runs):
    dim, fact = f"{S}.dim_account_mor", f"{S}.fact_transaction"
    snap = latest_snapshot(spark, dim)
    load_scd2(spark, dim, D2)          # leave delete files in the table (as after a daily MERGE)
    try:
        print(f"  {dim} after one MERGE: {file_stats(spark, dim)}; "
              f"MAX by scan {spark.sql(f'SELECT MAX(account_sk) FROM {dim}').first()[0]} / "
              f"by metadata {spark.sql(f'SELECT MAX(readable_metrics.account_sk.upper_bound) FROM {dim}.files').first()[0]}")
        pair("SQL-4 MAX(sk)", q(spark, f"SELECT MAX(account_sk) FROM {dim}"),
             q(spark, f"SELECT MAX(readable_metrics.account_sk.upper_bound) FROM {dim}.files"), runs)
        pair("SQL-4 MAX(valid_from)", q(spark, f"SELECT MAX(valid_from) FROM {dim} WHERE valid_from > DATE '1900-01-01'"),
             q(spark, f"SELECT MAX(readable_metrics.valid_from.upper_bound) FROM {dim}.files"), runs)
        d = str(FACT_DAY)
        pair("SQL-4 has_rows", q(spark, f"SELECT 1 FROM {fact} WHERE cob_dt = DATE '{d}' LIMIT 1"),
             q(spark, f"SELECT 1 FROM {fact}.partitions WHERE partition.cob_dt = DATE '{d}' AND record_count > 0"), runs)
    finally:
        rollback(spark, dim, snap)


def sql5(spark, runs):
    fact, dim, d = f"{S}.fact_transaction", f"{S}.dim_account_hist", str(FACT_DAY)
    before = f"""
        SELECT COUNT(*), COUNT(a.account_sk), SUM(a.account_sk)
        FROM {fact} b LEFT JOIN {dim} a
          ON a.account_num = TRIM(b.account_num) AND b.cob_dt BETWEEN a.valid_from AND a.valid_to
        WHERE b.cob_dt = DATE '{d}'"""
    after = f"""
        SELECT COUNT(*), COUNT(a.account_sk), SUM(a.account_sk)
        FROM {fact} b LEFT JOIN (SELECT account_num, account_sk FROM {dim}
                                 WHERE valid_from <= DATE '{d}' AND valid_to >= DATE '{d}') a
          ON a.account_num = TRIM(b.account_num)
        WHERE b.cob_dt = DATE '{d}'"""
    print(f"  results: before {q(spark, before)()} / after {q(spark, after)()}")
    pair("SQL-5 SCD2 range join", q(spark, before), q(spark, after), runs)


def sql6(spark, runs):
    fact, party, d = f"{S}.fact_transaction", f"{S}.dim_party", str(FACT_DAY)
    sql = """SELECT {hint} dp.customer_id, t.channel, COUNT(*), SUM(t.amount)
             FROM {fact} t INNER JOIN {party} dp ON dp.party_sk = t.party_sk
             WHERE t.cob_dt = DATE '{d}' GROUP BY dp.customer_id, t.channel"""
    before = sql.format(hint="", fact=fact, party=party, d=d)
    after = sql.format(hint="/*+ BROADCAST(dp) */", fact=fact, party=party, d=d)
    for name, s in (("before", before), ("after", after)):
        plan = spark.sql(s)._jdf.queryExecution().executedPlan().toString()
        print(f"  plan {name}: {'BroadcastHashJoin' if 'BroadcastHashJoin' in plan else 'SortMergeJoin' if 'SortMergeJoin' in plan else '?'}")
    count = lambda s: lambda: f"{spark.sql(s).count():,} rows"   # noqa: E731
    pair("SQL-6 broadcast", count(before), count(after), runs)


def sql7(spark, runs):
    dim = f"{S}.dim_account_mor"
    snap = latest_snapshot(spark, dim)

    def run(flag):
        def fn():
            lp.DEDUP_ONLY_IF_DUPLICATES = flag
            return f"{load_scd2(spark, dim, D2):,} rows merged"
        return fn
    pair("SQL-7 dedup", run(False), run(True), runs, reset=lambda: rollback(spark, dim, snap))
    rollback(spark, dim, snap)


def sql8(spark, runs):
    """Same month (October = 31 of the 35 partitions) with each filter form, in Trino and in Spark."""
    t = f"{S}.fact_transaction"
    agg = f"SELECT COUNT(*), SUM(amount) FROM {t} WHERE "
    trino_forms = {
        "date_trunc('month', cob_dt) = DATE '2026-10-01'": "date_trunc('month', cob_dt) = DATE '2026-10-01'",
        "year(cob_dt) = 2026 AND month(cob_dt) = 10": "year(cob_dt) = 2026 AND month(cob_dt) = 10",
        "format_datetime(cob_dt, 'yyyy-MM') = '2026-10'": "format_datetime(cob_dt, 'yyyy-MM') = '2026-10'",
        "range on cob_dt": "cob_dt >= DATE '2026-10-01' AND cob_dt < DATE '2026-11-01'",
    }
    spark_forms = {
        "trunc(cob_dt, 'MM') = DATE '2026-10-01'": "trunc(cob_dt, 'MM') = DATE '2026-10-01'",
        "year(cob_dt) = 2026 AND month(cob_dt) = 10": "year(cob_dt) = 2026 AND month(cob_dt) = 10",
        "date_format(cob_dt, 'yyyy-MM') = '2026-10'": "date_format(cob_dt, 'yyyy-MM') = '2026-10'",
        "range on cob_dt": "cob_dt >= DATE '2026-10-01' AND cob_dt < DATE '2026-11-01'",
    }
    for label, where in trino_forms.items():
        print(f"  Trino {label}: {trino(agg + where)}")
        bench(f"SQL-8 Trino {label}", lambda w=where: trino(agg + w), runs)
    for label, where in spark_forms.items():
        print(f"  Spark {label}: {q(spark, agg + where)()}")
        bench(f"SQL-8 Spark {label}", q(spark, agg + where), runs)


# ============================================================================ nested-join cases
LOAN_DAY = "2026-10-30"   # last fact_loan_hist date


def prepare_nj(spark, _args) -> None:
    """silver.perf.fact_txn_skew: one fake transaction day (1M rows); account_sk = -1 when pmod(transaction_id, 10) < 7, which on this day (ids = 34 mod 35) is 50 % of the rows."""
    banner("NJ prepare")
    t = f"{S}.fact_txn_skew"
    spark.sql(f"DROP TABLE IF EXISTS {t} PURGE")
    spark.sql(f"""
        CREATE TABLE {t} USING iceberg TBLPROPERTIES ('format-version'='2') AS
        SELECT transaction_id, cob_dt, account_num, amount, channel,
               CASE WHEN pmod(transaction_id, 10) < 7 THEN CAST(-1 AS BIGINT)
                    ELSE CAST(pmod(account_sk, 400000) * 5 + 4 AS BIGINT) END AS account_sk
        FROM {S}.fact_transaction WHERE cob_dt = DATE '{FACT_DAY}'""")
    print(f"  {t}: {file_stats(spark, t)}", flush=True)


def nj1(spark, runs):
    loan, x = f"{S}.fact_loan_hist", LOAN_DAY
    metrics = f"""
        WITH hist AS (
            SELECT contract_id, SUM(CASE WHEN days_past_due > 30 THEN 1 ELSE 0 END) AS late_days_30d,
                   MAX(days_past_due) AS max_dpd_30d
            FROM {loan} WHERE cob_dt BETWEEN date_sub(DATE '{x}', 29) AND DATE '{x}'
            GROUP BY contract_id)
        SELECT f.contract_id, f.customer_id, f.outstanding_balance,
               CAST(f.days_past_due AS DOUBLE) AS dpd, CAST(f.debt_group AS DOUBLE) AS debt_group,
               CAST(h.late_days_30d AS DOUBLE) AS late_days_30d, CAST(h.max_dpd_30d AS DOUBLE) AS max_dpd_30d,
               CAST(COALESCE(f.days_past_due - p.days_past_due, 0) AS DOUBLE) AS dpd_change
        FROM {loan} f
        LEFT JOIN hist h ON h.contract_id = f.contract_id
        LEFT JOIN {loan} p ON p.contract_id = f.contract_id AND p.cob_dt = date_sub(DATE '{x}', 1)
        WHERE f.cob_dt = DATE '{x}'"""
    long = """SELECT contract_id, stack(5, 'dpd', dpd, 'debt_group', debt_group, 'late_days_30d', late_days_30d,
                                     'max_dpd_30d', max_dpd_30d, 'dpd_change', dpd_change) AS (metric, value)
              FROM nj_metrics"""
    hits = """SELECT l.contract_id, r.points, r.level_rank
              FROM nj_long l JOIN (VALUES ('dpd', 30.0, 10, 2), ('debt_group', 3.0, 20, 3), ('late_days_30d', 5.0, 5, 1),
                                          ('max_dpd_30d', 90.0, 20, 3), ('dpd_change', 30.0, 10, 2))
                                  AS r(metric, threshold, points, level_rank)
                ON r.metric = l.metric WHERE l.value >= r.threshold"""
    final = """WITH h AS (SELECT contract_id, SUM(points) AS score, MAX(level_rank) AS rnk FROM nj_hits GROUP BY contract_id)
               SELECT COUNT(*), SUM(COALESCE(h.score, 0)), SUM(m.outstanding_balance), COUNT_IF(h.rnk = 3)
               FROM nj_metrics m LEFT JOIN h ON h.contract_id = m.contract_id"""

    def run(materialize):
        def fn():
            df = spark.sql(metrics)
            (df.localCheckpoint() if materialize else df).createOrReplaceTempView("nj_metrics")
            spark.sql(long).createOrReplaceTempView("nj_long")
            spark.sql(hits).createOrReplaceTempView("nj_hits")
            return str(spark.sql(final).collect())
        return fn
    print(f"  results: before {run(False)()} / after {run(True)()}")
    pair("NJ-1 pipeline view read twice", run(False), run(True), runs)


def nj2(spark, runs):
    dim, fact, d = f"{S}.dim_account_hist", f"{S}.fact_transaction", str(FACT_DAY)
    before = f"""SELECT COUNT(*) FROM {dim} a WHERE a.is_current AND a.account_num NOT IN
                 (SELECT t.account_num FROM {fact} t WHERE t.cob_dt = DATE '{d}')"""
    after = f"""SELECT COUNT(*) FROM {dim} a WHERE a.is_current AND NOT EXISTS
                (SELECT 1 FROM {fact} t WHERE t.cob_dt = DATE '{d}' AND t.account_num = a.account_num)"""
    for name, sql in (("before", before), ("after", after)):
        print(f"  plan {name}: {join_kind(spark, sql)}; result {q(spark, sql)()}")
    pair("NJ-2 NOT IN vs NOT EXISTS", q(spark, before), q(spark, after), runs)


def nj3(spark, runs):
    dim, fact, d = f"{S}.dim_account_hist", f"{S}.fact_transaction", str(FACT_DAY)
    sample = f"(SELECT * FROM {fact} WHERE cob_dt = DATE '{d}' AND pmod(hash(transaction_id), 1000) = 0)"
    before = f"""SELECT COUNT(*), SUM(a.account_sk) FROM {sample} t
                 JOIN {dim} a ON a.account_num = t.account_num OR a.account_sk = t.account_sk"""
    after = f"""SELECT COUNT(*), SUM(account_sk) FROM (
                    SELECT a.account_sk FROM {sample} t JOIN {dim} a ON a.account_num = t.account_num
                    UNION ALL
                    SELECT a.account_sk FROM {sample} t JOIN {dim} a ON a.account_sk = t.account_sk
                    WHERE NOT (a.account_num <=> t.account_num))"""
    for name, sql in (("before", before), ("after", after)):
        print(f"  plan {name}: {join_kind(spark, sql)}; result {q(spark, sql)()}")
    pair("NJ-3 OR join vs UNION ALL", q(spark, before), q(spark, after), runs)


def nj4(spark, runs):
    loan = f"{S}.fact_loan_hist"
    before = f"""SELECT COUNT(*), COUNT_IF(f.days_past_due > p.days_past_due), SUM(f.days_past_due - p.days_past_due)
                 FROM {loan} f JOIN {loan} p
                   ON p.contract_id = f.contract_id AND p.cob_dt = date_sub(f.cob_dt, 1)
                 WHERE f.cob_dt BETWEEN DATE '2026-10-01' AND DATE '2026-10-30'
                   AND p.cob_dt BETWEEN DATE '2026-09-30' AND DATE '2026-10-29'"""
    after = f"""SELECT COUNT(*), COUNT_IF(days_past_due > prev_dpd), SUM(days_past_due - prev_dpd) FROM (
                    SELECT cob_dt, days_past_due,
                           LAG(days_past_due) OVER (PARTITION BY contract_id ORDER BY cob_dt) AS prev_dpd
                    FROM {loan} WHERE cob_dt BETWEEN DATE '2026-09-30' AND DATE '2026-10-30')
                WHERE cob_dt >= DATE '2026-10-01'"""
    print(f"  results: before {q(spark, before)()} / after {q(spark, after)()}")
    pair("NJ-4 self-join vs LAG", q(spark, before), q(spark, after), runs)


def nj5(spark, runs):
    fact, party, d = f"{S}.fact_transaction", f"{S}.dim_party", str(FACT_DAY)
    before = f"""
        SELECT t.channel, t.transaction_type, t.transaction_status, t.direction, COUNT(*) AS txn_cnt,
               SUM(t.amount) AS amount, COUNT(DISTINCT dp.customer_id) AS customer_cnt
        FROM {fact} t LEFT JOIN {party} dp ON dp.party_sk = t.party_sk
        WHERE t.cob_dt = DATE '{d}' GROUP BY 1, 2, 3, 4"""
    after = f"""
        WITH t AS (
            SELECT channel, transaction_type, transaction_status, direction, party_sk,
                   COUNT(*) AS txn_cnt, SUM(amount) AS amount
            FROM {fact} WHERE cob_dt = DATE '{d}' GROUP BY 1, 2, 3, 4, 5)
        SELECT t.channel, t.transaction_type, t.transaction_status, t.direction, SUM(t.txn_cnt) AS txn_cnt,
               SUM(t.amount) AS amount, COUNT(DISTINCT dp.customer_id) AS customer_cnt
        FROM t LEFT JOIN {party} dp ON dp.party_sk = t.party_sk GROUP BY 1, 2, 3, 4"""
    check = "SELECT COUNT(*), SUM(txn_cnt), SUM(amount), SUM(customer_cnt) FROM ({})"
    print(f"  results: before {q(spark, check.format(before))()} / after {q(spark, check.format(after))()}")
    pair("NJ-5 join then aggregate vs pre-aggregate", q(spark, check.format(before)),
         q(spark, check.format(after)), runs)


def nj6(spark, runs):
    fact, dim = f"{S}.fact_txn_skew", f"{S}.dim_account_hist"
    plain = f"""SELECT COUNT(*), COUNT(a.account_num), SUM(t.amount) FROM {fact} t
                LEFT JOIN {dim} a ON a.account_sk = t.account_sk"""
    split = f"""SELECT COUNT(*), COUNT(account_num), SUM(amount) FROM (
                    SELECT a.account_num, t.amount FROM {fact} t LEFT JOIN {dim} a ON a.account_sk = t.account_sk
                    WHERE t.account_sk <> -1
                    UNION ALL
                    SELECT CAST(NULL AS STRING), amount FROM {fact} WHERE account_sk = -1)"""
    skew_conf = {"spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "4m",
                 "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "2",
                 "spark.sql.adaptive.advisoryPartitionSizeInBytes": "4m"}

    def run(sql, conf=None):
        def fn():
            for k, v in (conf or {}).items():
                spark.conf.set(k, v)
            try:
                return str(spark.sql(sql).collect())
            finally:
                for k in (conf or {}):
                    spark.conf.unset(k)
        return fn
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")   # the dimension is "too big to broadcast"
    spark.conf.set("spark.sql.shuffle.partitions", "16")
    print(f"  cores {cores(spark)}; results: plain {run(plain)()} / skew-tuned {run(plain, skew_conf)()} / "
          f"split {run(split)()}")
    pair("NJ-6 skew: AQE skew join tuned", run(plain), run(plain, skew_conf), runs)
    bench("NJ-6 skew: -1 rows kept out of the join", run(split), runs)


def join_kind(spark, sql: str) -> str:
    plan = spark.sql(sql)._jdf.queryExecution().executedPlan().toString()
    kinds = [k for k in ("BroadcastNestedLoopJoin", "CartesianProduct", "BroadcastHashJoin", "SortMergeJoin",
                         "ShuffledHashJoin") if k in plan]
    return "+".join(kinds) or "?"


CASES = {"sql1": sql1, "sql2": sql2, "sql3": sql3, "sql4": sql4, "sql5": sql5, "sql6": sql6, "sql7": sql7,
         "sql8": sql8, "nj1": nj1, "nj2": nj2, "nj3": nj3, "nj4": nj4, "nj5": nj5, "nj6": nj6}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("prepare")
    sub.add_parser("prepare-nj")
    b = sub.add_parser("bench")
    b.add_argument("--case", choices=sorted(CASES), required=True)
    b.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    spark = spark_session("sql-tuning")
    try:
        if args.cmd == "prepare":
            prepare(spark, args)
        elif args.cmd == "prepare-nj":
            prepare_nj(spark, args)
        else:
            banner(f"{args.case.upper()} (spark.cores.max={cores(spark)})")
            CASES[args.case](spark, args.runs)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
