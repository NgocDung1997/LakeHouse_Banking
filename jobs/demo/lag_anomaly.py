"""
lag_anomaly.py — DEMO case 5 (ADR-021): write a LAG / LEAD anomaly query ONCE, try it on DuckDB against the local CSV
seed (seconds, no cluster), then run the same query on Spark against the Iceberg table.

Rule: the same card withdraws again within 10 minutes at ANOTHER ATM ("card used in two places"), or the next
withdrawal is larger than the previous one within 10 minutes. LAG gives the previous withdrawal of the card,
LEAD the next one.

Only the dialect differences are switched by engine (everything else is the same SQL text):
    seconds of a timestamp   DuckDB epoch(ts)              Spark unix_timestamp(ts)
    source                   read_csv('<seed files>')      bronze.demo.atm_withdrawal (loaded by duckdb_ingest.py)
Written once for both: CAST(... AS STRING) (Spark rejects VARCHAR without a length; DuckDB accepts STRING).

Run:
    # 1. local try on the CSV seed (DuckDB container, no Spark):
    docker compose --profile demo run --rm duckdb-demo-dungafk python jobs/demo/lag_anomaly.py --engine duckdb
    # 2. the same query on Spark over the Iceberg table:
    docker exec spark-client-dungafk spark-submit /home/spark/jobs/demo/lag_anomaly.py --engine spark
Both print the same rows (the seed plants one: card 970436******7777 on 2026-11-23 at 21:02–21:08).
"""
import argparse
import os

WINDOW_SECONDS = 600

SQL = """
WITH w AS (
    SELECT withdrawal_id, card_no_masked, atm_id, amount, txn_ts, status, cob_dt,
           LAG(atm_id)  OVER (PARTITION BY card_no_masked ORDER BY txn_ts) AS prev_atm_id,
           LAG(amount)  OVER (PARTITION BY card_no_masked ORDER BY txn_ts) AS prev_amount,
           {seconds}(txn_ts)
             - {seconds}(LAG(txn_ts) OVER (PARTITION BY card_no_masked ORDER BY txn_ts)) AS sec_since_prev,
           LEAD(withdrawal_id) OVER (PARTITION BY card_no_masked ORDER BY txn_ts) AS next_withdrawal_id
    FROM {source}
)
SELECT withdrawal_id, card_no_masked, cob_dt, CAST(txn_ts AS STRING) AS txn_ts, prev_atm_id, atm_id,
       CAST(sec_since_prev AS BIGINT) AS sec_since_prev, CAST(prev_amount AS BIGINT) AS prev_amount,
       CAST(amount AS BIGINT) AS amount, status, next_withdrawal_id,
       CASE WHEN atm_id <> prev_atm_id THEN 'OTHER_ATM' ELSE 'AMOUNT_UP' END AS reason
FROM w
WHERE sec_since_prev <= {window}
  AND (atm_id <> prev_atm_id OR amount > prev_amount)
ORDER BY card_no_masked, txn_ts
"""

DIALECT = {"duckdb": {"seconds": "epoch"}, "spark": {"seconds": "unix_timestamp"}}


def run_duckdb():
    import duckdb  # only in the DuckDB demo image (the Spark image runs Python 3.8)

    seed = os.environ.get("DEMO_SEED_DIR", "/home/demo/init-data/demo_duckdb")
    # Same columns as the Iceberg table; cob_dt comes from the file name, like duckdb_ingest.py writes it.
    source = (f"(SELECT *, strptime(regexp_extract(filename, '(\\d{{8}})\\.csv$', 1), '%Y%m%d')::DATE AS cob_dt "
              f"FROM read_csv('{seed}/atm_withdrawal/*.csv', header = true, filename = true, "
              f"columns = {{'withdrawal_id': 'VARCHAR', 'atm_id': 'VARCHAR', 'card_no_masked': 'VARCHAR', "
              f"'amount': 'DECIMAL(18,2)', 'currency': 'VARCHAR', 'txn_ts': 'TIMESTAMP', 'status': 'VARCHAR'}}))")
    sql = SQL.format(source=source, window=WINDOW_SECONDS, **DIALECT["duckdb"])
    con = duckdb.connect()
    cur = con.execute(sql)
    return [d[0] for d in cur.description], cur.fetchall()


def run_spark():
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("demo__lag_anomaly").getOrCreate()
    sql = SQL.format(source="bronze.demo.atm_withdrawal", window=WINDOW_SECONDS, **DIALECT["spark"])
    df = spark.sql(sql)
    rows = [tuple(r) for r in df.collect()]
    spark.stop()
    return df.columns, rows


def main():
    parser = argparse.ArgumentParser(description="DEMO: same LAG / LEAD anomaly SQL on DuckDB (CSV) and Spark (Iceberg)")
    parser.add_argument("--engine", choices=sorted(DIALECT), required=True)
    engine = parser.parse_args().engine
    cols, rows = run_duckdb() if engine == "duckdb" else run_spark()
    print(f"[{engine}] {len(rows)} anomalies")
    print(" | ".join(cols))
    for r in rows:
        print(" | ".join(str(v) for v in r))


if __name__ == "__main__":
    main()
