"""
duckdb_reconcile.py — DEMO case 4 (ADR-021): reconcile one business date AFTER the Spark jobs wrote it, with DuckDB
reading the same Iceberg tables through the three REST catalogs (read only, nothing is written).

For `cob_dt` = D it compares the transaction flow layer by layer:
    bronze.t24.transaction           rows, duplicate keys (transaction_id), SUM(amount)
    silver.base.fact_transaction     rows, duplicate keys (transaction_id), SUM(amount)
    gold.common.agg_transaction_daily SUM(txn_cnt), SUM(amount)
and prints OK / DIFF for every check. Exit code 1 when a check fails, so it could later become the `dq_check`
step of ADR-020 (phase 2).

Run (from the LakeHouse_Banking folder):
    docker compose --profile demo run --rm duckdb-demo-dungafk python jobs/demo/duckdb_reconcile.py --cob-dt 2026-11-23
"""
import argparse
import os
import sys

import duckdb


def env(name):
    value = os.environ.get(name)
    if not value:
        sys.exit(f"Missing environment variable {name} (comes from .env through env_file)")
    return value


def connect():
    """DuckDB in memory, S3 secret for MinIO, the bronze / silver / gold REST catalogs attached READ_ONLY."""
    con = duckdb.connect()
    con.execute("LOAD httpfs; LOAD iceberg;")
    con.execute(
        "CREATE SECRET minio (TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?, REGION ?, URL_STYLE 'path', USE_SSL false)",
        [env("MINIO_ROOT_USER"), env("MINIO_ROOT_PASSWORD"), env("MINIO_ENDPOINT").split("://", 1)[-1],
         os.environ.get("AWS_REGION", "us-east-1")],
    )
    for layer, port in (("bronze", 8181), ("silver", 8181), ("gold", 8181)):
        uri = os.environ.get(f"ICEBERG_{layer.upper()}_CATALOG_URI", f"http://iceberg-rest-{layer}-dungafk:{port}")
        con.execute(f"ATTACH '' AS {layer} (TYPE iceberg, ENDPOINT '{uri}', AUTHORIZATION_TYPE 'none', READ_ONLY)")
    return con


def one(con, sql, params):
    return con.execute(sql, params).fetchone()


def main():
    parser = argparse.ArgumentParser(description="DEMO: reconcile bronze → silver → gold for one cob_dt with DuckDB")
    parser.add_argument("--cob-dt", required=True, help="business date YYYY-MM-DD")
    d = parser.parse_args().cob_dt
    con = connect()

    profile = """SELECT COUNT(*) AS rows, COUNT(*) - COUNT(DISTINCT transaction_id) AS dup_keys,
                        COALESCE(SUM(amount), 0) AS total_amount
                 FROM {table} WHERE cob_dt = ?::DATE"""
    b_rows, b_dup, b_amt = one(con, profile.format(table="bronze.t24.transaction"), [d])
    s_rows, s_dup, s_amt = one(con, profile.format(table="silver.base.fact_transaction"), [d])
    g_cnt, g_amt = one(con, """SELECT COALESCE(SUM(txn_cnt), 0), COALESCE(SUM(amount), 0)
                               FROM gold.common.agg_transaction_daily WHERE cob_dt = ?::DATE""", [d])

    print(f"cob_dt = {d}")
    print(f"  {'layer':<36}{'rows':>10}{'dup keys':>10}{'total amount':>22}")
    print(f"  {'bronze.t24.transaction':<36}{b_rows:>10}{b_dup:>10}{b_amt:>22,.2f}")
    print(f"  {'silver.base.fact_transaction':<36}{s_rows:>10}{s_dup:>10}{s_amt:>22,.2f}")
    print(f"  {'gold.common.agg_transaction_daily':<36}{g_cnt:>10}{'-':>10}{g_amt:>22,.2f}")

    checks = [
        ("bronze has rows for the date", b_rows > 0),
        ("bronze: no duplicate transaction_id", b_dup == 0),
        ("silver: no duplicate transaction_id", s_dup == 0),
        ("rows bronze = silver", b_rows == s_rows),
        ("amount bronze = silver", b_amt == s_amt),
        ("rows silver = gold SUM(txn_cnt)", s_rows == g_cnt),
        ("amount silver = gold SUM(amount)", s_amt == g_amt),
    ]
    for name, ok in checks:
        print(f"  [{'OK  ' if ok else 'DIFF'}] {name}")
    failed = [n for n, ok in checks if not ok]
    print(f"  => {len(checks) - len(failed)}/{len(checks)} checks passed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
