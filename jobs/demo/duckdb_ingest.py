"""
duckdb_ingest.py — DEMO ONLY (ADR-021): load the small CSV seed in init-data/demo_duckdb/ into bronze.demo.<table>
with DuckDB instead of Spark, through the same bronze Iceberg REST catalog that Spark and Trino use.

Not part of the real pipeline: the 14 real bronze tables stay on Spark (ADR-003). Differences to the Spark jobs:
  - tables are NOT partitioned (DuckDB-Iceberg writes to partitioned tables are not reliable yet); `cob_dt` is a
    plain column;
  - a re-run of a date = DELETE of that `cob_dt` + INSERT in one DuckDB transaction, so it stays idempotent; DuckDB
    writes the delete as merge-on-read position deletes. Measured 2026-12-05: it is still TWO Iceberg snapshots
    (`delete`, then `append`, ~40 ms apart), so a reader can see the date empty for a moment (KI-045).

Run (from the LakeHouse_Banking folder; the service has the "demo" profile, so it never starts with the stack):
    docker compose --profile demo build duckdb-demo-dungafk
    docker compose --profile demo run --rm duckdb-demo-dungafk python jobs/demo/duckdb_ingest.py
    docker compose --profile demo run --rm duckdb-demo-dungafk python jobs/demo/duckdb_ingest.py \
        --table atm_withdrawal --cob-dt 2026-11-23
"""
import argparse
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb

SEED_DIR = Path(os.environ.get("DEMO_SEED_DIR", "/home/demo/init-data/demo_duckdb"))
NAMESPACE = "demo"

# table -> load type + columns (CSV column, DuckDB type). Types are given explicitly, never guessed from the file.
TABLES = {
    "atm_terminal": {
        "load_type": "snapshot",
        "columns": {"atm_id": "VARCHAR", "branch_code": "VARCHAR", "city": "VARCHAR",
                    "install_date": "DATE", "status": "VARCHAR"},
    },
    "atm_withdrawal": {
        "load_type": "incremental",
        "columns": {"withdrawal_id": "VARCHAR", "atm_id": "VARCHAR", "card_no_masked": "VARCHAR",
                    "amount": "DECIMAL(18,2)", "currency": "VARCHAR", "txn_ts": "TIMESTAMP", "status": "VARCHAR"},
    },
    "fx_rate": {
        "load_type": "snapshot",
        "columns": {"currency_code": "VARCHAR", "buy_rate": "DECIMAL(18,4)", "sell_rate": "DECIMAL(18,4)"},
    },
}
TECH_COLUMNS = {"cob_dt": "DATE", "_load_type": "VARCHAR", "_source": "VARCHAR", "_batch_id": "VARCHAR"}


def env(name):
    value = os.environ.get(name)
    if not value:
        sys.exit(f"Missing environment variable {name} (comes from .env through env_file)")
    return value


def connect():
    """DuckDB in memory + S3 secret for MinIO + the bronze REST catalog attached as `bronze`."""
    con = duckdb.connect()
    con.execute("LOAD httpfs; LOAD iceberg;")
    endpoint = env("MINIO_ENDPOINT").split("://", 1)[-1]          # DuckDB wants host:port, no scheme
    con.execute(
        "CREATE SECRET minio (TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?, REGION ?, URL_STYLE 'path', USE_SSL false)",
        [env("MINIO_ROOT_USER"), env("MINIO_ROOT_PASSWORD"), endpoint, os.environ.get("AWS_REGION", "us-east-1")],
    )
    catalog_uri = os.environ.get("ICEBERG_BRONZE_CATALOG_URI", "http://iceberg-rest-bronze-dungafk:8181")
    con.execute(f"ATTACH '' AS bronze (TYPE iceberg, ENDPOINT '{catalog_uri}', AUTHORIZATION_TYPE 'none')")
    return con


def ensure_table(con, table, spec):
    con.execute(f"CREATE SCHEMA IF NOT EXISTS bronze.{NAMESPACE}")
    cols = {**spec["columns"], **TECH_COLUMNS}
    ddl = ", ".join(f"{name} {typ}" for name, typ in cols.items())
    con.execute(f"CREATE TABLE IF NOT EXISTS bronze.{NAMESPACE}.{table} ({ddl})")


def seed_dates(table):
    """Business dates that have a seed file: <table>_<yyyymmdd>.csv."""
    files = sorted((SEED_DIR / table).glob(f"{table}_*.csv"))
    return [datetime.strptime(f.stem.rsplit("_", 1)[1], "%Y%m%d").date().isoformat() for f in files]


def load_date(con, table, spec, cob_dt):
    path = SEED_DIR / table / f"{table}_{cob_dt.replace('-', '')}.csv"
    if not path.exists():
        sys.exit(f"No seed file {path}")
    batch_id = f"{table}_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}"
    source = f"file.demo_duckdb.{path.name}"
    col_types = ", ".join(f"'{c}': '{t}'" for c, t in spec["columns"].items())
    select_cols = ", ".join(spec["columns"])
    target = f"bronze.{NAMESPACE}.{table}"

    started = time.time()
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute(f"DELETE FROM {target} WHERE cob_dt = ?::DATE", [cob_dt])
        con.execute(
            f"INSERT INTO {target} "
            f"SELECT {select_cols}, ?::DATE, ?, ?, ? "
            f"FROM read_csv(?, header = true, columns = {{{col_types}}})",
            [cob_dt, spec["load_type"], source, batch_id, str(path)],
        )
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    rows = con.execute(f"SELECT count(*) FROM {target} WHERE cob_dt = ?::DATE", [cob_dt]).fetchone()[0]
    print(f"{target} cob_dt={cob_dt}: {rows} rows ({time.time() - started:.1f} s, batch {batch_id})")


def main():
    parser = argparse.ArgumentParser(description="DEMO: load the CSV seed into bronze.demo.* with DuckDB")
    parser.add_argument("--table", choices=sorted(TABLES), help="one table (default: all)")
    parser.add_argument("--cob-dt", help="one business date YYYY-MM-DD (default: every date that has a seed file)")
    args = parser.parse_args()

    con = connect()
    for table in [args.table] if args.table else sorted(TABLES):
        spec = TABLES[table]
        ensure_table(con, table, spec)
        for cob_dt in [args.cob_dt] if args.cob_dt else seed_dates(table):
            load_date(con, table, spec, cob_dt)


if __name__ == "__main__":
    main()
