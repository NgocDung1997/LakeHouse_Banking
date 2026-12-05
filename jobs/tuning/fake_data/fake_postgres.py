"""
fake_postgres.py — big fake source tables in the Postgres schema `perf` (same columns as the real t24 / payment
tables, generated INSIDE Postgres with generate_series, so nothing big travels over the network).

    perf.account                2M accounts by default (TC-3: SCD2 dim_account)
    perf.transaction            2M rows per day x 5 days from 2026-10-01, index on transaction_date like t24 (TC-1)
    perf.merchant_transaction   500k rows per day x 10 days in time order, NO index on txn_ts like payment (TC-6)

Run (inside spark-client-dungafk; plain Python, no Spark):
    python3 /home/spark/jobs/tuning/fake_data/fake_postgres.py create [--accounts 2000000]
        [--txn-per-day 2000000] [--txn-days 5] [--merchant-per-day 500000] [--merchant-days 10] [--only TABLE]
    python3 /home/spark/jobs/tuning/fake_data/fake_postgres.py change-accounts --round 1 [--pct 1]
        update the status of pct % of perf.account (a different slice for every round) = the daily change of TC-3
    python3 /home/spark/jobs/tuning/fake_data/fake_postgres.py sizes

`create` drops and re-creates the perf tables it builds (perf schema only, never the real schemas).
Values are deterministic (hash of the row number), so a re-create gives the same data.
"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))  # jobs/
from common.jdbc import Jdbc  # noqa: E402
from tuning.perf_common import PERF_START, PG_SCHEMA  # noqa: E402

S = PG_SCHEMA

# Deterministic pseudo-random number in [0, 1) from an integer expression (no random(): re-runs give equal data)
def _rnd(expr: str, salt: int) -> str:
    return f"(abs(hashtext(({expr})::text || '-{salt}')) % 1000000) / 1000000.0"


def _pick(values, expr: str, salt: int) -> str:
    arr = "ARRAY[" + ",".join(f"'{v}'" for v in values) + "]"
    return f"({arr})[1 + floor({_rnd(expr, salt)} * {len(values)})::int]"


def _account_num(expr: str) -> str:
    return f"'19' || lpad(({expr})::text, 10, '0')"


def _merchant_ts(a) -> str:
    """txn_ts of perf.merchant_transaction: in insert order (default) or random over all days."""
    if getattr(a, "merchant_order", "time") == "random":
        return (f"TIMESTAMP '{PERF_START} 00:00:00' + floor({_rnd('i', 13)} * {a.merchant_days} * 86400) "
                f"* INTERVAL '1 second'")
    return (f"TIMESTAMP '{PERF_START} 00:00:00' + ((i - 1) / {a.merchant_per_day}) * INTERVAL '1 day' "
            f"+ floor(((i - 1) % {a.merchant_per_day}) * 86400.0 / {a.merchant_per_day}) * INTERVAL '1 second'")


TABLE_SQL = {
    "account": lambda a: [
        f"DROP TABLE IF EXISTS {S}.account",
        f"""CREATE TABLE {S}.account (
                account_num CHAR(12) PRIMARY KEY, customer_id INTEGER NOT NULL, account_type VARCHAR(20) NOT NULL,
                balance NUMERIC(15,2) NOT NULL, open_date DATE NOT NULL, status VARCHAR(10) NOT NULL,
                last_updated TIMESTAMP NOT NULL DEFAULT NOW())""",
        f"""INSERT INTO {S}.account
            SELECT {_account_num('i')}, 1 + (i % {max(1, a.accounts // 4)}),
                   {_pick(['CHECKING', 'SAVINGS', 'CREDIT'], 'i', 1)},
                   round(({_rnd('i', 2)} * 500000000)::numeric, 2),
                   DATE '2021-01-01' + floor({_rnd('i', 3)} * 1800)::int,
                   {_pick(['ACTIVE', 'ACTIVE', 'ACTIVE', 'ACTIVE', 'CLOSED', 'FROZEN'], 'i', 4)},
                   TIMESTAMP '2026-09-30 00:00:00'
            FROM generate_series(1, {a.accounts}) AS g(i)""",
        f"ANALYZE {S}.account",
    ],
    "transaction": lambda a: [
        f"DROP TABLE IF EXISTS {S}.transaction",
        f"""CREATE TABLE {S}.transaction (
                transaction_id INTEGER PRIMARY KEY, account_num CHAR(12) NOT NULL, transaction_date TIMESTAMP NOT NULL,
                amount NUMERIC(15,2) NOT NULL, transaction_type VARCHAR(20) NOT NULL, status VARCHAR(10) NOT NULL,
                channel VARCHAR(10) NOT NULL, description VARCHAR(255))""",
        # rows are inserted in date order (like a real OLTP table filled day by day)
        f"""INSERT INTO {S}.transaction
            SELECT i, {_account_num(f'1 + (i % {a.accounts})')},
                   TIMESTAMP '{PERF_START} 00:00:00' + ((i - 1) / {a.txn_per_day}) * INTERVAL '1 day'
                       + floor({_rnd('i', 5)} * 86399) * INTERVAL '1 second',
                   round((10000 + {_rnd('i', 6)} * 49990000)::numeric, 2),
                   {_pick(['DEPOSIT', 'WITHDRAWAL', 'TRANSFER', 'PAYMENT'], 'i', 7)},
                   {_pick(['SUCCESS', 'SUCCESS', 'SUCCESS', 'SUCCESS', 'FAILED', 'PENDING'], 'i', 8)},
                   {_pick(['ATM', 'ONLINE', 'MOBILE', 'BRANCH'], 'i', 9)},
                   'PERF-' || i
            FROM generate_series(1, {a.txn_per_day * a.txn_days}) AS g(i)""",
        f"CREATE INDEX idx_perf_transaction_date ON {S}.transaction (transaction_date)",
        f"ANALYZE {S}.transaction",
    ],
    "merchant_transaction": lambda a: [
        f"DROP TABLE IF EXISTS {S}.merchant_transaction",
        f"""CREATE TABLE {S}.merchant_transaction (
                txn_id VARCHAR(36) PRIMARY KEY, merchant_id VARCHAR(20) NOT NULL, merchant_name VARCHAR(100) NOT NULL,
                category VARCHAR(30) NOT NULL, amount NUMERIC(18,2) NOT NULL, txn_status VARCHAR(10) NOT NULL,
                account_id VARCHAR(20) NOT NULL, txn_ts TIMESTAMP NOT NULL, created_at TIMESTAMP NOT NULL)""",
        # NO index on txn_ts (same as payment.merchant_transaction before TU-008). Rows are inserted in time order,
        # like a real payment table filled as payments happen (--merchant-order random spreads every day over the
        # whole table instead: first TU-008 run, where the index could not help)
        f"""INSERT INTO {S}.merchant_transaction
            SELECT md5(i::text), 'MER' || lpad((1 + (i % 500))::text, 3, '0'),
                   'Merchant ' || (1 + (i % 500)),
                   {_pick(['FOOD_DRINK', 'TRANSPORT', 'SHOPPING', 'UTILITY', 'ENTERTAINMENT'], 'i', 10)},
                   round((10000 + {_rnd('i', 11)} * 5000000)::numeric, 2),
                   {_pick(['SUCCESS', 'SUCCESS', 'SUCCESS', 'FAILED', 'PENDING'], 'i', 12)},
                   'ACC' || lpad((1 + (i % 100000))::text, 6, '0'),
                   {_merchant_ts(a)},
                   TIMESTAMP '{PERF_START} 00:00:00'
            FROM generate_series(1, {a.merchant_per_day * a.merchant_days}) AS g(i)""",
        f"ANALYZE {S}.merchant_transaction",
    ],
}


def run(conn, statements) -> None:
    with conn.cursor() as cur:
        for sql in statements:
            start = time.perf_counter()
            cur.execute(sql)
            conn.commit()
            print(f"    {time.perf_counter() - start:7.1f} s  {' '.join(sql.split())[:90]}", flush=True)


def create(args) -> None:
    tables = [args.only] if args.only else list(TABLE_SQL)
    with Jdbc().connect(timeout=30) as conn:
        run(conn, [f"CREATE SCHEMA IF NOT EXISTS {S}"])
        for table in tables:
            print(f"▶ {S}.{table}", flush=True)
            run(conn, TABLE_SQL[table](args))
    sizes(args)


def change_accounts(args) -> None:
    """Change the status of args.pct % of the accounts; round N picks the slice account_no % (100/pct) = N."""
    modulo = int(round(100 / args.pct))
    sql = f"""UPDATE {S}.account
              SET status = CASE status WHEN 'ACTIVE' THEN 'FROZEN' WHEN 'FROZEN' THEN 'CLOSED' ELSE 'ACTIVE' END,
                  last_updated = TIMESTAMP '2026-09-30 00:00:00' + INTERVAL '{args.round} day'
              WHERE (substr(account_num, 3)::bigint % {modulo}) = {args.round % modulo}"""
    with Jdbc().connect(timeout=30) as conn:
        run(conn, [sql])


def sizes(_args) -> None:
    with Jdbc().connect(timeout=30) as conn, conn.cursor() as cur:
        cur.execute("""SELECT c.relname, c.reltuples::bigint, pg_size_pretty(pg_total_relation_size(c.oid))
                       FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                       WHERE n.nspname = %s AND c.relkind = 'r' ORDER BY 1""", (S,))
        for name, rows, size in cur.fetchall():
            print(f"  {S}.{name:<22} ~{rows:>12,} rows  {size}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Fake big source tables in Postgres schema perf (tuning lab)")
    sub = parser.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("create", help="(re)create the perf tables")
    c.add_argument("--accounts", type=int, default=2_000_000)
    c.add_argument("--txn-per-day", type=int, default=2_000_000)
    c.add_argument("--txn-days", type=int, default=5)
    c.add_argument("--merchant-per-day", type=int, default=500_000)
    c.add_argument("--merchant-days", type=int, default=10)
    c.add_argument("--merchant-order", choices=["time", "random"], default="time",
                   help="txn_ts order of perf.merchant_transaction rows (default: insert order = time)")
    c.add_argument("--only", choices=sorted(TABLE_SQL), help="build only this table")
    ch = sub.add_parser("change-accounts", help="change the status of pct %% of perf.account")
    ch.add_argument("--round", type=int, required=True)
    ch.add_argument("--pct", type=float, default=1.0)
    sub.add_parser("sizes", help="row counts and sizes of the perf tables")
    args = parser.parse_args()
    {"create": create, "change-accounts": change_accounts, "sizes": sizes}[args.cmd](args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
