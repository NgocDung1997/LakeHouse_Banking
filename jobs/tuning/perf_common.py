"""
perf_common.py — shared helpers of the tuning lab (jobs/tuning/).

Where the fake data lives (kept apart from the real tables, so a benchmark never changes real data or row counts):
    Postgres   schema perf          perf.account, perf.transaction, perf.merchant_transaction
    SFTP       /home/dungnn/perf    card_txn_<yyyymmdd>.csv (big CSV files)
    Iceberg    bronze.perf / silver.perf / gold.perf

Fake business dates start on PERF_START (2026-10-01), before the real data (2026-11), so they are easy to spot.

Timing rule (docs/known_issues.md, "Tuning rule"): every case is measured before AND after the same way (same data,
same dates, same resources), 3 runs each; the time printed is the work inside the Spark app (spark-submit start-up,
~6.5 s, is the same for both and is left out). bench() prints every run plus the median.
"""
import os
import statistics
import sys
import time
from datetime import date, timedelta
from typing import Any, Callable, List, Optional

JOBS_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))   # jobs/
if JOBS_DIR not in sys.path:
    sys.path.insert(0, JOBS_DIR)

PG_SCHEMA = "perf"
SFTP_PERF_DIR = "/home/dungnn/perf"
BRONZE_NS = "bronze.perf"
SILVER_NS = "silver.perf"
GOLD_NS = "gold.perf"
PERF_START = date(2026, 10, 1)


def perf_dates(days: int, start: date = PERF_START) -> List[date]:
    """The first `days` fake business dates: PERF_START, PERF_START + 1, ..."""
    return [start + timedelta(days=i) for i in range(days)]


def spark_session(app: str):
    """SparkSession for a tuning script; creates the three perf namespaces if needed."""
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName(f"tuning-{app}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    for ns in (BRONZE_NS, SILVER_NS, GOLD_NS):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}")
    return spark


def cores(spark) -> str:
    """spark.cores.max of this app (the resource the before / after runs must state)."""
    return spark.conf.get("spark.cores.max", "?")


def timed(fn: Callable[[], Any]):
    """Run fn() once; return (seconds, result)."""
    start = time.perf_counter()
    result = fn()
    return time.perf_counter() - start, result


def bench(label: str, fn: Callable[[], Any], runs: int = 3, reset: Optional[Callable[[], Any]] = None) -> float:
    """Run fn() `runs` times (reset() before each run, not timed) and print each time + the median.
    Returns the median in seconds."""
    times = []
    for i in range(1, runs + 1):
        if reset:
            reset()
        seconds, result = timed(fn)
        times.append(seconds)
        extra = f"  ({result})" if result is not None else ""
        print(f"  [{label}] run {i}: {seconds:7.2f} s{extra}", flush=True)
    median = statistics.median(times)
    print(f"  [{label}] median of {runs}: {median:.2f} s   (runs: {', '.join(f'{t:.2f}' for t in times)})",
          flush=True)
    return median


def banner(text: str) -> None:
    print(f"\n{'=' * 100}\n{text}\n{'=' * 100}", flush=True)


def latest_snapshot(spark, table: str) -> int:
    """CURRENT snapshot id of an Iceberg table (to roll back between benchmark runs). Taken from `history`, not
    from the newest commit: after a rollback the newest commit is no longer the current state."""
    return spark.sql(f"SELECT snapshot_id FROM {table}.history WHERE is_current_ancestor "
                     f"ORDER BY made_current_at DESC LIMIT 1").first()[0]


def rollback(spark, table: str, snapshot_id: int) -> None:
    """Put an Iceberg table back to an older snapshot (benchmark reset; perf tables only)."""
    catalog, rest = table.split(".", 1)
    spark.sql(f"CALL {catalog}.system.rollback_to_snapshot('{rest}', {snapshot_id})")


def file_stats(spark, table: str) -> str:
    """'<data files> files, <rows> rows, <MB> MB' of the current snapshot."""
    row = spark.sql(f"SELECT COUNT(*), COALESCE(SUM(record_count), 0), COALESCE(SUM(file_size_in_bytes), 0) "
                    f"FROM {table}.files").first()
    return f"{row[0]} files, {row[1]:,} rows, {row[2] / 1024 / 1024:.1f} MB"
