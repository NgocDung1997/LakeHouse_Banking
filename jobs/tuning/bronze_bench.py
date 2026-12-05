"""
bronze_bench.py — run the bronze write path of a generated job (same SCHEMA, same Jdbc.read, same
add_technical_columns + overwrite_partition) against a perf source table, into bronze.perf.<table>.
Used by tc1_jdbc_parallel_read.py, tc2_sftp_big_csv.py and tc6_source_index.py.
"""
import importlib.util
import os
from datetime import date, timedelta

from tuning.perf_common import BRONZE_NS, JOBS_DIR


def job_schema(domain: str, table: str):
    """SCHEMA of the generated bronze job jobs/bronze/<domain>/bronze__<domain>__<table>.py (module is only
    imported, main() is not run)."""
    path = os.path.join(JOBS_DIR, "bronze", domain, f"bronze__{domain}__{table}.py")
    spec = importlib.util.spec_from_file_location(f"bronze_job_{domain}_{table}", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.SCHEMA


def window(event_col: str, cob_dt: date) -> str:
    """The incremental one-day window of bronze_tables.csv for event_col."""
    return f"{event_col} >= DATE '{cob_dt}' AND {event_col} < DATE '{cob_dt + timedelta(days=1)}'"


def write_bronze(spark, df, table: str, cob_dt: date, source_table: str, source_system: str = "postgres") -> str:
    """add_technical_columns + overwrite_partition, exactly like a generated incremental bronze job.
    Returns the rows added by the commit (for the benchmark log)."""
    from bronze.bronze_columns import add_technical_columns
    from common.dates import run_stamp
    from common.jdbc import Jdbc
    from common.load_patterns import last_commit_summary, overwrite_partition

    target = f"{BRONZE_NS}.{table}"
    out = add_technical_columns(df, cob_dt, "incremental", source_table, f"{table}_{run_stamp()}",
                                source_system=source_system)
    overwrite_partition(spark, out, target, f"cob_dt = DATE '{cob_dt}'", None, merge_schema=True,
                        create_table=Jdbc.create_bronze_table)
    return f"{int(last_commit_summary(spark, target).get('added-records', 0)):,} rows written"


def write_bronze_full(spark, df, table: str, event_col: str, source_table: str) -> str:
    """Full load like a generated incremental job run without a date: cob_dt = date of event_col,
    overwrite_present_partitions."""
    from pyspark.sql import functions as F
    from bronze.bronze_columns import add_technical_columns
    from common.dates import run_stamp
    from common.jdbc import Jdbc
    from common.load_patterns import last_commit_summary, overwrite_present_partitions

    target = f"{BRONZE_NS}.{table}"
    out = add_technical_columns(df, F.to_date(F.col(event_col)), "full", source_table, f"{table}_{run_stamp()}")
    overwrite_present_partitions(spark, out, target, merge_schema=True, create_table=Jdbc.create_bronze_table)
    return f"{int(last_commit_summary(spark, target).get('added-records', 0)):,} rows written"
