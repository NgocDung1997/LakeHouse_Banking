"""
Approach B — one parameterised bronze job; settings come from jobs/auto/bronze_tables.csv
(table) and jobs/auto/bronze_columns.csv (columns).

Bronze: Postgres <source_table> → bronze.<target_domain>.<target_table>, one partition per cob_dt
--domain / --table = the TARGET table of the job. The date is optional:
    snapshot:    --cob-dt, or none = yesterday (T-1, UTC+7)
    incremental: --cob-dt = source_filter with {cob_dt} / {next_dt}; --from-dt..--to-dt (JDBC) = ONE query on
                 event_col for the whole range + ONE commit (TU-023), SFTP = one date (file) at a time;
                 none = FULL LOAD of the whole source table, cob_dt = date of event_col per row, every partition present
                 is replaced (others kept). The first run (table missing) is always such a full load (INIT).

Run:
    spark-submit /home/spark/jobs/auto/param/ingest_table.py --domain crm --table customer
        [--cob-dt YYYY-MM-DD | --from-dt ... --to-dt ... (incremental only)] [--where "<predicate>"]
"""
import argparse
import os
import re
import sys
from datetime import date
from typing import List, Optional

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, DataType, DateType, DecimalType, DoubleType, FloatType, IntegerType, LongType, ShortType,
    StringType, StructField, StructType, TimestampNTZType, TimestampType,
)

# jobs/ (shared modules) and jobs/auto (job_config.py) on sys.path
_AUTO_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(_AUTO_DIR))  # jobs/
sys.path.insert(0, _AUTO_DIR)
from bronze.bronze_columns import add_technical_columns  # noqa: E402
from common.dates import cob_dates, default_cob_dt, fill_window, is_full_load, range_window, run_stamp  # noqa: E402
from common.jdbc import Jdbc  # noqa: E402
from common.load_patterns import overwrite_partition, overwrite_present_partitions  # noqa: E402
from common.parsers import add_date_options, check_date_options, parse_where  # noqa: E402
from common.sftp import Sftp  # noqa: E402
from job_config import DEFAULT_COLUMNS, DEFAULT_TABLES, INCREMENTAL, JobConfig, get_job  # noqa: E402

CATALOG = "bronze"   # Iceberg catalog = layer → table bronze.<target_domain>.<target_table>


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Bronze load of one job listed in auto/bronze_tables.csv")
    parser.add_argument("--domain", required=True, help="domain of the job")
    parser.add_argument("--table", required=True, help="TARGET (bronze) table name of the job")
    add_date_options(parser, allow_range=True)   # range: incremental jobs only (checked in main)
    parser.add_argument("--where", type=parse_where,
                        help="partial reload: replace only the rows matching this predicate in the cob_dt partition")
    parser.add_argument("--tables-config", default=DEFAULT_TABLES, help="table list CSV (default: auto/bronze_tables.csv)")
    parser.add_argument("--columns-config", default=DEFAULT_COLUMNS,
                        help="column list CSV (default: auto/bronze_columns.csv)")
    args = parser.parse_args()
    check_date_options(parser, args)
    return args


def source_conditions(job: JobConfig, cob_dt: Optional[date], where: Optional[str]) -> List[str]:
    """WHERE conditions of one load. Incremental: source_filter with {cob_dt} / {next_dt} filled in (cob_dt None =
    init, whole table). Snapshot: source_filter as is. Plus --where (partial reload)."""
    conditions = []
    if job.source_filter and not (job.load_type == INCREMENTAL and cob_dt is None):
        conditions.append(fill_window(job.source_filter, cob_dt) if cob_dt else job.source_filter)
    if where:
        conditions.append(where)
    return conditions


def spark_type(type_name: str) -> DataType:
    """Canonical CSV type name (see job_config.TYPE_CODE) → pyspark type."""
    m = re.fullmatch(r"decimal\((\d+),(\d+)\)", type_name)
    if m:
        return DecimalType(int(m.group(1)), int(m.group(2)))
    return {
        "string": StringType(), "int": IntegerType(), "bigint": LongType(), "smallint": ShortType(),
        "double": DoubleType(), "float": FloatType(), "boolean": BooleanType(), "date": DateType(),
        "timestamp": TimestampType(), "timestamp_ntz": TimestampNTZType(),
    }[type_name]


def build_schema(job: JobConfig) -> Optional[StructType]:
    """StructType from bronze_columns.csv (None = all columns as is)."""
    if not job.columns:
        return None
    return StructType([StructField(name, spark_type(type_name)) for name, type_name in job.columns])


def main() -> int:
    args = parse_args()
    try:
        job = get_job(args.domain, args.table, args.tables_config, args.columns_config)
    except ValueError as exc:
        print(f"✘ {exc}")
        return 2
    if not job.active:
        print(f"✘ {job.domain}.{job.target_table} is inactive (active=0) in {args.tables_config}")
        return 2
    if job.load_type != INCREMENTAL and args.from_dt:
        print(f"✘ {job.domain}.{job.target_table} is a snapshot job: --from-dt/--to-dt is not allowed (a snapshot "
              f"can only capture the table as it is now)")
        return 2
    if job.load_type == INCREMENTAL and args.where and is_full_load(args):
        print(f"✘ --where (partial reload) of the incremental job {job.domain}.{job.target_table} needs --cob-dt or "
              f"--from-dt/--to-dt")
        return 2

    namespace = f"{CATALOG}.{job.domain}"
    target = f"{namespace}.{job.target_table}"
    schema = build_schema(job)
    stamp = run_stamp()   # _batch_id = <table>_<run start UTC>, one per run
    reader = Sftp() if job.source_system == "sftp" else Jdbc(source_system=job.source_system)

    spark = SparkSession.builder.appName(f"bronze-{job.domain}-{job.target_table}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    failed = 0
    try:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
        exists = spark.catalog.tableExists(target)
        if job.load_type == INCREMENTAL and (not exists or is_full_load(args)):
            # FULL LOAD (INIT on the first run): whole source table, cob_dt = date of event_col per row
            load_type = "full" if exists else "init"
            batch_id = f"{job.target_table}_{stamp}"
            print(f"▶ [{load_type}] {job.source_table} (whole table, cob_dt = date of {job.event_col}) → {target}")
            try:
                raw_df = (reader.read(spark, job.source_table, schema, cob_dt=None) if job.source_system == "sftp"
                          else reader.read(spark, job.source_table, schema, source_conditions(job, None, None)))
                df = add_technical_columns(
                    raw_df, F.to_date(F.col(job.event_col)), load_type, job.source_table, batch_id,
                    source_system=job.source_system)
                overwrite_present_partitions(spark, df, target, merge_schema=True,
                                             create_table=Jdbc.create_bronze_table)
                print(f"  ✔ written, batch {batch_id}")
                return 0
            except Exception as exc:
                print(f"  ✘ {exc}")
                return 1
        mode = f"PARTIAL RELOAD where {args.where}" if args.where else job.load_type
        dates = cob_dates(args)
        if job.load_type == INCREMENTAL and job.source_system != "sftp" and len(dates) > 1:
            # RANGE (--from-dt/--to-dt): ONE source query for every date + ONE commit replacing the whole range
            # (dates without events become empty, like a per-date run). 30 dates: 37.1 s -> 20.4 s (TU-023)
            first, last = dates[0], dates[-1]
            window = range_window(job.event_col, first, last)
            batch_id = f"{job.target_table}_{stamp}"
            print(f"▶ [{first} .. {last}] {job.source_table} ({mode}, {window}) → {target}")
            try:
                raw_df = reader.read(spark, job.source_table, schema, [window] + ([args.where] if args.where else []))
                df = add_technical_columns(raw_df, F.to_date(F.col(job.event_col)), job.load_type, job.source_table,
                                           batch_id, source_system=job.source_system)
                overwrite_partition(spark, df, target, f"cob_dt BETWEEN DATE '{first}' AND DATE '{last}'",
                                    args.where, merge_schema=True, create_table=Jdbc.create_bronze_table)
                print(f"  ✔ written, batch {batch_id}")
                return 0
            except Exception as exc:
                print(f"  ✘ {exc}")
                return 1
        for cob_dt in dates or [default_cob_dt()]:   # snapshot without a date: T-1
            batch_id = f"{job.target_table}_{stamp}"
            conditions = source_conditions(job, cob_dt, args.where)
            print(f"▶ [{cob_dt}] {job.source_table} ({mode}{', ' + conditions[0] if conditions else ''}) → {target}")
            try:
                raw_df = (reader.read(spark, job.source_table, schema, cob_dt=cob_dt, where=args.where)
                          if job.source_system == "sftp"
                          else reader.read(spark, job.source_table, schema, conditions))
                df = add_technical_columns(raw_df, cob_dt, job.load_type, job.source_table, batch_id,
                                           source_system=job.source_system)
                overwrite_partition(spark, df, target, f"cob_dt = DATE '{cob_dt}'", args.where, merge_schema=True,
                                    create_table=Jdbc.create_bronze_table)
                print(f"  ✔ written, batch {batch_id}")
            except Exception as exc:   # continue with the next date
                failed += 1
                print(f"  ✘ {exc}")
    finally:
        spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
